"""Raw and bronze sample/validation helpers."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

import det.ingestion.iceberg_writer as iceberg_writer
from det.destinations.models import (
    bronze_dataset_dir,
    duckdb_connection_path,
    lake_root,
    postgres_dsn,
)
from det.ingestion.iceberg_catalog_factory import lake_ref_uri
from det.mcp.errors import sanitize_detail
from det.mcp.pii import (
    field_paths,
    mask_policy,
    pii_meta,
    redact_coerce_error,
    redact_rows,
    redact_schema_error,
)
from det.optional_deps import require_duckdb, require_psycopg
from det.plugins import load_plugins
from det.runtime.coerce import CoerceError, coerce_record
from det.runtime.config import PipelineConfig, resolve_path
from det.runtime.config.pipeline import ClassificationConfig
from det.runtime.ids import sql_names_for_config
from det.runtime.lake import LakeRef
from det.runtime.manifest import is_committed_raw_dir
from det.runtime.manifest import read_manifest as read_raw_manifest
from det.runtime.meta import identity_iso, resolve_interval
from det.runtime.naming import apply_naming, to_snake_case
from det.runtime.object_store import configure_duckdb_s3
from det.runtime.registry import get_source
from det.runtime.secrets import SecretError
from det.runtime.silver_catchup.ids import parse_duration
from det.sources.base import merge_source_config
from det.validation.jsonschema_validator import load_json_schema

from ._common import (
    DEFAULT_LIST_LIMIT,
    DEFAULT_SAMPLE_LIMIT,
    MAX_WIRE_CHARS,
    SampleStage,
    _assert_under_bronze,
    _load_pipeline,
    _quote_ident,
    _rel,
    _resolve_lake_run_path,
    _root,
    clamp_sample_limit,
    walk_hive_runs,
)
from ._partitions import (
    _raw_run_dir,
    resolve_raw_run,
    to_interval_or_partition,
)


def _iter_load_rows(
    config: PipelineConfig,
    *,
    root: Path,
    run: dict[str, Any],
    limit: int,
    stage: SampleStage,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Yield up to *limit* rows at the requested stage. Returns (rows, errors, truncated)."""
    load_plugins()
    run_dir = _raw_run_dir(run, root)
    manifest = read_raw_manifest(run_dir)
    source = get_source(config.source.type, project_root=root)
    effective = merge_source_config(source.defaults(), config.source.overrides)
    schema = load_json_schema(resolve_path(root, config.schema_path))
    pii = mask_policy(schema, config.classification)

    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    seen = 0
    truncated = False
    for source_row in source.records_from_raw(config=effective, raw_dir=run_dir, manifest=manifest):
        if seen >= limit:
            truncated = True
            break
        idx = seen
        seen += 1
        data = source_row.data
        if stage == "rows":
            rows.append(
                {
                    "index": idx,
                    "filename": source_row.filename,
                    "data": data,
                }
            )
            continue
        try:
            named = apply_naming(data, config.bronze.naming)
        except Exception as exc:
            errors.append({"index": idx, "phase": "naming", "message": str(exc)})
            continue
        if stage == "named":
            rows.append(
                {
                    "index": idx,
                    "filename": source_row.filename,
                    "data": named,
                }
            )
            continue
        # coerced
        try:
            typed = coerce_record(named, schema)
        except CoerceError as exc:
            errors.append(
                {"index": idx, "phase": "coerce", "message": redact_coerce_error(exc, pii)}
            )
            continue
        rows.append(
            {
                "index": idx,
                "filename": source_row.filename,
                "data": typed,
            }
        )
    return rows, errors, truncated


def _sample_wire(
    run_dir: Path | LakeRef, *, root: Path, limit: int
) -> tuple[list[dict[str, Any]], bool]:
    data_dir = run_dir / "data"
    artifacts: list[Path | LakeRef] = []
    if data_dir.is_dir():
        artifacts = sorted(p for p in data_dir.rglob("*") if p.is_file())
    peeks: list[dict[str, Any]] = []
    for path in artifacts[:limit]:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            peeks.append(
                {
                    "path": _rel(path, root),
                    "error": sanitize_detail(exc),
                }
            )
            continue
        truncated_text = len(text) > MAX_WIRE_CHARS
        peeks.append(
            {
                "path": _rel(path, root),
                "bytes": path.stat().st_size,
                "preview": text[:MAX_WIRE_CHARS],
                "truncated": truncated_text,
            }
        )
    return peeks, len(artifacts) > limit


def sample_raw(
    pipeline: str,
    *,
    stage: SampleStage = "named",
    limit: int = DEFAULT_SAMPLE_LIMIT,
    run_path: str | None = None,
    interval_start: str | None = None,
    interval_end: str | None = None,
    extract_run_datetime: str | None = None,
    root: Path | None = None,
    redact: bool = True,
) -> dict[str, Any]:
    """Sample raw rows. *redact* is internal (schema inference); MCP never passes it."""
    if stage not in {"wire", "rows", "named", "coerced"}:
        raise ValueError(f"stage must be one of wire|rows|named|coerced, got {stage!r}")
    base = _root(root)
    config, _ = _load_pipeline(pipeline, base)
    capped = clamp_sample_limit(limit)
    run = resolve_raw_run(
        config,
        root=base,
        run_path=run_path,
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    run_dir = _raw_run_dir(run, base)
    schema = load_json_schema(resolve_path(base, config.schema_path)) if redact else {}
    pii = mask_policy(schema, config.classification) if redact else {}

    if stage == "wire" and redact:
        return {
            "pipeline": config.name,
            "stage": stage,
            "limit": capped,
            "run": run,
            "run_path": run["path"],
            "rows": [],
            "errors": [
                {
                    "error": "pii_wire_blocked",
                    "message": (
                        "wire bytes cannot be masked (tagged and undeclared values). Use "
                        "stage=rows|named|coerced (masked), or ask the user to run "
                        "det sample --stage wire (operator-only, unmasked)."
                    ),
                }
            ],
            "truncated": False,
            **pii_meta(pii),
        }
    if stage == "wire":
        peeks, truncated = _sample_wire(run_dir, root=base, limit=capped)
        return {
            "pipeline": config.name,
            "stage": stage,
            "limit": capped,
            "run": run,
            "run_path": run["path"],
            "rows": peeks,
            "errors": [],
            "truncated": truncated,
        }

    rows, errors, truncated = _iter_load_rows(config, root=base, run=run, limit=capped, stage=stage)
    snake = stage == "rows" and config.bronze.naming.style == "snake_case"
    undeclared: set[tuple[str, ...]] = set()
    suspected: set[tuple[str, ...]] = set()
    return {
        "pipeline": config.name,
        "stage": stage,
        "limit": capped,
        "run": run,
        "run_path": run["path"],
        "rows": redact_rows(
            rows,
            pii,
            known=field_paths(schema) if redact else None,
            key_fn=to_snake_case if snake else str,
            undeclared=undeclared,
            suspected=suspected,
        ),
        "errors": errors,
        "truncated": truncated,
        **pii_meta(pii, undeclared, suspected),
    }


def collect_validation_errors(
    records: list[dict[str, Any]],
    schema: dict[str, Any],
    *,
    max_errors: int = 20,
    classification: ClassificationConfig | None = None,
) -> list[dict[str, Any]]:
    """Non-raising JSON Schema error collection for MCP (tagged values redacted)."""
    validator = Draft202012Validator(schema)
    pii = mask_policy(schema, classification)
    known = field_paths(schema)
    errors: list[dict[str, Any]] = []
    for i, record in enumerate(records):
        for err in sorted(validator.iter_errors(record), key=lambda e: list(e.path)):
            entry = {"index": i, "path": list(err.path), "message": err.message}
            errors.append(
                redact_schema_error(
                    entry, pii, str(err.validator), known=known, instance=err.instance
                )
            )
            if len(errors) >= max_errors:
                return errors
    return errors


def validate_sample(
    pipeline: str,
    *,
    limit: int = DEFAULT_SAMPLE_LIMIT,
    max_errors: int = 20,
    run_path: str | None = None,
    interval_start: str | None = None,
    interval_end: str | None = None,
    extract_run_datetime: str | None = None,
    root: Path | None = None,
) -> dict[str, Any]:
    base = _root(root)
    config, _ = _load_pipeline(pipeline, base)
    capped = clamp_sample_limit(limit)
    err_cap = max(1, min(int(max_errors), 100))
    run = resolve_raw_run(
        config,
        root=base,
        run_path=run_path,
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    load_plugins()
    run_dir = _raw_run_dir(run, base)
    manifest = read_raw_manifest(run_dir)
    source = get_source(config.source.type, project_root=base)
    effective = merge_source_config(source.defaults(), config.source.overrides)
    schema = load_json_schema(resolve_path(base, config.schema_path))
    pii = mask_policy(schema, config.classification)

    coerce_errors: list[dict[str, Any]] = []
    schema_errors: list[dict[str, Any]] = []
    checked = 0
    valid_rows: list[dict[str, Any]] = []
    truncated = False

    for source_row in source.records_from_raw(config=effective, raw_dir=run_dir, manifest=manifest):
        if checked >= capped:
            truncated = True
            break
        idx = checked
        checked += 1
        try:
            named = apply_naming(source_row.data, config.bronze.naming)
        except Exception as exc:
            coerce_errors.append({"index": idx, "path": [], "message": f"naming: {exc}"})
            if len(coerce_errors) + len(schema_errors) >= err_cap:
                break
            continue
        try:
            typed = coerce_record(named, schema)
        except CoerceError as exc:
            coerce_errors.append(
                {"index": idx, "path": [], "message": redact_coerce_error(exc, pii)}
            )
            if len(coerce_errors) + len(schema_errors) >= err_cap:
                break
            continue
        row_errs = collect_validation_errors(
            [typed], schema, max_errors=err_cap, classification=config.classification
        )
        for e in row_errs:
            schema_errors.append(
                {
                    "index": idx,
                    "path": e["path"],
                    "message": e["message"],
                }
            )
        if not row_errs:
            valid_rows.append(typed)
        if len(coerce_errors) + len(schema_errors) >= err_cap:
            break

    ok = checked > 0 and not coerce_errors and not schema_errors
    return {
        "pipeline": config.name,
        "limit": capped,
        "max_errors": err_cap,
        "run": run,
        "run_path": run["path"],
        "rows_checked": checked,
        "ok": ok,
        "coerce_errors": coerce_errors[:err_cap],
        "schema_errors": schema_errors[:err_cap],
        "truncated": truncated,
    }


def _resolve_bronze_fs_run(
    config: PipelineConfig,
    *,
    root: Path,
    run_path: str | None = None,
    interval_start: str | None = None,
    interval_end: str | None = None,
    extract_run_datetime: str | None = None,
) -> dict[str, Any]:
    if run_path is not None:
        run_dir = _resolve_lake_run_path(run_path, root=root)
        if not run_dir.is_dir():
            raise FileNotFoundError(f"run path is not a directory: {run_dir}")
        _assert_under_bronze(run_dir, root=root)
        if not is_committed_raw_dir(run_dir):
            raise FileNotFoundError(
                f"run path is not a committed bronze partition "
                f"(no meta/manifest.json): {_rel(run_dir, root)}"
            )
        return {"path": _rel(run_dir, root)}

    runs = walk_hive_runs(
        bronze_dataset_dir(config, root),
        root=root,
        limit=DEFAULT_LIST_LIMIT,
        interval_start=interval_start,
        interval_end=interval_end,
        normalize_iso=True,
        require_committed=True,
    )
    if extract_run_datetime is not None:
        want = to_interval_or_partition(extract_run_datetime)
        runs = [r for r in runs if r["extract_run_datetime"] == want]
    if not runs:
        raise FileNotFoundError(f"no bronze runs found for pipeline {config.name}")
    return max(runs, key=lambda r: r["extract_run_datetime"])


def _sample_bronze_filesystem(
    config: PipelineConfig,
    *,
    root: Path,
    limit: int,
    run_path: str | None,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
) -> dict[str, Any]:
    run = _resolve_bronze_fs_run(
        config,
        root=root,
        run_path=run_path,
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    run_dir = _resolve_lake_run_path(str(run["path"]), root=root)
    jsonl = run_dir / "data.jsonl"
    rows: list[dict[str, Any]] = []
    truncated = False
    if not jsonl.is_file():
        return {
            "pipeline": config.name,
            "destination_type": "filesystem",
            "limit": limit,
            "run": run,
            "run_path": run["path"],
            "rows": [],
            "errors": [{"message": f"data.jsonl not found under {run['path']}"}],
            "truncated": False,
            "note": "Bronze samples are for inspection only; rebuild via det migrate from raw.",
        }
    with jsonl.open(encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i >= limit:
                truncated = True
                break
            line = line.strip()
            if not line:
                continue
            rows.append({"index": i, "data": json.loads(line)})
    return {
        "pipeline": config.name,
        "destination_type": "filesystem",
        "limit": limit,
        "run": run,
        "run_path": run["path"],
        "rows": rows,
        "errors": [],
        "truncated": truncated,
        "note": "Bronze samples are for inspection only; rebuild via det migrate from raw.",
    }


def _sql_sample_filters(
    *,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
    extract_run_since: str | None = None,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if interval_start is not None:
        window = resolve_interval(interval_start, interval_end)
        clauses.append("__interval_start_datetime >= ?")
        params.append(window[0])
        clauses.append("__interval_start_datetime < ?")
        params.append(window[1])
    if extract_run_datetime is not None:
        clauses.append("__extract_run_datetime = ?")
        params.append(to_interval_or_partition(extract_run_datetime))
    elif extract_run_since is not None:
        clauses.append("__extract_run_datetime >= ?")
        params.append(to_interval_or_partition(extract_run_since))
    where = (" where " + " and ".join(clauses)) if clauses else ""
    return where, params


_DEFAULT_ICEBERG_SAMPLE_LOOKBACK = "7d"


def _iceberg_sample_scan_uri(location: LakeRef) -> str:
    """Path/URI DuckDB ``iceberg_scan`` accepts (local path or s3://)."""

    if location.is_local:
        return str(location.to_path().resolve())
    return lake_ref_uri(location)


def _iceberg_sample_bound_note(bound: str) -> str:
    return (
        "Bronze samples are for inspection only; rebuild via det migrate from raw. "
        f"Iceberg sample bound: {bound}."
    )


def _jsonable_sample_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: iceberg_writer._jsonable_cell(v) for k, v in row.items()}


def _sample_bronze_duckdb(
    config: PipelineConfig,
    *,
    root: Path,
    limit: int,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
) -> dict[str, Any]:
    db_path = duckdb_connection_path(config.destination, root)
    schema, table = sql_names_for_config(config)
    qualified = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    note = "Bronze samples are for inspection only; rebuild via det migrate from raw."
    base_out: dict[str, Any] = {
        "pipeline": config.name,
        "destination_type": "duckdb",
        "limit": limit,
        "schema": schema,
        "table": table,
        "connection": _rel(db_path, root),
        "note": note,
    }
    if not db_path.exists():
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": "DuckDB file not found"}],
            "truncated": False,
        }

    where, params = _sql_sample_filters(
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    duckdb = require_duckdb()
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        exists = con.execute(
            """
            select count(*) from information_schema.tables
            where table_schema = ? and table_name = ?
            """,
            [schema, table],
        ).fetchone()
        if not exists or exists[0] == 0:
            return {
                **base_out,
                "rows": [],
                "errors": [{"message": f"table not found: {schema}.{table}"}],
                "truncated": False,
            }
        sql = f"select * from {qualified}{where} order by __extract_run_datetime limit ?"
        result = con.execute(sql, [*params, limit + 1])
        cols = [d[0] for d in result.description]
        fetched = result.fetchall()
    finally:
        con.close()

    truncated = len(fetched) > limit
    rows = [
        {"index": i, "data": dict(zip(cols, row, strict=True))}
        for i, row in enumerate(fetched[:limit])
    ]
    return {**base_out, "rows": rows, "errors": [], "truncated": truncated}


def _sample_bronze_postgres(
    config: PipelineConfig,
    *,
    root: Path,
    limit: int,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
) -> dict[str, Any]:
    _ = root
    schema, table = sql_names_for_config(config)
    qualified = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    note = "Bronze samples are for inspection only; rebuild via det migrate from raw."
    base_out: dict[str, Any] = {
        "pipeline": config.name,
        "destination_type": "postgres",
        "limit": limit,
        "schema": schema,
        "table": table,
        "note": note,
    }
    try:
        psycopg = require_psycopg()
    except ImportError as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": str(exc)}],
            "truncated": False,
        }
    try:
        dsn = postgres_dsn(config.destination, backend="env")
    except (SecretError, ValueError) as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": sanitize_detail(exc)}],
            "truncated": False,
        }

    where_duck, params = _sql_sample_filters(
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    where = where_duck.replace("?", "%s")
    sql = f"select * from {qualified}{where} order by __extract_run_datetime limit %s"
    _ro = "-c default_transaction_read_only=on"
    with psycopg.connect(dsn, options=_ro) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                select count(*) from information_schema.tables
                where table_schema = %s and table_name = %s
                """,
                (schema, table),
            )
            exists = cur.fetchone()
            if not exists or exists[0] == 0:
                return {
                    **base_out,
                    "rows": [],
                    "errors": [{"message": f"table not found: {schema}.{table}"}],
                    "truncated": False,
                }
            cur.execute(sql, [*params, limit + 1])  # pyright: ignore[reportArgumentType]
            cols = [d.name for d in cur.description] if cur.description else []
            fetched = cur.fetchall()

    truncated = len(fetched) > limit
    rows = [
        {"index": i, "data": dict(zip(cols, row, strict=True))}
        for i, row in enumerate(fetched[:limit])
    ]
    return {**base_out, "rows": rows, "errors": [], "truncated": truncated}


def _sample_bronze_iceberg_pyiceberg(
    config: PipelineConfig,
    *,
    root: Path,
    limit: int,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
    extract_run_since: str | None,
    bound_note: str,
    base_out: dict[str, Any],
) -> dict[str, Any]:
    """gs:// fallback: bounded PyIceberg parquet read (no DuckDB iceberg_scan)."""

    schema, table = sql_names_for_config(config)
    location = bronze_dataset_dir(config, root)
    try:
        ice = iceberg_writer.load_iceberg_table(
            lake=lake_root(config.destination, root),
            namespace=schema,
            table=table,
            table_location=location,
        )
    except ImportError as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": str(exc)}],
            "truncated": False,
            "note": bound_note,
        }
    if ice is None:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": f"Iceberg table not found: {schema}.{table}"}],
            "truncated": False,
            "note": bound_note,
        }

    note = bound_note
    fetched = iceberg_writer.scan_iceberg_rows(
        ice,
        limit=limit + 1,
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
        extract_run_since=extract_run_since,
    )
    if (
        not fetched
        and extract_run_datetime is None
        and interval_start is None
        and extract_run_since is not None
    ):
        runs = iceberg_writer.list_iceberg_extract_runs(ice)
        if runs:
            latest = max(runs, key=lambda r: r[2])
            note = _iceberg_sample_bound_note(
                f"latest extract_run={latest[2]} (no rows in lookback)"
            )
            fetched = iceberg_writer.scan_iceberg_rows(
                ice,
                limit=limit + 1,
                interval_start=latest[0],
                interval_end=latest[1],
                extract_run_datetime=latest[2],
            )
    truncated = len(fetched) > limit
    rows = [{"index": i, "data": row} for i, row in enumerate(fetched[:limit])]
    return {**base_out, "rows": rows, "errors": [], "truncated": truncated, "note": note}


def _sample_bronze_iceberg(
    config: PipelineConfig,
    *,
    root: Path,
    limit: int,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
) -> dict[str, Any]:
    """Sample Iceberg bronze via DuckDB ``iceberg_scan`` (PyIceberg on gs://)."""

    schema, table = sql_names_for_config(config)
    location = bronze_dataset_dir(config, root)
    base_out: dict[str, Any] = {
        "pipeline": config.name,
        "destination_type": "iceberg",
        "limit": limit,
        "schema": schema,
        "table": table,
        "location": _rel(location, root),
    }

    caller_filtered = interval_start is not None or extract_run_datetime is not None
    extract_run_since: str | None = None
    bound = "caller filters"
    if not caller_filtered:
        lookback = parse_duration(_DEFAULT_ICEBERG_SAMPLE_LOOKBACK, what="iceberg sample lookback")
        since_dt = datetime.now(UTC) - lookback
        extract_run_since = identity_iso(since_dt)
        lookback_label = _DEFAULT_ICEBERG_SAMPLE_LOOKBACK
        bound = f"extract_run_since={extract_run_since} (default {lookback_label})"
    bound_note = _iceberg_sample_bound_note(bound)

    loc_uri = str(location)
    use_gs = loc_uri.startswith("gs://") or loc_uri.startswith("gcs://")

    if use_gs:
        return _sample_bronze_iceberg_pyiceberg(
            config,
            root=root,
            limit=limit,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
            extract_run_since=extract_run_since,
            bound_note=bound_note,
            base_out=base_out,
        )

    try:
        duckdb = require_duckdb()
    except ImportError as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": str(exc)}],
            "truncated": False,
            "note": bound_note,
        }

    try:
        ice = iceberg_writer.load_iceberg_table(
            lake=lake_root(config.destination, root),
            namespace=schema,
            table=table,
            table_location=location,
        )
    except ImportError as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": str(exc)}],
            "truncated": False,
            "note": bound_note,
        }
    if ice is None:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": f"Iceberg table not found: {schema}.{table}"}],
            "truncated": False,
            "note": bound_note,
        }

    scan_uri = _iceberg_sample_scan_uri(location)
    # Escape single quotes for literal embedding in iceberg_scan('…').
    scan_sql = scan_uri.replace("'", "''")

    def _run_query(
        *,
        interval_start: str | None,
        interval_end: str | None,
        extract_run_datetime: str | None,
        extract_run_since: str | None,
        order: bool,
    ) -> list[dict[str, Any]]:
        where, params = _sql_sample_filters(
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
            extract_run_since=extract_run_since,
        )
        order_sql = " order by __extract_run_datetime" if order else ""
        sql = f"select * from iceberg_scan('{scan_sql}'){where}{order_sql} limit ?"
        con = duckdb.connect()
        try:
            if scan_uri.startswith("s3://"):
                configure_duckdb_s3(con)
            else:
                con.execute("INSTALL iceberg")
                con.execute("LOAD iceberg")
            result = con.execute(sql, [*params, limit + 1])
            cols = [d[0] for d in result.description]
            fetched = result.fetchall()
        finally:
            con.close()
        return [_jsonable_sample_row(dict(zip(cols, row, strict=True))) for row in fetched]

    # Prefer equality / interval filters with ORDER BY; lookback alone skips ORDER BY.
    order = caller_filtered
    try:
        fetched = _run_query(
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
            extract_run_since=extract_run_since if not caller_filtered else None,
            order=order,
        )
    except Exception as exc:
        return {
            **base_out,
            "rows": [],
            "errors": [{"message": sanitize_detail(exc)}],
            "truncated": False,
            "note": bound_note,
        }

    note = bound_note
    if not fetched and not caller_filtered:
        runs = iceberg_writer.list_iceberg_extract_runs(ice)
        if runs:
            latest = max(runs, key=lambda r: r[2])
            note = _iceberg_sample_bound_note(
                f"latest extract_run={latest[2]} (no rows in lookback)"
            )
            try:
                fetched = _run_query(
                    interval_start=latest[0],
                    interval_end=latest[1],
                    extract_run_datetime=latest[2],
                    extract_run_since=None,
                    order=True,
                )
            except Exception as exc:
                return {
                    **base_out,
                    "rows": [],
                    "errors": [{"message": sanitize_detail(exc)}],
                    "truncated": False,
                    "note": note,
                }

    truncated = len(fetched) > limit
    rows = [{"index": i, "data": row} for i, row in enumerate(fetched[:limit])]
    return {**base_out, "rows": rows, "errors": [], "truncated": truncated, "note": note}


def sample_bronze(
    pipeline: str,
    *,
    limit: int = DEFAULT_SAMPLE_LIMIT,
    run_path: str | None = None,
    interval_start: str | None = None,
    interval_end: str | None = None,
    extract_run_datetime: str | None = None,
    root: Path | None = None,
    redact: bool = True,
) -> dict[str, Any]:
    """Sample landed bronze rows. Inspection only — rebuild from raw via migrate.

    Iceberg uses DuckDB ``iceberg_scan`` with a default extract-run lookback
    (local/s3); ``gs://`` uses a bounded PyIceberg read. ``x-det-pii`` tagged
    fields are masked. *redact* is internal (operator CLI); MCP never passes it.
    """
    base = _root(root)
    config, _ = _load_pipeline(pipeline, base)
    out = _sample_bronze_unmasked(
        config,
        base=base,
        limit=limit,
        run_path=run_path,
        interval_start=interval_start,
        interval_end=interval_end,
        extract_run_datetime=extract_run_datetime,
    )
    if not redact:
        return out
    schema = load_json_schema(resolve_path(base, config.schema_path))
    pii = mask_policy(schema, config.classification)
    undeclared: set[tuple[str, ...]] = set()
    suspected: set[tuple[str, ...]] = set()
    return {
        **out,
        "rows": redact_rows(
            out.get("rows") or [],
            pii,
            known=field_paths(schema),
            meta=True,
            undeclared=undeclared,
            suspected=suspected,
        ),
        **pii_meta(pii, undeclared, suspected),
    }


def _sample_bronze_unmasked(
    config: PipelineConfig,
    *,
    base: Path,
    limit: int,
    run_path: str | None,
    interval_start: str | None,
    interval_end: str | None,
    extract_run_datetime: str | None,
) -> dict[str, Any]:
    capped = clamp_sample_limit(limit)
    dest = config.destination
    if dest.type == "filesystem":
        return _sample_bronze_filesystem(
            config,
            root=base,
            limit=capped,
            run_path=run_path,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
        )
    if dest.type == "duckdb":
        if run_path is not None:
            return {
                "pipeline": config.name,
                "destination_type": "duckdb",
                "limit": capped,
                "rows": [],
                "errors": [
                    {
                        "message": (
                            "run_path applies to filesystem bronze only; "
                            "use interval_start / extract_run_datetime filters"
                        )
                    }
                ],
                "truncated": False,
                "note": "Bronze samples are for inspection only; rebuild via det migrate from raw.",
            }
        return _sample_bronze_duckdb(
            config,
            root=base,
            limit=capped,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
        )
    if dest.type == "postgres":
        if run_path is not None:
            return {
                "pipeline": config.name,
                "destination_type": "postgres",
                "limit": capped,
                "rows": [],
                "errors": [
                    {
                        "message": (
                            "run_path applies to filesystem bronze only; "
                            "use interval_start / extract_run_datetime filters"
                        )
                    }
                ],
                "truncated": False,
                "note": "Bronze samples are for inspection only; rebuild via det migrate from raw.",
            }
        return _sample_bronze_postgres(
            config,
            root=base,
            limit=capped,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
        )
    if dest.type == "iceberg":
        if run_path is not None:
            return {
                "pipeline": config.name,
                "destination_type": "iceberg",
                "limit": capped,
                "rows": [],
                "errors": [
                    {
                        "message": (
                            "run_path applies to filesystem bronze only; "
                            "use interval_start / extract_run_datetime filters"
                        )
                    }
                ],
                "truncated": False,
                "note": "Bronze samples are for inspection only; rebuild via det migrate from raw.",
            }
        return _sample_bronze_iceberg(
            config,
            root=base,
            limit=capped,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extract_run_datetime,
        )
    raise ValueError(f"unsupported destination.type={dest.type!r}")
