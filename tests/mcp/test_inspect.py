from __future__ import annotations

import json
import sys
import types
from pathlib import Path

import pytest
import typer
import yaml

import det.cli.inspect_cmd as inspect_cmd
from det.cli.inspect_cmd import sample_cmd
from det.destinations.models import bronze_dataset_dir, lake_root
from det.ingestion.duckdb_writer import write_duckdb_table
from det.ingestion.iceberg_writer import write_iceberg_table
from det.mcp import inspect as inspect_mod
from det.mcp.airflow_inspect import _unreachable_note
from det.mcp.context import PathSandboxError
from det.mcp.inspect import (
    MAX_SAMPLE_LIMIT,
    _sample_wire,
    clamp_sample_limit,
    collect_validation_errors,
    diagnose_pipeline,
    diff_partitions,
    list_bronze_runs,
    sample_bronze,
    sample_raw,
    validate_sample,
)
from det.mcp.inspect._common import _root
from det.mcp.server import create_server
from det.runtime.config import ClassificationConfig, load_pipeline_config
from det.runtime.manifest import write_manifest
from det.runtime.meta import to_partition_value
from det.runtime.registry import get_source
from det.runtime.settings import DetSettings, use_settings


def _write_pipeline(
    root: Path,
    canonical: str = "example_api.events",
    *,
    destination: dict | None = None,
    schema_props: dict | None = None,
    tier: str | None = "confidential",
) -> Path:
    provider, source = canonical.split(".", 1)
    pipe_dir = root / "configs" / "pipelines" / provider
    pipe_dir.mkdir(parents=True, exist_ok=True)
    schema_rel = f"schemas/{provider}/{source}/{source}.schema.yaml"
    schema_path = root / schema_rel
    schema_path.parent.mkdir(parents=True, exist_ok=True)
    props = schema_props or {
        "id": {"type": "integer"},
        "event_name": {"type": "string"},
    }
    schema_path.write_text(
        yaml.safe_dump(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["id"],
                "properties": props,
                "additionalProperties": False,
            }
        ),
        encoding="utf-8",
    )
    path = pipe_dir / f"{source}.yaml"
    dest = destination or {"type": "filesystem", "path": str(root / "lake")}
    path.write_text(
        yaml.safe_dump(
            {
                "name": canonical,
                "source": {"type": canonical},
                "schema": schema_rel,
                "ingestion": {"library": "thin"},
                "destination": dest,
                "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
                **({"classification": {"tier": tier}} if tier else {}),
            }
        ),
        encoding="utf-8",
    )
    return path


def _mk_hive_run(base: Path, *, start: str, end: str, run: str) -> Path:
    run_dir = (
        base
        / f"__interval_start_datetime={to_partition_value(start)}"
        / f"__interval_end_datetime={to_partition_value(end)}"
        / f"__extract_run_datetime={to_partition_value(run)}"
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "data").mkdir(exist_ok=True)
    (run_dir / "meta").mkdir(exist_ok=True)
    (run_dir / "meta" / "manifest.json").write_text(
        json.dumps({"extract_run_datetime": run}),
        encoding="utf-8",
    )
    return run_dir


def _write_example_raw(
    root: Path,
    *,
    start: str,
    end: str,
    run: str,
    events: list[dict],
) -> Path:
    raw_base = root / "lake" / "raw" / "example_api" / "events_v1"
    run_dir = _mk_hive_run(raw_base, start=start, end=end, run=run)
    page = run_dir / "data" / "pages" / "0001.json"
    page.parent.mkdir(parents=True, exist_ok=True)
    body = {"data": {"events": events}}
    page.write_text(json.dumps(body), encoding="utf-8")
    rel = page.relative_to(run_dir).as_posix()
    (run_dir / "meta" / "manifest.json").write_text(
        json.dumps(
            {
                "source": "example_api.events",
                "interval_start": start,
                "interval_end": end,
                "extract_run_datetime": run,
                "artifacts": [
                    {
                        "path": rel,
                        "origin": "fixture_records",
                        "format": "json_page",
                        "format_check": "ok",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return run_dir


def test_clamp_sample_limit():
    assert clamp_sample_limit(None) == 200
    assert clamp_sample_limit(0) == 1
    assert clamp_sample_limit(9999) == MAX_SAMPLE_LIMIT
    assert clamp_sample_limit(10) == 10


def test_diff_partitions_filesystem(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    raw = tmp_path / "lake" / "raw" / "example_api" / "events_v1"
    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    _mk_hive_run(raw, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    _mk_hive_run(raw, start=start, end=end, run="2026-08-06T11:00:00+00:00")
    _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T12:00:00+00:00")

    diff = diff_partitions("example_api.events", root=tmp_path)
    assert diff["only_raw_count"] == 1
    assert diff["only_bronze_count"] == 1
    assert diff["both_count"] == 1
    assert diff["only_raw"][0]["extract_run_datetime"].startswith("2026-08-06T11:00:00")
    assert diff["only_bronze"][0]["extract_run_datetime"].startswith("2026-08-06T12:00:00")


def test_diff_partitions_duckdb(tmp_path: Path):
    db = tmp_path / "data" / "analytics.duckdb"
    _write_pipeline(
        tmp_path,
        destination={
            "type": "duckdb",
            "path": str(tmp_path / "lake"),
            "connection": "./data/analytics.duckdb",
            "dataset": "bronze",
        },
    )
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    raw = tmp_path / "lake" / "raw" / "example_api" / "events_v1"
    _mk_hive_run(raw, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    _mk_hive_run(raw, start=start, end=end, run="2026-08-06T11:00:00+00:00")
    write_duckdb_table(
        [
            {
                "id": 1,
                "__interval_start_datetime": start,
                "__interval_end_datetime": end,
                "__extract_run_datetime": "2026-08-06T10:00:00+00:00",
            }
        ],
        connection_path=db,
        schema="bronze_example_api",
        table="events_v1",
        json_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
    )
    diff = diff_partitions("example_api.events", root=tmp_path)
    assert diff["destination_type"] == "duckdb"
    assert diff["only_raw_count"] == 1
    assert diff["both_count"] == 1
    assert diff["only_raw"][0]["extract_run_datetime"].startswith("2026-08-06T11:00:00")


def test_diff_partitions_iceberg_pairs_microsecond_runs(tmp_path: Path):
    pytest.importorskip("pyiceberg")
    pytest.importorskip("pyarrow")

    _write_pipeline(tmp_path, destination={"type": "iceberg", "path": str(tmp_path / "lake")})
    config = load_pipeline_config(
        tmp_path / "configs" / "pipelines" / "example_api" / "events.yaml"
    )
    legacy = ("2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00")
    current = ("2026-08-07T00:00:00+00:00", "2026-08-08T00:00:00+00:00")
    run = "2026-08-06T10:00:00.250487+00:00"
    raw = tmp_path / "lake" / "raw" / "example_api" / "events_v1"
    # Second-precision folder from before sub-second run keys.
    _mk_hive_run(raw, start=legacy[0], end=legacy[1], run="2026-08-06T10:00:00+00:00")
    _mk_hive_run(raw, start=current[0], end=current[1], run=run)
    for i, (start, end) in enumerate((legacy, current)):
        write_iceberg_table(
            [
                {
                    "id": i,
                    "__row_hash": str(i),
                    "__filename": "x.json",
                    "__extract_run_datetime": run,
                    "__bronze_loaded_at": "2026-08-06T10:00:01+00:00",
                    "__interval_start_datetime": start,
                    "__interval_end_datetime": end,
                    "__data_interval_date": start[:10],
                }
            ],
            lake=lake_root(config.destination, tmp_path),
            table_location=bronze_dataset_dir(config, tmp_path),
            namespace="bronze_example_api",
            table="events_v1",
            json_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
        )
    diff = diff_partitions("example_api.events", root=tmp_path)
    assert (diff["both_count"], diff["only_raw_count"], diff["only_bronze_count"]) == (2, 0, 0)


def test_sample_raw_and_validate(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    run = "2026-08-06T10:00:00+00:00"
    run_dir = _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run=run,
        events=[
            {"id": 1, "eventName": "alpha"},
            {"id": 2, "eventName": "beta"},
            {"id": 3, "eventName": "gamma"},
        ],
    )
    wire_kw = {"stage": "wire", "limit": 2, "run_path": str(run_dir.relative_to(tmp_path))}
    blocked = sample_raw("example_api.events", root=tmp_path, **wire_kw)
    assert blocked["rows"] == []
    assert blocked["errors"][0]["error"] == "pii_wire_blocked"
    wire = sample_raw("example_api.events", root=tmp_path, redact=False, **wire_kw)
    assert wire["limit"] == 2
    assert wire["rows"]

    named = sample_raw(
        "example_api.events",
        stage="named",
        limit=2,
        interval_start=start,
        root=tmp_path,
    )
    assert len(named["rows"]) == 2
    assert named["truncated"] is True
    assert "event_name" in named["rows"][0]["data"]

    ok = validate_sample(
        "example_api.events",
        limit=10,
        run_path=str(run_dir.relative_to(tmp_path)),
        root=tmp_path,
    )
    assert ok["ok"] is True
    assert ok["rows_checked"] == 3

    # Bad type → coerce/schema errors as data
    bad_dir = _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run="2026-08-06T11:00:00+00:00",
        events=[{"id": "not-an-int", "eventName": "x"}],
    )
    bad = validate_sample(
        "example_api.events",
        limit=5,
        run_path=str(bad_dir.relative_to(tmp_path)),
        root=tmp_path,
    )
    assert bad["ok"] is False
    assert bad["coerce_errors"] or bad["schema_errors"]


def test_validate_sample_get_source_uses_mcp_resolved_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Default-root validate_sample must not diverge from pipeline/run/schema base."""

    settings_root = tmp_path / "settings"
    env_root = tmp_path / "env"
    settings_root.mkdir()
    env_root.mkdir()
    monkeypatch.setenv("DET_PROJECT_ROOT", str(env_root))

    _write_pipeline(env_root)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    run = "2026-08-06T10:00:00+00:00"
    run_dir = _write_example_raw(
        env_root,
        start=start,
        end=end,
        run=run,
        events=[{"id": 1, "eventName": "alpha"}],
    )

    expected_base = _root(None)
    assert expected_base == env_root.resolve()

    seen: list[Path | None] = []
    real_get_source = get_source

    def tracking_get_source(name: str, *, project_root=None):  # noqa: ANN001
        seen.append(project_root)
        return real_get_source(name, project_root=project_root)

    monkeypatch.setattr("det.mcp.inspect._sample.get_source", tracking_get_source)

    settings = DetSettings.from_env(project_root=settings_root)
    with use_settings(settings):
        result = validate_sample(
            "example_api.events",
            limit=5,
            run_path=str(run_dir.relative_to(env_root)),
            root=None,
        )

    assert result["ok"] is True
    assert len(seen) == 1
    assert seen[0] == expected_base
    assert seen[0] != settings_root.resolve()


def test_sample_raw_wire_oserror_does_not_leak_abs_path(tmp_path: Path, monkeypatch):
    """Wire-sample OSError messages must not expose absolute filesystem paths."""

    data = tmp_path / "run" / "data"
    data.mkdir(parents=True)
    wire_file = data / "payload.json"
    wire_file.write_text('{"ok": true}\n', encoding="utf-8")
    leak = str(tmp_path / "secret" / "creds.db")
    orig = Path.read_text

    def selective(self, *args, **kwargs):
        if self.name == "payload.json":
            raise OSError(f"[Errno 2] No such file or directory: '{leak}'")
        return orig(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", selective)
    peeks, _ = _sample_wire(tmp_path / "run", root=tmp_path, limit=5)
    blob = json.dumps(peeks)
    assert leak not in blob
    assert str(tmp_path) not in blob
    assert peeks and "<path>" in peeks[0]["error"]


def test_diagnose_manifest_error_is_sanitized(tmp_path: Path, monkeypatch):
    """Manifest read failures in diagnose must not leak absolute paths."""

    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    run = "2026-08-06T10:00:00+00:00"
    _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run=run,
        events=[{"id": 1, "eventName": "alpha"}],
    )
    leak = str(tmp_path / "hidden" / "lake" / "manifest.json")

    def boom(*args, **kwargs):
        raise OSError(f"Permission denied: {leak}")

    monkeypatch.setattr(inspect_mod, "read_raw_manifest", boom)
    report = diagnose_pipeline("example_api.events", root=tmp_path)
    blob = json.dumps(report)
    assert leak not in blob
    evidence = report.get("evidence") or {}
    if "manifest_error" in evidence:
        assert leak not in evidence["manifest_error"]
        assert "<path>" in evidence["manifest_error"]


def test_unreachable_note_sanitizes_exception_paths():
    note = _unreachable_note(
        "http://localhost:8080",
        OSError("Connection failed reading /Users/alice/dev/secret/token"),
    )
    assert "/Users/alice" not in note
    assert "<path>" in note


def test_sample_bronze_filesystem(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    run_dir = _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    (run_dir / "data.jsonl").write_text(
        json.dumps({"id": 1, "__extract_run_datetime": "2026-08-06T10:00:00+00:00"})
        + "\n"
        + json.dumps({"id": 2, "__extract_run_datetime": "2026-08-06T10:00:00+00:00"})
        + "\n",
        encoding="utf-8",
    )
    write_manifest(
        run_dir,
        {
            "interval_start": start,
            "interval_end": end,
            "extract_run_datetime": "2026-08-06T10:00:00+00:00",
        },
    )
    sample = sample_bronze("example_api.events", limit=1, root=tmp_path)
    assert sample["limit"] == 1
    assert len(sample["rows"]) == 1
    assert sample["truncated"] is True
    assert sample["rows"][0]["data"]["id"] == 1
    assert "migrate" in sample["note"].lower()
    via_path = sample_bronze(
        "example_api.events",
        limit=1,
        run_path=str(run_dir.relative_to(tmp_path)),
        root=tmp_path,
    )
    assert len(via_path["rows"]) == 1
    assert via_path["rows"][0]["data"]["id"] == 1


def test_sample_bronze_filesystem_run_path_rejects_uncommitted(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    run_dir = _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    (run_dir / "data.jsonl").write_text("{}\n", encoding="utf-8")
    (run_dir / "meta" / "manifest.json").unlink()
    with pytest.raises(FileNotFoundError, match="not a committed bronze partition"):
        sample_bronze(
            "example_api.events",
            run_path=str(run_dir.relative_to(tmp_path)),
            root=tmp_path,
        )


def test_sample_bronze_duckdb(tmp_path: Path):
    db = tmp_path / "data" / "analytics.duckdb"
    _write_pipeline(
        tmp_path,
        destination={
            "type": "duckdb",
            "path": str(tmp_path / "lake"),
            "connection": "./data/analytics.duckdb",
            "dataset": "bronze",
        },
    )
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    write_duckdb_table(
        [
            {
                "id": 1,
                "__interval_start_datetime": start,
                "__interval_end_datetime": end,
                "__extract_run_datetime": "2026-08-06T10:00:00+00:00",
            },
            {
                "id": 2,
                "__interval_start_datetime": start,
                "__interval_end_datetime": end,
                "__extract_run_datetime": "2026-08-06T10:00:00+00:00",
            },
        ],
        connection_path=db,
        schema="bronze_example_api",
        table="events_v1",
        json_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
    )
    sample = sample_bronze("example_api.events", limit=1, root=tmp_path)
    assert sample["destination_type"] == "duckdb"
    assert len(sample["rows"]) == 1
    assert sample["truncated"] is True


class _FakePgCursor:
    def __init__(self, conn):
        self._conn = conn
        self._rows: list[tuple] = []
        self.description = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self._conn.statements.append(sql)
        if "information_schema.tables" in sql:
            self._rows = [(1,)]
            self.description = None
            return
        self._rows = [(1, "2026-08-06T10:00:00+00:00")]
        self.description = [
            type("Col", (), {"name": "id"}),
            type("Col", (), {"name": "__extract_run_datetime"}),
        ]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _FakePgConn:
    def __init__(self, dsn):
        self.dsn = dsn
        self.statements: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return _FakePgCursor(self)


def _install_fake_psycopg(monkeypatch) -> list[str]:
    seen: list[str] = []
    module = types.ModuleType("psycopg")

    def connect(dsn, **_kwargs):
        seen.append(dsn)
        return _FakePgConn(dsn)

    module.connect = connect
    monkeypatch.setitem(sys.modules, "psycopg", module)
    return seen


def test_sample_bronze_postgres_resolves_connection_env(monkeypatch, tmp_path: Path):
    seen = _install_fake_psycopg(monkeypatch)
    dsn = "postgresql://det:hunter2pw@db.internal/det"
    monkeypatch.setenv("DET_POSTGRES_DSN", dsn)
    _write_pipeline(
        tmp_path,
        destination={
            "type": "postgres",
            "path": str(tmp_path / "lake"),
            "connection_env": "DET_POSTGRES_DSN",
            "dataset": "bronze",
        },
    )
    sample = sample_bronze("example_api.events", limit=5, root=tmp_path)
    assert seen == [dsn]
    assert sample["destination_type"] == "postgres"
    assert sample["rows"][0]["data"]["id"] == 1
    assert "hunter2pw" not in json.dumps(sample)


def test_sample_bronze_postgres_reports_an_unset_secret(monkeypatch, tmp_path: Path):
    _install_fake_psycopg(monkeypatch)
    monkeypatch.delenv("DET_POSTGRES_DSN", raising=False)
    _write_pipeline(
        tmp_path,
        destination={
            "type": "postgres",
            "path": str(tmp_path / "lake"),
            "connection_env": "DET_POSTGRES_DSN",
            "dataset": "bronze",
        },
    )
    sample = sample_bronze("example_api.events", limit=5, root=tmp_path)
    assert sample["rows"] == []
    assert "DET_POSTGRES_DSN" in sample["errors"][0]["message"]


def test_sample_bronze_iceberg(tmp_path: Path):
    pytest.importorskip("pyiceberg")
    pytest.importorskip("pyarrow")
    pytest.importorskip("duckdb")

    _write_pipeline(tmp_path, destination={"type": "iceberg", "path": str(tmp_path / "lake")})
    config = load_pipeline_config(
        tmp_path / "configs" / "pipelines" / "example_api" / "events.yaml"
    )
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    write_iceberg_table(
        [
            {
                "id": 1,
                "event_name": "alpha",
                "__row_hash": "a",
                "__filename": "x.json",
                "__extract_run_datetime": "2026-08-06T10:00:00+00:00",
                "__bronze_loaded_at": "2026-08-06T10:00:01+00:00",
                "__interval_start_datetime": start,
                "__interval_end_datetime": end,
                "__data_interval_date": "2026-08-06",
            },
            {
                "id": 2,
                "event_name": "beta",
                "__row_hash": "b",
                "__filename": "x.json",
                "__extract_run_datetime": "2026-08-06T10:00:00+00:00",
                "__bronze_loaded_at": "2026-08-06T10:00:01+00:00",
                "__interval_start_datetime": start,
                "__interval_end_datetime": end,
                "__data_interval_date": "2026-08-06",
            },
        ],
        lake=lake_root(config.destination, tmp_path),
        table_location=bronze_dataset_dir(config, tmp_path),
        namespace="bronze_example_api",
        table="events_v1",
        json_schema={
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "event_name": {"type": "string"},
            },
        },
    )
    # Fixture run is older than the default 7d lookback → latest-partition fallback.
    sample = sample_bronze("example_api.events", limit=1, root=tmp_path)
    assert sample["destination_type"] == "iceberg"
    assert sample.get("errors") == []
    assert len(sample["rows"]) == 1
    assert sample["truncated"] is True
    assert sample["rows"][0]["data"]["id"] in {1, 2}
    assert "latest extract_run=" in (sample.get("note") or "")
    runs, note = list_bronze_runs(config, root=tmp_path, limit=10)
    assert note is None
    assert len(runs) == 1
    assert runs[0]["extract_run_datetime"] == "2026-08-06T10:00:00+00:00"

    filtered = sample_bronze(
        "example_api.events",
        limit=5,
        interval_start=start,
        interval_end=end,
        root=tmp_path,
    )
    assert filtered.get("errors") == []
    assert len(filtered["rows"]) == 2
    assert filtered["truncated"] is False


def test_diagnose_raw_ahead(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run="2026-08-06T10:00:00+00:00",
        events=[{"id": 1, "eventName": "alpha"}],
    )
    report = diagnose_pipeline("example_api.events", root=tmp_path)
    codes = {f["code"] for f in report["findings"]}
    assert "raw_without_bronze" in codes
    assert any("det load" in c for c in report["suggested_commands"])
    assert "raw ahead" in report["summary"]


def test_sample_raw_rejects_escape(tmp_path: Path):
    _write_pipeline(tmp_path)
    with pytest.raises(PathSandboxError):
        sample_raw(
            "example_api.events",
            run_path=str(tmp_path.parent / "nope"),
            root=tmp_path,
        )


def test_create_server_registers_inspect_tools():
    server = create_server()
    names = sorted(server._tool_manager._tools)
    for expected in (
        "diff_partitions",
        "sample_raw",
        "validate_sample",
        "sample_bronze",
        "diagnose_pipeline",
    ):
        assert expected in names


_PII_PROPS = {
    "id": {"type": "integer"},
    "event_name": {"type": "string", "maxLength": 20, "x-det-pii": {"category": "direct"}},
    "customer": {
        "type": "object",
        "properties": {
            "email": {"type": "string", "x-det-pii": {"category": "online_id"}},
            "tier": {"type": "string"},
        },
    },
}


def test_sample_tools_redact_pii_tagged_fields(tmp_path: Path):
    _write_pipeline(tmp_path, schema_props=_PII_PROPS)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    secret = "alice@example.com"
    run_dir = _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run="2026-08-06T10:00:00+00:00",
        events=[
            {"id": 1, "eventName": "Alice A", "customer": {"email": secret, "tier": "gold"}},
            {"id": 2, "eventName": "x" * 40, "customer": {"email": secret, "tier": "gold"}},
        ],
    )
    rel = str(run_dir.relative_to(tmp_path))

    wire = sample_raw("example_api.events", stage="wire", run_path=rel, root=tmp_path)
    assert wire["rows"] == [] and wire["errors"][0]["error"] == "pii_wire_blocked"

    for stage in ("rows", "named", "coerced"):
        out = sample_raw("example_api.events", stage=stage, run_path=rel, root=tmp_path)
        assert secret not in json.dumps(out) and "Alice A" not in json.dumps(out), stage
        assert out["pii_redacted"] == ["customer.email", "event_name"]
    named = sample_raw("example_api.events", stage="named", run_path=rel, root=tmp_path)
    data = named["rows"][0]["data"]
    assert data["id"] == 1 and data["customer"]["tier"] == "gold"
    assert data["event_name"] == "[redacted:direct]"

    checked = validate_sample("example_api.events", run_path=rel, root=tmp_path)
    assert checked["ok"] is False
    assert checked["schema_errors"][0]["path"] == ["event_name"]
    assert "x" * 40 not in json.dumps(checked)

    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    b_run = _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    row = {"id": 1, "event_name": "Alice A", "customer": {"email": secret, "tier": "gold"}}
    (b_run / "data.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")
    write_manifest(
        b_run,
        {
            "interval_start": start,
            "interval_end": end,
            "extract_run_datetime": "2026-08-06T10:00:00+00:00",
        },
    )
    sampled = sample_bronze("example_api.events", root=tmp_path)
    assert sampled["rows"][0]["data"]["customer"] == {
        "email": "[redacted:online_id]",
        "tier": "gold",
    }
    assert secret not in json.dumps(sampled)


def test_reviewed_untagged_pipeline_samples_unchanged(tmp_path: Path):
    _write_pipeline(tmp_path)
    run_dir = _write_example_raw(
        tmp_path,
        start="2026-08-06T00:00:00+00:00",
        end="2026-08-07T00:00:00+00:00",
        run="2026-08-06T10:00:00+00:00",
        events=[{"id": 1, "eventName": "alpha"}],
    )
    rel = str(run_dir.relative_to(tmp_path))
    named = sample_raw("example_api.events", stage="named", run_path=rel, root=tmp_path)
    assert named["rows"][0]["data"]["event_name"] == "alpha"
    assert "pii_redacted" not in named


def test_unreviewed_schema_shows_shapes_not_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
):
    _write_pipeline(tmp_path, tier=None)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    run_dir = _write_example_raw(
        tmp_path,
        start=start,
        end=end,
        run="2026-08-06T10:00:00+00:00",
        events=[
            {"id": 1, "eventName": "Alice Smith"},
            {"id": 2, "eventName": "x" * 99, "__filename": "Bob Jones"},
        ],
    )
    rel = str(run_dir.relative_to(tmp_path))
    wire = sample_raw("example_api.events", stage="wire", run_path=rel, root=tmp_path)
    assert wire["errors"][0]["error"] == "pii_wire_blocked"

    for stage in ("rows", "named"):
        raw = sample_raw("example_api.events", stage=stage, run_path=rel, root=tmp_path)
        blob = json.dumps(raw)
        assert "Alice" not in blob and "Bob" not in blob  # source "__filename" is not DET meta
    named = sample_raw("example_api.events", stage="named", run_path=rel, root=tmp_path)
    assert named["rows"][0]["data"] == {"id": "[shape:9]", "event_name": "[shape:aaaaa aaaaa]"}
    assert "classification.tier" in named["pii_review"]

    checked = validate_sample("example_api.events", run_path=rel, root=tmp_path)
    assert checked["rows_checked"] == 2

    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    b_run = _mk_hive_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    row = {"id": 1, "event_name": "Alice Smith", "__extract_run_datetime": "2026-08-06T10:00:00"}
    (b_run / "data.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")
    write_manifest(
        b_run,
        {
            "interval_start": start,
            "interval_end": end,
            "extract_run_datetime": "2026-08-06T10:00:00+00:00",
        },
    )
    # Operator CLI is unmasked (MCP never exposes it) and needs a TTY + typed id.
    cli_args = {
        "pipeline": "example_api.events",
        "layer": "raw",
        "stage": "named",
        "limit": 20,
        "run_path": rel,
        "start": None,
        "end": None,
        "project_root": tmp_path,
    }
    with pytest.raises(typer.BadParameter):
        sample_cmd(**{**cli_args, "layer": "bronze"})  # --stage is raw-only
    with pytest.raises(typer.Exit) as no_tty:
        sample_cmd(**cli_args)
    assert no_tty.value.exit_code == 2
    monkeypatch.setattr(inspect_cmd, "_interactive", lambda: True)
    monkeypatch.setattr(inspect_cmd.typer, "prompt", lambda *_a, **_k: "nope")
    with pytest.raises(typer.Exit) as wrong:
        sample_cmd(**cli_args)
    assert wrong.value.exit_code == 1
    assert "Alice" not in capsys.readouterr().out
    monkeypatch.setattr(inspect_cmd.typer, "prompt", lambda *_a, **_k: "example_api.events")
    sample_cmd(**cli_args)
    printed = capsys.readouterr().out
    assert "Alice Smith" in printed and "Bob Jones" in printed

    data = sample_bronze("example_api.events", root=tmp_path)["rows"][0]["data"]
    assert data["event_name"] == "[shape:aaaaa aaaaa]"
    assert data["__extract_run_datetime"] == "2026-08-06T10:00:00"  # DET meta stays readable


def _bronze_row(root: Path, row: dict, *, start: str, end: str, run: str) -> None:
    bronze = root / "lake" / "bronze" / "example_api" / "events_v1"
    b_run = _mk_hive_run(bronze, start=start, end=end, run=run)
    (b_run / "data.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")
    write_manifest(
        b_run, {"interval_start": start, "interval_end": end, "extract_run_datetime": run}
    )


@pytest.mark.parametrize("tier", ["public", "restricted"])
def test_samples_follow_classification_tier(tmp_path: Path, tier: str):
    _write_pipeline(tmp_path, tier=tier)
    start, end, run = (
        "2026-08-06T00:00:00+00:00",
        "2026-08-07T00:00:00+00:00",
        "2026-08-06T10:00:00+00:00",
    )
    run_dir = _write_example_raw(
        tmp_path, start=start, end=end, run=run, events=[{"id": 1, "eventName": "a@b.co"}]
    )
    rel = str(run_dir.relative_to(tmp_path))
    _bronze_row(
        tmp_path,
        {"id": 1, "event_name": "a@b.co", "__extract_run_datetime": "2026-08-06T10:00:00"},
        start=start,
        end=end,
        run=run,
    )
    raw = sample_raw("example_api.events", stage="named", run_path=rel, root=tmp_path)
    bronze = sample_bronze("example_api.events", root=tmp_path)
    for out in (raw, bronze):
        data = out["rows"][0]["data"]
        if tier == "public":
            assert data["id"] == 1 and data["event_name"] == "[redacted:suspected]"
            assert out["pii_suspected"] == ["event_name"]
        else:
            assert data["id"] == "[shape:9]" and data["event_name"] == "[shape:a@a.aa]"
            assert "operator" in out["pii_review"]


def test_collect_validation_errors_uses_classification():
    schema = {"type": "object", "properties": {"n": {"type": "integer"}}}
    records = [{"n": "a@b.co"}, {"n": "abc"}]
    public = ClassificationConfig(tier="public")
    hit, plain = collect_validation_errors(records, schema, classification=public)
    assert "a@b.co" not in hit["message"] and "'abc'" in plain["message"]
    assert all("abc" not in e["message"] for e in collect_validation_errors(records, schema))
