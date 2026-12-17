"""Unit tests for bronze↔silver catch-up diff and manifest helpers."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

from det.destinations.models import to_partition_value
from det.errors import DetConflictError
from det.runtime import silver_catchup as sc
from det.runtime.approval import (
    silver_catchup_apply_cli_hint,
    silver_catchup_cleanup_write_argv,
    silver_catchup_plan_write_argv,
)
from det.runtime.config import load_pipeline_config
from det.runtime.lake import LakeRef, open_lake
from det.runtime.manifest import write_manifest
from det.runtime.settings import DetSettings, use_settings
from det.runtime.silver_catchup import (
    DEFAULT_EXTRACT_LOOKBACK,
    MANIFEST_VERSION,
    _bq_project_dataset_location,
    _coverage_key,
    _runs_jsonl_bytes,
    assert_catchup_runs_sidecar_matches,
    catchup_bq_relation,
    catchup_content_digest,
    catchup_select_from_manifest,
    catchup_vars_from_manifest,
    diff_bronze_silver,
    diff_bronze_silver_fleet,
    ensure_bq_catchup_external_table,
    ensure_bq_catchup_native_table,
    ensure_bq_catchup_runs_relation,
    list_silver_extract_runs,
    manifest_payload_from_catchup,
    parse_duration,
    parse_extract_lookback,
    plan_catchup_manifest,
    read_catchup_manifest,
    resolve_bq_catchup_cleanup_cutoff,
    resolve_catchup_candidate_scope,
    validate_bq_catchup_cleanup_scope,
    write_catchup_manifest,
)


def _write_pipeline(root: Path) -> None:
    provider, source = "example_api", "events"
    pipe_dir = root / "configs" / "pipelines" / provider
    pipe_dir.mkdir(parents=True, exist_ok=True)
    schema_rel = f"schemas/{provider}/{source}/{source}.schema.yaml"
    schema_path = root / schema_rel
    schema_path.parent.mkdir(parents=True, exist_ok=True)
    schema_path.write_text(
        yaml.safe_dump(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["id"],
                "properties": {"id": {"type": "integer"}},
                "additionalProperties": False,
            }
        ),
        encoding="utf-8",
    )
    (pipe_dir / f"{source}.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "example_api.events",
                "source": {"type": "example_api.events"},
                "schema": schema_rel,
                "destination": {"type": "filesystem", "path": "./data/lake"},
                "wire_version": 1,
                "dbt": {
                    "silver": {
                        "materialized": "incremental",
                        "unique_key": ["__row_hash"],
                        "order_by": ["__extract_run_datetime desc"],
                        "watermark": "__extract_run_datetime",
                    }
                },
            }
        ),
        encoding="utf-8",
    )


def _write_bronze_run(
    lake: Path,
    *,
    interval_start: str,
    interval_end: str,
    extract_run: str,
) -> Path:
    run_dir = (
        lake
        / "bronze"
        / "example_api"
        / "events_v1"
        / f"__interval_start_datetime={to_partition_value(interval_start)}"
        / f"__interval_end_datetime={to_partition_value(interval_end)}"
        / f"__extract_run_datetime={to_partition_value(extract_run)}"
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "data.jsonl").write_text(
        json.dumps({"id": 1, "__extract_run_datetime": extract_run}) + "\n",
        encoding="utf-8",
    )
    write_manifest(
        run_dir,
        {
            "interval_start": interval_start,
            "interval_end": interval_end,
            "extract_run_datetime": extract_run,
        },
    )
    return run_dir


def _silver_db(
    tmp_path: Path,
    runs: list[str] | list[tuple[str, str, str]],
) -> Path:
    """Build a silver DuckDB table.

    ``runs`` entries are either extract-run timestamps (interval defaults to a
    single day window) or ``(interval_start, interval_end, extract_run)`` tuples.
    """
    duckdb = pytest.importorskip("duckdb")
    db = tmp_path / "analytics.duckdb"
    con = duckdb.connect(str(db))
    con.execute("create schema if not exists silver_example_api")
    con.execute(
        """
        create table silver_example_api.silver_example_api__events (
            id integer,
            __extract_run_datetime timestamptz,
            __interval_start_datetime timestamptz,
            __interval_end_datetime timestamptz,
            __row_hash varchar
        )
        """
    )
    for i, entry in enumerate(runs):
        if isinstance(entry, tuple):
            start, end, ts = entry
        else:
            ts = entry
            start = "2026-09-02T00:00:00+00:00"
            end = "2026-09-03T00:00:00+00:00"
        con.execute(
            """
            insert into silver_example_api.silver_example_api__events
            values (?, ?, ?, ?, ?)
            """,
            [i, ts, start, end, f"h{i}"],
        )
    con.close()
    return db


@pytest.fixture
def catchup_root(tmp_path: Path) -> Path:
    _write_pipeline(tmp_path)
    lake = tmp_path / "data" / "lake"
    lake.mkdir(parents=True)
    return tmp_path


def test_parse_extract_lookback():
    assert parse_extract_lookback("48h") == timedelta(hours=48)
    assert parse_extract_lookback("7d") == timedelta(days=7)
    with pytest.raises(ValueError, match="look like"):
        parse_extract_lookback("two-days")


def test_resolve_catchup_candidate_scope_defaults_and_rejects():
    assert resolve_catchup_candidate_scope() == DEFAULT_EXTRACT_LOOKBACK == "48h"
    assert resolve_catchup_candidate_scope(extract_lookback="7d") == "7d"
    assert resolve_catchup_candidate_scope(census=True) is None
    assert resolve_catchup_candidate_scope(interval_start="2026-08-06") is None
    assert (
        resolve_catchup_candidate_scope(interval_start="2026-08-06", interval_end="2026-08-07")
        is None
    )
    with pytest.raises(ValueError, match="requires -s/--interval-start"):
        resolve_catchup_candidate_scope(interval_end="2026-08-07")
    with pytest.raises(ValueError, match="cannot combine"):
        resolve_catchup_candidate_scope(census=True, extract_lookback="48h")
    with pytest.raises(ValueError, match="cannot combine"):
        resolve_catchup_candidate_scope(census=True, interval_start="2026-08-06")
    with pytest.raises(ValueError, match="cannot combine"):
        resolve_catchup_candidate_scope(extract_lookback="48h", interval_start="2026-08-06")


def test_silver_catchup_plan_write_argv_binds_default_lookback_and_census():
    mid = "scm_" + ("ab" * 8)
    digest = "sha256:" + ("0" * 64)
    routine = silver_catchup_plan_write_argv(
        "noaa.storm_events", manifest_id=mid, content_digest=digest
    )
    assert routine[0:2] == ["silver-catchup-plan", "--apply"]
    assert "--extract-lookback" in routine and "48h" in routine
    assert "--census" not in routine

    census = silver_catchup_plan_write_argv(
        "noaa.storm_events",
        census=True,
        manifest_id=mid,
        content_digest=digest,
    )
    assert "--census" in census
    assert "--extract-lookback" not in census


def test_silver_catchup_apply_cli_hint_includes_scope_flags():
    mid = "scm_" + ("ab" * 8)
    digest = "sha256:" + ("0" * 64)
    argv = silver_catchup_plan_write_argv(
        "noaa.storm_events",
        extract_lookback="48h",
        manifest_id=mid,
        content_digest=digest,
    )
    hint = silver_catchup_apply_cli_hint(argv)
    assert hint.startswith("det silver-catchup apply ")
    assert "-p noaa.storm_events" in hint
    assert "--extract-lookback 48h" in hint
    assert "--manifest-id" in hint
    assert "--approval <id>" in hint
    assert "silver-catchup-plan" not in hint


def test_diff_hole_behind_max_watermark(catchup_root: Path, monkeypatch):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    early = "2026-09-02T12:08:00+00:00"
    late = "2026-09-02T12:10:00+00:00"
    early_start, early_end = "2026-09-01T00:00:00+00:00", "2026-09-02T00:00:00+00:00"
    late_start, late_end = "2026-09-02T00:00:00+00:00", "2026-09-03T00:00:00+00:00"
    _write_bronze_run(
        lake,
        interval_start=early_start,
        interval_end=early_end,
        extract_run=early,
    )
    _write_bronze_run(
        lake,
        interval_start=late_start,
        interval_end=late_end,
        extract_run=late,
    )
    db = _silver_db(catchup_root, [(late_start, late_end, late)])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
        )
    assert out["catchup_count"] == 1
    assert out["candidate_mode"] == "full"
    assert out["catchup_runs"][0]["extract_run_datetime"].startswith("2026-09-02T12:08")
    assert out["ok_count"] == 1
    assert out["stale_siblings_count"] == 0


def test_extract_lookback_finds_old_interval_recent_run(catchup_root: Path, monkeypatch):
    """Mode A: recent extract of an old interval is a hole even if -s would miss it."""

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    now = datetime.now(UTC).replace(microsecond=0)
    recent = (now - timedelta(hours=1)).isoformat()
    newer_ok = (now - timedelta(minutes=30)).isoformat()
    old_start, old_end = "2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00"
    new_start, new_end = "2026-09-03T00:00:00+00:00", "2026-09-04T00:00:00+00:00"
    _write_bronze_run(lake, interval_start=old_start, interval_end=old_end, extract_run=recent)
    _write_bronze_run(lake, interval_start=new_start, interval_end=new_end, extract_run=newer_ok)
    db = _silver_db(catchup_root, [(new_start, new_end, newer_ok)])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            extract_lookback="48h",
        )
    assert out["candidate_mode"] == "extract_lookback"
    assert out["extract_lookback"] == "48h"
    assert out["catchup_count"] == 1
    assert out["ok_count"] == 1
    assert out["catchup_runs"][0]["interval_start"].startswith("2026-01-01")

    with use_settings(settings):
        with pytest.raises(ValueError, match="cannot combine"):
            diff_bronze_silver(
                "example_api.events",
                project_root=catchup_root,
                analytics_db=db,
                extract_lookback="48h",
                interval_start="2026-01-01",
            )


def test_extract_lookback_excludes_stale_extract(catchup_root: Path, monkeypatch):
    """Mode A with a short lookback does not see an old extract_run."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    old_run = "2026-01-15T12:00:00+00:00"
    old_start, old_end = "2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00"
    _write_bronze_run(lake, interval_start=old_start, interval_end=old_end, extract_run=old_run)
    db = _silver_db(catchup_root, [])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            extract_lookback="48h",
        )
        full = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
        )
    assert out["candidate_mode"] == "extract_lookback"
    assert out["catchup_count"] == 0
    assert full["candidate_mode"] == "full"
    assert full["catchup_count"] == 1


def test_interval_mode_probes_silver_not_full_scan(catchup_root: Path, monkeypatch):
    """With -s/-e, silver is probed for candidate intervals only."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    a_start, a_end = "2026-09-01T00:00:00+00:00", "2026-09-02T00:00:00+00:00"
    b_start, b_end = "2026-09-02T00:00:00+00:00", "2026-09-03T00:00:00+00:00"
    run_a = "2026-09-01T12:00:00+00:00"
    run_b = "2026-09-02T12:00:00+00:00"
    _write_bronze_run(lake, interval_start=a_start, interval_end=a_end, extract_run=run_a)
    _write_bronze_run(lake, interval_start=b_start, interval_end=b_end, extract_run=run_b)
    # Silver has B only; windowing to A should still report A's hole without
    # needing B's silver rows in the probe set for correctness of A.
    db = _silver_db(catchup_root, [(b_start, b_end, run_b)])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            interval_start=a_start,
            interval_end=a_end,
        )
    assert out["candidate_mode"] == "interval"
    assert out["catchup_count"] == 1
    assert out["catchup_runs"][0]["interval_start"].startswith("2026-09-01")
    assert out["ok_count"] == 0


def test_diff_same_extract_run_timestamp_distinct_intervals(catchup_root: Path, monkeypatch):
    """Parallel intervals sharing a run clock must not false-negative catch-up."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    shared_ts = "2026-09-02T12:00:00+00:00"
    a_start, a_end = "2026-09-02T09:00:00+00:00", "2026-09-02T10:00:00+00:00"
    b_start, b_end = "2026-09-02T10:00:00+00:00", "2026-09-02T11:00:00+00:00"
    _write_bronze_run(lake, interval_start=a_start, interval_end=a_end, extract_run=shared_ts)
    _write_bronze_run(lake, interval_start=b_start, interval_end=b_end, extract_run=shared_ts)
    # Silver only covered interval A; interval B must still be a catch-up hole.
    db = _silver_db(catchup_root, [(a_start, a_end, shared_ts)])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
        )
    assert out["ok_count"] == 1
    assert out["catchup_count"] == 1
    hole = out["catchup_runs"][0]
    assert hole["interval_start"].startswith("2026-09-02T10:00")
    assert hole["extract_run_datetime"].startswith("2026-09-02T12:00")


def test_diff_microsecond_run_covered_in_silver_jsonl(catchup_root: Path, monkeypatch):
    """Real extract runs carry microseconds; covered silver must not look like a hole."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    run = "2026-09-02T12:00:00.654321+00:00"
    start, end = "2026-09-02T00:00:00+00:00", "2026-09-03T00:00:00+00:00"
    _write_bronze_run(lake, interval_start=start, interval_end=end, extract_run=run)
    db = _silver_db(catchup_root, [run])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver("example_api.events", project_root=catchup_root, analytics_db=db)
    assert (out["catchup_count"], out["ok_count"]) == (0, 1)


def test_diff_microsecond_run_covered_in_silver_duckdb_bronze(catchup_root: Path, monkeypatch):
    duckdb = pytest.importorskip("duckdb")
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    pipe = catchup_root / "configs" / "pipelines" / "example_api" / "events.yaml"
    doc = yaml.safe_load(pipe.read_text(encoding="utf-8"))
    doc["destination"] = {"type": "duckdb", "connection": "bronze.duckdb", "dataset": "bronze"}
    pipe.write_text(yaml.safe_dump(doc), encoding="utf-8")
    run = "2026-09-02T12:00:00.654321+00:00"
    start, end = "2026-09-02T00:00:00+00:00", "2026-09-03T00:00:00+00:00"
    con = duckdb.connect(str(catchup_root / "bronze.duckdb"))
    con.execute("create schema bronze_example_api")
    con.execute(
        "create table bronze_example_api.events_v1 (id integer, "
        "__interval_start_datetime timestamptz, __interval_end_datetime timestamptz, "
        "__extract_run_datetime timestamptz)"
    )
    con.execute("insert into bronze_example_api.events_v1 values (1, ?, ?, ?)", [start, end, run])
    con.close()
    db = _silver_db(catchup_root, [run])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver("example_api.events", project_root=catchup_root, analytics_db=db)
    assert (out["catchup_count"], out["ok_count"]) == (0, 1)


def test_diff_latest_present_empty_catchup(catchup_root: Path, monkeypatch):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    run_a = "2026-09-02T10:00:00+00:00"
    run_b = "2026-09-02T12:00:00+00:00"
    start, end = "2026-09-02T00:00:00+00:00", "2026-09-03T00:00:00+00:00"
    _write_bronze_run(lake, interval_start=start, interval_end=end, extract_run=run_a)
    _write_bronze_run(lake, interval_start=start, interval_end=end, extract_run=run_b)
    db = _silver_db(catchup_root, [run_b])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
        )
    assert out["catchup_count"] == 0
    assert out["ok_count"] == 1
    assert out["stale_siblings_count"] == 1
    assert out["stale_siblings_ignored"][0]["extract_run_datetime"].startswith("2026-09-02T10:00")


def test_catchup_digest_normalizes_offset_equivalent_intervals():
    """Digest/sidecar/coverage all UTC-normalize interval bounds."""

    offset_run = {
        "pipeline": "example_api.events",
        "interval_start": "2026-09-04T07:00:00-05:00",
        "interval_end": "2026-09-05T07:00:00-05:00",
        "extract_run_datetime": "2026-09-04T10:00:00-05:00",
    }
    utc_equiv = {
        "pipeline": "example_api.events",
        "interval_start": "2026-09-04T12:00:00+00:00",
        "interval_end": "2026-09-05T12:00:00+00:00",
        "extract_run_datetime": "2026-09-04T15:00:00+00:00",
    }
    assert _coverage_key(
        offset_run["interval_start"],
        offset_run["interval_end"],
        offset_run["extract_run_datetime"],
    ) == _coverage_key(
        utc_equiv["interval_start"],
        utc_equiv["interval_end"],
        utc_equiv["extract_run_datetime"],
    )
    digest = catchup_content_digest([offset_run])
    assert digest == catchup_content_digest([utc_equiv])

    payload = manifest_payload_from_catchup([offset_run])
    assert payload["runs"][0]["interval_start"] == "2026-09-04T12:00:00+00:00"
    assert payload["runs"][0]["interval_end"] == "2026-09-05T12:00:00+00:00"
    assert payload["runs"][0]["extract_run_datetime"] == "2026-09-04T15:00:00+00:00"
    assert payload["content_digest"] == digest

    lake = open_lake("memory://catchup-norm-intervals", Path("/tmp"))
    runs_path = lake / "ops" / "silver_catchup" / "scm_aabbccddeeff0011.runs.jsonl"
    runs_path.parent.mkdir(parents=True, exist_ok=True)
    runs_path.write_bytes(_runs_jsonl_bytes([offset_run]))
    assert_catchup_runs_sidecar_matches(runs_path, expected_digest=digest)
    # Sidecar bytes themselves are UTC-normalized.
    assert b"+00:00" in runs_path.read_bytes()
    assert b"-05:00" not in runs_path.read_bytes()


def test_manifest_roundtrip_and_vars(catchup_root: Path, monkeypatch):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    payload = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                "interval_start": "2026-09-01T00:00:00+00:00",
                "interval_end": "2026-09-02T00:00:00+00:00",
            }
        ]
    )
    mid = payload["manifest_id"]
    with use_settings(settings):
        path = write_catchup_manifest(payload, project_root=catchup_root, settings=settings)
        loaded = read_catchup_manifest(
            manifest_id=mid, project_root=catchup_root, settings=settings
        )
    assert loaded is not None
    assert loaded["runs"][0]["pipeline"] == "example_api.events"
    assert loaded["manifest_id"] == mid
    assert path.name == f"{mid}.json"
    assert path.exists()
    runs_path = path.parent / f"{mid}.runs.jsonl"
    assert runs_path.exists()
    runs_lines = [
        __import__("json").loads(line)
        for line in runs_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert runs_lines == [
        {
            "extract_run_datetime": "2026-09-02T12:08:00+00:00",
            "interval_end": "2026-09-02T00:00:00+00:00",
            "interval_start": "2026-09-01T00:00:00+00:00",
            "pipeline": "example_api.events",
        }
    ]
    vars_map = catchup_vars_from_manifest(payload)
    assert vars_map["det_catchup"] is True
    assert vars_map["det_catchup_manifest_id"] == mid
    assert "det_catchup_by_pipeline" not in vars_map
    selects = catchup_select_from_manifest(payload, project_root=catchup_root)
    assert selects == ["silver_example_api__events"]

    with use_settings(settings):
        with pytest.raises(DetConflictError, match="already exists"):
            write_catchup_manifest(payload, project_root=catchup_root, settings=settings)
        still = read_catchup_manifest(manifest_id=mid, project_root=catchup_root, settings=settings)
    assert still == loaded


def test_manifest_rejects_incomplete_run_rows(catchup_root: Path, monkeypatch):
    with pytest.raises(ValueError, match="interval_start"):
        manifest_payload_from_catchup(
            [
                {
                    "pipeline": "example_api.events",
                    "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                    "interval_start": None,
                    "interval_end": "2026-09-02T00:00:00+00:00",
                }
            ]
        )

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    good = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                "interval_start": "2026-09-01T00:00:00+00:00",
                "interval_end": "2026-09-02T00:00:00+00:00",
            }
        ]
    )

    bad = {**good, "runs": [{**good["runs"][0], "pipeline": ""}]}
    bad["content_digest"] = catchup_content_digest(bad["runs"])
    with use_settings(settings):
        with pytest.raises(ValueError, match="pipeline"):
            write_catchup_manifest(bad, project_root=catchup_root, settings=settings)
        unsupported = {**good, "manifest_version": 99}
        with pytest.raises(ValueError, match="unsupported manifest_version"):
            write_catchup_manifest(unsupported, project_root=catchup_root, settings=settings)


@pytest.mark.parametrize("bad_version", [True, "1", 1.5])
def test_manifest_rejects_coerced_manifest_version(catchup_root: Path, monkeypatch, bad_version):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    good = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                "interval_start": "2026-09-01T00:00:00+00:00",
                "interval_end": "2026-09-02T00:00:00+00:00",
            }
        ]
    )
    with use_settings(settings):
        with pytest.raises(ValueError, match="manifest_version must be an int"):
            write_catchup_manifest(
                {**good, "manifest_version": bad_version},
                project_root=catchup_root,
                settings=settings,
            )


def test_read_catchup_manifest_validates_payload(catchup_root: Path, monkeypatch):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    mid = "scm_aabbccddeeff0011"
    run = {
        "pipeline": "example_api.events",
        "extract_run_datetime": "2026-09-02T12:08:00+00:00",
        "interval_start": "2026-09-01T00:00:00+00:00",
        "interval_end": "2026-09-02T00:00:00+00:00",
        "detected_at": "2026-09-02T13:00:00+00:00",
    }
    digest = catchup_content_digest([run])
    ops = lake / "ops" / "silver_catchup"
    ops.mkdir(parents=True, exist_ok=True)

    legacy = {
        "manifest_id": mid,
        "content_digest": digest,
        "updated_at": run["detected_at"],
        "runs": [run],
    }
    (ops / f"{mid}.json").write_text(
        json.dumps(legacy, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    with use_settings(settings):
        loaded = read_catchup_manifest(
            manifest_id=mid, project_root=catchup_root, settings=settings
        )
    assert loaded is not None
    assert loaded["manifest_version"] == MANIFEST_VERSION
    assert loaded["runs"][0]["detected_at"] == run["detected_at"]

    bad_mid = "scm_bbccddeeff001122"
    broken = {
        "manifest_version": MANIFEST_VERSION,
        "manifest_id": bad_mid,
        "content_digest": digest,
        "updated_at": run["detected_at"],
        "runs": [{k: v for k, v in run.items() if k != "detected_at"}],
    }
    (ops / f"{bad_mid}.json").write_text(
        json.dumps(broken, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    with use_settings(settings):
        with pytest.raises(ValueError, match="detected_at"):
            read_catchup_manifest(manifest_id=bad_mid, project_root=catchup_root, settings=settings)

    unsupported_mid = "scm_ccddeeff00112233"
    unsupported = {**legacy, "manifest_id": unsupported_mid, "manifest_version": 99}
    (ops / f"{unsupported_mid}.json").write_text(
        json.dumps(unsupported, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    with use_settings(settings):
        with pytest.raises(ValueError, match="unsupported manifest_version"):
            read_catchup_manifest(
                manifest_id=unsupported_mid,
                project_root=catchup_root,
                settings=settings,
            )


def test_write_catchup_manifest_sidecar_failure_leaves_no_commit(catchup_root: Path, monkeypatch):
    """Failed .runs.jsonl write must not leave a committed scm JSON."""

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    payload = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                "interval_start": "2026-09-01T00:00:00+00:00",
                "interval_end": "2026-09-02T00:00:00+00:00",
            }
        ]
    )
    mid = payload["manifest_id"]
    scm = lake / "ops" / "silver_catchup" / f"{mid}.json"
    runs = lake / "ops" / "silver_catchup" / f"{mid}.runs.jsonl"
    real_exclusive = LakeRef.create_exclusive

    def _fail_runs_once(self: LakeRef, data: bytes) -> str:
        if self.name.endswith(".runs.jsonl"):
            raise OSError("simulated runs write failure")
        return real_exclusive(self, data)

    with use_settings(settings):
        with (
            patch.object(LakeRef, "create_exclusive", _fail_runs_once),
            pytest.raises(OSError, match="simulated runs write failure"),
        ):
            write_catchup_manifest(payload, project_root=catchup_root, settings=settings)
        assert not scm.exists()
        assert not runs.exists()
        # Retry without the failure injects a full publish.
        path = write_catchup_manifest(payload, project_root=catchup_root, settings=settings)
    assert path.exists()
    assert runs.exists()
    assert (
        read_catchup_manifest(manifest_id=mid, project_root=catchup_root, settings=settings)
        is not None
    )


def test_write_catchup_manifest_recovers_identical_orphan_sidecar(catchup_root: Path, monkeypatch):
    """Identical .runs.jsonl without scm JSON is recoverable; different is not."""

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    payload = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-02T12:08:00+00:00",
                "interval_start": "2026-09-01T00:00:00+00:00",
                "interval_end": "2026-09-02T00:00:00+00:00",
            }
        ]
    )
    mid = payload["manifest_id"]
    catchup_dir = lake / "ops" / "silver_catchup"
    catchup_dir.mkdir(parents=True)
    runs = catchup_dir / f"{mid}.runs.jsonl"
    runs.write_bytes(_runs_jsonl_bytes(payload["runs"]))
    assert not (catchup_dir / f"{mid}.json").exists()

    with use_settings(settings):
        path = write_catchup_manifest(payload, project_root=catchup_root, settings=settings)
        assert path.exists()
        loaded = read_catchup_manifest(
            manifest_id=mid, project_root=catchup_root, settings=settings
        )
    assert loaded is not None
    assert loaded["manifest_id"] == mid

    other = manifest_payload_from_catchup(
        [
            {
                "pipeline": "example_api.events",
                "extract_run_datetime": "2026-09-03T12:08:00+00:00",
                "interval_start": "2026-09-02T00:00:00+00:00",
                "interval_end": "2026-09-03T00:00:00+00:00",
            }
        ]
    )
    # Force same id so sidecar path collides with different bytes.
    other["manifest_id"] = mid
    other["content_digest"] = catchup_content_digest(other["runs"])
    # Remove commit marker so write reaches sidecar identity check.
    (catchup_dir / f"{mid}.json").unlink()
    with use_settings(settings):
        with pytest.raises(DetConflictError, match="runs NDJSON already exists"):
            write_catchup_manifest(other, project_root=catchup_root, settings=settings)


def test_plan_catchup_manifest_single(catchup_root: Path, monkeypatch):
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    run = "2026-09-02T12:08:00+00:00"
    _write_bronze_run(
        lake,
        interval_start="2026-09-01T00:00:00+00:00",
        interval_end="2026-09-02T00:00:00+00:00",
        extract_run=run,
    )
    db = _silver_db(catchup_root, [])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        planned = plan_catchup_manifest(
            project_root=catchup_root,
            pipeline="example_api.events",
            analytics_db=db,
        )
    assert planned["dry_run"] is True
    assert planned["manifest"]["runs"][0]["extract_run_datetime"].startswith("2026-09-02T12:08")
    assert planned["manifest_id"].startswith("scm_")
    assert planned["content_digest"].startswith("sha256:")
    assert planned["manifest_relpath"].endswith(f"{planned['manifest_id']}.json")


def test_fleet_aggregates_retained_catchup_count(catchup_root: Path, monkeypatch):
    """Fleet catchup_count sums retained totals; flattened list may be display-sliced."""

    def fake_diff(pipe_id, **kwargs):
        if pipe_id == "a.events":
            return {
                "pipeline": pipe_id,
                "catchup_runs": [{"pipeline": pipe_id, "extract_run_datetime": "t1"}],
                "catchup_count": 3,
                "truncated": False,
                "display_truncated": True,
            }
        return {
            "pipeline": pipe_id,
            "catchup_runs": [{"pipeline": pipe_id, "extract_run_datetime": "t2"}],
            "catchup_count": 2,
            "truncated": True,
            "display_truncated": False,
        }

    monkeypatch.setattr("det.runtime.silver_catchup.diff_bronze_silver", fake_diff)
    out = diff_bronze_silver_fleet(
        project_root=catchup_root,
        pipelines=["a.events", "b.events"],
        limit=1,
    )
    assert len(out["catchup_runs"]) == 2
    assert out["catchup_count"] == 5
    assert out["truncated"] is True
    assert out["display_truncated"] is True
    assert out["results"][0]["catchup_count"] == 3
    assert out["results"][1]["catchup_count"] == 2


def test_plan_includes_all_catchup_rows_beyond_display_limit(catchup_root: Path, monkeypatch):
    """Apply manifest must not drop holes that exceed the MCP display limit."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    n = 5
    for i in range(n):
        day = f"2026-09-{i + 1:02d}"
        _write_bronze_run(
            lake,
            interval_start=f"{day}T00:00:00+00:00",
            interval_end=f"2026-09-{i + 2:02d}T00:00:00+00:00",
            extract_run=f"2026-09-{i + 1:02d}T12:00:00+00:00",
        )
    db = _silver_db(catchup_root, [])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        preview = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            limit=2,
        )
        planned = plan_catchup_manifest(
            project_root=catchup_root,
            pipeline="example_api.events",
            analytics_db=db,
            limit=2,
        )
    # Mode B inspect still clamps discovery to display limit.
    assert preview["truncated"] is True
    assert preview["discovery_cap"] == 2
    assert len(preview["catchup_runs"]) == 2
    assert preview["catchup_count"] == 2  # bronze listing itself was clamped
    assert planned["diff"]["complete"] is True
    assert planned["diff"]["truncated"] is False
    assert len(planned["manifest"]["runs"]) == n
    assert planned["diff"]["catchup_count"] == n


def test_lookback_discovers_beyond_display_limit(catchup_root: Path, monkeypatch):
    """Mode A must search the lookback window past --limit (display-only)."""

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    now = datetime.now(UTC).replace(microsecond=0)
    n = 210
    for i in range(n):
        # Unique interval per run; all extract times inside 48h.
        start = (now - timedelta(days=30) - timedelta(days=i)).isoformat()
        end = (now - timedelta(days=29) - timedelta(days=i)).isoformat()
        extract = (now - timedelta(minutes=n - i)).isoformat()
        _write_bronze_run(lake, interval_start=start, interval_end=end, extract_run=extract)
    # Leave one intentional hole: empty silver.
    db = _silver_db(catchup_root, [])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            extract_lookback="48h",
            limit=5,
        )
    assert out["candidate_mode"] == "extract_lookback"
    assert out["discovery_cap"] >= n
    assert out["truncated"] is False
    assert out["catchup_count"] == n
    assert len(out["catchup_runs"]) == 5
    assert out["display_truncated"] is True


def test_lookback_expand_across_intervals_beyond_display_limit(catchup_root: Path, monkeypatch):
    """Sibling expand must not stop after 200 rows when many intervals are touched."""

    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    now = datetime.now(UTC).replace(microsecond=0)
    intervals = 50
    siblings = 5
    for i in range(intervals):
        start = (now - timedelta(days=100 + i)).replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
        for j in range(siblings):
            extract = (now - timedelta(hours=1) - timedelta(minutes=i * siblings + j)).isoformat()
            _write_bronze_run(
                lake,
                interval_start=start.isoformat(),
                interval_end=end.isoformat(),
                extract_run=extract,
            )
    db = _silver_db(catchup_root, [])
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        out = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=db,
            extract_lookback="48h",
            limit=10,
        )
    assert out["truncated"] is False
    assert out["catchup_count"] == intervals
    assert out["stale_siblings_count"] == intervals * (siblings - 1)
    assert len(out["catchup_runs"]) == 10
    assert out["display_truncated"] is True


def test_duckdb_coverage_query_fails_closed_on_missing_interval_columns(
    catchup_root: Path, monkeypatch
):
    """Missing coverage columns must not look like empty silver."""
    duckdb = pytest.importorskip("duckdb")
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    db = catchup_root / "analytics.duckdb"
    con = duckdb.connect(str(db))
    con.execute("create schema if not exists silver_example_api")
    con.execute(
        """
        create table silver_example_api.silver_example_api__events (
            id integer,
            __extract_run_datetime timestamptz
        )
        """
    )
    con.execute(
        "insert into silver_example_api.silver_example_api__events values (1, ?)",
        ["2026-09-02T12:08:00+00:00"],
    )
    con.close()

    config = load_pipeline_config(
        catchup_root / "configs" / "pipelines" / "example_api" / "events.yaml"
    )
    with pytest.raises(ValueError, match="coverage query failed"):
        list_silver_extract_runs(config, project_root=catchup_root, analytics_db=db)

    _write_bronze_run(
        lake,
        interval_start="2026-09-01T00:00:00+00:00",
        interval_end="2026-09-02T00:00:00+00:00",
        extract_run="2026-09-02T12:08:00+00:00",
    )
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        with pytest.raises(ValueError, match="coverage query failed"):
            diff_bronze_silver(
                "example_api.events",
                project_root=catchup_root,
                analytics_db=db,
                complete=True,
            )


def test_complete_diff_rejects_unavailable_silver_coverage(catchup_root: Path, monkeypatch):
    """Missing DuckDB analytics must not become zero coverage on apply."""
    lake = catchup_root / "data" / "lake"
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    _write_bronze_run(
        lake,
        interval_start="2026-09-01T00:00:00+00:00",
        interval_end="2026-09-02T00:00:00+00:00",
        extract_run="2026-09-02T12:08:00+00:00",
    )
    missing_db = catchup_root / "no-such-analytics.duckdb"
    settings = DetSettings.from_env(project_root=catchup_root).with_overrides(
        lake_override=str(lake)
    )
    with use_settings(settings):
        preview = diff_bronze_silver(
            "example_api.events",
            project_root=catchup_root,
            analytics_db=missing_db,
            complete=False,
        )
        assert preview.get("note")
        assert preview["catchup_count"] == 1
        with pytest.raises(ValueError, match="requires readable silver coverage"):
            diff_bronze_silver(
                "example_api.events",
                project_root=catchup_root,
                analytics_db=missing_db,
                complete=True,
            )


def test_list_silver_extract_runs_bigquery_note_without_project(catchup_root: Path, monkeypatch):
    monkeypatch.setenv("DET_DBT_TARGET", "bigquery")
    monkeypatch.delenv("DET_GCP_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    config = load_pipeline_config(
        catchup_root / "configs" / "pipelines" / "example_api" / "events.yaml"
    )
    keys, note = list_silver_extract_runs(config, project_root=catchup_root)
    assert keys == set()
    assert note is not None
    assert "BigQuery" in note
    assert "DET_GCP_PROJECT" in note


def test_list_silver_extract_runs_bigquery_mocked_client(catchup_root: Path, monkeypatch):
    monkeypatch.setenv("DET_DBT_TARGET", "bigquery")
    monkeypatch.setenv("DET_GCP_PROJECT", "proj-test")
    config = load_pipeline_config(
        catchup_root / "configs" / "pipelines" / "example_api" / "events.yaml"
    )

    class _Row(tuple):
        pass

    mock_client = MagicMock()
    mock_client.query.return_value.result.return_value = [
        _Row(
            (
                "2026-09-01T00:00:00+00:00",
                "2026-09-02T00:00:00+00:00",
                "2026-09-02T12:08:00+00:00",
            )
        )
    ]
    with patch("google.cloud.bigquery.Client", return_value=mock_client):
        keys, note = list_silver_extract_runs(config, project_root=catchup_root)
    assert note is None
    assert keys == {
        (
            "2026-09-01T00:00:00+00:00",
            "2026-09-02T00:00:00+00:00",
            "2026-09-02T12:08:00+00:00",
        )
    }


def test_ensure_bq_catchup_external_table_requires_gs():
    with pytest.raises(ValueError, match="gs://"):
        ensure_bq_catchup_external_table(
            runs_uri="/tmp/local.runs.jsonl",
            manifest_id="scm_" + ("ab" * 8),
        )


def test_ensure_bq_catchup_runs_relation_gs_delegates_to_external(
    monkeypatch: pytest.MonkeyPatch,
):
    mid = "scm_" + ("ab" * 8)
    seen: dict[str, str] = {}

    def _fake_external(*, runs_uri: str, manifest_id: str) -> str:
        seen["runs_uri"] = runs_uri
        seen["manifest_id"] = manifest_id
        return f"`p.d._det_catchup_runs_{manifest_id}`"

    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.ensure_bq_catchup_external_table",
        _fake_external,
    )
    out = ensure_bq_catchup_runs_relation(
        runs_ref=f"gs://bucket/ops/silver_catchup/{mid}.runs.jsonl",
        manifest_id=mid,
    )
    assert seen["runs_uri"].startswith("gs://")
    assert out.endswith(f"_det_catchup_runs_{mid}`")


def test_ensure_bq_catchup_runs_relation_local_loads_native(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    mid = "scm_" + ("ef" * 8)
    runs_path = tmp_path / f"{mid}.runs.jsonl"
    body = _runs_jsonl_bytes(
        [
            {
                "pipeline": "noaa.storm_events",
                "interval_start": "2026-01-01T00:00:00+00:00",
                "interval_end": "2026-01-02T00:00:00+00:00",
                "extract_run_datetime": "2026-01-01T12:00:00+00:00",
            }
        ]
    )
    runs_path.write_bytes(body)
    seen: dict[str, object] = {}

    def _fake_native(*, runs_bytes: bytes, manifest_id: str) -> str:
        seen["bytes"] = runs_bytes
        seen["manifest_id"] = manifest_id
        return f"`p.d._det_catchup_runs_{manifest_id}`"

    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.ensure_bq_catchup_native_table",
        _fake_native,
    )
    out = ensure_bq_catchup_runs_relation(runs_ref=str(runs_path), manifest_id=mid)
    assert seen["bytes"] == body
    assert seen["manifest_id"] == mid
    assert mid in out


def test_ensure_bq_catchup_native_table_load_job(monkeypatch: pytest.MonkeyPatch):
    mid = "scm_" + ("11" * 8)
    bigquery = MagicMock()
    bigquery.SchemaField = lambda name, typ: (name, typ)
    bigquery.SourceFormat.NEWLINE_DELIMITED_JSON = "NEWLINE_DELIMITED_JSON"
    bigquery.WriteDisposition.WRITE_TRUNCATE = "WRITE_TRUNCATE"
    bigquery.LoadJobConfig = MagicMock(return_value=MagicMock())
    client = MagicMock()
    job = MagicMock()
    client.load_table_from_file.return_value = job
    # Existing native table: keep it; WRITE_TRUNCATE replaces atomically.
    client.get_table.return_value = MagicMock(external_data_configuration=None)
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.require_bigquery",
        lambda: bigquery,
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._bq_client",
        lambda: (client, "proj", "analytics", "US"),
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._ensure_bq_dataset",
        lambda *a, **k: None,
    )
    relation = ensure_bq_catchup_native_table(
        runs_bytes=b'{"pipeline":"p"}\n',
        manifest_id=mid,
    )
    assert relation == f"`proj.analytics._det_catchup_runs_{mid}`"
    client.delete_table.assert_not_called()
    client.create_table.assert_not_called()
    client.load_table_from_file.assert_called_once()
    job_config = bigquery.LoadJobConfig.call_args.kwargs
    assert job_config["write_disposition"] == "WRITE_TRUNCATE"
    job.result.assert_called_once()


def test_ensure_bq_catchup_native_table_drops_external_before_load(
    monkeypatch: pytest.MonkeyPatch,
):
    mid = "scm_" + ("22" * 8)
    bigquery = MagicMock()
    bigquery.SchemaField = lambda name, typ: (name, typ)
    bigquery.SourceFormat.NEWLINE_DELIMITED_JSON = "NEWLINE_DELIMITED_JSON"
    bigquery.WriteDisposition.WRITE_TRUNCATE = "WRITE_TRUNCATE"
    bigquery.LoadJobConfig = MagicMock(return_value=MagicMock())
    client = MagicMock()
    job = MagicMock()
    client.load_table_from_file.return_value = job
    client.get_table.return_value = MagicMock(external_data_configuration=object())
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.require_bigquery",
        lambda: bigquery,
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._bq_client",
        lambda: (client, "proj", "analytics", "US"),
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._ensure_bq_dataset",
        lambda *a, **k: None,
    )
    ensure_bq_catchup_native_table(runs_bytes=b"{}\n", manifest_id=mid)
    client.delete_table.assert_called_once()
    client.load_table_from_file.assert_called_once()
    job.result.assert_called_once()


def test_ensure_bq_catchup_native_table_not_found_then_load(
    monkeypatch: pytest.MonkeyPatch,
):
    pytest.importorskip("google.api_core")
    from google.api_core.exceptions import NotFound  # noqa: PLC0415

    mid = "scm_" + ("33" * 8)
    bigquery = MagicMock()
    bigquery.SchemaField = lambda name, typ: (name, typ)
    bigquery.SourceFormat.NEWLINE_DELIMITED_JSON = "NEWLINE_DELIMITED_JSON"
    bigquery.WriteDisposition.WRITE_TRUNCATE = "WRITE_TRUNCATE"
    bigquery.LoadJobConfig = MagicMock(return_value=MagicMock())
    client = MagicMock()
    job = MagicMock()
    client.load_table_from_file.return_value = job
    client.get_table.side_effect = NotFound("missing")
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.require_bigquery",
        lambda: bigquery,
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._bq_client",
        lambda: (client, "proj", "analytics", "US"),
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._ensure_bq_dataset",
        lambda *a, **k: None,
    )
    ensure_bq_catchup_native_table(runs_bytes=b"{}\n", manifest_id=mid)
    client.delete_table.assert_not_called()
    client.load_table_from_file.assert_called_once()


def test_ensure_bq_catchup_native_table_get_table_errors_propagate(
    monkeypatch: pytest.MonkeyPatch,
):
    mid = "scm_" + ("44" * 8)
    bigquery = MagicMock()
    bigquery.SchemaField = lambda name, typ: (name, typ)
    client = MagicMock()
    client.get_table.side_effect = PermissionError("denied")
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal.require_bigquery",
        lambda: bigquery,
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._bq_client",
        lambda: (client, "proj", "analytics", "US"),
    )
    monkeypatch.setattr(
        "det.runtime.silver_catchup.bq_heal._ensure_bq_dataset",
        lambda *a, **k: None,
    )
    with pytest.raises(PermissionError, match="denied"):
        ensure_bq_catchup_native_table(runs_bytes=b"{}\n", manifest_id=mid)
    client.load_table_from_file.assert_not_called()


def test_catchup_bq_relation_is_manifest_scoped():
    mid = "scm_" + ("cd" * 8)
    assert (
        catchup_bq_relation(project="proj", dataset="analytics", manifest_id=mid)
        == f"`proj.analytics._det_catchup_runs_{mid}`"
    )


def test_parse_duration_shared_with_lookback():
    assert parse_duration("30d", what="older-than") == timedelta(days=30)
    assert parse_extract_lookback("48h") == parse_duration("48h", what="extract lookback")
    with pytest.raises(ValueError, match="older-than"):
        parse_duration("nope", what="older-than")


def test_validate_bq_catchup_cleanup_scope():
    validate_bq_catchup_cleanup_scope(
        manifest_id="scm_" + ("ab" * 8), older_than=None, list_mode=False
    )
    validate_bq_catchup_cleanup_scope(manifest_id=None, older_than="7d", list_mode=False)
    validate_bq_catchup_cleanup_scope(
        manifest_id=None,
        older_than=None,
        created_before="2026-08-28T12:00:00+00:00",
        list_mode=False,
    )
    validate_bq_catchup_cleanup_scope(manifest_id=None, older_than="7d", list_mode=True)
    with pytest.raises(ValueError, match="cannot combine"):
        validate_bq_catchup_cleanup_scope(
            manifest_id="scm_" + ("ab" * 8), older_than="7d", list_mode=False
        )
    with pytest.raises(ValueError, match="cannot combine"):
        validate_bq_catchup_cleanup_scope(
            manifest_id=None,
            older_than="7d",
            created_before="2026-08-28T12:00:00+00:00",
            list_mode=False,
        )
    with pytest.raises(ValueError, match="exactly one"):
        validate_bq_catchup_cleanup_scope(manifest_id=None, older_than=None, list_mode=False)
    with pytest.raises(ValueError, match="--list cannot combine"):
        validate_bq_catchup_cleanup_scope(
            manifest_id="scm_" + ("ab" * 8), older_than=None, list_mode=True
        )


def test_resolve_bq_catchup_cleanup_cutoff_freezes_relative_duration():
    now = datetime(2026, 9, 4, 12, 0, tzinfo=UTC)
    cutoff, iso, older = resolve_bq_catchup_cleanup_cutoff(older_than="7d", now=now)
    assert older == "7d"
    assert iso == "2026-08-28T12:00:00+00:00"
    assert cutoff == datetime(2026, 8, 28, 12, 0, tzinfo=UTC)
    # Later "now" with the frozen ISO must not move the cutoff.
    later = now + timedelta(days=3)
    cutoff2, iso2, _ = resolve_bq_catchup_cleanup_cutoff(created_before=iso, now=later)
    assert iso2 == iso
    assert cutoff2 == cutoff


def test_bq_project_dataset_location_requires_project(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("DET_GCP_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    with pytest.raises(ValueError, match="DET_GCP_PROJECT"):
        _bq_project_dataset_location()


class _FakeTableItem:
    def __init__(self, table_id: str, created=None):
        self.table_id = table_id
        self.created = created


class _FakeTable:
    def __init__(self, created=None):
        self.created = created


class _FakeBqClient:
    def __init__(self, items: list[_FakeTableItem], *, full: dict | None = None):
        self._items = items
        self._full = full or {}
        self.deleted: list[str] = []
        self.get_calls: list[str] = []

    def list_tables(self, _dataset: str):
        return list(self._items)

    def get_table(self, table_id: str):
        self.get_calls.append(table_id)
        if table_id in self._full:
            return self._full[table_id]
        raise Exception("not found")

    def delete_table(self, table_id: str, not_found_ok: bool = False):
        self.deleted.append(table_id)


def test_list_bq_catchup_external_tables_age_filter(monkeypatch: pytest.MonkeyPatch):
    mid_old = "scm_" + ("11" * 8)
    mid_new = "scm_" + ("22" * 8)
    mid_skip = "scm_" + ("33" * 8)
    old_created = datetime.now(UTC) - timedelta(days=10)
    new_created = datetime.now(UTC) - timedelta(hours=1)
    items = [
        _FakeTableItem(f"_det_catchup_runs_{mid_old}", created=old_created),
        _FakeTableItem(f"_det_catchup_runs_{mid_new}", created=new_created),
        # missing created on list item; get_table also missing → skip under older_than
        _FakeTableItem(f"_det_catchup_runs_{mid_skip}", created=None),
        _FakeTableItem("other_table", created=old_created),
    ]
    client = _FakeBqClient(
        items,
        full={
            f"proj.analytics._det_catchup_runs_{mid_skip}": _FakeTable(created=None),
        },
    )
    monkeypatch.setenv("DET_GCP_PROJECT", "proj")
    monkeypatch.setenv("DET_BQ_DATASET", "analytics")
    monkeypatch.setattr(sc, "_bq_client", lambda: (client, "proj", "analytics", "US"))

    all_rows = sc.list_bq_catchup_external_tables()
    assert {r["manifest_id"] for r in all_rows} == {mid_old, mid_new, mid_skip}

    old_rows = sc.list_bq_catchup_external_tables(older_than="7d")
    assert [r["manifest_id"] for r in old_rows] == [mid_old]


def test_drop_bq_catchup_external_table_not_found_ok(monkeypatch: pytest.MonkeyPatch):
    mid = "scm_" + ("44" * 8)
    client = _FakeBqClient([])
    monkeypatch.setenv("DET_GCP_PROJECT", "proj")
    monkeypatch.setattr(sc, "_bq_client", lambda: (client, "proj", "analytics", "US"))

    out = sc.drop_bq_catchup_external_table(manifest_id=mid)
    assert out["existed"] is False
    assert out["dropped"] is False
    assert client.deleted == [f"proj.analytics._det_catchup_runs_{mid}"]


def test_plan_and_apply_bq_catchup_cleanup_older_than(
    monkeypatch: pytest.MonkeyPatch,
):
    mid = "scm_" + ("55" * 8)
    now = datetime(2026, 9, 4, 12, 0, tzinfo=UTC)
    old_created = now - timedelta(days=30)
    table_id = f"proj.analytics._det_catchup_runs_{mid}"
    items = [_FakeTableItem(f"_det_catchup_runs_{mid}", created=old_created)]
    client = _FakeBqClient(
        items,
        full={table_id: _FakeTable(created=old_created)},
    )
    monkeypatch.setenv("DET_GCP_PROJECT", "proj")
    monkeypatch.setenv("DET_BQ_DATASET", "analytics")
    monkeypatch.setattr(sc, "_bq_client", lambda: (client, "proj", "analytics", "US"))
    monkeypatch.setattr(sc, "_bq_project_dataset_location", lambda: ("proj", "analytics", "US"))

    planned = sc.plan_bq_catchup_cleanup(older_than="7d", now=now)
    assert planned["mode"] == "created_before"
    assert planned["created_before"] == "2026-08-28T12:00:00+00:00"
    assert planned["older_than"] == "7d"
    assert planned["target_count"] == 1
    assert planned["targets"][0]["manifest_id"] == mid

    # Approval argv binds the frozen cutoff, not the relative duration.
    argv = silver_catchup_cleanup_write_argv(created_before=planned["created_before"])
    assert "--created-before" in argv
    assert "7d" not in argv

    # Apply with the bound cutoff still selects the same table even if "now" moved.
    later = now + timedelta(days=10)
    applied = sc.apply_bq_catchup_cleanup(created_before=planned["created_before"], now=later)
    assert applied["dropped_count"] == 1
    assert applied["created_before"] == planned["created_before"]
    assert client.deleted == [table_id]

    with pytest.raises(ValueError, match="rejects --older-than"):
        sc.apply_bq_catchup_cleanup(older_than="7d", now=later)
    with pytest.raises(ValueError, match="requires --manifest-id or --created-before"):
        sc.apply_bq_catchup_cleanup()


def test_plan_bq_catchup_cleanup_single_missing(monkeypatch: pytest.MonkeyPatch):
    mid = "scm_" + ("66" * 8)
    client = _FakeBqClient([])
    monkeypatch.setenv("DET_GCP_PROJECT", "proj")
    monkeypatch.setattr(sc, "_bq_client", lambda: (client, "proj", "analytics", "US"))
    monkeypatch.setattr(sc, "_bq_project_dataset_location", lambda: ("proj", "analytics", "US"))

    planned = sc.plan_bq_catchup_cleanup(manifest_id=mid)
    assert planned["mode"] == "manifest_id"
    assert planned["targets"][0]["existed"] is False
    assert planned["target_count"] == 1
