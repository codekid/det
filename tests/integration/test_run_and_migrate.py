from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from det.errors import DetConflictError
from det.runtime.migrate import BronzeMigrator
from det.runtime.prune import BronzePruner
from det.runtime.runner import PipelineRunner


def _storm_pipeline(project_root: Path, tmp_path: Path) -> Path:
    pipeline = {
        "name": "noaa.storm_events",
        "source": {
            "type": "noaa.storm_events",
            "overrides": {
                "local_csv_dir": str(project_root / "fixtures/storm_events"),
                "filename_substr": "details",
            },
        },
        "schema": str(project_root / "schemas/noaa/storm_events/storm_events.schema.yaml"),
        "ingestion": {"library": "thin"},
        "destination": {"type": "filesystem", "path": str(tmp_path / "lake")},
        "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
    }
    pipe_path = tmp_path / "pipeline.yaml"
    pipe_path.write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    return pipe_path


@pytest.mark.integration
def test_run_noaa_fixture_to_bronze(project_root: Path, tmp_path: Path):
    pipe_path = _storm_pipeline(project_root, tmp_path)

    result = PipelineRunner(tmp_path).run(
        pipe_path,
        interval_start="2026-08-06",
        interval_end="2026-08-07",
    )
    assert result.rows == 2
    assert result.raw_dir is not None
    assert (result.raw_dir / "meta" / "manifest.json").exists()
    assert (result.raw_dir / "data").is_dir()

    start, end, run = result.partition_dir.parts[-3:]
    assert start == "__interval_start_datetime=2026-08-06T00:00:00Z"
    assert end == "__interval_end_datetime=2026-08-07T00:00:00Z"
    assert run.startswith("__extract_run_datetime=")
    assert not any(p.startswith("__data_interval_date=") for p in result.partition_dir.parts)
    lines = (result.partition_dir / "data.jsonl").read_text(encoding="utf-8").splitlines()
    row = json.loads(lines[0])
    assert "__raw" not in row
    assert "__row_hash" in row
    assert row["begin_day"] == 15
    assert row["event_id"] == 9001


@pytest.mark.integration
def test_run_with_set_overrides_no_double_resolve(project_root: Path, tmp_path: Path):
    """Regression #116: --set overrides must not raise ValueError via double-resolve in run().

    run() resolves the pipeline YAML + overrides into a PipelineConfig upfront, then
    must NOT forward the raw overrides sequence into _extract() / _load() — doing so
    causes load_pipeline() to raise because it refuses to apply overrides to an already
    resolved PipelineConfig.
    """
    # Pipeline YAML has no source overrides pre-baked; they arrive via --set at runtime.
    pipeline = {
        "name": "noaa.storm_events",
        "source": {"type": "noaa.storm_events"},
        "schema": str(project_root / "schemas/noaa/storm_events/storm_events.schema.yaml"),
        "ingestion": {"library": "thin"},
        "destination": {"type": "filesystem", "path": str(tmp_path / "lake")},
        "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
    }
    pipe_path = tmp_path / "pipeline_bare.yaml"
    pipe_path.write_text(yaml.safe_dump(pipeline), encoding="utf-8")

    result = PipelineRunner(tmp_path).run(
        pipe_path,
        interval_start="2026-08-06",
        interval_end="2026-08-07",
        overrides=[
            f"source.overrides.local_csv_dir={project_root / 'fixtures/storm_events'}",
            "source.overrides.filename_substr=details",
        ],
    )
    assert result.rows == 2
    assert result.raw_dir is not None
    assert (result.raw_dir / "meta" / "manifest.json").exists()



def _fatalities_pipeline(project_root: Path, tmp_path: Path) -> Path:
    pipeline = {
        "name": "noaa.fatalities",
        "source": {
            "type": "noaa.fatalities",
            "overrides": {
                "local_csv_dir": str(project_root / "fixtures/fatalities"),
                "filename_substr": "fatalities",
            },
        },
        "schema": str(project_root / "schemas/noaa/fatalities/fatalities.schema.yaml"),
        "ingestion": {"library": "thin"},
        "destination": {"type": "filesystem", "path": str(tmp_path / "lake")},
        "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
    }
    pipe_path = tmp_path / "fatalities.yaml"
    pipe_path.write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    return pipe_path


@pytest.mark.integration
def test_run_noaa_fatalities_fixture_to_bronze(project_root: Path, tmp_path: Path):
    pipe_path = _fatalities_pipeline(project_root, tmp_path)

    result = PipelineRunner(tmp_path).run(
        pipe_path,
        interval_start="2026-08-06",
        interval_end="2026-08-07",
    )
    assert result.rows == 2
    assert result.raw_dir is not None
    assert "fatalities_v1" in result.raw_dir.parts
    assert (result.raw_dir / "meta" / "manifest.json").exists()
    row = json.loads(
        (result.partition_dir / "data.jsonl").read_text(encoding="utf-8").splitlines()[0]
    )
    assert row["fatality_id"] == 90001
    assert row["event_id"] == 9001
    assert row["fatality_type"] == "D"
    assert row["fatality_location"] == "In Water"


def _locations_pipeline(project_root: Path, tmp_path: Path) -> Path:
    pipeline = {
        "name": "noaa.locations",
        "source": {
            "type": "noaa.locations",
            "overrides": {
                "local_csv_dir": str(project_root / "fixtures/locations"),
                "filename_substr": "locations",
            },
        },
        "schema": str(project_root / "schemas/noaa/locations/locations.schema.yaml"),
        "ingestion": {"library": "thin"},
        "destination": {"type": "filesystem", "path": str(tmp_path / "lake")},
        "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
    }
    pipe_path = tmp_path / "locations.yaml"
    pipe_path.write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    return pipe_path


@pytest.mark.integration
def test_run_noaa_locations_fixture_to_bronze(project_root: Path, tmp_path: Path):
    pipe_path = _locations_pipeline(project_root, tmp_path)

    result = PipelineRunner(tmp_path).run(
        pipe_path,
        interval_start="2026-08-06",
        interval_end="2026-08-07",
    )
    assert result.rows == 2
    assert result.raw_dir is not None
    assert "locations_v1" in result.raw_dir.parts
    assert (result.raw_dir / "meta" / "manifest.json").exists()
    row = json.loads(
        (result.partition_dir / "data.jsonl").read_text(encoding="utf-8").splitlines()[0]
    )
    assert row["event_id"] == 9001
    assert row["location_index"] == 1
    assert row["location"] == "SAMPLETOWN"
    assert row["latitude"] == 34.1
    assert "__raw" not in row


@pytest.mark.integration
def test_extract_then_load_shares_run_stamp(project_root: Path, tmp_path: Path):
    pipe_path = _storm_pipeline(project_root, tmp_path)
    runner = PipelineRunner(tmp_path)
    extracted = runner.extract(
        pipe_path, interval_start="2026-08-06", interval_end="2026-08-07"
    )
    loaded = runner.load(
        pipe_path,
        interval_start=extracted.interval_start,
        interval_end=extracted.interval_end,
        extract_run_datetime=extracted.extract_run_datetime,
    )
    assert loaded.rows == 2
    assert loaded.extract_run_datetime == extracted.extract_run_datetime
    assert loaded.raw_dir == extracted.raw_dir


@pytest.mark.integration
def test_compact_hive_mode_round_trips_with_iso_reader(
    project_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Compact folders written by one process are found by an iso-mode load and migrate."""
    pipe_path = _storm_pipeline(project_root, tmp_path)
    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "compact")
    extracted = PipelineRunner(tmp_path).extract(
        pipe_path, interval_start="2026-08-06", interval_end="2026-08-07"
    )
    assert extracted.raw_dir is not None
    start, end, run = extracted.raw_dir.parts[-3:]
    assert start == "__interval_start_datetime=20260806T000000Z"
    assert end == "__interval_end_datetime=20260807T000000Z"
    assert ":" not in run and "-" not in run.split("=", 1)[1]

    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "iso")
    runner = PipelineRunner(tmp_path)
    loaded = runner.load(
        pipe_path, interval_start=extracted.interval_start, interval_end=extracted.interval_end
    )
    assert loaded.rows == 2
    assert loaded.raw_dir == extracted.raw_dir
    assert loaded.partition_dir.parts[-3] == "__interval_start_datetime=2026-08-06T00:00:00Z"

    pinned = runner.load(
        pipe_path,
        interval_start=extracted.interval_start,
        interval_end=extracted.interval_end,
        extract_run_datetime=extracted.extract_run_datetime,
    )
    assert pinned.raw_dir == extracted.raw_dir

    mig = BronzeMigrator(tmp_path).migrate(
        pipeline=pipe_path,
        to_bronze="noaa.storm_events_rebuilt",
        schema_path=project_root / "schemas/noaa/storm_events/storm_events.schema.yaml",
        mapper_name="identity",
        interval_start="2026-08-06",
        interval_end="2026-08-07",
        lake_path=str(tmp_path / "lake"),
        ingestion_library="thin",
    )
    assert mig.rows == 2


@pytest.mark.integration
def test_mixed_hive_formats_act_as_one_interval(
    project_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """An interval under both time formats: one run identity, one latest run, one keep count."""
    pipe_path = _storm_pipeline(project_root, tmp_path)
    window = {"interval_start": "2026-08-06", "interval_end": "2026-08-07"}
    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "compact")
    first = PipelineRunner(tmp_path).run(pipe_path, **window)
    assert first.extract_run_datetime is not None

    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "iso")
    runner = PipelineRunner(tmp_path)
    with pytest.raises(DetConflictError, match="20260806T000000Z"):
        runner.extract(pipe_path, extract_run_datetime=first.extract_run_datetime, **window)
    second = runner.run(pipe_path, **window)
    assert second.partition_dir.parts[-3] == "__interval_start_datetime=2026-08-06T00:00:00Z"

    mig = BronzeMigrator(tmp_path).migrate(
        pipeline=pipe_path,
        to_bronze="noaa.storm_events_rebuilt",
        schema_path=project_root / "schemas/noaa/storm_events/storm_events.schema.yaml",
        mapper_name="identity",
        lake_path=str(tmp_path / "lake"),
        ingestion_library="thin",
        **window,
    )
    assert mig.rows == 2
    rebuilt_dir = tmp_path / "lake" / "bronze" / "noaa" / "storm_events_rebuilt"
    rebuilt = list(rebuilt_dir.rglob("data.jsonl"))
    assert [p.parent.name for p in rebuilt] == [second.partition_dir.name]

    plan = BronzePruner(tmp_path).plan(pipe_path, keep=1, **window)
    assert [r.extract_run_datetime for r in plan.to_keep] == [second.extract_run_datetime]
    assert [r.extract_run_datetime for r in plan.to_remove] == [first.extract_run_datetime]


@pytest.mark.integration
def test_multi_day_window_lands_one_partition(project_root: Path, tmp_path: Path):
    """One det run = one partition for the full requested window."""
    pipe_path = _storm_pipeline(project_root, tmp_path)

    result = PipelineRunner(tmp_path).run(
        pipe_path,
        interval_start="2026-08-01",
        interval_end="2026-08-04",
    )
    assert result.partition_dir.parts[-3:-1] == (
        "__interval_start_datetime=2026-08-01T00:00:00Z",
        "__interval_end_datetime=2026-08-04T00:00:00Z",
    )
    bronze = tmp_path / "lake" / "bronze" / "noaa" / "storm_events_v1"
    assert len(list(bronze.rglob("data.jsonl"))) == 1
    row = json.loads((result.partition_dir / "data.jsonl").read_text().splitlines()[0])
    assert row["__interval_start_datetime"] == "2026-08-01T00:00:00+00:00"
    assert row["__interval_end_datetime"] == "2026-08-04T00:00:00+00:00"


@pytest.mark.integration
def test_example_api_fixture_and_migrate(project_root: Path, tmp_path: Path):
    pipeline = {
        "name": "example_api.events",
        "source": {
            "type": "example_api.events",
            "overrides": {
                "fixture_records": [
                    {
                        "id": "e1",
                        "occurred_at": "2026-08-06T12:00:00Z",
                        "severity": "high",
                        "state": "TX",
                    }
                ]
            },
        },
        "schema": str(project_root / "schemas/example_api/events/events.schema.yaml"),
        "ingestion": {"library": "thin"},
        "destination": {"type": "filesystem", "path": str(tmp_path / "lake")},
        "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
    }
    pipe_path = tmp_path / "api.yaml"
    pipe_path.write_text(yaml.safe_dump(pipeline), encoding="utf-8")

    run = PipelineRunner(tmp_path).run(pipe_path, interval_start="2026-08-06")
    assert run.rows == 1
    assert run.raw_dir is not None
    assert (run.raw_dir / "meta" / "manifest.json").exists()
    assert (run.raw_dir / "data").is_dir()
    assert "example_api" in run.raw_dir.parts and "events_v1" in run.raw_dir.parts

    mig = BronzeMigrator(tmp_path).migrate(
        pipeline=pipe_path,
        to_bronze="example_api.events_level",
        schema_path=project_root / "tests/fixtures/example_api/events_level.schema.yaml",
        mapper_name="example_api_v1_to_v2",
        interval_start="2026-08-06",
        lake_path=str(tmp_path / "lake"),
        ingestion_library="thin",
    )
    assert mig.rows == 1
    out = next(
        (tmp_path / "lake" / "bronze" / "example_api" / "events_level").rglob("data.jsonl")
    )
    assert out.parent.name.startswith("__extract_run_datetime=")
    migrated = json.loads(out.read_text(encoding="utf-8").splitlines()[0])
    assert migrated["level"] == "high"
    assert "severity" not in migrated
    assert "__raw" not in migrated


@pytest.mark.integration
def test_migrate_rebuilds_from_raw_wire(project_root: Path, tmp_path: Path):
    """Migrate ignores bronze payload and re-parses raw wire."""
    pipe_path = _storm_pipeline(project_root, tmp_path)
    run = PipelineRunner(tmp_path).run(
        pipe_path, interval_start="2026-08-06", interval_end="2026-08-07"
    )
    # Corrupt bronze so a bronze-based migrate would fail / diverge.
    (run.partition_dir / "data.jsonl").write_text("{}\n", encoding="utf-8")

    mig = BronzeMigrator(tmp_path).migrate(
        pipeline=pipe_path,
        to_bronze="noaa.storm_events_rebuilt",
        schema_path=project_root / "schemas/noaa/storm_events/storm_events.schema.yaml",
        mapper_name="identity",
        interval_start="2026-08-06",
        interval_end="2026-08-07",
        lake_path=str(tmp_path / "lake"),
        ingestion_library="thin",
    )
    assert mig.rows == 2
    out = next(
        (tmp_path / "lake" / "bronze" / "noaa" / "storm_events_rebuilt").rglob(
            "data.jsonl"
        )
    )
    row = json.loads(out.read_text(encoding="utf-8").splitlines()[0])
    assert row["event_id"] == 9001
    assert row["__interval_start_datetime"] == "2026-08-06T00:00:00+00:00"
    assert row["__interval_end_datetime"] == "2026-08-07T00:00:00+00:00"
