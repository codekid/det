from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from det.destinations.models import hive_partition_dir
from det.runtime.lease import lock_id
from det.runtime.manifest import committed_extract_run_dirs
from det.runtime.meta import (
    HIVE_TIME_FORMATS,
    attach_meta,
    data_interval_date,
    format_extract_run_datetime,
    from_partition_value,
    parse_hive_time_format,
    partition_sort_key,
    partition_value_variants,
    resolve_interval,
    row_hash,
    to_interval_datetime,
    to_partition_value,
)
from det.runtime.settings import DetSettings, use_settings


def test_format_extract_run_datetime_is_iso_utc():
    dt = datetime(2026, 8, 6, 15, 4, 5, 123456, tzinfo=UTC)
    assert format_extract_run_datetime(dt) == "2026-08-06T15:04:05.123456+00:00"


def test_extract_run_partition_matches_column_instant():
    """Path and column are two encodings of the same run-start instant."""
    stamp = "2026-08-06T15:04:05.123456+00:00"
    assert to_partition_value(stamp) == "2026-08-06T15:04:05.123456Z"
    assert from_partition_value(to_partition_value(stamp)) == stamp


def test_partition_value_orders_by_instant():
    assert from_partition_value("2026-08-06T15:04:05Z") == "2026-08-06T15:04:05+00:00"
    # Basic form is still accepted as caller input.
    assert from_partition_value("20260806T150405.5Z") == "2026-08-06T15:04:05.500000+00:00"
    # A run landing on a whole second omits the fraction and must still sort by time.
    names = [
        "__extract_run_datetime=2026-08-06T15:04:05.000002Z",
        "__extract_run_datetime=2026-08-06T15:04:05Z",
        "__extract_run_datetime=2026-08-06T15:04:04.999999Z",
    ]
    assert sorted(names, key=partition_sort_key) == [names[2], names[1], names[0]]


def test_data_interval_date():
    assert data_interval_date("2026-08-06T00:00:00+00:00") == "2026-08-06"


def test_attach_meta_adds_prefixed_fields():
    canonical = {"event_id": "1", "begin_day": "1", "begin_time": "0"}
    out = attach_meta(
        canonical,
        filename="file.csv",
        extract_run_datetime="2026-08-06T15:04:05.123456+00:00",
        interval_start_datetime="2026-08-06",
        interval_end_datetime="2026-08-07",
        bronze_loaded_at="2026-08-06T15:10:00.000000+00:00",
    )
    assert out["__extract_run_datetime"] == "2026-08-06T15:04:05.123456+00:00"
    assert out["__bronze_loaded_at"] == "2026-08-06T15:10:00.000000+00:00"
    assert out["event_id"] == "1"
    assert "__raw" not in out
    assert out["__filename"] == "file.csv"
    assert out["__data_interval_date"] == "2026-08-06"
    assert out["__row_hash"] == row_hash(canonical)
    # Bare dates are normalized to ISO 8601 UTC on the landed row.
    assert out["__interval_start_datetime"] == "2026-08-06T00:00:00+00:00"
    assert out["__interval_end_datetime"] == "2026-08-07T00:00:00+00:00"


def test_to_interval_datetime_normalizes_to_utc():
    assert to_interval_datetime("2026-08-06") == "2026-08-06T00:00:00+00:00"
    assert to_interval_datetime("2026-08-06T20:00:00-05:00") == "2026-08-07T01:00:00+00:00"


def test_resolve_interval_defaults_end_to_next_day():
    assert resolve_interval("2026-08-06") == (
        "2026-08-06T00:00:00+00:00",
        "2026-08-07T00:00:00+00:00",
    )


def test_resolve_interval_rejects_end_before_start():
    with pytest.raises(ValueError):
        resolve_interval("2026-08-06", "2026-08-05")


def test_partition_value_is_utc_iso_without_slashes():
    """Hive values are one path segment in UTC: no '/' and no '+HH:MM' offset."""
    for raw, expected in (
        ("2026-08-01T00:00:00+00:00", "2026-08-01T00:00:00Z"),
        ("2026-08-06T19:30:00-05:00", "2026-08-07T00:30:00Z"),
        ("2026-08-06T23:13:44.200000+00:00", "2026-08-06T23:13:44.200000Z"),
    ):
        value = to_partition_value(raw)
        assert value == expected
        assert "/" not in value and "+" not in value


def test_compact_hive_time_format_is_opt_in(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("DET_HIVE_TIME_FORMAT", raising=False)
    assert to_partition_value("2026-08-01T00:00:00+00:00") == "2026-08-01T00:00:00Z"

    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "compact")
    assert to_partition_value("2026-08-01T00:00:00+00:00") == "20260801T000000Z"
    run = to_partition_value("2026-12-17T04:33:16.127293+00:00")
    assert run == "20261217T043316.127293Z"
    assert from_partition_value(run) == "2026-12-17T04:33:16.127293+00:00"
    assert partition_value_variants("2026-08-01T00:00:00+00:00") == [
        "20260801T000000Z",
        "2026-08-01T00:00:00Z",
    ]


def test_from_partition_value_accepts_any_iso_form():
    for raw in (
        "20260806T120000Z",
        "20260806T120000+0000",
        "2026-08-06T12:00:00Z",
        "2026-08-06T07:00:00-05:00",
    ):
        assert from_partition_value(raw) == "2026-08-06T12:00:00+00:00"
    with pytest.raises(ValueError):
        from_partition_value("garbage")


def test_bound_settings_choose_hive_time_format(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "iso")
    settings = DetSettings.from_env().with_overrides(hive_time_format="compact")
    with use_settings(settings):
        assert to_partition_value("2026-08-01T00:00:00+00:00") == "20260801T000000Z"
    assert to_partition_value("2026-08-01T00:00:00+00:00") == "2026-08-01T00:00:00Z"


def test_unknown_hive_time_format_is_rejected(monkeypatch: pytest.MonkeyPatch):
    with pytest.raises(ValueError, match="DET_HIVE_TIME_FORMAT"):
        parse_hive_time_format("basic")
    monkeypatch.setenv("DET_HIVE_TIME_FORMAT", "basic")
    with pytest.raises(ValueError, match="DET_HIVE_TIME_FORMAT"):
        DetSettings.from_env()


def test_lock_and_receipt_names_ignore_hive_time_format(monkeypatch: pytest.MonkeyPatch):
    names = []
    for style in HIVE_TIME_FORMATS:
        monkeypatch.setenv("DET_HIVE_TIME_FORMAT", style)
        names.append(lock_id("p.s", "2026-08-01T00:00:00+00:00", "2026-08-02T00:00:00+00:00"))
    assert names == ["p.s/20260801T000000Z_20260802T000000Z"] * 2


def test_duckdb_types_hive_partition_values(tmp_path: Path):
    duckdb = pytest.importorskip("duckdb")
    leaf = hive_partition_dir(
        tmp_path,
        interval_start_datetime="2026-08-01T00:00:00+00:00",
        interval_end_datetime="2026-08-02T00:00:00+00:00",
        extract_run_datetime="2026-08-06T23:13:44.200000+00:00",
    )
    leaf.mkdir(parents=True)
    (leaf / "x.json").write_text('{"a": 1}', encoding="utf-8")
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    row = con.sql(
        "select typeof(__interval_start_datetime), typeof(__extract_run_datetime), "
        "__extract_run_datetime::varchar "
        f"from read_json('{tmp_path}/**/*.json', hive_partitioning=true)"
    ).fetchone()
    assert row == ("TIMESTAMP", "TIMESTAMP", "2026-08-06 23:13:44.2")


def test_same_second_runs_get_distinct_ordered_folders(tmp_path: Path):
    def commit(run: str) -> Path:
        leaf = tmp_path / f"__extract_run_datetime={to_partition_value(run)}"
        (leaf / "meta").mkdir(parents=True)
        (leaf / "meta" / "manifest.json").write_text("{}", encoding="utf-8")
        return leaf

    late = commit("2026-08-06T15:04:05.900000+00:00")
    whole = commit("2026-08-06T15:04:05+00:00")
    early = commit("2026-08-06T15:04:05.000001+00:00")
    assert len({late.name, whole.name, early.name}) == 3
    assert committed_extract_run_dirs(tmp_path) == [whole, early, late]


def test_partition_dir_nests_interval_keys_without_day():
    path = hive_partition_dir(
        Path("/lake/bronze/noaa/storm_events"),
        interval_start_datetime="2026-08-01T00:00:00+00:00",
        interval_end_datetime="2026-08-02T00:00:00+00:00",
        extract_run_datetime="2026-08-06T23:13:44.200000+00:00",
    )
    assert path.parts[-3:] == (
        "__interval_start_datetime=2026-08-01T00:00:00Z",
        "__interval_end_datetime=2026-08-02T00:00:00Z",
        "__extract_run_datetime=2026-08-06T23:13:44.200000Z",
    )
    assert not any(p.startswith("__data_interval_date=") for p in path.parts)
