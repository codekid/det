from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime
from typing import Any

import pendulum
from pendulum import DateTime


def identity_iso(value: object) -> str:
    """Normalize a SQL or Python datetime/string to DET ISO-8601 UTC identity."""
    if isinstance(value, DateTime):
        return value.in_timezone("UTC").isoformat()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return pendulum.instance(value, tz="UTC").isoformat()
        return pendulum.instance(value).in_timezone("UTC").isoformat()
    text = str(value)
    if len(text) >= 15 and text[8:9] == "T" and "-" not in text[:8]:
        return from_partition_value(text)
    return to_interval_datetime(text)


def to_interval_datetime(value: datetime | DateTime | str) -> str:
    """
    Normalize an interval bound to ISO 8601 in UTC, e.g. 2026-08-06T00:00:00+00:00.

    A bare date is read as midnight UTC.
    """
    if isinstance(value, str):
        parsed = pendulum.parse(value)
    elif isinstance(value, DateTime):
        parsed = value
    else:
        parsed = pendulum.instance(value)
    if not isinstance(parsed, DateTime):
        raise ValueError(f"Not an interval datetime: {value!r}")
    return parsed.in_timezone("UTC").isoformat()


def resolve_interval(start: str, end: str | None = None) -> tuple[str, str]:
    """
    Normalize both interval bounds to ISO 8601 UTC. The end is exclusive and
    defaults to start + 1 day, so it is never null on a landed row.
    """
    start_iso = to_interval_datetime(start)
    if end is None:
        end_dt = pendulum.parse(start_iso)
        if not isinstance(end_dt, DateTime):
            raise TypeError(f"expected DateTime from pendulum.parse, got {type(end_dt)}")
        end_iso = end_dt.add(days=1).isoformat()
    else:
        end_iso = to_interval_datetime(end)
    if end_iso <= start_iso:
        raise ValueError(f"interval end {end_iso} must be after start {start_iso}")
    return start_iso, end_iso


HIVE_TIME_FORMATS = ("iso", "compact")
DEFAULT_HIVE_TIME_FORMAT = "iso"
_HIVE_TIME_PATTERNS = {"iso": "YYYY-MM-DDTHH:mm:ss", "compact": "YYYYMMDDTHHmmss"}


def parse_hive_time_format(raw: str | None) -> str:
    text = (raw or "").strip().lower() or DEFAULT_HIVE_TIME_FORMAT
    if text not in HIVE_TIME_FORMATS:
        raise ValueError(
            f"DET_HIVE_TIME_FORMAT must be one of {', '.join(HIVE_TIME_FORMATS)}; got {raw!r}"
        )
    return text


def active_hive_time_format() -> str:
    """Bound ``DetSettings.hive_time_format``, else ``DET_HIVE_TIME_FORMAT``."""
    # settings → lease → meta, so a top-level import would cycle.
    from det.runtime.settings import get_active_settings  # noqa: PLC0415

    settings = get_active_settings()
    if settings is not None:
        return settings.hive_time_format
    return parse_hive_time_format(os.environ.get("DET_HIVE_TIME_FORMAT"))


def to_partition_value(value: str, *, style: str | None = None) -> str:
    """
    Encode a datetime meta value as a hive partition value (UTC, ``Z`` suffix).

    ``iso`` (default): 2026-08-01T00:00:00Z — DuckDB and other hive readers type
    the key as TIMESTAMP; the colons rule out Windows lake roots.
    ``compact``: 20260801T000000Z — path-safe everywhere, read back as text.
    Both keep a non-zero sub-second part as six fraction digits
    (…T04:33:16.127293Z) so an extract-run folder names the exact instant its rows
    carry. ``style`` defaults to :func:`active_hive_time_format`.
    """
    parsed = pendulum.parse(value)
    if not isinstance(parsed, DateTime):
        raise ValueError(f"Not a partition datetime: {value!r}")
    utc = parsed.in_timezone("UTC")
    fraction = f".{utc.microsecond:06d}" if utc.microsecond else ""
    pattern = _HIVE_TIME_PATTERNS[parse_hive_time_format(style or active_hive_time_format())]
    return utc.format(pattern) + fraction + "Z"


def partition_value_variants(value: str) -> list[str]:
    """Every encoding of *value*, configured style first (for path lookups)."""
    first = active_hive_time_format()
    ordered = [first, *(s for s in HIVE_TIME_FORMATS if s != first)]
    return [to_partition_value(value, style=s) for s in ordered]


def from_partition_value(value: str) -> str:
    """
    Decode a hive partition value (either style) to ISO 8601 UTC.
    """
    text = value.strip()
    if "-" in text or ":" in text:
        parsed_iso = pendulum.parse(text)
        if not isinstance(parsed_iso, DateTime):
            raise ValueError(f"Not a partition datetime: {value!r}")
        return parsed_iso.in_timezone("UTC").isoformat()
    compact = text.removesuffix("Z")
    whole, _, fraction = compact.partition(".")
    parsed = pendulum.from_format(whole, "YYYYMMDDTHHmmss", tz="UTC")
    if fraction:
        if not fraction.isdigit() or len(fraction) > 6:
            raise ValueError(f"Not a partition datetime: {value!r}")
        parsed = parsed.set(microsecond=int(fraction.ljust(6, "0")))
    return parsed.isoformat()


def partition_sort_key(dirname: str) -> str:
    """Order hive leaves by instant: name order puts `…14.5Z` before a whole-second `…14Z`."""
    value = dirname.split("=", 1)[1] if "=" in dirname else dirname
    try:
        return to_interval_datetime(from_partition_value(value))
    except ValueError:
        return value


def format_extract_run_datetime(when: datetime | DateTime | None = None) -> str:
    """
    Run-start timestamp as ISO 8601 UTC (same shape as __interval_*_datetime).

    Captured once per `det run` / extract and reused for every row and the hive
    path. Migrate stamps bronze ``__extract_run_datetime`` from the raw
    manifest instead; this helper still sets ``bronze_loaded_at`` and log context.
    """
    if when is None:
        return pendulum.now("UTC").isoformat()
    if isinstance(when, DateTime):
        return when.in_timezone("UTC").isoformat()
    return pendulum.instance(when).in_timezone("UTC").isoformat()


def data_interval_date(interval_start: datetime | DateTime | str) -> str:
    if isinstance(interval_start, str):
        return interval_start[:10]
    if isinstance(interval_start, DateTime):
        return interval_start.in_timezone("UTC").to_date_string()
    return interval_start.date().isoformat()


def row_hash(canonical: dict[str, Any]) -> str:
    """Stable hash of canonical (non-meta) fields."""
    payload = json.dumps(canonical, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def attach_meta(
    canonical: dict[str, Any],
    *,
    filename: str | None,
    extract_run_datetime: str,
    interval_start_datetime: str,
    interval_end_datetime: str,
    bronze_loaded_at: str,
) -> dict[str, Any]:
    """Attach runtime __* meta columns after schema validation (no __raw)."""
    out = dict(canonical)
    start_iso, end_iso = resolve_interval(interval_start_datetime, interval_end_datetime)
    out["__row_hash"] = row_hash(canonical)
    out["__filename"] = filename
    out["__extract_run_datetime"] = extract_run_datetime
    out["__bronze_loaded_at"] = bronze_loaded_at
    out["__interval_start_datetime"] = start_iso
    out["__interval_end_datetime"] = end_iso
    out["__data_interval_date"] = data_interval_date(start_iso)
    return out
