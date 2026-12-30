"""``transforms/<name>.sql`` and ``acceptance.yaml`` of a report, both made from the spec.

The worker makes them too, and runs them on the sample (``works_on``): SQL that fails there isn't
written. A failed check would mean that this file and ``_fields`` disagree.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Sequence
from textwrap import wrap
from typing import Any

import yaml

from det.scout.report.spec import Mask, SourceSpec, SpecField
from det.scout.samples import Sample

ACCEPTANCE = "acceptance.yaml"
_CONTAINERS = {"object", "array"}
_CASTS = {"integer": "bigint", "number": "double precision", "boolean": "boolean"}
_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# Names of a key, the most likely first. Also after the source's own name: order_id in shop.orders.
_KEYS = ("id", "uuid", "guid", "key", "sha", "sku")
# Words that DuckDB, BigQuery or other databases may refuse as a column name.
_RESERVED = frozenset(
    "all analyse analyze and anti any array as asc asof assert_rows_modified asymmetric at "
    "authorization between bigint binary bit boolean both by case cast char character check "
    "coalesce collate collation column columns concurrently constraint contains create cross "
    "cube current current_date current_time current_timestamp current_user date dec decimal "
    "default deferrable define delete desc describe distinct do drop else end enum escape "
    "except exclude exists extract false fetch filter float following for foreign freeze from "
    "full generated glob grant group grouping grouping_id groups hash having hour identity if "
    "ignore ilike in index initially inner inout insert int integer intersect interval into "
    "is isnull join key lambda lateral leading left like limit lookup map merge minute month "
    "national natural nchar new no none not notnull null nullif nulls number numeric of "
    "offset on only option or order out outer over overlaps overlay partition pivot "
    "pivot_longer pivot_wider placing position positional preceding precision primary proto "
    "qualify range rank real recursive references respect returning right rollup row rows "
    "second select semi session session_user set setof show similar smallint some start "
    "struct substring summarize symmetric table tablesample then time timestamp to trailing "
    "treat trim true try_cast type unbounded union unique unnest unpack unpivot update user "
    "using value values varchar variadic verbose view when where window with within year ".split()
)
# DuckDB's own json_value keeps the quotes around text, and it has no json_query.
MACROS = (
    "create or replace macro json_value(doc, path) as json_extract_string(doc, path);",
    "create or replace macro json_query(doc, path) as json_extract(doc, path);",
)


def table_name(source: str) -> str:
    return source.replace(".", "_")


def sql_file(source: str) -> str:
    return f"transforms/{table_name(source)}.sql"


def mask_around(path: str, masks: Sequence[Mask]) -> Mask | None:
    """The mark that covers *path*: its own, or that of the nearest group around it."""
    around = [m for m in masks if path == m.path or _inside(path, m.path)]
    return max(around, key=lambda m: len(m.path), default=None)


def _inside(path: str, group: str) -> bool:
    return path.startswith((f"{group}.", f"{group}[]"))


def _marks(field: SpecField, masks: Sequence[Mask]) -> list[Mask]:
    """Those that say something about its column, which holds all that is in a list or group."""
    around = mask_around(field.path, masks)
    held = set(field.types) & _CONTAINERS
    inside = [m for m in masks if held and _inside(m.path, field.path)]
    return [around, *inside] if around else inside


def _in_table(field: SpecField) -> bool:
    kinds = set(field.types)
    return field.column is not None and (not kinds & _CONTAINERS or kinds <= _CONTAINERS)


def key_of(source: str, fields: Iterable[SpecField]) -> str | None:
    """The column that looks most like a unique key.

    Not customer_id or customer.id in shop.orders: those may only not have repeated yet.
    """
    columns = [f.column for f in fields if f.unique and f.column and "." not in f.path]
    own = source.split(".")[-1]
    names = [*_KEYS, *(f"{one}_{key}" for one in (own, own.removesuffix("s")) for key in _KEYS)]
    return next((name for name in names if name in columns), None)


def make_sql(source: str, fields: Sequence[SpecField], masks: Sequence[Mask]) -> str | None:
    """A query with one column per field, or None if no field can be one."""
    kept = [field for field in fields if _in_table(field)]
    if not kept:
        return None
    about = [
        f"{table_name(source)}: one row for each record of {source}, one column for each field.",
        "",
        "Written by DET Scout from a small sample, so the types are guesses. It reads raw_records, "
        "a table with one record per row, as JSON, in the column record.",
        "",
        "It uses the standard functions json_value and json_query. Scout ran it on DuckDB, which "
        "needs the two lines below first. Other databases may need small changes.",
        *(f"  {macro}" for macro in MACROS),
        "",
        *_for_bigquery(kept),
    ]
    if key := key_of(source, kept):
        about += [
            "",
            f"{key} looks like the key, but that is a guess. If it is right, and you load a record "
            "again, keep only the newest one for each.",
        ]
    if any(_marks(field, masks) for field in kept):
        about += ["", "Personal data is NOT protected here. Decide how before you use this."]
    inside = [field.path for field in fields if "[]" in field.path]
    if inside:
        about += ["", f"Inside a list, so not a column of its own: {', '.join(inside)}"]
    if others := [f.path for f in fields if not _in_table(f) and "[]" not in f.path]:
        about += [
            "",
            "Left out, because two fields would get the same column name, or because it is "
            f"sometimes a list or group and sometimes not: {', '.join(others)}",
        ]
    lines = [f"-- {line}".rstrip() for text in about for line in _wrapped(text)]
    lines.append("select")
    for number, field in enumerate(kept, 1):
        comma = "," if number < len(kept) else ""
        note = f"  -- {', '.join(notes)}" if (notes := _notes(field, masks)) else ""
        lines.append(f"    {_expression(field)} as {_name(field.column or '')}{comma}{note}")
    return "\n".join([*lines, "from raw_records", ""])


def _for_bigquery(kept: Sequence[SpecField]) -> list[str]:
    """What to change there. Scout can't run this itself: it was tried by hand."""
    made = [_expression(field) for field in kept]
    changes = []
    if any("double precision" in one for one in made):
        changes.append("  double precision  ->  float64")
    if any("as varchar)" in one for one in made):
        changes.append("  cast(json_query(...) as varchar)  ->  to_json_string(json_query(...))")
    names = [field.column for field in kept if field.column in _RESERVED]
    changes += [f'  as "{name}"  ->  as `{name}`' for name in names]
    start = "On BigQuery, make record a JSON column and leave out those two lines."
    return [f"{start} Also replace:", *changes] if changes else [start]


def _wrapped(text: str) -> list[str]:
    if text.startswith("  "):
        return [text]
    return wrap(text, 95, break_long_words=False, break_on_hyphens=False) or [""]


def _notes(field: SpecField, masks: Sequence[Mask]) -> list[str]:
    notes = []
    if marks := _marks(field, masks):
        sure = any(mask.confirmed for mask in marks)
        notes.append("personal" if sure else "maybe personal")
    if not field.types:
        notes.append("always empty in the sample")
    elif len(field.types) > 1:
        notes.append(f"was {' or '.join(field.types)}")
    return notes


def _name(column: str) -> str:
    return f'"{column}"' if column in _RESERVED else column


def _expression(field: SpecField) -> str:
    parts = (p if _PLAIN.fullmatch(p) else f'"{p}"' for p in field.path.split("."))
    path = f"'$.{'.'.join(parts)}'"
    if set(field.types) & _CONTAINERS:
        found = f"json_query(record, {path})"
        if field.always_present:
            return found
        # It may be null or blank text in the JSON, which isn't the same as no value in SQL.
        return f"nullif(nullif(cast({found} as varchar), 'null'), '\"\"')"
    value = f"json_value(record, {path})"
    if len(field.types) != 1 or field.types[0] not in _CASTS:
        return value
    if not field.always_present:  # it may be blank text, which isn't a number
        value = f"nullif({value}, '')"
    return f"cast({value} as {_CASTS[field.types[0]]})"


def _filled(fields: Iterable[SpecField]) -> list[str]:
    return [f.column for f in fields if f.column and _in_table(f) and f.always_present]


def make_checks(spec: SourceSpec, samples: Sequence[Sample]) -> str:
    """``acceptance.yaml``."""
    key = key_of(spec.source.name, spec.fields)
    counts = [_count(one) for one in samples if one.complete]
    about = [
        f"Checks for a finished pipeline of {spec.source.name}. Written by DET Scout.",
        "",
        f"They are guesses from {spec.sample.records if spec.sample else 0} sampled records, and "
        "each sample passes them. If one fails, the check itself may be wrong: look at the data "
        "before you change the pipeline.",
        "",
        "table: the table to check, with the columns that source-spec.yaml suggests",
        "unique: the column that looks like the key. null: Scout found none",
        "not_null: columns that were never empty in the sample",
        "row_counts: how many records the API gave when Scout saw the last page. "
        + (
            "Records may have been added or deleted since."
            if counts
            else "Empty, because Scout can't tell whether it got everything."
        ),
    ]
    doc = {
        "checks_version": 1,
        "table": table_name(spec.source.name),
        "unique": key,
        "not_null": _filled(spec.fields),
        "row_counts": counts,
    }
    lines = [f"# {line}".rstrip() for text in about for line in _wrapped(text)]
    return "\n".join([*lines, yaml.safe_dump(doc, sort_keys=False, width=100)])


def _count(sample: Sample) -> dict[str, Any]:
    days = {"from": sample.start[:10], "before": sample.end[:10]} if sample.dated else {}
    return {**days, "records": sample.rows, "counted_on": sample.run[:10]}


def works_on(
    source: str,
    fields: Sequence[SpecField],
    pulls: Sequence[Sequence[dict[str, Any]]],
) -> bool:
    """Whether the SQL runs on the records of each pull, and gives a table that passes the checks.

    Raises DuckDB's own error if it doesn't run. That can quote a value.
    """
    import duckdb  # noqa: PLC0415

    sql, key = make_sql(source, fields, ()), key_of(source, fields)
    if sql is None:
        return False
    with duckdb.connect(config={"enable_external_access": "false"}) as db:
        for macro in MACROS:
            db.execute(macro)
        for records in pulls:
            db.execute("create or replace table raw_records (record json)")
            db.executemany(
                "insert into raw_records values (?)", [[json.dumps(one)] for one in records]
            )
            db.execute(f"create or replace table made as {sql}")
            whole = [f'count("{column}")' for column in _filled(fields)]
            whole += [f'count(distinct "{key}")'] if key else []
            found = db.execute(f"select {', '.join(['count(*)', *whole])} from made").fetchone()
            if found is None or set(found) != {len(records)}:
                return False
    return True
