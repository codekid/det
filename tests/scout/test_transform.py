"""The SQL and the checks of a report, run on made-up records."""

from __future__ import annotations

import json
from typing import Any

import duckdb
import pytest
import yaml

from det.scout.report.build import fill_in
from det.scout.report.spec import Mask, SpecField
from det.scout.report.transform import MACROS, key_of, make_checks, make_sql, works_on
from det.scout.samples import Sample


def _field(
    path: str, *types: Any, column: str | None = "", always: bool = True, unique: bool = False
) -> SpecField:
    name = path.replace(".", "__").replace("-", "_").lower() if column == "" else column
    return SpecField(
        path=path, column=name, types=list(types), always_present=always, unique=unique
    )


def _run(fields: list[SpecField], *records: dict[str, Any]) -> list[dict[str, Any]]:
    sql = make_sql("a.b", fields, ())
    assert sql is not None
    with duckdb.connect() as db:
        for macro in MACROS:
            db.execute(macro)
        db.execute("create table raw_records (record json)")
        for one in records:
            db.execute("insert into raw_records values (?)", [json.dumps(one)])
        found = db.execute(sql)
        names = [column[0] for column in found.description or ()]
        return [dict(zip(names, row, strict=True)) for row in found.fetchall()]


def test_every_kind_of_field() -> None:
    fields = [
        _field("id", "integer"),
        _field("order", "string"),
        _field("Owner.first-name", "string"),
        _field("price", "number"),
        _field("stock", "integer", always=False),
        _field("sold", "boolean"),
        _field("code", "integer", "string"),
        _field("tags", "array"),
        _field("tags[]", "string", column=None),
        _field("none", always=False),
    ]
    record = {
        "id": 12345678901,
        "order": 'say "hi", it\'s ø',
        "Owner": {"first-name": "Ann"},
        "price": 5,
        "stock": "",
        "sold": True,
        "code": 7,
        "tags": ["a"],
        "none": None,
    }
    [row] = _run(fields, record)
    assert row == {
        "id": 12345678901,
        "order": record["order"],
        "owner__first_name": "Ann",
        "price": 5.0,
        "stock": None,
        "sold": True,
        "code": "7",
        "tags": '["a"]',
        "none": None,
    }
    assert works_on("a.b", fields, [[record]])


def test_what_the_sql_says_about_itself() -> None:
    fields = [
        _field("id", "integer", unique=True),
        _field("owner.name", "string"),
        _field("owner.age", "integer", "string"),
        _field("x-y", "string", column=None),
        _field("mixed", "array", "string"),
        _field("lines[].price", "number", column=None),
    ]
    masks = [
        Mask(path="owner", category="direct", rule=None, confirmed=False),
        Mask(path="owner.name", category="direct", rule=None, confirmed=True),
    ]
    sql = make_sql("a.b", fields, masks) or ""
    assert "as owner__name,  -- personal\n" in sql
    assert "as owner__age  -- maybe personal, was integer or string\n" in sql
    assert "is NOT protected" in sql and "id looks like the key" in sql
    assert "sometimes not: x-y, mixed\n" in " ".join(sql.split("\n-- ")) + "\n"
    assert "not a column of its own: lines[].price" in sql
    assert "NOT protected" not in (make_sql("a.b", fields, ()) or "")
    assert make_sql("a.b", fields[-1:], ()) is None and not works_on("a.b", fields[-1:], [[{}]])


@pytest.mark.parametrize(
    ("names", "key"),
    [
        (["title", "user_id", "id"], "id"),
        (["user_id", "sha"], "sha"),
        (["customer_id", "order_id"], "order_id"),
        (["title", "customer_id", "monkey"], None),
    ],
)
def test_the_likely_key(names: list[str], key: str | None) -> None:
    assert key_of("shop.orders", [_field(n, "string", unique=True) for n in names]) == key
    assert key_of("shop.orders", [_field(n, "string") for n in names]) is None
    inside = [_field(f"customer.{n}", "string", unique=True) for n in names]
    assert key_of("shop.orders", inside) is None


def test_personal_data_inside_a_list() -> None:
    fields = [_field("id", "integer"), _field("people", "array")]
    mask = Mask(path="people[].email", category="direct", rule=None, confirmed=True)
    sql = make_sql("a.b", fields, [mask]) or ""
    assert "as people  -- personal\n" in sql and "is NOT protected" in sql


def test_an_empty_list_or_group_has_no_value() -> None:
    fields = [_field("tags", "array", always=False)]
    rows = _run(fields, {"tags": None}, {}, {"tags": ""}, {"tags": [1]}, {"tags": []})
    assert [row["tags"] for row in rows] == [None, None, None, "[1]", "[]"]


def test_names_that_sql_uses_itself() -> None:
    names = ["show", "only", "at", "qualify", "user", "group", "returning"]
    fields = [_field(name, "string") for name in names]
    assert works_on("a.b", fields, [[dict.fromkeys(names, "x")]])
    assert 'as "show"' in (make_sql("a.b", fields, ()) or "")


def test_what_to_change_on_bigquery() -> None:
    plain = make_sql("a.b", [_field("id", "integer"), _field("tags", "array")], ()) or ""
    assert "-- On BigQuery, make record a JSON column" in plain and "->" not in plain
    fields = [
        _field("price", "number"),
        _field("tags", "array", always=False),
        _field("order", "string"),
        _field("hash", "string"),
    ]
    sql = make_sql("a.b", fields, ()) or ""
    assert [line for line in sql.splitlines() if "->" in line] == [
        "--   double precision  ->  float64",
        "--   cast(json_query(...) as varchar)  ->  to_json_string(json_query(...))",
        '--   as "order"  ->  as `order`',
        '--   as "hash"  ->  as `hash`',
    ]


def test_checks_that_fail_and_sql_that_does() -> None:
    fields = [_field("id", "integer", unique=True)]
    assert works_on("a.b", fields, [[{"id": 1}, {"id": 2}], [{"id": 1}]])  # pulled twice
    assert not works_on("a.b", fields, [[{"id": 1}, {"id": 1}]])
    assert not works_on("a.b", fields, [[{"id": 1}, {}]])
    with pytest.raises(duckdb.Error):
        works_on("a.b", fields, [[{"id": 10**30}]])


def test_counts_are_only_given_for_everything() -> None:
    found = {
        "sample": {"records": 9, "names_left_out": 0},
        "fields": [_field("id", "integer", unique=True).model_dump()],
    }
    spec = fill_in("a.b", None, {}, found)
    days = ("2026-12-18T00:00:00+00:00", "2026-12-20T00:00:00+00:00")
    run = "2026-12-29T02:05:09Z"
    part = Sample(run, *days, dated=True, rows=2, pages=3)
    whole = Sample(run, *days, dated=True, rows=7, pages=2, complete=True)
    text = make_checks(spec, [part, whole])
    assert yaml.safe_load(text) == {
        "checks_version": 1,
        "table": "a_b",
        "unique": "id",
        "not_null": ["id"],
        "row_counts": [
            {"from": "2026-12-18", "before": "2026-12-20", "records": 7}
            | {"counted_on": "2026-12-29"}
        ],
    }
    assert "can't tell whether it got everything" in " ".join(
        make_checks(spec, [part]).split("\n# ")
    )
