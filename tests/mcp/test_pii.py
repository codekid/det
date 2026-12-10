from __future__ import annotations

import json

import pytest

from det.mcp.pii import (
    column_category,
    field_names,
    pii_paths,
    query_pii_columns,
    redact,
    redact_coerce_error,
    relation_columns,
    touches_pii,
)
from det.runtime.coerce import CoerceError, coerce_record, coerce_value
from det.runtime.naming import to_snake_case

SCHEMA = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "email": {"type": "string", "x-det-pii": {"category": "direct"}},
        "customer": {
            "type": "object",
            "properties": {
                "id": {"type": "integer", "x-det-pii": {"category": "direct"}},
                "tier": {"type": "string"},
            },
        },
        "address": {"type": "object", "x-det-pii": {"category": "location"}},
        "line_items": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "sku": {"type": "string", "x-det-pii": "quasi"},
                    "qty": {"type": "integer"},
                },
            },
        },
        "phones": {"type": "array", "items": {"type": "string", "x-det-pii": True}},
    },
}


def test_pii_paths_walks_objects_arrays_and_stops_at_tag():
    assert pii_paths(SCHEMA) == {
        ("email",): "direct",
        ("customer", "id"): "direct",
        ("address",): "location",
        ("line_items", "sku"): "quasi",
        ("phones",): "pii",
    }
    assert pii_paths({"type": "object", "properties": {"a": {"type": "string"}}}) == {}


def test_redact_masks_nested_lists_json_strings_and_keeps_nulls():
    paths = pii_paths(SCHEMA)
    row = {
        "id": 7,
        "email": None,
        "customer": {"id": 42, "tier": "gold"},
        "address": {"zip": "02139"},
        "line_items": json.dumps([{"sku": "A-1", "qty": 2}]),
        "phones": ["555"],
    }
    out = redact(row, paths, known=field_names(SCHEMA))
    assert out["id"] == 7
    assert out["email"] is None
    assert out["customer"] == {"id": "[redacted:direct]", "tier": "gold"}
    assert out["address"] == "[redacted:location]"
    assert json.loads(out["line_items"]) == [{"sku": "[redacted:quasi]", "qty": 2}]
    assert out["phones"] == "[redacted:pii]"
    assert row["customer"]["id"] == 42  # input untouched

    wire = redact(
        {"Email": "a@b.c", "lineItems": [{"SKU": "x"}]},
        paths,
        known=field_names(SCHEMA),
        key_fn=to_snake_case,
    )
    assert wire == {"Email": "[redacted:direct]", "lineItems": [{"SKU": "[redacted:quasi]"}]}


def test_error_paths_and_coerce_messages():
    paths = pii_paths(SCHEMA)
    assert touches_pii(paths, ["line_items", 0, "sku"]) == "quasi"
    assert touches_pii(paths, ["customer"]) == "pii"  # container error may print the object
    assert touches_pii(paths, ["customer", "tier"]) is None


def _coerce_error(row: dict, schema: dict) -> CoerceError:
    with pytest.raises(CoerceError) as info:
        coerce_record(row, schema)
    return info.value


def test_coerce_errors_redact_by_structured_path():
    paths = pii_paths(SCHEMA)
    exc = _coerce_error({"customer": {"id": "abc"}}, SCHEMA)
    assert exc.path == ["customer", "id"]
    assert redact_coerce_error(exc, paths) == "customer.id: coerce failed (value redacted: direct)"
    ok = _coerce_error({"line_items": [{"qty": 1}, {"qty": "x"}]}, SCHEMA)
    assert ok.path == ["line_items", 1, "qty"]
    assert redact_coerce_error(ok, paths) == str(ok)
    tagged_item = _coerce_error({"line_items": [{"sku": 1, "qty": "x"}]}, SCHEMA)
    assert redact_coerce_error(tagged_item, paths) == str(tagged_item)  # qty, not sku

    # Identity naming: names that look like paths, coerce phrases, or indexes.
    for name in ("a.b", "x:y", "a: cannot coerce b", "a[0]"):
        schema = {
            "type": "object",
            "properties": {name: {"type": "integer"}, "a": {"type": "integer"}},
        }
        exc = _coerce_error({name: "secret"}, schema)
        assert "secret" not in redact_coerce_error(exc, {(name,): "direct"})
        assert "secret" in redact_coerce_error(
            _coerce_error({"a": "secret"}, schema), {(name,): "direct"}
        )

    with pytest.raises(CoerceError) as bare:
        coerce_value("secret", {"type": "integer"}, field="x")
    assert "secret" not in redact_coerce_error(bare.value, {("other",): "direct"})


def test_redact_shows_only_schema_field_names_as_keys():
    known = field_names(SCHEMA)
    row = {"customer": {"tier": "gold", "Alice Smith": "active", "a@b.c": 1}, "__meta": 1}
    out = redact(row, {("other",): "direct"}, known=known)
    assert out == {
        "customer": {"tier": "gold", "[key#1:aaaaa aaaaa]": "active", "[key#2:a@a.a]": 1},
        "__meta": 1,
    }


def test_relation_columns_and_query_policy():
    paths = pii_paths(SCHEMA)
    parent = relation_columns(paths, ())
    assert {"email", "customer", "customer__id", "address", "line_items", "phones"} <= set(parent)
    assert "id" not in parent and "customer__tier" not in parent

    assert column_category("customer__id", parent) == "direct"
    assert column_category("address__geo__lat", parent) == "location"  # flattened under a tag
    assert column_category("customer__tier", parent) is None
    assert column_category("id", parent) is None

    items = relation_columns(paths, ("line_items",))
    assert column_category("sku", items) == "quasi"
    assert column_category("qty", items) is None
    phones = relation_columns(paths, ("phones",))
    assert column_category("value", phones) == "pii"
    assert column_category("__extract_run_datetime", phones) is None

    policy = {"silver_a__orders": {"email": "direct"}, "silver_a__other": {"ssn": "direct"}}
    assert query_pii_columns({"silver_a__orders"}, policy) == {"email": "direct"}
    # Unknown lineage (gold) gets every tagged column.
    assert set(query_pii_columns({"gold_x"}, policy)) == {"email", "ssn"}


def test_relation_columns_ancestor_tag_and_custom_spine_names():
    tagged_array = {("line_items",): "quasi"}
    assert relation_columns(tagged_array, ("line_items",))["*"] == "quasi"
    # Child relation of a tagged array: every column is derived from it.
    assert relation_columns(tagged_array, ("line_items", "tax_lines"))["*"] == "quasi"

    # Ancestor spine copy uses the relation YAML name, not the schema path.
    cols = relation_columns(
        {("line_items", "id"): "direct"}, ("line_items", "tax"), ("items", "tax")
    )
    assert column_category("items__id", cols) == "direct"


def test_duplicate_output_column_inherits_category():
    cols = {"email": "direct"}
    assert column_category("email_1", cols, ["email", "email_1"]) == "direct"
    assert column_category("email_1", cols, ["email_1"]) is None
