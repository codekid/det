from __future__ import annotations

import json

from det.mcp.pii import (
    column_category,
    pii_paths,
    query_pii_columns,
    redact,
    redact_coerce_message,
    relation_columns,
    touches_pii,
)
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
    out = redact(row, paths)
    assert out["id"] == 7
    assert out["email"] is None
    assert out["customer"] == {"id": "[redacted:direct]", "tier": "gold"}
    assert out["address"] == "[redacted:location]"
    assert json.loads(out["line_items"]) == [{"sku": "[redacted:quasi]", "qty": 2}]
    assert out["phones"] == "[redacted:pii]"
    assert row["customer"]["id"] == 42  # input untouched

    wire = redact({"Email": "a@b.c", "lineItems": [{"SKU": "x"}]}, paths, key_fn=to_snake_case)
    assert wire == {"Email": "[redacted:direct]", "lineItems": [{"SKU": "[redacted:quasi]"}]}


def test_error_paths_and_coerce_messages():
    paths = pii_paths(SCHEMA)
    assert touches_pii(paths, ["line_items", 0, "sku"]) == "quasi"
    assert touches_pii(paths, ["customer"]) == "pii"  # container error may print the object
    assert touches_pii(paths, ["customer", "tier"]) is None
    msg = redact_coerce_message("customer.id: cannot coerce 'abc' to integer", paths)
    assert "abc" not in msg and "customer.id" in msg
    ok = "line_items[0].qty: cannot coerce 'x' to integer"
    assert redact_coerce_message(ok, paths) == ok

    # Identity naming keeps "." / ":" in field names.
    odd = {("a.b",): "direct", ("x:y",): "quasi"}
    assert "secret" not in redact_coerce_message("a.b: cannot coerce 'secret' to integer", odd)
    assert "secret" not in redact_coerce_message("x:y: cannot coerce 'secret' to integer", odd)
    assert redact_coerce_message("garbled 'secret'", odd) == "coerce failed (value redacted: pii)"


def test_redact_masks_data_like_dict_keys():
    out = redact({"by_user": {"alice@example.com": 1, "plain key": 2}}, {("other",): "direct"})
    assert out == {"by_user": {"[key#0:aaaaa@aaaaaaa.aaa]": 1, "plain key": 2}}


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
