from __future__ import annotations

import json

import pytest
from jsonschema import Draft202012Validator

from det.mcp.pii import (
    field_paths,
    mask_policy,
    pii_meta,
    query_pii_columns,
    redact,
    redact_coerce_error,
    redact_schema_error,
    touches_pii,
)
from det.runtime.coerce import CoerceError, coerce_record, coerce_value
from det.runtime.config import ClassificationConfig, DbtStgConfig
from det.runtime.naming import to_snake_case
from det.scaffold.pii_columns import column_category, model_pii_columns, relation_columns
from det.validation.pii import pii_paths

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
    out = redact(row, paths, known=field_paths(SCHEMA))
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
        known=field_paths(SCHEMA),
        key_fn=to_snake_case,
    )
    # Wire keys keep the source spelling; tags resolve through key_fn.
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


def test_redact_shows_keys_and_shapes_undeclared_values():
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "customer": {"type": "object", "properties": {"tier": {"type": "string"}}},
            "prefs": {"type": "object"},
        },
    }
    known = field_paths(schema)
    row = {
        "id": 7,
        "customer": {"tier": "gold", "Alice Smith": "vip"},
        "loyalty_points": 120,
        "prefs": {"theme": "dark"},
        "__extract_run_datetime": "2026-12-10",
    }
    # Reviewed, no tags: declared values visible, keys as sent, undeclared values shaped.
    out = redact(row, {}, known=known, meta=True)
    assert out == {
        "id": 7,
        "customer": {"tier": "gold", "Alice Smith": "[shape:aaa]"},
        "loyalty_points": "[shape:999]",
        "prefs": {"theme": "[shape:aaaa]"},
        "__extract_run_datetime": "2026-12-10",
    }
    # Raw source rows (meta=False) may carry their own "__extract_run_datetime".
    raw = redact({"__extract_run_datetime": "Bob Jones"}, {}, known=known)
    assert raw == {"__extract_run_datetime": "[shape:aaa aaaaa]"}
    # No known paths (unmasked internal callers) and no tags: untouched.
    assert redact(row, {}) is row


def test_key_only_schema_errors_keep_key_names():
    schema = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "id": {"type": "integer"},
            "email": {"type": "string", "x-det-pii": "direct"},
        },
    }
    (error,) = Draft202012Validator(schema).iter_errors({"id": 1, "loyalty_points": 5})
    entry = {"path": [], "message": error.message}
    assert redact_schema_error(entry, pii_paths(schema), str(error.validator)) == entry
    assert "loyalty_points" in entry["message"]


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


def test_model_pii_columns_follow_stg_coalesce_and_rename():
    stg = DbtStgConfig.model_validate(
        {
            "coalesce": {"contact": ["email", "backup"]},
            "rename": {"contact": "contact_email", "customer__id": "customer_ref"},
        }
    )
    paths = {("email",): "direct", ("customer", "id"): "direct", (): "suspected"}
    cols = model_pii_columns(paths, stg)[()]
    assert column_category("contact_email", cols) == "direct"
    assert column_category("customer_ref", cols) == "direct"
    assert column_category("status", cols) == "suspected"


def test_model_pii_columns_rename_is_one_pass_and_exact_drops_stale_names():
    chain = DbtStgConfig.model_validate({"rename": {"a": "b", "b": "c"}})
    cols = model_pii_columns({("a",): "direct"}, chain)[()]
    assert column_category("b", cols) == "direct"
    assert column_category("c", cols) is None  # c is the untagged original b

    swap = DbtStgConfig.model_validate({"rename": {"email": "contact_email", "status": "email"}})
    paths = {("email",): "direct"}
    exact = model_pii_columns(paths, swap, parent_keys={})[()]
    assert column_category("contact_email", exact) == "direct"
    assert not column_category("email", exact)  # now holds status
    # Masking stays conservative: a column named email is still masked.
    assert column_category("email", model_pii_columns(paths, swap)[()]) == "direct"


def test_model_pii_columns_exact_relation_uses_lineage_not_names():
    stg = DbtStgConfig.model_validate(
        {"rename": {"id": "order_id"}, "relations": {"line_items": {}}}
    )
    paths = {("email",): "direct", ("id",): "quasi"}
    exact = model_pii_columns(paths, stg, parent_keys={("line_items",): "id"})
    items = exact[("line_items",)]
    assert not column_category("email", items)  # item field, not the tagged root email
    assert column_category("order_id", items) == "quasi"  # parent key, root-renamed
    loose = model_pii_columns(paths, stg)[("line_items",)]
    assert column_category("email", loose) == "direct"


def test_query_policy_conflicts_are_deterministic_and_real_tags_win():
    policy = {
        "silver_b__x": {"email": "unreviewed", "phone": "quasi"},
        "silver_a__x": {"email": "direct", "phone": "direct"},
    }
    cols = query_pii_columns({"silver_a__x", "silver_b__x"}, policy)
    assert cols == {"email": "direct", "phone": "direct"}  # sorted order: silver_a first
    assert query_pii_columns({"silver_b__x"}, policy)["email"] == "unreviewed"


def test_declared_map_values_visible_and_errors_masked():
    schema = {
        "type": "object",
        "properties": {
            "tags": {"type": "object", "additionalProperties": {"type": "string"}},
            "contact": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        },
    }
    known, pii = field_paths(schema), pii_paths(schema)
    assert redact({"tags": {"team": "core"}}, pii, known=known) == {"tags": {"team": "core"}}
    undeclared: set = set()
    out = redact({"extra": "Alice"}, pii, known=known, undeclared=undeclared)
    assert out == {"extra": "[shape:aaaaa]"} and undeclared == {("extra",)}
    meta = pii_meta(pii, undeclared)
    assert meta["pii_undeclared"] == ["extra"] and "pii_undeclared_note" in meta

    for instance in ({"contact": [1, "alice@example.com"]}, {"tags": {"team": 5}}):
        for err in Draft202012Validator(schema).iter_errors(instance):
            entry = {"path": list(err.absolute_path), "message": err.message}
            masked = redact_schema_error(
                entry, pii, str(err.validator), known=known, instance=err.instance
            )
            assert "alice@" not in json.dumps(masked)


def test_declared_container_json_text_is_decoded():
    schema = {
        "type": "object",
        "properties": {"prefs": {"type": "object"}, "note": {"type": "string"}},
    }
    known = field_paths(schema)
    row = {"prefs": json.dumps({"extra": "alice@example.com"}), "note": '{"a": "b"}'}
    out = redact(row, {}, known=known)
    assert json.loads(out["prefs"]) == {"extra": "[shape:aaaaa@aaaaaaa.aaa]"}
    assert out["note"] == '{"a": "b"}'  # declared string: content is the reviewed value
    assert redact({"prefs": "not json"}, {}, known=known) == {"prefs": "not json"}


def test_query_columns_trust_only_det_meta_and_prefer_explicit_tags():
    shaped = {"*": "unreviewed"}
    assert column_category("__email", shaped) == "unreviewed"  # hand-written gold
    assert column_category("__extract_run_datetime", shaped) is None
    assert column_category("__silver_updated_at", shaped) is None
    assert column_category("contact_1", {"*": "unreviewed", "contact_1": "direct"}) == "direct"


def _tier(tier: str | None) -> ClassificationConfig | None:
    return ClassificationConfig(tier=tier) if tier else None


def test_mask_policy_follows_classification_tier():
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "email": {"type": "string", "x-det-pii": "direct"},
            "payload": {"type": "object"},
        },
    }
    known = field_paths(schema)
    row = {"id": 7, "email": "a@b.co", "payload": {"ip": "10.0.0.1", "n": 1}, "drift": "x"}

    conf = redact(row, mask_policy(schema, _tier("confidential")), known=known)
    assert conf["id"] == 7 and conf["drift"] == "[shape:a]"
    for tier in (None, "restricted"):
        shaped = redact(row, mask_policy(schema, _tier(tier)), known=known)
        assert shaped["id"] == "[shape:9]" and shaped["email"] == "[redacted:direct]"
    assert "operator" in pii_meta(mask_policy(schema, _tier("restricted")))["pii_review"]

    pub = mask_policy({"type": "object"}, _tier("public"))
    hits: set = set()
    out = redact(row, pub, known=field_paths({"type": "object"}), suspected=hits)
    assert out == {
        "id": 7,
        "email": "[redacted:suspected]",
        "payload": {"ip": "[redacted:suspected]", "n": 1},
        "drift": "x",  # undeclared is visible on low tiers
    }
    assert hits == {("email",), ("payload", "ip")}
    assert pii_meta(pub, suspected=hits)["pii_suspected"] == ["email", "payload.ip"]
    json_text = redact({"blob": json.dumps({"to": "a@b.co"})}, pub)
    assert json.loads(json_text["blob"]) == {"to": "[redacted:suspected]"}

    err = {"path": ["id"], "message": "'a@b.co' is not of type 'integer'"}
    assert "redacted" in redact_schema_error(err, pub, "type", instance="a@b.co")["message"]
    ok = {"path": ["id"], "message": "'abc' is not of type 'integer'"}
    assert redact_schema_error(ok, pub, "type", instance="abc") == ok


def test_low_tier_parent_errors_mask_tagged_children():
    schema = {
        "type": "object",
        "properties": {
            "customer": {
                "type": "object",
                "properties": {"full_name": {"type": "string", "x-det-pii": "direct"}},
            }
        },
    }
    pub = mask_policy(schema, _tier("public"))
    instance = {"full_name": "Alice Smith"}
    err = {"path": ["customer"], "message": f"{instance!r} is not of type 'array'"}
    masked = redact_schema_error(err, pub, "type", instance=instance)
    assert "Alice" not in masked["message"]

    exc = CoerceError("customer: cannot coerce {'full_name': 'Alice Smith'}")
    exc.path = ["customer"]
    assert "Alice" not in redact_coerce_error(exc, pub)

    for value, shown in (("abc", True), ("a@b.co", False), ("+1 555 123 4567", False)):
        with pytest.raises(CoerceError) as caught:
            coerce_record({"count": value}, {"properties": {"count": {"type": "integer"}}})
        assert caught.value.value == value
        out = redact_coerce_error(caught.value, pub)
        assert (out == str(caught.value)) is shown and (value in out) is shown


def test_a_number_in_place_of_a_group_with_tagged_fields_is_masked():
    paths = {("medical", "subject_id"): "direct"}
    known = {("medical",): True, ("medical", "subject_id"): False, ("count",): False}
    out = redact({"medical": [137, None], "count": 3}, paths, known=known)
    assert out == {"medical": ["[redacted:pii]", None], "count": 3}
    assert redact({"medical": {"room": 4}}, paths) == {"medical": {"room": 4}}
