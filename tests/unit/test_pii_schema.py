from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from det.errors import DetContractError
from det.mcp.generate import schema_from_sample_dry_run
from det.runtime.check import _pii_findings, _retention_findings
from det.runtime.config import ClassificationConfig, RetentionConfig, load_pipeline_config
from det.scaffold.dbt import scaffold_dbt
from det.validation.pii import (
    apply_marks,
    iter_props,
    pii_paths,
    suggest_pii,
    suggested_paths,
    unenforced_pii,
)

RECORDS = [
    {
        "id": 1,
        "contact": "alice@example.com",
        "card": "4111 1111 1111 1111",
        "seen_from": "10.0.0.1",
        "notes": "called twice",
        "customer": {"zip_code": "02139", "tier": "gold"},
    },
    {
        "id": 2,
        "contact": "bob@example.org",
        "card": "5500-0000-0000-0004",
        "seen_from": "192.168.1.20",
        "notes": "ok",
        "customer": {"zip_code": "10001", "tier": "silver"},
    },
]


def _schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "contact": {"type": "string"},
            "card": {"type": "string"},
            "seen_from": {"type": "string"},
            "notes": {"type": "string"},
            "customer": {
                "type": "object",
                "properties": {"zip_code": {"type": "string"}, "tier": {"type": "string"}},
            },
        },
    }


def test_suggest_pii_by_name_and_value_without_echoing_values():
    schema = _schema()
    added = suggest_pii(schema, RECORDS)
    assert {(a["path"], a["category"], a["reason"]) for a in added} == {
        ("contact", "direct", "value:email"),
        ("card", "direct", "value:card_number"),
        ("seen_from", "online_id", "value:ipv4"),
        ("customer.zip_code", "location", "name:zip_code"),
    }
    assert schema["properties"]["contact"]["x-det-pii"]["suggested"] is True
    assert "x-det-pii" not in schema["properties"]["notes"]
    blob = json.dumps([added, schema])
    assert "alice" not in blob and "4111" not in blob and "02139" not in blob
    assert suggested_paths(schema) == ["card", "contact", "customer.zip_code", "seen_from"]


def _suggested(record: dict) -> set[str]:
    def node(value: object) -> dict:
        if isinstance(value, dict):
            return {"type": "object", "properties": {k: node(v) for k, v in value.items()}}
        return {"type": "string"}

    return {tag["path"] for tag in suggest_pii(node(record), [record])}


def test_names_that_tell_of_a_person():
    user = {
        "firstName": "a", "maidenName": "a", "username": "a", "password": "a", "height": 1,
        "eyeColor": "a", "hair": {"color": "a"}, "bloodGroup": "a", "ein": "a", "role": "a",
        "bank": {"iban": "a", "currency": "a"}, "crypto": {"coin": "a", "wallet": "a"},
    }  # fmt: skip
    kept = {"role", "bank", "crypto"}
    assert _suggested(user) == (user.keys() - kept) | {"bank.iban", "crypto.wallet"}
    commit = {"author": {"name": "a", "date": "a"}, "committer_name": "a", "login": "a"}
    assert _suggested(commit) == {"author.name", "committer_name", "login"}


def test_camel_case_names_and_secrets():
    names = ["postCode", "surName", "nickName", "passWord", "apiKey", "access_token", "secret"]
    names += ["client_secret", "private_key", "sessionToken"]
    assert _suggested(dict.fromkeys(names, "a")) == set(names)
    assert not _suggested({"token_count": 1, "key": "a", "secretary_desk": "a"})


def test_a_tag_inside_a_group_is_kept_on_redraft():
    def schema(tag: dict) -> dict:
        inner = {"type": "object", "properties": {"holder": {"type": "string"} | tag}}
        return {"type": "object", "properties": {"bank_account": inner}}

    old, new = schema({"x-det-pii": {"category": "direct", "data_subject": True}}), schema({})
    suggest_pii(new, [], existing=old)
    assert new == old


def test_a_kept_tag_does_not_expose_the_rest_of_its_group():
    def schema(tag: dict) -> dict:
        fields = {"subject_id": {"type": "string"} | tag, "details": {"type": "string"}}
        medical = {"type": "object", "properties": fields}
        return {"type": "object", "properties": {"medical": medical}}

    new = schema({})
    suggest_pii(new, [], existing=schema({"x-det-pii": "direct"}))
    assert pii_paths(new) == {
        ("medical", "subject_id"): "direct",
        ("medical", "details"): "special",
    }


def test_names_that_tell_of_a_thing():
    parcel = {"name": "a", "height": 1, "weight": 1, "eye_color": "a", "last_login": "a"}
    assert not _suggested(parcel | {"repo": {"name": "a"}, "shipping": "a", "opinion": "a"})


def test_suggest_pii_carries_existing_tags_on_redraft():
    old = _schema()
    old["properties"]["notes"]["x-det-pii"] = {"category": "special"}
    new = _schema()
    added = suggest_pii(new, RECORDS, existing=old)
    assert new["properties"]["notes"]["x-det-pii"] == {"category": "special"}
    assert {"path": "notes", "category": "special", "reason": "existing"} in added
    assert pii_paths(new)[("notes",)] == "special"


def _codes(schema: dict, tier: str | None, regimes: tuple[str, ...] = ()) -> list[str]:
    cls = ClassificationConfig(tier=tier, regimes=list(regimes)) if tier else None
    return [f.code for f in _pii_findings(schema, cls, "p", "s.yaml")]


def test_check_pii_findings():
    schema = _schema()
    assert _codes(schema, None) == ["pii_unclassified"]
    assert _codes(schema, "public") == []
    assert _codes(schema, "restricted") == ["pii_restricted_untagged"]
    assert _codes(schema, "confidential", ("gdpr",)) == ["pii_no_data_subject"]
    suggest_pii(schema, RECORDS)
    assert _codes(schema, "confidential") == ["pii_unconfirmed"]

    for node in (schema["properties"]["contact"], schema["properties"]["customer"]):
        node.pop("x-det-pii", None)
    schema["properties"]["card"]["x-det-pii"] = {"category": "direct"}
    schema["properties"]["seen_from"]["x-det-pii"] = {"category": "online_id"}
    schema["properties"]["customer"]["properties"]["zip_code"]["x-det-pii"] = "location"
    assert _codes(schema, "internal") == ["pii_tier_conflict"]
    assert _codes(schema, "confidential", ("gdpr",)) == ["pii_no_data_subject"]
    schema["properties"]["card"]["x-det-pii"]["data_subject"] = True
    assert _codes(schema, "confidential", ("gdpr",)) == []


def test_classification_is_a_closed_set():
    with pytest.raises(ValueError):
        ClassificationConfig(tier="secret")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        ClassificationConfig(tier="public", regimes=["hipaa"])  # type: ignore[list-item]
    with pytest.raises(ValueError, match="duplicates"):
        ClassificationConfig(tier="confidential", regimes=["gdpr", "gdpr"])
    with pytest.raises(ValueError, match="imply personal data"):
        ClassificationConfig(tier="public", regimes=["gdpr"])


def test_retention_config_and_gdpr_check(project_root: Path):
    assert RetentionConfig(raw=" 14d ").raw == "14d"
    for bad in ("", "14", "2w", "0d", "14 days"):
        with pytest.raises(ValueError, match="retention.raw"):
            RetentionConfig(raw=bad)
    with pytest.raises(ValueError):
        RetentionConfig(raw="14d", bronze="30d")  # type: ignore[call-arg]

    config = load_pipeline_config(project_root / "configs/pipelines/example_api/orders.yaml")

    def codes(retention: RetentionConfig | None, regimes: list[str]) -> list[str]:
        cls = ClassificationConfig(tier="confidential", regimes=regimes)  # type: ignore[arg-type]
        cfg = config.model_copy(update={"retention": retention, "classification": cls})
        return [f.code for f in _retention_findings(cfg, "p", "p.yaml")]

    assert codes(None, ["gdpr"]) == ["retention_required"]
    assert codes(None, []) == []
    assert codes(RetentionConfig(raw="14d"), ["gdpr"]) == []
    assert codes(RetentionConfig(raw="719h"), ["gdpr"]) == []
    assert codes(RetentionConfig(raw="30d"), ["gdpr"]) == ["retention_too_long"]
    assert codes(RetentionConfig(raw="720h"), ["gdpr"]) == ["retention_too_long"]


def test_tags_masking_cannot_follow_are_check_errors():
    schema = {
        "type": "object",
        "$defs": {"email": {"type": "string", "x-det-pii": "direct"}},
        "properties": {
            "contact": {"$ref": "#/$defs/email"},
            "tags": {"type": "object", "additionalProperties": {"x-det-pii": "quasi"}},
            "phone": {"type": "string", "x-det-pii": "direct"},
        },
    }
    assert unenforced_pii(schema) == ["/$defs/email", "/properties/tags/additionalProperties"]
    (finding,) = _pii_findings(schema, None, "p", "s.yaml")
    assert finding.code == "pii_unenforced" and "/$defs/email" in finding.detail


def test_composition_branch_tag_is_found():
    schema = {
        "type": "object",
        "properties": {
            "contact": {"anyOf": [{"type": "null"}, {"type": "string", "x-det-pii": "direct"}]},
            "alt": {
                "oneOf": [{"type": "string", "x-det-pii": {"category": "quasi", "suggested": True}}]
            },
        },
    }
    assert pii_paths(schema) == {("contact",): "direct", ("alt",): "quasi"}
    assert suggested_paths(schema) == ["alt"]


def _write_pipe(tmp_path: Path, schema: dict | str) -> Path:
    schema_rel = "schemas/demo/things/things.schema.yaml"
    (tmp_path / schema_rel).parent.mkdir(parents=True)
    text = schema if isinstance(schema, str) else yaml.safe_dump(schema)
    (tmp_path / schema_rel).write_text(text, encoding="utf-8")
    pipe = tmp_path / "configs/pipelines/demo/things.yaml"
    pipe.parent.mkdir(parents=True)
    pipe.write_text(
        yaml.safe_dump(
            {
                "name": "demo.things",
                "source": {"type": "demo.things"},
                "schema": schema_rel,
                "destination": {"type": "filesystem", "path": "./lake"},
                "dbt": {"silver": {"unique_key": ["id"]}},
            }
        ),
        encoding="utf-8",
    )
    return pipe


def test_scaffold_refuses_unconfirmed_suggestions(tmp_path: Path):
    schema = _schema()
    suggest_pii(schema, RECORDS)
    pipe = _write_pipe(tmp_path, schema)
    with pytest.raises(DetContractError, match="suggested x-det-pii"):
        scaffold_dbt(load_pipeline_config(pipe), project_root=tmp_path, dry_run=True)


def test_schema_from_sample_dry_run_returns_suggestions(tmp_path: Path):
    out = schema_from_sample_dry_run(
        records=RECORDS, schema_out="schemas/demo/demo.schema.yaml", root=tmp_path
    )
    paths = {s["path"] for s in out["pii_suggestions"]}
    assert {"contact", "card", "seen_from", "customer.zip_code"} <= paths
    assert "suggested: true" in out["yaml"]
    assert "alice" not in json.dumps(out)


def test_redraft_carries_tags_from_pipeline_schema_not_draft_path(tmp_path: Path):
    live = _schema()
    live["properties"]["notes"]["x-det-pii"] = {"category": "special"}
    _write_pipe(tmp_path, live)
    out = schema_from_sample_dry_run(
        pipeline="demo.things", records=RECORDS, schema_out="schemas/draft.yaml", root=tmp_path
    )
    assert {"path": "notes", "category": "special", "reason": "existing"} in out["pii_suggestions"]


def test_unreadable_existing_schema_warning_hides_source_text(tmp_path: Path):
    _write_pipe(tmp_path, "type: object\nnotes: [alice@example.com\n")
    out = schema_from_sample_dry_run(pipeline="demo.things", records=RECORDS, root=tmp_path)
    (warning,) = [w for w in out["warnings"] if "unreadable" in w]
    assert "alice" not in warning and "line" in warning


def _tags(marks: dict[str, bool], tagged: dict[str, str]) -> tuple[dict[str, str], list[str]]:
    """Tags of a record with an address and a list of people, after *marks*."""

    def group(*names: str) -> dict:
        return {"type": "object", "properties": {name: {"type": "string"} for name in names}}

    new = {"properties": {"address": group("city", "street"), "uni": {"type": "string"}}}
    new["properties"]["address"]["properties"]["geo"] = group("lat", "lng")
    new["properties"]["People"] = {"type": "array", "items": group("fullName", "team")}
    nodes = {".".join(path): node for path, node in iter_props(new)}
    for name, category in tagged.items():
        nodes[name]["x-det-pii"] = category
    lost = apply_marks(new, {tuple(name.split(".")): said for name, said in marks.items()})
    return {".".join(p): c for p, c in pii_paths(new).items()}, [".".join(p) for p in lost]


@pytest.mark.parametrize(
    ("marks", "tagged", "left"),
    [
        ({"uni": True}, {}, {"uni": "personal"}),
        ({"uni": True}, {"uni": "direct"}, {"uni": "direct"}),
        ({"uni": False}, {"uni": "direct"}, {}),
        # One field of a marked group: the rest stays marked.
        (
            {"address.city": False},
            {"address": "location"},
            {"address.street": "location", "address.geo": "location"},
        ),
        (
            {"address.geo.lat": False},
            {"address": "location"},
            {
                "address.city": "location",
                "address.street": "location",
                "address.geo.lng": "location",
            },
        ),
        # A whole group, and one field of it that is personal after all.
        ({"address": False}, {"address.city": "location"}, {}),
        ({"address": False, "address.city": True}, {"address": "x"}, {"address.city": "personal"}),
        (
            {"address": True, "address.city": False},
            {},
            {"address.street": "personal", "address.geo": "personal"},
        ),
        # Tidy names, and items of a list.
        ({"people.full_name": False}, {"People": "direct"}, {"People.team": "direct"}),
        ({"people.full_name": True}, {}, {"People.fullName": "personal"}),
    ],
)
def test_a_persons_choice_corrects_the_tags(
    marks: dict[str, bool], tagged: dict[str, str], left: dict[str, str]
) -> None:
    assert _tags(marks, tagged) == (left, [])


def test_a_choice_that_fits_no_field_is_reported() -> None:
    assert _tags({"unii": True}, {"uni": "direct"}) == ({"uni": "direct"}, ["unii"])
