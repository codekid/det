"""The format of source-spec.yaml, and filling it in from a session."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import anyio
import pytest
import yaml
from jsonschema import Draft202012Validator
from pydantic import ValidationError

pytest.importorskip("mcp")
from test_look import KEY, SOURCE, Api, Scout, api, certificate, scout  # noqa: F401
from test_sample import PULL, pulled, pulled_once  # noqa: F401

from det.scout.report.build import fill_in, source_spec
from det.scout.report.spec import SourceSpec, json_schema, to_yaml
from det.scout.settings import Settings, from_config, to_config
from det.scout.workspace import resolve_workspace

PUBLISHED = Path(__file__).resolve().parents[2] / "docs/source-spec.schema.json"
SETTINGS: dict[str, Any] = {
    "website": "https://api.acme.com/",
    "path": "/v1/widgets",
    "key_name": None,
    "records_at": None,
    "paging": {"how": "single_page"},
}
FOUND: dict[str, Any] = {
    "sample": {"records": 3, "names_left_out": 0},
    "fields": [
        {"path": "id", "column": "id", "types": ["integer"], "always_present": True}
        | {"unique": True}
    ],
    "masking": [],
}


def _filled(found: dict[str, Any] | None = None, **settings: Any) -> dict[str, Any]:
    """A spec from settings as ``scout_set`` takes them, checked against the published schema."""
    saved = from_config(to_config(Settings(**{**SETTINGS, **settings})))
    return _written(fill_in(SOURCE, "why", saved, FOUND if found is None else found))


def _written(spec: SourceSpec) -> dict[str, Any]:
    doc = yaml.safe_load(to_yaml(spec))
    Draft202012Validator(json.loads(PUBLISHED.read_text())).validate(doc)
    assert SourceSpec(**doc) == spec
    return doc


def _session_spec() -> dict[str, Any]:
    return _written(anyio.run(source_spec, resolve_workspace(), SOURCE))


def test_the_published_schema_is_up_to_date() -> None:
    Draft202012Validator.check_schema(json_schema())
    assert json.loads(PUBLISHED.read_text()) == json_schema(), (
        "run: python -m det.scout.report.spec > docs/source-spec.schema.json"
    )


def test_everything_known() -> None:
    doc = _filled()
    assert doc["unknown"] == [] and doc["spec_version"] == 1
    assert doc["auth"] == {"type": "none"} and doc["records"] == {"at": None}
    assert doc["requests"][0]["url"] == "https://api.acme.com/v1/widgets"
    assert "max_pages" not in json.dumps(doc)


@pytest.mark.parametrize(
    ("saved", "written"),
    [
        ({"how": "single_page"}, {"type": "single_page"}),
        ({"how": "header_link"}, {"type": "link_header"}),
        ({"how": "json_link", "next_at": "a.b"}, {"type": "next_url", "next_at": "a.b"}),
        (
            {"how": "cursor", "next_at": "a.b", "param": "after"},
            {"type": "cursor", "next_at": "a.b", "param": "after"},
        ),
        (
            {"how": "offset", "param": "skip", "size_param": "limit", "page_size": 30},
            {
                "type": "offset",
                "offset_param": "skip",
                "size_param": "limit",
                "page_size": 30,
                "total_at": None,
            },
        ),
        (
            {"how": "page_number", "param": "page", "first_page": 1, "total_at": "pages"},
            {"type": "page_number", "param": "page", "first_page": 1, "total_at": "pages"},
        ),
    ],
)
def test_each_kind_of_paging(saved: dict[str, Any], written: dict[str, Any]) -> None:
    doc = _filled(paging=saved)
    assert doc["requests"][0]["paging"] == written and "paging" not in doc["unknown"]


def test_paging_that_isnt_known() -> None:
    doc = _filled(paging={"how": "auto"})
    assert doc["requests"][0]["paging"] is None and doc["unknown"] == ["paging"]
    by_hand = {**SETTINGS, "paging": {"how": "offset", "param": "skip"}}
    assert fill_in(SOURCE, None, by_hand, FOUND).unknown == ["paging"]


def test_a_request_with_a_key_dates_and_values() -> None:
    doc = _filled(
        key_name="ACME_API_KEY",
        path="/v1/{team}/widgets",
        path_values={"team": "blue"},
        query={"state": "open"},
        headers={"X-Version": "2"},
        date_filter={"start": "since", "format": "iso"},
    )
    assert doc["auth"] == {"type": "bearer"} and "ACME_API_KEY" not in json.dumps(doc)
    request = doc["requests"][0]
    assert request["url"].endswith("/v1/{team}/widgets")
    assert request["path_values"] == {"team": "blue"} and request["query"] == {"state": "open"}
    assert request["headers"] == {"X-Version": "2"}
    assert request["dates"] == {"start_param": "since", "end_param": None, "format": "date-time"}


def test_nothing_known_yet() -> None:
    spec = fill_in(SOURCE, None, {}, {})
    assert spec.unknown == ["auth", "requests", "records", "sample", "fields"]
    _written(spec)


def test_a_source_with_its_own_code_has_unknown_requests() -> None:
    spec = fill_in(SOURCE, "why", SETTINGS, FOUND, own_code=True)
    assert spec.unknown == ["auth", "requests", "records"] and spec.fields and spec.sample
    _written(spec)


def test_a_mistake_is_refused_but_readers_may_be_older() -> None:
    doc = _filled()
    with pytest.raises(ValidationError, match="fieldz"):
        SourceSpec(**{**doc, "fieldz": []})
    with pytest.raises(ValidationError, match="spec_version"):
        SourceSpec(**{**doc, "spec_version": 2})
    with pytest.raises(ValidationError, match="unknown must name auth"):
        SourceSpec(**{**doc, "auth": None})
    schema = Draft202012Validator(json_schema())
    assert schema.is_valid({**doc, "added_later": 1})
    assert not schema.is_valid({**doc, "spec_version": 2})


def test_the_spec_of_a_pulled_source(pulled: Scout) -> None:
    before = pulled.files()
    doc = _session_spec()
    assert pulled.files() == before and not pulled.questions
    assert doc["source"] == {"name": SOURCE, "purpose": "Weekly widget counts"}
    assert doc["auth"] == {"type": "bearer"} and doc["records"] == {"at": "items"}
    assert doc["sample"] == {"records": 4, "names_left_out": 0} and doc["unknown"] == ["paging"]
    dates = {"start_param": "since", "end_param": "until", "format": "date"}
    assert doc["requests"][0]["dates"] == dates
    fields = {one["path"]: one for one in doc["fields"]}
    assert fields["id"] == {
        "path": "id",
        "column": "id",
        "types": ["integer"],
        "always_present": True,
        "unique": True,
    }
    assert [name for name, one in fields.items() if one["unique"]] == ["id", "note", "email"]
    assert fields["price"]["types"] == ["integer", "string"]
    # null in one record, missing from another, and in a group that was null
    assert not any(fields[name]["always_present"] for name in ("state", "old", "owner.city"))
    assert fields["owner.city"]["column"] == "owner__city" and "owner" not in fields
    assert fields["tags"]["types"] == ["array"]
    assert fields["tags[].label"]["column"] is None
    assert doc["masking"] == [
        {"path": name, "category": category, "rule": None, "confirmed": False}
        for name, category in (("email", "direct"), ("owner.login", "online_id"))
    ]
    text = json.dumps(doc)
    assert not any(value in text for value in (KEY, "jane", "Oslo", "vermilion", "ACME_API_KEY"))


def test_other_settings_than_the_samples(pulled: Scout) -> None:
    pulled.set(records_at="other")
    doc = _session_spec()
    assert {"sample", "fields"} <= set(doc["unknown"]) and doc["fields"] == []


def test_where_the_records_are_isnt_claimed_from_other_samples() -> None:
    settings = {name: value for name, value in SETTINGS.items() if name != "records_at"}
    other = {"credentials": [], "other_settings": 1}  # what the worker says then
    spec = fill_in(SOURCE, "why", settings, other)
    assert spec.records is None and "records" in spec.unknown
    assert fill_in(SOURCE, "why", settings, FOUND).unknown == []


def test_settings_written_by_hand() -> None:
    by_hand = {
        **SETTINGS,
        "path_values": {"id": 5},
        "headers": {"X-Version": 2},
        "query": {"day": date(2026, 1, 31), "id": [1, 2], "all": True, "odd": {"a": 1}},
        "date_filter": {"end": "until"},
        "paging": {"how": "offset", "param": 1, "size_param": "limit", "page_size": "many"},
    }
    doc = _written(fill_in(SOURCE, "why", by_hand, FOUND))
    request = doc["requests"][0]
    assert request["path_values"] == {"id": "5"} and request["headers"] == {"X-Version": "2"}
    assert request["query"] == {"day": "2026-01-31", "id": [1, 2], "all": "True"}
    assert doc["unknown"] == ["query", "dates", "paging"]


def test_names_are_the_apis_own(scout: Scout, api: Api) -> None:
    api.body = {
        "items": [
            {
                "userId": 1,
                "firstName": "Ann",
                "price": 1,
                "byMail": {"jane@example.com": 1, KEY: 1},
                "lines": [{"unitPrice": 1.5}, {}],
                "homeAddress": {"street": "x"},
                "none": None,
            },
            {"userId": 2, "firstName": "Bo", "price": 1.5, "lines": [], "homeAddress": {}},
        ]
    }
    scout.set(records_at="items", field_names="original")
    scout.answer = PULL
    pull = scout.ok("scout_pull")
    assert "2 records" in pull["message"], pull
    doc = _session_spec()
    fields = {one["path"]: one for one in doc["fields"]}
    assert fields["userId"]["column"] == "user_id"
    assert fields["price"]["types"] == ["number"]
    assert fields["none"] == {
        "path": "none",
        "column": "none",
        "types": [],
        "always_present": False,
        "unique": False,
    }
    assert fields["lines"]["always_present"] and not fields["lines[].unitPrice"]["always_present"]
    assert doc["sample"] == {"records": 2, "names_left_out": 2}
    assert "firstName" in [one["path"] for one in doc["masking"]]
    text = json.dumps(doc)
    assert KEY not in text and "example.com" not in text and "Ann" not in text
