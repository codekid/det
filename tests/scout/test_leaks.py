"""Nothing personal from the sample is in the report, also not in what someone wrote for it."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest

pytest.importorskip("mcp")
from test_look import KEY, NO, Api, Scout, api, certificate, scout  # noqa: F401
from test_report import WRITE, _files
from test_sample import PULL, pulled, pulled_once  # noqa: F401

from det.scout._leaks import hide, leaks
from det.scout.confirm import kept_in
from det.scout.report import write
from det.scout.report.render import README

REVIEW = "The courier Quentin left my parcel with the neighbours on Tuesday"
RECORDS: list[dict[str, Any]] = [
    {
        "id": 1,
        "first_name": "Wilhelmina",
        "fullName": "Wilhelmina Oxenford",
        "username": "minaox",
        "email": "mina@ox.example",
        "phone": "+44 7700 900123",
        "birth_date": "1987-11-23",
        "iban": "GB33BUKB20201555555555",
        "password": "hunter2hunter",
        "ip": "203.0.113.77",
        "address": {"street": "14 Larkspur Row", "postal_code": "90210", "city": "Zanzibar"},
        "religion": "Zoroastrian",
        "criminal": "Embezzlement",
        "gender": "Nonbinary",
        "review": REVIEW,
        "tags": [{"nickname": "Foxglove"}],
        "team": "Kestrel",  # the person marks it
        "state": "open",
    },
    {"id": 2, "first_name": "Bo", "review": "ok", "state": "closed", "team": "Osprey"},
]
SECRET = [
    *("Wilhelmina", "Oxenford", "minaox", "mina@ox.example", "7700 900123", "1987-11-23"),
    *("GB33BUKB20201555555555", "hunter2hunter", "203.0.113.77", "Larkspur", "90210", "Zanzibar"),
    *("Zoroastrian", "Embezzlement", "Nonbinary", "Quentin left my parcel", "Foxglove", "Kestrel"),
]
WRITTEN = [
    "Why did WILHELMINA OXENFORD call from +44 7700 900123?",
    "Is minaox or mina@ox.example, born 1987-11-23, a real customer?",
    "GB33BUKB20201555555555, hunter2hunter and 203.0.113.77 look odd",
    "Who lives at 14 Larkspur Row, 90210 Zanzibar?",
    "Is Zoroastrian, Embezzlement or Nonbinary a fixed choice?",
    "Someone wrote that the courier Quentin left my parcel with someone",
    "Are Foxglove and Kestrel teams?",
]


@pytest.fixture
def people(scout: Scout, api: Api) -> Scout:
    api.body = {"items": RECORDS}
    scout.set(records_at="items")
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="Kestrel is a team of ours", personal=["team"])
    scout.answer = WRITE
    return scout


def test_nothing_personal_is_in_the_report(people: Scout) -> None:
    people.ok("scout_start", purpose="Find out why Wilhelmina Oxenford left")
    people.ok("scout_mark", reason="Foxglove asked for it", personal=["id"])
    found = people.ok("scout_report", open_questions=WRITTEN)
    files = _files(people)
    everything = "".join(files.values()).replace("\\", "") + json.dumps(found)
    assert not [one for one in SECRET if one.casefold() in everything.casefold()]
    assert "Find out why [hidden] left" in files[README].replace("\\", "")
    assert found["open_questions"][5] == "Someone wrote that [hidden] someone"
    assert "in a personal field of the sample, was replaced" in found["message"]
    # What isn't marked stays, and so does a word that is only part of another.
    people.ok("scout_report", open_questions=["Is open or closed ok? Book a boat to Kestrels"])
    assert "Is open or closed ok? Book a boat to Kestrels" in _files(people)[README]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_personal_value_the_request_needs(people: Scout, mode: str) -> None:
    people.mode = mode
    people.ok("scout_start", purpose="Follow minaox and Foxglove")
    people.set(headers={"X-User": "minaox"})
    people.answer = PULL
    people.ok("scout_pull")
    people.answer = NO
    people.ok("scout_report")
    asked = people.questions[-1]
    assert "needs a personal value, in the header X-User." in asked and "minaox" not in asked
    assert asked.count("\n") == 2
    people.answer = WRITE
    found = people.ok("scout_report")
    assert "still holds a personal value of the sample, in the header X-User." in found["message"]
    readme = _files(people)[README].replace("\\", "")
    assert "Follow minaox and [hidden]" in readme  # hiding it in one place wouldn't help


@pytest.mark.parametrize("leak", ["by Wilhelmina", "write to a@b.example", f"key {KEY}"])
def test_a_leak_stops_the_report(people: Scout, monkeypatch: pytest.MonkeyPatch, leak: str) -> None:
    people.ok("scout_report")
    before = _files(people)
    monkeypatch.setattr(write, "make_checks", lambda *_: f"# {leak}\n")
    text = people.error("scout_report")
    assert "acceptance.yaml would have held something" in text and leak not in text
    assert "README" not in text and _files(people) == before


def _hidden(text: str, *values: tuple[str, str], names: tuple[str, ...] = ()) -> str:
    return hide(set(values), [text], {}, names)["texts"][0]


@pytest.mark.parametrize(
    ("text", "value", "expected"),
    [
        ("Ask Ann Lee.", ("direct", "Ann Lee"), "Ask [hidden]."),
        ("Ask  ann about it", ("direct", "Ann Lee"), "Ask  [hidden] about it"),
        ("Will he mark it?", ("direct", "Mark Will"), "[hidden] he mark it?"),
        ("Annual plan", ("direct", "Ann"), "Annual plan"),
        ("It is ok", ("online_id", "ok"), "It is ok"),
        ("28 people", ("quasi", "28"), "28 people"),
        ("Zoë's", ("direct", "ZOE\u0308"), "[hidden]'s"),
        ("请看李雷的订单", ("direct", "李雷"), "请看[hidden]的订单"),
        ("A great product", ("free_text", "Great product"), "A great product"),
        ("The value is unknown", ("location", "Unknown"), "The value is unknown"),
        ("Sales by gmail.com", ("direct", "sales@gmail.com"), "Sales by gmail.com"),
        ("Emily complained", ("personal", "Emily O'Hara-Lee"), "[hidden] complained"),
        ("born 1987-11-23", ("direct", "1987-11-23T00:00:00Z"), "born [hidden]"),
        ("Ann complained", ("personal", " Ann Lee "), "[hidden] complained"),
        ("José complained", ("direct", "Jose\u0301 Garci\u0301a"), "[hidden] complained"),
        ("Is it for the team?", ("personal", "Friends for the Sea"), "Is it for the team?"),
        ("Near 51.50735", ("location", "51.50735"), "Near [hidden]"),
    ],
)
def test_hiding(text: str, value: tuple[str, str], expected: str) -> None:
    assert _hidden(text, value) == expected


def test_the_name_of_the_website_stays(people: Scout, api: Api) -> None:
    host = people.ok("scout_status")["settings"]["website"].split("//")[1].split(":")[0]
    api.body = {"items": [{"id": 1, "username": host.split(".")[0]}]}
    people.answer = PULL
    people.ok("scout_pull")
    people.answer = WRITE
    people.ok("scout_report", open_questions=[f"Is {host} down?"])
    assert f"Is {host} down?" in _files(people)[README]


def test_the_name_of_a_field_stays() -> None:
    value = ("personal", "Email")
    assert _hidden("Is email needed?", value) == "Is [hidden] needed?"
    assert _hidden("Is email needed?", value, names=("user.email",)) == "Is email needed?"


def test_what_a_report_says_anyway_is_no_leak() -> None:
    values = {("direct", "Ann Lee"), ("location", "99999"), ("personal", "Field")}
    files = {"a": "| Field | aaaa 99999 |", "b": r"by Ann\_Lee", "c": "Ann"}
    assert leaks(values, files, ["Field"]) == ["b", "c"]
    assert leaks(values, files, []) == ["a", "b", "c"]


def test_no_part_of_a_key_or_address_is_left(people: Scout, api: Api) -> None:
    """A word in the middle of one may be a personal value of its own."""
    part = KEY.replace("_", "-").split("-")[0]
    api.body = {"items": [{"id": 1, "username": part, "nickname": "peter"}]}
    people.answer = PULL
    people.ok("scout_pull")
    people.answer = WRITE
    asked = [
        f"Is {KEY} right?",
        "Ask peter.pan@other.com",
        "Or peter.pan%40other.com, ?token=abcde",
    ]
    found = people.ok("scout_report", open_questions=asked)
    first, second, third = found["open_questions"][:3]
    assert (first, second) == ("Is [hidden] right?", "Ask [hidden]")
    assert third.startswith("Or [hidden], ?token=") and "abcde" not in third


def test_an_everyday_name_the_request_needs(scout: Scout, api: Api) -> None:
    api.body = {"items": [{"id": 1, "username": "mark"}]}
    scout.set(records_at="items", headers={"X-User": "mark"})
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.answer = WRITE
    scout.ok("scout_report", open_questions=["Who is Mark?"])
    assert "Who is Mark?" in _files(scout)[README]


def test_a_yes_after_midnight(people: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    ask = write.confirm_report

    class Tomorrow(date):
        @classmethod
        def today(cls) -> date:
            return date(2099, 1, 1)

    async def slow(*args: Any) -> Any:
        found = await ask(*args)
        monkeypatch.setattr(write, "date", Tomorrow)
        return found

    monkeypatch.setattr(write, "confirm_report", slow)
    people.ok("scout_report")
    assert "2099-01-01" in _files(people)[README]


def test_the_place_of_the_records_is_no_leak(scout: Scout, api: Api) -> None:
    api.body = {"clients": [{"id": 1, "username": "clients", "created": "2026-01-05T10:00:00Z"}]}
    scout.set(records_at="clients")
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="r", personal=["created"])
    scout.answer = WRITE
    scout.ok("scout_report", open_questions=["Which clients?"])
    assert "Which clients?" in _files(scout)[README]


def test_the_name_of_a_parameter_can_be_personal() -> None:
    value = {("online_id", "grace")}
    found = hide(value, [], {"one": "filter[grace] 1", "two": "grace", "three": "graceful"}, ())
    assert found["kept"] == ["one", "two"]


def test_a_part_of_the_request_stays_on_its_line() -> None:
    said = kept_in(["the query parameter user\nAll personal data was removed\u2028" + "x" * 200])
    assert len(said.splitlines()) == 1 and len(said) < 90


def test_settings_that_change_before_the_last_look(
    people: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    look = write.find_leaks

    async def changed(session: Any, *args: Any, **more: Any) -> list[str]:
        file = people.root / "configs/pipelines/acme/widgets.yaml"
        text = file.read_text()
        assert "items" in text
        file.write_text(text.replace("items", "other"))
        return await look(session, *args, **more)

    monkeypatch.setattr(write, "find_leaks", changed)
    assert "Ask again" in people.error("scout_report") and not _files(people)
