"""scout_mark: what the person says is personal data, and asking before a field is less hidden."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest
import yaml

pytest.importorskip("mcp")
from mcp.types import ElicitResult
from test_look import NO, SOURCE, YES, Api, Scout, api, certificate, scout  # noqa: F401
from test_sample import PULL, SHOW, _session, pulled, pulled_once  # noqa: F401

from det.errors import DetConfigError, DetError
from det.scout import confirm, mark_tool
from det.scout import sample as sample_tool
from det.scout.journal import Journal
from det.scout.marks import load_marks, loosened, marks_file, parse_marks, tidy_name
from det.scout.report.build import source_spec
from det.scout.workspace import resolve_workspace

UNMARK = ElicitResult(action="accept", content={"answer": "Yes, not personal"})


def _mark(scout: Scout, **choice: list[str]) -> dict[str, Any]:
    return scout.ok("scout_mark", reason="they said so", **choice)


def _hidden(scout: Scout) -> list[str]:
    return scout.ok("scout_sample").get("never_shown", {}).get("fields", [])


def _undo(scout: Scout) -> dict[str, Any]:
    return scout.ok("scout_undo", step=scout.ok("scout_status")["can_undo"]["step"])


def test_a_new_mark_hides_at_once_and_asks_nothing(pulled: Scout) -> None:
    found = _mark(pulled, personal=["owner.city", "tags[].label"])
    assert not pulled.questions
    assert found["message"].startswith("owner.city, tags.label: personal,")
    assert found["marks"]["personal"] == ["owner.city", "tags.label"]
    seen = pulled.ok("scout_sample")
    assert seen["records"][0]["data"]["owner"]["city"] == "[redacted:personal]"
    assert "marks_not_found" not in json.dumps(seen)
    text = pulled.error("scout_sample", real_values=["owner.city"])
    assert "never shows fields marked as personal" in text


def test_a_mark_ends_what_was_agreed_to(pulled: Scout) -> None:
    pulled.ok("scout_sample", real_values=["state"])
    _mark(pulled, personal=["state"])
    assert not confirm._may_see
    pulled.answer = UNMARK
    _mark(pulled, not_personal=["state"])
    pulled.answer = NO
    assert "said no" in pulled.ok("scout_sample", real_values=["state"])["message"]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_removing_a_mark_asks(pulled: Scout, mode: str) -> None:
    pulled.mode, pulled.answer = mode, NO
    before = pulled.files()
    found = _mark(pulled, not_personal=["email"])
    assert "said no" in found["message"] and pulled.files() == before
    assert pulled.questions == [
        "Stop hiding email as personal data?\n"
        f"From {SOURCE}, with everything inside. Scout took email for a name or contact detail.\n"
        "After a yes, the AI may ask you to show real values, and the report won't hide them."
    ]
    assert "email" in _hidden(pulled)
    pulled.answer = UNMARK
    found = _mark(pulled, not_personal=["email"])
    assert found["marks"]["not_personal"] == ["email"] and len(pulled.questions) == 2
    # Nothing is shown yet, and an address in the text still isn't after another yes.
    assert _hidden(pulled) == ["owner.login"]
    assert pulled.ok("scout_sample")["records"][0]["data"]["email"] == "aaaa9@aaaaaaa.aaa"
    pulled.answer = SHOW
    shown = pulled.ok("scout_sample", real_values=["email"])
    assert shown["records"][0]["data"]["email"] == "[redacted:suspected]"
    _mark(pulled, not_personal=["email"])  # nothing left to ask
    assert len(pulled.questions) == 3


def test_a_no_keeps_the_new_marks(pulled: Scout) -> None:
    pulled.answer = NO
    found = _mark(pulled, personal=["info"], not_personal=["email"])
    assert found["message"].startswith("info: personal,")
    assert "said no" in found["message"]
    assert load_marks(pulled.root, SOURCE) == {("info",): True}
    [entry] = [e for e in Journal(_session()).entries() if e.kind == "pii"]
    assert entry.by == "user" and entry.reason == "they said so"


def test_undo_asks_only_if_something_would_be_less_hidden(pulled: Scout) -> None:
    _mark(pulled, personal=["info"])
    pulled.answer = NO
    assert "nothing was undone" in _undo(pulled)["message"]
    assert pulled.questions[-1].startswith("Stop hiding info as personal data?")
    pulled.answer = UNMARK
    assert _undo(pulled)["message"].startswith("Undid: Marked info as personal")
    assert "info" not in _hidden(pulled)
    _mark(pulled, not_personal=["email"])
    asked = len(pulled.questions)
    _undo(pulled)  # hides more
    assert len(pulled.questions) == asked and "email" in _hidden(pulled)


def test_a_yes_only_counts_for_the_fields_in_the_question(pulled: Scout) -> None:
    session = _session()

    class Second:
        input_responses = {"marks": UNMARK}
        request_state = "ticket"

    asked = ((("info",),), (("info",),))
    confirm._shown["ticket"] = (confirm._UNMARK, session, asked, float("inf"))
    with pytest.raises(confirm.ScoutRunError, match="already answered"):
        anyio.run(confirm.may_unmark, session, Second(), [("email",)], [("email",)], "")


def test_one_field_of_a_marked_group(pulled: Scout) -> None:
    _mark(pulled, personal=["owner"])
    pulled.answer = UNMARK
    _mark(pulled, not_personal=["owner.city"])
    data = pulled.ok("scout_sample")["records"][0]["data"]
    assert data["owner"] == {"login": "[redacted:online_id]", "city": "aaaa"}


def test_a_choice_survives_a_pull_and_a_reset(scout: Scout, api: Api) -> None:
    api.body = {"items": [{"id": 1, "userId": 7, "email": "a@b.example", "uni": "x"}]}
    scout.set(records_at="items")
    scout.answer = UNMARK
    # Before anything was pulled: the names can't be checked yet.
    _mark(scout, personal=["userId", "univ"], not_personal=["email"])
    scout.answer = YES
    seen = scout.ok("scout_preview")
    assert seen["marks_not_found"] == ["univ"] and "about univ fits no field" in seen["next_step"]
    assert "1 field may hold personal data" in seen["message"]
    scout.answer = PULL
    assert "Pulled a sample" in scout.ok("scout_pull")["message"]
    assert _hidden(scout) == ["user_id"]
    [schema] = (scout.root / "schemas").rglob("*.schema.yaml")
    props = yaml.safe_load(schema.read_text())["properties"]
    assert props["user_id"]["x-det-pii"] == {"category": "personal"}
    assert "x-det-pii" not in props["email"]
    assert "about univ fits no field" in scout.ok("scout_sample")["next_step"]
    scout.answer = ElicitResult(action="accept", content={"answer": "Yes, delete it"})
    scout.ok("scout_reset")
    assert scout.ok("scout_status")["marks"]["personal"] == ["univ", "user_id"]


def test_free_text_is_hidden_until_the_person_says_otherwise(scout: Scout, api: Api) -> None:
    about = "A red mug that number {} of our potters made by hand"
    rows = [
        {"id": n, "about": about.format(n), "reviews": [{"comment": "Ask Ann"}], "size": "big"}
        for n in range(4)
    ]
    api.body = {"items": rows}
    scout.set(records_at="items")
    scout.answer = YES
    assert "2 fields may hold personal data" in scout.ok("scout_preview")["message"]
    scout.answer = PULL
    assert "2 fields are marked as personal" in scout.ok("scout_pull")["message"]
    assert sorted(_hidden(scout)) == ["about", "reviews.comment"]
    asked = len(scout.questions)
    assert "marked as personal" in scout.error("scout_sample", real_values=["about"])
    assert len(scout.questions) == asked
    scout.answer = UNMARK
    _mark(scout, not_personal=["about"])
    assert "Scout took about for free text, which can mention anyone." in scout.questions[-1]
    scout.answer = PULL
    scout.ok("scout_pull")  # makes the guesses again
    scout.answer = SHOW
    [first, *_] = scout.ok("scout_sample", real_values=["about"])["records"]
    assert first["data"]["about"] == about.format(0)
    assert first["data"]["reviews"] == [{"comment": "[redacted:free_text]"}]
    spec = anyio.run(source_spec, resolve_workspace(), SOURCE)
    masks = [(m.path, m.category, m.confirmed) for m in spec.masking]
    assert masks == [("reviews[].comment", "free_text", False)]


def test_a_number_of_comments_is_not_called_free_text(scout: Scout, api: Api) -> None:
    api.body = {"items": [{"id": 1, "comments": 5}]}
    scout.set(records_at="items")
    scout.answer = NO
    _mark(scout, not_personal=["comments"])  # nothing was pulled, so its name is all there is
    assert "Scout took comments for free text" in scout.questions[-1]
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.answer = NO
    _mark(scout, not_personal=["comments"])
    assert "Stop hiding comments" in scout.questions[-1]
    assert "free text" not in scout.questions[-1]


def test_the_spec_says_what_was_confirmed(pulled: Scout) -> None:
    pulled.answer = UNMARK
    _mark(pulled, personal=["email", "owner.city"], not_personal=["owner.login"])
    spec = anyio.run(source_spec, resolve_workspace(), SOURCE)
    assert [(m.path, m.category, m.confirmed) for m in spec.masking] == [
        ("email", "direct", True),
        ("owner.city", "personal", True),
    ]


def test_the_spec_lists_a_confirmed_field_of_a_guessed_group(scout: Scout, api: Api) -> None:
    api.body = {"items": [{"id": 1, "address": {"city": "Oslo", "unit": "Q"}}]}
    scout.set(records_at="items")
    scout.answer = PULL
    scout.ok("scout_pull")
    _mark(scout, personal=["address.city"])
    spec = anyio.run(source_spec, resolve_workspace(), SOURCE)
    assert [(m.path, m.category, m.confirmed) for m in spec.masking] == [
        ("address", "location", False),
        ("address.city", "location", True),
    ]


@pytest.mark.parametrize(
    ("choice", "error"),
    [
        ({}, "at least one field"),
        ({"personal": ["a"], "not_personal": ["A"]}, "both personal and not personal"),
        ({"personal": ["jane@example.com"]}, "Give each field's name"),
        ({"not_personal": ["a..b"]}, "Give each field's name"),
        ({"not_personal": [f"f{'abcdefghijk'[n]}" for n in range(11)]}, "at most 10"),
    ],
)
def test_what_cant_be_saved(scout: Scout, choice: dict[str, list[str]], error: str) -> None:
    before = scout.files()
    assert error in scout.error("scout_mark", reason="r", **choice)
    assert scout.files() == before and not scout.questions


def test_a_damaged_file_stops_everything(pulled: Scout) -> None:
    _mark(pulled, personal=["info"])
    (pulled.root / marks_file(SOURCE)).write_text("marks: {note: maybe}\n")
    assert "can't be read" in pulled.error("scout_sample")
    (pulled.root / marks_file(SOURCE)).write_bytes(b"marks: {note: true} # \xff")
    assert "can't be read" in pulled.ok("scout_status")["marks"]["problem"]
    bad = ("marks: [a]", "- a", "marks: {1: true}", "marks: {", "marks: false", "marks: []")
    for text in (*bad, "marks:", "marks: null", "marks: 0", "false", "mark: {note: true}"):
        with pytest.raises(DetConfigError):
            parse_marks(text)
    assert parse_marks("") == parse_marks("marks: {}") == {}


def test_a_damaged_file_doesnt_hide_that_a_setting_was_saved(scout: Scout) -> None:
    _mark(scout, personal=["info"])
    (scout.root / marks_file(SOURCE)).write_text("marks: {note: maybe}\n")
    scout.set(records_at="items")
    found = scout.ok("scout_status")
    assert found["settings"]["records_at"] == "items"
    assert "can't be read" in found["marks"]["problem"]


def test_a_group_without_one_of_its_fields(pulled: Scout) -> None:
    _mark(pulled, personal=["owner.city"])
    pulled.answer = UNMARK
    found = _mark(pulled, personal=["owner.city"], not_personal=["owner"])
    assert found["marks"] == {"personal": ["owner.city"], "not_personal": ["owner"]}
    # It says what is hidden inside, but not what stays hidden.
    assert "Scout took owner.login for an online account" in pulled.questions[-1]
    assert "city" not in pulled.questions[-1]
    assert _hidden(pulled) == ["email", "owner.city"]
    assert Journal(_session()).entries()[-1].summary == "Marked owner as not personal"
    _mark(pulled, personal=["owner.city"], not_personal=["owner"])
    assert len(pulled.questions) == 1
    # And later that one too, which the person is reminded of.
    _mark(pulled, not_personal=["owner"])
    assert "You marked owner.city." in pulled.questions[-1] and len(pulled.questions) == 2
    assert Journal(_session()).entries()[-1].summary == "Marked owner as not personal"
    assert _hidden(pulled) == ["email"]


def test_marks_made_at_the_same_time_are_all_kept(scout: Scout) -> None:
    names = [f"field_{letter}" for letter in "abcd"]
    session = _session()

    async def together() -> None:
        async with anyio.create_task_group() as group:
            for name in names:
                choice = {(name,): True}
                group.start_soon(
                    anyio.to_thread.run_sync, mark_tool._save, session, choice, choice, "r"
                )

    anyio.run(together)
    assert load_marks(scout.root, SOURCE) == {(name,): True for name in names}


def test_a_mark_made_while_asking_isnt_lost(pulled: Scout) -> None:
    _mark(pulled, personal=["owner.city"])
    choice = {("owner",): False}
    with pytest.raises(DetError, match="changed at the same time"):
        mark_tool._save(_session(), choice, choice, "r", agreed=[("owner",)])
    assert load_marks(pulled.root, SOURCE) == {("owner", "city"): True}


@pytest.mark.parametrize("agreed", [True, False])
def test_a_field_marked_while_a_sample_is_read(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch, agreed: bool
) -> None:
    pulled.answer = SHOW
    if agreed:
        pulled.ok("scout_sample", real_values=["state"])
    read, choice = sample_tool.read_samples, {("state",): True}

    async def slow(*args: Any, show: Any, **kwargs: Any) -> dict[str, Any]:
        found = await read(*args, show=show, **kwargs)
        if show:  # the real values were read, but not handed over yet
            mark_tool._save(_session(), choice, choice, "r")
        return found

    monkeypatch.setattr(sample_tool, "read_samples", slow)
    text = pulled.error("scout_sample", real_values=["state"])
    assert "never shows fields marked as personal" in text


def test_undoing_a_cleared_mark_ends_what_was_agreed_to(pulled: Scout) -> None:
    pulled.answer = UNMARK
    _mark(pulled, not_personal=["email"])
    pulled.answer = SHOW
    pulled.ok("scout_sample", real_values=["email"])
    assert confirm._may_see
    _undo(pulled)
    assert not confirm._may_see


def test_a_file_with_windows_line_endings(scout: Scout) -> None:
    _mark(scout, personal=["info"])
    file = scout.root / marks_file(SOURCE)
    file.write_bytes(file.read_bytes().replace(b"\n", b"\r\n"))
    _mark(scout, personal=["city"])
    assert load_marks(scout.root, SOURCE) == {("info",): True, ("city",): True}


def test_a_linked_folder_is_refused(scout: Scout, tmp_path: Path) -> None:
    folder, elsewhere = scout.root / "configs/personal", tmp_path / "elsewhere"
    elsewhere.mkdir()
    folder.rmdir()
    folder.symlink_to(elsewhere)
    assert "link" in scout.error("scout_mark", reason="r", personal=["info"])
    assert not list(elsewhere.iterdir())


def test_names_as_scout_shows_them() -> None:
    assert tidy_name("userInfoCom") == ("user_info_com",)
    assert tidy_name("lines[].unitPrice") == ("lines", "unit_price")


def test_what_counts_as_less_hidden() -> None:
    a, ab = ("a",), ("a", "b")
    assert loosened({a: True}, {}) == [a] and loosened({}, {a: False}) == [a]
    assert loosened({a: False}, {}) == [] == loosened({}, {a: True})
    assert loosened({a: False, ab: True}, {a: False}) == [ab]
    assert loosened({a: True}, {a: True, ab: False}) == [ab]
