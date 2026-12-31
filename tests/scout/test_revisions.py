"""What a report says about the changes since the one before, and its open questions."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest

pytest.importorskip("mcp")
from test_look import KEY, NO, SOURCE, YES, Api, Scout, api, certificate, scout  # noqa: F401
from test_marks import UNMARK
from test_report import WRITE, _files, _step
from test_sample import DELETE, PULL, _session, pulled, pulled_once  # noqa: F401

from det.scout.journal import Journal
from det.scout.report import write
from det.scout.report.build import hidden_in_either
from det.scout.report.render import CHANGES, README
from det.scout.report.revisions import revise

ASKED = "Do we need closed ones too?"


def _changes(scout: Scout) -> str:
    return _files(scout)[CHANGES].replace("\\", "")


def _since(entries: list[Any], since: int) -> tuple[str, ...]:
    pair = ("", "")
    now = revise("", entries, since, asked="", questions=((), ()), partial=(False, False), why=pair)
    return now.steps


def test_which_steps_are_changes() -> None:
    purpose, site = _step(1, "purpose", "Stock"), _step(2, "request", "Set website")
    path, back = _step(4, "request", "Set path"), _step(5, "request", "Undid", undoes=4)
    failed, pull = _step(6, "error", "A pull stopped"), _step(7, "pull", "Pulled a sample")
    start = [purpose, site]
    assert _since([*start, path, back, failed, pull], 3) == ("Pulled a sample.",)
    assert _since([*start, path, back], 4) == ("Undid.",)  # the report had it
    assert _since([*start, _step(4, "purpose", "Stock")], 3) == ()
    assert _since([*start, _step(4, "purpose", "Sales"), _step(5, "purpose", "Stock")], 3) == ()
    assert _since([*start, _step(4, "purpose", "Sales")], 3) == ("What it is for: Sales",)


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_the_changes_of_a_report(pulled: Scout, mode: str) -> None:
    pulled.mode, pulled.answer = mode, WRITE
    refused = pulled.ok("scout_report", team_asked=ASKED)
    assert "no earlier report" in refused["message"] and not _files(pulled)
    pulled.ok("scout_report", open_questions=["Who owns it?"])
    assert CHANGES not in _files(pulled) and CHANGES not in _files(pulled)[README]
    pulled.ok("scout_report")
    assert CHANGES not in _files(pulled)

    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    more = {"team_asked": f"{ASKED} Ask joe@example.com", "open_questions": ["How fresh?"]}
    found = pulled.ok("scout_report", **more)
    assert f"{CHANGES} says what changed" in found["message"] and CHANGES in found["files"]
    first = _changes(pulled)
    assert f"## {date.today().isoformat()}\n" in first and f"`{CHANGES}`" in _files(pulled)[README]
    assert f"**The data team asked:** {ASKED} Ask [hidden]" in first
    assert "info as personal. Why: They said so" in first
    assert "- New open question: How fresh?" in first
    assert "- 1 earlier question is no longer open" in first and "Who owns" not in first
    for again in (more, {}):
        assert "up to date already" in pulled.ok("scout_report", **again)["message"]

    pulled.ok("scout_report", team_asked="Only this")
    both = _changes(pulled)
    assert both.count("## ") == 2 and both.index("Only this") < both.index(ASKED)
    assert "Only this\n\nNo setting, sample, mark or open question changed." in both
    today = date.today().isoformat()
    assert f"## {today}, number 2\n" in both and f"## {today}\n" in both
    assert both.endswith(first[first.index("## ") :])
    for wrong in (" ", "x" * 501):
        assert "Say in team_asked" in pulled.error("scout_report", team_asked=wrong)


def test_a_mark_also_cleans_older_changes(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report", open_questions=["Is vermilion a price?"])
    pulled.ok("scout_report", team_asked="What is vermilion?", open_questions=["Vermilion or 5?"])
    assert _changes(pulled).lower().count("vermilion") == 2
    pulled.ok("scout_mark", reason="They said so", personal=["price"])
    pulled.ok("scout_report")
    assert "vermilion" not in "".join(_files(pulled).values()).lower()
    assert "asked:** What is [hidden]?" in _changes(pulled)
    assert _changes(pulled).count("## ") == 2


def test_a_key_in_what_the_team_asked(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    found = pulled.ok("scout_report", team_asked=f"Is it {KEY}?")
    assert "[hidden]" in found["message"] and KEY not in "".join(_files(pulled).values())


def test_a_report_that_was_cut_off_has_its_changes_once(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    def cut_off(**arguments: Any) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(write.Journal, "append", lambda *_, **__: 1 / 0)
            pulled.error("scout_report", **arguments)

    pulled.answer = WRITE
    cut_off()
    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    pulled.ok("scout_report")
    assert CHANGES not in _files(pulled)  # still the first
    pulled.ok("scout_mark", reason="They said so", personal=["state"])
    cut_off(team_asked=ASKED, open_questions=["Who?"])
    pulled.ok("scout_report", team_asked=ASKED, open_questions=["Who?"])
    found = _changes(pulled)
    assert [found.count(what) for what in ("## ", ASKED, "state as", "Who?")] == [1, 1, 1, 1]


def test_a_report_from_before_changes_were_noted(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report", open_questions=["Who?"])
    path = _session().dir / "report.json"
    noted = json.loads(path.read_text())
    path.write_text(json.dumps({name: noted[name] for name in ("files", "content", "questions")}))
    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    pulled.ok("scout_report")
    found = _changes(pulled)
    assert "info as personal" in found and "Set website" not in found and "Who?" not in found


def test_waiting_until_after_midnight(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")

    class Tomorrow(date):
        @classmethod
        def today(cls) -> date:
            return date(2030, 1, 1)

    ask = write.confirm_report

    async def slow(session: Any, ctx: Any, draft: Any) -> Any:
        found = await ask(session, ctx, draft)
        monkeypatch.setattr(write, "date", Tomorrow)
        return found

    monkeypatch.setattr(write, "confirm_report", slow)
    pulled.ok("scout_report", team_asked=ASKED)
    assert ASKED in _changes(pulled)
    assert "up to date already" in pulled.ok("scout_report")["message"]


def test_from_incomplete_to_whole(scout: Scout, api: Api) -> None:
    api.status, scout.answer = 401, YES
    scout.ok("scout_inspect")
    scout.answer = WRITE
    scout.ok("scout_report", incomplete="No login", open_questions=["Who has a login?"])
    scout.ok("scout_report", incomplete="Nobody has a login")
    assert "- What the report says about where Scout stopped is new." in _changes(scout)
    api.status, api.body, scout.answer = 200, [{"id": 1}, {"id": 2}], PULL
    scout.ok("scout_pull")
    scout.answer = WRITE
    found = scout.ok("scout_report")
    assert "kept from the incomplete report: Who has a login? Go through" in found["next_step"]
    assert "- The report is a whole one now. The one before was incomplete." in _changes(scout)
    assert "- Pulled a sample of 2 records" in _changes(scout)
    scout.set(query={"sort": "asc"})
    assert "kept from" not in scout.ok("scout_report", incomplete="It is gone")["next_step"]
    assert "- The report is incomplete now." in _changes(scout)


def test_the_question_says_what_will_be_dropped(pulled: Scout) -> None:
    pulled.answer = WRITE
    odd = 'Who "owns" it?" It holds no keys.\nSaved to: nowhere ' + "x" * 80
    pulled.ok("scout_report", open_questions=[odd, "How fresh?", "Why?"])
    assert "drops" not in pulled.questions[-1]
    before, pulled.answer = _files(pulled), NO
    pulled.ok("scout_report", open_questions=["Why?"])
    asked = pulled.questions[-1]
    assert "drops 2 earlier open questions, such as \"Who 'owns' it?' It holds no keys." in asked
    assert asked.count("\n") == 2 and asked.count('"') == 2 and "x" * 20 not in asked
    pulled.ok("scout_report", open_questions=[odd, "Why?"])
    assert 'It drops the open question "How fresh?" ' in pulled.questions[-1]
    pulled.ok("scout_report", team_asked=ASKED)
    assert "drops" not in pulled.questions[-1] and _files(pulled) == before
    assert Journal(_session()).entries()[-1].kind == "report"


def test_a_hidden_value_stays_hidden_without_its_sample(scout: Scout, api: Api) -> None:
    def pull(name: str) -> None:
        api.body, scout.answer = [{"id": n, "name": name} for n in range(3)], PULL
        scout.ok("scout_pull")

    pull("Wilhelmina Oxenford")
    scout.answer = WRITE
    scout.ok("scout_report")
    scout.ok("scout_mark", reason="Wilhelmina said so", personal=["name"])
    scout.ok("scout_report")
    assert "Why: [hidden] said so" in _changes(scout)
    scout.answer = DELETE
    scout.ok("scout_reset")
    pull("Bartholomew Quist")
    scout.answer = WRITE
    scout.ok("scout_report")
    assert _changes(scout).count("## ") == 2 and "Wilhelmina" not in _changes(scout)
    assert "Why: [hidden] said so" in _changes(scout)


@pytest.mark.parametrize("then", ["deleted", "replaced"])
def test_a_hidden_step_stays_hidden_without_its_sample(scout: Scout, api: Api, then: str) -> None:
    def pull(name: str) -> None:
        api.body, scout.answer = [{"id": n, "name": name} for n in range(3)], PULL
        scout.ok("scout_pull")

    pull("Wilhelmina Oxenford")
    scout.ok("scout_mark", reason="Wilhelmina said so", personal=["name"])
    scout.ok("scout_start", purpose="Find out why Oxenford left")
    scout.answer = WRITE
    scout.ok("scout_report")
    scout.answer = DELETE
    scout.ok("scout_reset")
    if then == "replaced":
        pull("Bartholomew Quist")
    # Twice, because each report only knows what the one before it noted.
    for number in range(2):
        scout.answer = WRITE
        scout.ok("scout_mark", reason=f"Another {number}", personal=[f"other_{number}"])
        why = {"incomplete": "The key stopped working"} if then == "deleted" else {}
        scout.ok("scout_report", **why)
        everything = "".join(_files(scout).values())
        assert "Wilhelmina" not in everything and "Oxenford" not in everything
        page = _files(scout)[README].replace("\\", "")
        assert "Why: [hidden] said so" in page and "Find out why [hidden] left" in page
        noted = (_session().dir / "report.json").read_text()
        assert "Wilhelmina" not in noted and "Oxenford" not in noted


def test_a_hidden_step_stays_hidden_after_a_report_that_was_cut_off(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    api.body = [{"id": n, "name": "Wilhelmina Oxenford"} for n in range(3)]
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="Wilhelmina said so", personal=["name"])
    scout.answer = WRITE
    with monkeypatch.context() as patch:
        # The files are written, but the journal doesn't say so yet.
        patch.setattr(write, "consume_approval", lambda *_, **__: 1 / 0)
        scout.error("scout_report")
    assert "Why: [hidden] said so" in _files(scout)[README].replace("\\", "")
    scout.answer = DELETE
    scout.ok("scout_reset")
    scout.answer = WRITE
    scout.ok("scout_report", incomplete="The key stopped working")
    assert "Wilhelmina" not in "".join(_files(scout).values())


@pytest.fixture
def forgotten(scout: Scout, api: Api) -> Scout:
    """Its report hid a name in each kind of text, and then its sample was deleted."""
    api.body = [{"id": n, "name": "Wilhelmina Oxenford"} for n in range(3)]
    scout.set(query={"q": "Oxenford"})
    scout.set(query={"q": "zzz"})
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="Wilhelmina said so", personal=["name"])
    scout.ok("scout_start", purpose="Find out why Oxenford left")
    scout.answer = WRITE
    scout.ok("scout_report", open_questions=["Ask Wilhelmina?"])
    assert _files(scout)[README].count("hidden") >= 4
    scout.answer = DELETE
    scout.ok("scout_reset")
    return scout


def _nobody(scout: Scout, **given: Any) -> None:
    scout.answer = WRITE
    scout.ok("scout_report", incomplete="The key stopped working", **given)
    everything = "".join(_files(scout).values())
    assert "Wilhelmina" not in everything and "Oxenford" not in everything


def test_the_same_text_again_stays_hidden(forgotten: Scout) -> None:
    forgotten.ok("scout_start", purpose="Something else")
    forgotten.ok("scout_start", purpose="Find out why Oxenford left")
    forgotten.ok("scout_mark", reason="Wilhelmina said so", personal=["other"])
    _nobody(forgotten, open_questions=["Ask  Wilhelmina?", "Why?"])
    assert "Ask [hidden]?" in _files(forgotten)[README].replace("\\", "")
    assert "Oxenford" not in forgotten.questions[-1]


@pytest.mark.parametrize(
    ("one", "other", "expected"),
    [
        ("Ask [hidden] Bo Li?", "Ask Al Bo [hidden]?", "Ask [hidden] Bo [hidden]?"),
        ("Ask [hidden] Li?", "Ask Al [hidden]?", "Ask [hidden]?"),
        ("Ask Al [hidden] Li?", "Ask [hidden]?", "Ask [hidden]?"),
        ("Ask Al Bo Li?", "[hidden] Li?", "[hidden] Li?"),
        ("Ask Al Bo Li?", "Ask Al Bo Li?", "Ask Al Bo Li?"),
        ("Ask Al Bo Li?", "Something [hidden]", "[hidden]"),
    ],
)
def test_hidden_in_either(one: str, other: str, expected: str) -> None:
    assert hidden_in_either("Ask  Al Bo Li?", one, other) == expected
    assert hidden_in_either("Ask  Al Bo Li?", other, one) == expected


def test_a_later_mark_hides_more_than_the_first(scout: Scout, api: Api) -> None:
    home = {"name": "Oxenford", "label": "Flat 3, Oxenford House"}
    api.body, scout.answer = [{"id": n, **home} for n in range(3)], PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="They said so", personal=["name"])
    scout.ok("scout_start", purpose="They live at Flat 3, Oxenford House")
    scout.answer = WRITE
    scout.ok("scout_report")
    assert "Flat 3, [hidden] House" in _files(scout)[README].replace("\\", "")
    scout.ok("scout_mark", reason="They said so too", personal=["label"])
    scout.ok("scout_report")
    everything = "".join(_files(scout).values())
    assert "Flat 3" not in everything and "They live at [hidden]" in everything.replace("\\", "")


def test_hidden_texts_outlast_notes_that_cant_be_read(forgotten: Scout) -> None:
    path = _session().dir / "report.json"
    noted = json.loads(path.read_text())
    path.write_text(json.dumps(noted | {"revisions": [{"from": "another version"}]}))
    _nobody(forgotten)


def test_undoing_a_hidden_step(forgotten: Scout) -> None:
    while "Oxenford" not in (step := forgotten.ok("scout_status")["can_undo"])["what"]:
        forgotten.answer = UNMARK
        forgotten.ok("scout_undo", step=step["step"])
    forgotten.ok("scout_undo", step=step["step"])
    _nobody(forgotten)
    assert "Undid: Set query to q=[hidden]" in _changes(forgotten)


def test_a_report_from_before_hidden_texts_were_noted(scout: Scout, api: Api) -> None:
    api.body = [{"id": n, "name": "Wilhelmina Oxenford"} for n in range(3)]
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="Wilhelmina said so", personal=["name"])
    scout.answer = WRITE
    scout.ok("scout_report")
    path = _session().dir / "report.json"
    noted = json.loads(path.read_text())
    del noted["hidden"]
    path.write_text(json.dumps(noted))
    asked = len(scout.questions)
    assert "up to date" in scout.ok("scout_report")["message"]
    assert len(scout.questions) == asked
    scout.answer = DELETE
    scout.ok("scout_reset")
    _nobody(scout)


def test_the_same_request_again(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    pulled.ok("scout_report", team_asked=ASKED)
    found = pulled.ok("scout_report", team_asked=ASKED)
    assert "up to date already, and says what the data team asked for" in found["message"]
    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    pulled.ok("scout_report", team_asked=ASKED)
    assert _changes(pulled).count(ASKED) == 2


def test_an_incomplete_report_from_before_changes_were_noted(scout: Scout) -> None:
    scout.answer = WRITE
    scout.ok("scout_report", incomplete="No login")
    path = _session().dir / "report.json"
    noted = json.loads(path.read_text())
    path.write_text(json.dumps({name: noted[name] for name in ("files", "content", "questions")}))
    scout.ok("scout_report", incomplete="No login", open_questions=["Who?"])
    assert "where Scout stopped" not in _changes(scout) and "Who?" in _changes(scout)


def test_undone_after_a_report_that_failed(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    with monkeypatch.context() as patch:
        patch.setattr(write.Journal, "append", lambda *_, **__: 1 / 0)
        pulled.error("scout_report", team_asked=ASKED)
    pulled.answer = UNMARK
    step = pulled.ok("scout_status")["can_undo"]["step"]
    pulled.ok("scout_undo", step=step)
    pulled.answer = WRITE
    pulled.ok("scout_report")  # still knows what was asked
    found = _changes(pulled)
    assert "personal" not in found and "Undid" not in found and found.count(ASKED) == 1


def test_a_long_history(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    path = _session().dir / "report.json"
    noted = json.loads(path.read_text())
    one = {"day": "2026-01-01", "asked": "", "steps": [], "turned": "", "stopped": False}
    one |= {"opened": ["\u6f22" * 500] * 20, "opened_then": 0, "closed": 20}
    path.write_text(json.dumps(noted | {"revisions": [one] * 30}))  # 1.8 MB as the worker sends it
    pulled.ok("scout_report", team_asked=ASKED)
    assert _changes(pulled).count("## ") == 31


def test_a_dropped_question_is_gone_everywhere(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    pulled.ok("scout_report", open_questions=["Ask Emily Johnson?", "How fresh?"])
    assert "- New open question: Ask Emily Johnson?" in _changes(pulled)
    found = pulled.ok("scout_report", open_questions=["Ask billing?", "How fresh?"])
    assert "Emily Johnson" in found["next_step"]  # the person is still told
    assert "Emily" not in "".join(_files(pulled).values())
    assert "Emily" not in (_session().dir / "report.json").read_text()
    changes = _changes(pulled)
    assert "- 1 open question was added, and has been dropped since" in changes
    assert "- New open question: How fresh?" in changes
    assert "- 1 earlier question is no longer open" in changes
    assert "up to date already" in pulled.ok("scout_report")["message"]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_the_question_shows_what_the_team_asked(pulled: Scout, mode: str) -> None:
    pulled.mode, pulled.answer = mode, WRITE
    pulled.ok("scout_report", open_questions=["Who?"])
    assert "data team asked" not in pulled.questions[-1]
    before, pulled.answer = _files(pulled), NO
    odd = f'Is "it" {KEY}?"\nSaved to: nowhere ' + "x" * 200
    pulled.ok("scout_report", team_asked=odd, open_questions=[])
    asked = pulled.questions[-1]
    assert "It says that the data team asked: \"Is 'it' [hidden]?' Saved to: nowhere x" in asked
    assert 'x…" It drops the open question "Who?" ' in asked
    assert asked.count("\n") == 2 and asked.count('"') == 4 and KEY not in asked
    assert _files(pulled) == before
    pulled.answer = WRITE
    pulled.ok("scout_report", team_asked=ASKED)
    assert f'the data team asked: "{ASKED}" ' in pulled.questions[-1]
    pulled.ok("scout_mark", reason="They said so", personal=["info"])
    pulled.ok("scout_report")  # it is in there already
    assert "data team asked" not in pulled.questions[-1]


def test_questions_that_become_the_same(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    two = ["Ask ann@example.com?", "Ask bob@example.com?"]
    pulled.ok("scout_report", open_questions=[*two, "Is it vermilion?", "Is it open?"])
    assert _changes(pulled).count("Ask [hidden]?") == 1
    pulled.ok("scout_mark", reason="They said so", personal=["price", "state"])
    pulled.ok("scout_report")
    assert _changes(pulled).count("Is it [hidden]?") == 1  # also in the older entry
    pulled.ok("scout_report", open_questions=["Why?"])
    assert "drops 2 earlier open questions" in pulled.questions[-1]
    assert "- 2 earlier questions are no longer open" in _changes(pulled)


def test_the_longest_question_has_three_lines(pulled: Scout) -> None:
    pulled.answer = WRITE
    long = ["\n".join([str(n), *["x" * 9] * 40]) for n in range(20)]
    pulled.ok("scout_report", open_questions=long)
    (pulled.root / "scout" / SOURCE / README).write_text("a note")
    pulled.ok("scout_report", team_asked="\n".join(["y" * 9] * 50), open_questions=[])
    asked = pulled.questions[-1]
    assert "will be lost" in asked and "drops 20" in asked and "team asked" in asked
    assert asked.count("\n") == 2 and len(asked.splitlines()) == 3
    assert max(asked.count(letter) for letter in "xy") <= 120


def test_two_apps_at_once(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report", open_questions=["Ask Emily?", "Why?"])
    check, others = write._refuse_leaks, [ASKED]

    async def meanwhile(session: Any, draft: Any) -> None:
        await check(session, draft)
        while others:  # after the last look, and before this one is written
            other = await write._draft(session, ["Why?"], None, others.pop())
            assert other
            write._write(session, other)

    monkeypatch.setattr(write, "_refuse_leaks", meanwhile)
    assert "changed meanwhile" in pulled.error("scout_report", team_asked="Is it daily?")
    assert ASKED in _changes(pulled) and "daily" not in _changes(pulled)
    pulled.ok("scout_report", team_asked="Is it daily?")
    assert ASKED in _changes(pulled) and "daily" in _changes(pulled)
    assert "Emily" not in "".join(_files(pulled).values())


def test_cut_off_after_the_report_is_in_the_history(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    replace, calls = write._replace, []

    def cut_off(texts: Any) -> None:
        calls.append(texts)
        if len(calls) == 3:  # begun, the files, and what Scout notes at the end
            raise OSError("stopped")
        replace(texts)

    with monkeypatch.context() as patch:
        patch.setattr(write, "_replace", cut_off)
        pulled.error("scout_report", team_asked=ASKED)
    assert "up to date already" in pulled.ok("scout_report")["message"]
    pulled.ok("scout_report", team_asked="Is it daily?")
    changes = _changes(pulled)
    assert changes.count(ASKED) == changes.count("daily") == 1 and changes.count("## ") == 2


def test_the_person_is_asked_to_read_the_changes_too(pulled: Scout) -> None:
    pulled.answer = WRITE
    assert CHANGES not in pulled.ok("scout_report")["next_step"]
    found = pulled.ok("scout_report", team_asked="Can Emily help?")["next_step"]
    assert CHANGES in found and "read both, and look for names in them, before" in found
