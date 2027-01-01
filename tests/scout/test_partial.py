"""The report for a source that couldn't be finished, and the record of looks that failed."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest
import yaml

pytest.importorskip("mcp")
from test_look import KEY, NO, YES, Api, Scout, api, certificate, scout  # noqa: F401
from test_report import WRITE, _files
from test_sample import PULL, _session, pulled, pulled_once  # noqa: F401

from det.runtime.secrets import SecretError, source_secret_names
from det.scout import confirm, look, run
from det.scout.journal import Entry, Journal
from det.scout.looks import progress
from det.scout.report.partial import Partial
from det.scout.report.render import CHANGES, README, SPEC
from det.scout.report.transform import ACCEPTANCE

LOOK_STOPPED, LOOK_WORKED = "Looking at the API stopped", "Looking at the API worked."
WHY = "The API wants a signature that Scout can't make"


def _looks() -> list[str]:
    return [e.summary for e in Journal(_session()).entries() if e.kind == "inspect"]


def _page(scout: Scout) -> str:
    return _files(scout)[README].replace("\\", "")


def test_looks_that_failed_are_noted(scout: Scout, api: Api) -> None:
    scout.answer = NO
    scout.ok("scout_inspect")
    assert _looks() == []  # a no is no failure
    scout.answer = YES
    for _ in range(2):
        scout.ok("scout_inspect")
    assert _looks() == [LOOK_WORKED]
    api.status = 401
    for _ in range(2):
        scout.ok("scout_inspect")
    [_, first] = _looks()  # the same twice is one problem
    assert first.startswith(f"{LOOK_STOPPED}. ") and "(HTTP 401)" in first
    api.status = 404
    scout.ok("scout_inspect", path="/users/emilys", query={"name": "Emily"})
    tried = _looks()[-1]
    assert tried.startswith(f"{LOOK_STOPPED} with another path and other query parameters. ")
    assert "mily" not in tried
    api.status = 200
    for _ in range(2):
        scout.ok("scout_inspect")
    assert _looks()[3:] == [LOOK_WORKED]
    scout.ok("scout_inspect", path="/other")  # says nothing about the saved one
    assert _looks()[3:] == [LOOK_WORKED]
    api.body = {"items": []}
    scout.set(records_at="items")
    scout.ok("scout_preview")
    assert "would find no records" in _looks()[-1]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_an_incomplete_report(scout: Scout, api: Api, mode: str) -> None:
    scout.mode, api.status = mode, 401
    scout.answer = YES
    scout.ok("scout_inspect")
    refused = scout.ok("scout_report")
    assert "no sample" in refused["message"] and "with incomplete" in refused["next_step"]
    scout.answer = NO
    assert "no report" in scout.ok("scout_report", incomplete=WHY)["message"]
    assert not _files(scout)
    asked = scout.questions[-1]
    assert asked.startswith("Write an incomplete report about") and asked.count("\n") == 2
    assert "Without a sample, Scout can't find names in it" in asked
    scout.answer = WRITE
    more = {"incomplete": f"{WHY}, ask joe@example.com or use {KEY}", "open_questions": ["Who?"]}
    found = scout.ok("scout_report", **more)
    assert found["message"].startswith("Wrote the incomplete report. It says where Scout stopped")
    assert "a number of a person was replaced by [hidden]" in found["message"]
    assert "naming a team or a role instead" in found["next_step"]
    assert found["open_questions"][0] == "Who?" and "It is incomplete" not in found["message"]
    files = _files(scout)
    assert set(files) == {README, SPEC}
    page = _page(scout)
    assert "## Discovery incomplete" in page and "**Not done:** Get a sample" in page
    assert "(HTTP 401)" in page and f"{WHY}, ask [hidden] or use [hidden]" in page
    assert KEY not in "".join(files.values()) and "joe@" not in page
    assert "set up with a key in the header" in page and "send a key" not in page
    assert "0 fields" not in page and "acceptance" not in page
    assert {"sample", "fields"} <= set(yaml.safe_load(files[SPEC])["unknown"])
    assert "up to date already" in scout.ok("scout_report", **more)["message"]


def test_where_it_stopped(scout: Scout, api: Api) -> None:
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "Scout noted no failure" in _page(scout)
    api.status, scout.answer = 500, PULL
    scout.ok("scout_pull")
    scout.set(query={"sort": "asc"})
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "(HTTP 500). The settings were changed since, and not tried again." in _page(scout)
    api.status, scout.answer = 200, YES
    scout.ok("scout_preview")  # a look that works doesn't mean that a pull does
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    page = _page(scout)
    assert "(HTTP 500). A look at the API worked after that." in page
    assert "The API answered a request with these settings" in page and "send a key" in page
    assert "not tried again" not in page and "hasn't confirmed" not in page


@pytest.mark.parametrize(
    ("zone", "day"), [("Etc/GMT+12", "2026-12-30"), ("Etc/GMT-12", "2026-12-31")]
)
def test_the_day_it_failed_is_the_one_here(
    monkeypatch: pytest.MonkeyPatch, zone: str, day: str
) -> None:
    entry = Entry(seq=1, at="2026-12-31T02:00:00Z", kind="error", summary="x", by="scout")
    with monkeypatch.context() as patch:
        patch.setenv("TZ", zone)
        time.tzset()
        assert Partial(WHY, (), progress([entry]), own_code=False).failed_on == day
    time.tzset()


def test_what_a_look_settles(scout: Scout, api: Api) -> None:
    api.body = [{"id": 1, "a b": 2, "a_b": 3}]
    scout.answer = YES
    assert "message" in scout.ok("scout_preview")
    failed = _looks()[-1]
    assert failed.startswith("Trying the first page of a pull stopped. Some field names")
    scout.ok("scout_inspect")  # doesn't check the names
    api.status = 404
    scout.ok("scout_inspect", path="/other")  # nobody saved that one
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "Some field names can't be column names" in _page(scout)


def test_a_failure_that_isnt_the_websites(scout: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    async def changed(*_: Any, **__: Any) -> None:
        raise run.ScoutRunError("The setup changed.", code="scout_plan_changed")

    monkeypatch.setattr(look, "look", changed)
    scout.answer = YES
    scout.error("scout_inspect")
    assert not _looks()


@pytest.mark.parametrize("incomplete_setup", [False, True])
def test_people_in_a_sample_from_earlier_settings(
    scout: Scout, api: Api, incomplete_setup: bool
) -> None:
    api.body = {
        "data": {
            "items": [
                {"id": n, "name": "Wilhelmina Oxenford", "username": "minaox"} for n in range(3)
            ]
        }
    }
    scout.set(records_at="data.items")
    scout.answer = PULL
    scout.ok("scout_pull")
    scout.ok("scout_mark", reason="They are people", personal=["username", "name"])
    scout.ok("scout_start", purpose="Find out why Wilhelmina Oxenford left")
    scout.set(headers={"X-User": "minaox"}, records_at="rows")
    if incomplete_setup:
        scout.set(path="/v1/{team}/widgets")
    scout.answer = WRITE
    found = scout.ok("scout_report", incomplete=f"{WHY} for Oxenford", open_questions=["minaox?"])
    everything = "".join(_files(scout).values())
    assert "Wilhelmina" not in everything and "Oxenford" not in everything
    if incomplete_setup:
        assert "**Not done:** Say where the data is; Get a sample" in _page(scout)
    asked = scout.questions[-1]
    assert "needs a personal value, in the header X-User." in asked and "minaox" not in asked
    assert "can't find names" not in asked and asked.count("\n") == 2
    assert "in the header X-User" in found["message"]


def test_the_status_after_an_incomplete_report(scout: Scout) -> None:
    scout.ok("scout_start", source="acme.bare", purpose="Try it")
    before = scout.ok("scout_status", source="acme.bare")["next_step"]
    scout.answer = WRITE
    scout.ok("scout_report", source="acme.bare", incomplete="There is no API")
    after = scout.ok("scout_status", source="acme.bare")["next_step"]
    assert after.startswith(before) and "An incomplete report is in the folder" in after


def test_a_key_that_cant_be_read(scout: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(*_: Any) -> dict[str, str]:
        raise SecretError("denied")

    monkeypatch.setattr(run, "_credential", denied)
    scout.answer = WRITE
    found = scout.ok("scout_report", incomplete="Scout can't read the key")
    assert "Wrote the incomplete report" in found["message"]
    assert "couldn't read the saved key, so it can't tell if" in scout.questions[-1]


def test_a_key_saved_under_a_name_of_the_provider(
    scout: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = "zq81-hidden-provider-value-55"
    [name] = source_secret_names("bare")[:1]
    monkeypatch.setenv(name, other)
    scout.ok("scout_start", source="bare.things", purpose="Try it")
    scout.answer = WRITE
    scout.ok("scout_report", source="bare.things", incomplete=f"It refused {other}")
    assert other not in (scout.root / "scout/bare.things" / README).read_text()


def test_a_source_that_isnt_set_up(scout: Scout) -> None:
    scout.ok("scout_start", source="acme.bare", purpose="Try it")
    refused = scout.ok("scout_report", source="acme.bare")
    assert "isn't set up yet" in refused["message"] and "with incomplete" in refused["next_step"]
    scout.answer = WRITE
    scout.ok("scout_report", source="acme.bare", incomplete="There is no API")
    page = (scout.root / "scout/acme.bare" / README).read_text()
    assert "**Not done:** Say where the data is; Say how to sign in; Get a sample" in page
    assert "the address isn't complete" in page and "What is the API's address?" in page
    assert "code of its own" not in page


def test_only_if_a_whole_report_is_impossible(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    before = _files(pulled)
    found = pulled.ok("scout_report", incomplete=WHY)
    assert "can be a whole one" in found["message"] and _files(pulled) == before
    for wrong in (" ", "x" * 501):
        assert "Say in incomplete why" in pulled.error("scout_report", incomplete=wrong)


def test_it_replaces_a_whole_one_only_after_saying_so(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    count = len(_files(pulled))
    pulled.set(query={"sort": "asc"})  # the sample is from other settings now
    found = pulled.ok("scout_report", incomplete=WHY)
    assert f"deletes {count - 2} of its files" in pulled.questions[-1]
    assert set(_files(pulled)) == {README, SPEC, CHANGES} and ACCEPTANCE in found["message"]


def test_the_status_after_a_failed_look(pulled: Scout, api: Any) -> None:
    before = pulled.ok("scout_status")["next_step"]
    api.status = 404
    pulled.answer = YES
    pulled.ok("scout_inspect", path="/other")
    assert pulled.ok("scout_status")["next_step"] == before


def test_the_same_failure_after_another_look_worked(scout: Scout, api: Api) -> None:
    scout.answer = YES
    api.status = 401
    scout.ok("scout_inspect")
    api.status = 200
    scout.ok("scout_preview")  # settles it
    api.status = 401
    scout.ok("scout_inspect")
    assert [one.startswith(LOOK_STOPPED) for one in _looks()] == [True, False, True]
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "(HTTP 401)" in _page(scout) and "noted no failure" not in _page(scout)


def test_a_look_that_works_again_after_a_preview_failed(scout: Scout, api: Api) -> None:
    scout.answer = YES
    scout.ok("scout_inspect")
    good, api.body = api.body, []
    scout.ok("scout_preview")
    api.body = good
    scout.ok("scout_inspect")
    assert _looks()[0] == _looks()[2] == LOOK_WORKED
    assert progress(Journal(_session()).entries()).worked_since


def test_a_look_that_repeats_saved_settings(scout: Scout, api: Api) -> None:
    scout.set(query={"sort": "asc", "all": True})
    scout.answer = YES
    api.status = 500
    same = {"path": " /v1/widgets", "query": {"all": True}}  # sent with the saved sort
    scout.ok("scout_inspect", **same)
    assert _looks()[-1].startswith(f"{LOOK_STOPPED}. ")
    api.status = 200
    scout.ok("scout_inspect", **same)
    assert api.asked[-1][1] == {"sort": "asc", "all": "true"}
    assert _looks()[-1] == LOOK_WORKED
    api.status = 500
    scout.ok("scout_inspect", query={"sort": "desc"})
    assert _looks()[-1].startswith(f"{LOOK_STOPPED} with other query parameters. ")


@pytest.mark.parametrize("unread", [False, True])
def test_a_key_saved_under_a_name_of_its_own(
    scout: Scout, monkeypatch: pytest.MonkeyPatch, unread: bool
) -> None:
    own, name = "vk52-hidden-own-value-91", "WAREHOUSE_LOGIN_KEY"
    monkeypatch.setenv(name, own)
    scout.set(key_name=name)
    if unread:
        read = run._credential

        def denied(session: Any, names: Any, env: Any) -> dict[str, str]:
            if name in names:
                raise SecretError("denied")
            return read(session, names, env)

        monkeypatch.setattr(run, "_credential", denied)
    scout.answer = WRITE
    # No look or pull before, which would have made the key known.
    reason = WHY if unread else f"It refused {own}"
    scout.ok("scout_report", incomplete=reason)
    assert ("couldn't read the saved key" in scout.questions[-1]) == unread
    assert own not in "".join(_files(scout).values())


def test_a_sample_but_a_key_that_cant_be_read(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    def denied(*_: Any) -> dict[str, str]:
        raise SecretError("denied")

    monkeypatch.setattr(run, "_credential", denied)
    pulled.answer = WRITE
    assert "SecretError" in pulled.error("scout_report")
    found = pulled.ok("scout_report", incomplete="The key can't be read")
    assert "Wrote the incomplete report" in found["message"]
    asked = pulled.questions[-1]
    assert "couldn't read the saved key" in asked and "no keys" not in asked
    page = _page(pulled)
    assert "**Not done:** Check this report for the saved key" in page
    assert "Missing from this report" not in page and ACCEPTANCE in _files(pulled)


def test_the_status_after_a_look_changed_an_incomplete_report(scout: Scout, api: Api) -> None:
    scout.answer, api.status = YES, 401
    scout.ok("scout_inspect")
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "out of date" not in scout.ok("scout_status")["next_step"]
    scout.answer, api.status = YES, 200
    scout.ok("scout_preview")
    assert "and is out of date" in scout.ok("scout_status")["next_step"]
    scout.answer = WRITE
    scout.ok("scout_report", incomplete=WHY)
    assert "out of date" not in scout.ok("scout_status")["next_step"]


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The names that were looked up in the key store. Each is a pop-up on a Mac if it is there."""
    asked: list[str] = []
    real = run._credential

    def read(session: Any, names: Any, env: Any) -> dict[str, str]:
        found = real(session, names, env)
        asked.extend(found)
        return found

    monkeypatch.setattr(run, "_credential", read)
    return asked


@pytest.mark.parametrize("mode", ["auto", "legacy"])
@pytest.mark.parametrize("agrees", [True, False])
def test_a_report_reads_the_key_once(
    pulled: Scout, reads: list[str], mode: str, agrees: bool
) -> None:
    pulled.mode, pulled.answer = mode, WRITE if agrees else NO
    found = pulled.ok("scout_report")
    assert ("Wrote the report" in found["message"]) == agrees
    assert reads == ["ACME_API_KEY"] and run._keys == {}
    pulled.ok("scout_report")  # the next one looks again
    assert reads == ["ACME_API_KEY"] * 2 and run._keys == {}


def test_a_report_on_a_page_reads_the_key_once(
    pulled: Scout, reads: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def page(*_: Any, **__: Any) -> bool:
        return True

    monkeypatch.setattr(confirm, "ask_in_browser", page)
    pulled.answer = None  # an app without forms
    assert "Wrote the report" in pulled.ok("scout_report")["message"]
    assert reads == ["ACME_API_KEY"] and run._keys == {}


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_refused_pop_up_isnt_shown_again_for_the_same_report(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    asked: list[Any] = []

    def denied(_session: Any, names: Any, _env: Any) -> dict[str, str]:
        asked.append(names)
        raise SecretError("denied")

    monkeypatch.setattr(run, "_credential", denied)
    pulled.mode, pulled.answer = mode, WRITE
    pulled.ok("scout_report", incomplete="The key can't be read")
    assert asked == [["ACME_API_KEY"]]
    assert "SecretError" in pulled.error("scout_report")
    assert len(asked) == 2 and run._keys == {}  # a new try asks again


@pytest.fixture
def in_a_file(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> Path:
    file = pulled.root / ".env.secrets"
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)
    monkeypatch.delenv("ACME_API_KEY")
    file.write_text(f"ACME_API_KEY={KEY}\n")
    return file


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_key_changed_by_another_program_during_the_question_is_read_again(
    pulled: Scout, in_a_file: Path, reads: list[str], mode: str
) -> None:
    new = "another-made-up-key-3c"

    class Replaced(list[str]):
        def append(self, question: str) -> None:
            super().append(question)
            in_a_file.write_text(f"ACME_API_KEY={new}\n")

    pulled.questions, pulled.mode, pulled.answer = Replaced(), mode, WRITE
    _, text = pulled.call("scout_report", questions=[f"Is {new} the right one?"])
    assert reads == ["ACME_API_KEY"] * 2 and run._keys == {}
    assert new not in text and new not in "".join(_files(pulled).values())


def test_a_sample_doesnt_use_what_an_open_report_remembers(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Such as a pop-up that was refused: the person must be able to allow it now."""
    session, real = _session(), run._credential

    def denied(*_: Any) -> dict[str, str]:
        raise SecretError("denied")

    run.keep_keys(session, again=False)
    monkeypatch.setattr(run, "_credential", denied)
    with pytest.raises(SecretError):
        run._key_to_hide(session, ["ACME_API_KEY"], {})
    monkeypatch.setattr(run, "_credential", real)
    with pytest.raises(SecretError):
        run._key_to_hide(session, ["ACME_API_KEY"], {})
    pulled.ok("scout_sample")
    run.drop_keys(session)


def test_a_kept_key_expires_and_is_never_sent(
    pulled: Scout, reads: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _session()
    run.keep_keys(session, again=False)
    assert run._key_to_hide(session, ["ACME_API_KEY"], {}) and len(reads) == 1
    pulled.answer = YES
    pulled.ok("scout_inspect")
    assert len(reads) == 2  # from the key store, not what was kept
    run._key_to_hide(session, ["ACME_API_KEY"], {})
    assert len(reads) == 2
    later = time.monotonic() + run._KEEP_SECONDS + 1
    monkeypatch.setattr(run.time, "monotonic", lambda: later)
    for _ in range(3):  # a slow answer costs one more read, not one each time
        run._key_to_hide(session, ["ACME_API_KEY"], {})
    assert len(reads) == 3
    run.drop_keys(session)


def test_an_unanswered_report_doesnt_keep_the_key(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _session()
    monkeypatch.setattr(run, "_KEEP_SECONDS", 0.3)
    run.keep_keys(session, again=False)
    run._key_to_hide(session, ["ACME_API_KEY"], {})
    run.keep_for_answer(session)
    assert run._keys
    time.sleep(1)
    assert run._keys == {}
    # The time of an earlier question says nothing about a later report.
    run.keep_keys(session, again=False)
    run.keep_for_answer(session)
    run.keep_keys(session, again=False)
    time.sleep(1)
    assert run._keys
    run.drop_keys(session)


def test_a_secrets_file_in_a_place_that_cant_be(
    pulled: Scout, in_a_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DET_SECRETS_FILE", str(in_a_file / "file"))
    pulled.answer = WRITE
    found = pulled.ok("scout_report", incomplete="The key can't be read")
    assert "Wrote the incomplete report" in found["message"]
