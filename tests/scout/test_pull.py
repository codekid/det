"""scout_pull, through a real MCP client against the real HTTPS server of test_look."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from typing import Any

import duckdb
import pytest

pytest.importorskip("mcp")
from mcp.types import ElicitResult
from test_look import (  # noqa: F401
    KEY,
    NO,
    SOURCE,
    Api,
    Scout,
    api,
    certificate,
    other,
    scout,
)

from det.scout import confirm, pull, run, samples
from det.scout.journal import Journal
from det.scout.session import Session
from det.scout.workspace import resolve_workspace

YES = ElicitResult(action="accept", content={"answer": "Yes, pull this data"})


@pytest.fixture
def pages(scout: Scout, api: Api) -> Scout:
    """Five pages of two records each, and a person who agrees."""
    scout.set(records_at="items", paging={"how": "json_link", "next_at": "next"})
    for n in range(1, 6):
        rows = [{"id": n * 10 + i, "email": f"jane{n}{i}@example.com", "info": ""} for i in (1, 2)]
        path = "/v1/widgets" if n == 1 else f"/p{n}"
        api.bodies[path] = {"items": rows, "next": f"/p{n + 1}" if n < 5 else None}
    scout.answer = YES
    return scout


def _entries() -> list[Any]:
    return Journal(Session(resolve_workspace(), SOURCE)).entries()


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_sample_stops_quietly_and_is_recorded(pages: Scout, api: Api, mode: str) -> None:
    pages.mode = mode
    found = pages.ok("scout_pull")
    assert "a sample of 6 records from 3 pages. There may be more." in found["message"]
    assert "only a sample" in found["next_step"] and "scout_sample" in found["next_step"]
    assert "1 field is marked as personal data" in found["message"]
    assert (found["records"], found["pages"]) == (6, 3) and "first_day" not in found
    assert found["tables"] == ["stg_acme__widgets", "silver_acme__widgets"]
    assert [path for path, _, _ in api.asked] == ["/v1/widgets", "/p2", "/p3"]
    assert pages.questions[0].splitlines() == [
        f"Pull a sample of acme.widgets, up to 3 pages, from {api.site}?",
        "This name leads to a private address, probably in your own network. "
        "Saved key it will use: ACME_API_KEY.",
        f"Saved to: {pages.root}",
    ]
    # The data team's limit is left as it was.
    assert "max_pages: 10" in (pages.root / "configs/pipelines/acme/widgets.yaml").read_text()

    session = Session(resolve_workspace(), SOURCE)
    entry = _entries()[-1]
    [approval] = [json.loads(p.read_text()) for p in session.lake.glob("approvals/apr_*.json")]
    assert approval["status"] == "consumed"
    assert entry.kind == "pull" and entry.approval == approval["id"]
    commands = [json.loads((session.lake / r).read_text())["command"] for r in entry.receipts]
    assert sorted(commands) == ["extract", "load"]
    status = pages.ok("scout_status")
    assert status["last_pull"]["what"] == entry.summary and "last_pull" in status["next_step"]


def test_all_the_pages_there_are(pages: Scout, api: Api) -> None:
    found = pages.ok("scout_pull", pages=6)
    assert "10 records from 5 pages. There were no more pages." in found["message"]
    assert "only a sample" not in found["next_step"]
    # The next one gets only its own receipts, and doesn't trip over what is there.
    pages.ok("scout_pull", pages=2)
    first, second = [e for e in _entries() if e.kind == "pull"]
    assert len(second.receipts) == 2 and not set(first.receipts) & set(second.receipts)


@pytest.mark.parametrize("mode", ["auto", "legacy"])
@pytest.mark.parametrize("answer", [NO, ElicitResult(action="cancel")])
def test_a_no_pulls_nothing_and_does_not_press_for_a_yes(
    pages: Scout,
    api: Api,
    answer: ElicitResult,
    mode: str,
) -> None:
    pages.answer, pages.mode = answer, mode
    before = pages.files()
    found = pages.ok("scout_pull")
    assert "said no to Scout's question, or it was closed" in found["message"]
    assert "Don't try again" in found["next_step"]
    assert not api.asked and pages.files() == before


def test_the_days_are_sent_and_told(pages: Scout, api: Api) -> None:
    pages.set(date_filter={"start": "since", "end": "until"})
    found = pages.ok("scout_pull", first_day="2026-01-01", last_day="2026-01-07")
    assert api.asked[0][1] == {"since": "2026-01-01", "until": "2026-01-08"}
    assert "For 1 January 2026 to 7 January 2026." in pages.questions[0]
    assert ", 2026-01-01 to 2026-01-07." in found["message"]
    assert (found["first_day"], found["last_day"]) == ("2026-01-01", "2026-01-07")


def test_a_refusal_says_what_to_do_and_is_recorded(pages: Scout, api: Api) -> None:
    api.wants = {"Authorization": "Bearer another"}
    found = pages.ok("scout_pull")
    assert "didn't finish" in found["message"] and "HTTP 401" in found["message"]
    assert "key is still valid" in found["next_step"] and found["stopped_at"] == "extract"
    assert _entries()[-1].kind == "error" and "HTTP 401" in _entries()[-1].summary
    [receipt] = _entries()[-1].receipts
    lake = Session(resolve_workspace(), SOURCE).lake
    assert json.loads((lake / receipt).read_text())["status"] != "ok"
    assert pages.ok("scout_status")["last_pull"] is None


def test_a_next_page_on_another_website(pages: Scout, api: Api, other: Api) -> None:
    api.bodies["/v1/widgets"]["next"] = f"https://{other.site}/p2"
    found = pages.ok("scout_pull")
    assert "next page is on another website" in found["message"] and not other.asked
    assert other.site not in json.dumps(found)


JAN = {"first_day": "2026-01-01", "last_day": "2026-01-31"}
JUNE = {"first_day": "2026-06-01", "last_day": "2026-06-30"}


@pytest.fixture
def dated(scout: Scout, api: Api) -> Scout:
    """One page per pull, from an API that can filter by day."""
    scout.set(records_at="items", date_filter={"start": "since", "end": "until"})
    api.bodies["/v1/widgets"] = {"items": [{"id": 1, "price": 5, "phone": "a", "old": "b"}]}
    scout.answer = YES
    return scout


def _rows(table: str = "silver_acme__widgets") -> list[dict[str, Any]]:
    session = Session(resolve_workspace(), SOURCE)
    with duckdb.connect(str(session.duckdb_path), read_only=True) as db:
        found = db.execute(f"select * from silver_acme.{table} order by id")
        names = [column[0] for column in found.description]
        return [dict(zip(names, row, strict=True)) for row in found.fetchall()]


def _state() -> dict[str, bytes]:
    """What a failed pull must leave alone."""
    session = Session(resolve_workspace(), SOURCE)
    root = session.workspace.root
    folders = [session.lake / "raw", session.lake / "bronze", root / "schemas", root / "dbt/models"]
    files = [p for f in folders for p in f.rglob("*") if p.is_file()]
    files += [session.duckdb_path, session.dir / "samples.json"]
    return {str(p): p.read_bytes() for p in files if p.exists()}


def test_other_days_add_up_even_if_the_fields_differ(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    # A new field, a missing one, an empty one and another type.
    api.bodies["/v1/widgets"] = {"items": [{"id": 2, "price": "vermilion", "phone": None, "n": 1}]}
    found = dated.ok("scout_pull", **JUNE)
    assert "Together with 1 earlier sample, the tables are built from 2 records" in found["message"]
    assert "Adds to 1 earlier sample. " in dated.questions[-1]
    assert found["samples"] == 2 and "vermilion" not in json.dumps(found)
    kept = [(r["id"], r["price"], r["phone"], r["old"], r["n"]) for r in _rows()]
    assert kept == [(1, "5", "a", "b", None), (2, "vermilion", None, None, 1)]
    samples = dated.ok("scout_status")["samples"]
    assert [s["from"] for s in samples] == ["2026-01-01", "2026-06-01"]


def test_the_same_days_again_replace_only_those(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    dated.ok("scout_pull", **JUNE)
    api.bodies["/v1/widgets"] = {"items": [{"id": 3, "price": 7, "phone": "c", "old": "d"}]}
    dated.ok("scout_pull", **JUNE)
    assert (
        "Adds to 1 earlier sample. Replaces the earlier sample of these days."
        in dated.questions[-1]
    )
    assert [r["id"] for r in _rows()] == [1, 3]
    assert len(list(Session(resolve_workspace(), SOURCE).lake.glob("raw/**/manifest.json"))) == 2


def test_an_empty_answer_does_not_replace_a_good_sample(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    dated.ok("scout_pull", **JUNE)
    before = _state()
    api.bodies["/v1/widgets"] = {"items": []}
    assert "The API gave no records." in dated.ok("scout_pull", **JUNE)["message"]
    assert _state() == before


def test_days_that_overlap_replace_the_older_sample(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    api.bodies["/v1/widgets"]["items"][0]["price"] = 6
    found = dated.ok("scout_pull", first_day="2026-01-31", last_day="2026-02-10")
    assert (
        "Replaces the earlier sample of 1 January 2026 to 31 January 2026, which has some of "
        "these days." in dated.questions[-1]
    )
    said = "Replaced 1 earlier sample (2026-01-01 to 2026-01-31): some of the days are the same."
    assert said in found["message"] and said in _entries()[-1].summary and found["samples"] == 1
    assert "holds the real values" in found["message"]
    assert [(r["id"], r["price"]) for r in _rows()] == [(1, 6)]
    # The day after it ends is not one of its days.
    assert dated.ok("scout_pull", first_day="2026-02-11", last_day="2026-02-12")["samples"] == 2


def test_other_field_names_change_the_tables(dated: Scout, api: Api) -> None:
    api.bodies["/v1/widgets"] = {"items": [{"id": 1, "owner": {"name": "a", "size": 2}}]}
    dated.ok("scout_pull", **JAN)
    assert "owner__name" in _rows()[0]
    dated.set(field_names="original")
    dated.ok("scout_pull", **JAN)
    assert "owner" in _rows()[0] and "owner__name" not in _rows()[0]


def test_code_in_another_file_is_part_of_the_setup(dated: Scout) -> None:
    shared, plugin = dated.root / "sources/shared.py", dated.root / "sources/acme/widgets.py"
    shared.write_text("A = 1\n")
    plugin.write_text(plugin.read_text() + "\n    def extra(self):\n        return 1\n")
    dated.ok("scout_pull", **JAN)
    shared.write_text("A = 2\n")
    assert dated.ok("scout_pull", **JUNE)["samples"] == 1


def test_another_setup_starts_over(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    dated.ok("scout_pull", **JUNE)
    api.bodies["/v2"] = {"items": [{"id": 9, "name": "x"}]}
    dated.set(path="/v2")
    assert (
        "scout_inspect" in dated.ok("scout_status")["next_step"]
    )  # not "as far as this version goes"
    found = dated.ok("scout_pull", **JAN)
    assert "Replaces the earlier samples." in dated.questions[-1] and found["samples"] == 1
    days = "2026-01-01 to 2026-01-31, 2026-06-01 to 2026-06-30"
    assert f"Replaced 2 earlier samples ({days}): made with other" in _entries()[-1].summary
    [row] = _rows()
    assert row["name"] == "x" and "price" not in row


def test_the_page_limit_is_not_another_setup(dated: Scout) -> None:
    dated.ok("scout_pull", **JAN)
    dated.set(max_pages=50)
    assert dated.ok("scout_pull", pages=5, **JUNE)["samples"] == 2


def test_without_a_date_filter_a_sample_replaces_the_last(pages: Scout) -> None:
    pages.ok("scout_pull", pages=2)
    found = pages.ok("scout_pull", pages=2)
    assert "Replaces the earlier sample." in pages.questions[-1] and found["samples"] == 1
    assert "Replaced 1 earlier sample: the source can't be" in _entries()[-1].summary
    assert len(_rows()) == 4


def test_a_sample_from_before_scout_kept_a_list_is_replaced(dated: Scout) -> None:
    dated.ok("scout_pull", **JAN)
    (Session(resolve_workspace(), SOURCE).dir / "samples.json").unlink()
    assert len(dated.ok("scout_status")["samples"]) == 1
    found = dated.ok("scout_pull", **JUNE)
    assert "Replaces the earlier sample." in dated.questions[-1] and found["samples"] == 1
    assert len(_rows()) == 1


def test_a_failed_pull_leaves_the_earlier_samples(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    before = _state()
    api.bodies["/v1/widgets"] = {"items": [{"id": 1, "a_b": 1, "aB": 2}]}  # two names become one
    found = dated.ok("scout_pull", **JUNE)
    assert found["stopped_at"] in ("schema", "load")
    assert "Samples from before it are still there" in found["message"]
    assert _state() == before and not list(dated.root.glob(".det/scout/*/before*"))
    assert "scout_inspect" in dated.ok("scout_status")["next_step"]


def test_a_new_setup_that_finds_nothing_keeps_the_old_sample(dated: Scout, api: Api) -> None:
    dated.ok("scout_pull", **JAN)
    before = _state()
    api.bodies["/empty"] = {"items": []}
    dated.set(path="/empty")
    found = dated.ok("scout_pull", **JAN)
    assert "The API gave no records." in found["message"] and _state() == before


@pytest.mark.parametrize("moved", [True, False])
def test_a_pull_cut_off_with_the_server_is_undone(dated: Scout, moved: bool) -> None:
    dated.ok("scout_pull", **JAN)
    before, session = _state(), Session(resolve_workspace(), SOURCE)
    samples._set_aside(session)
    if not moved:  # stopped before the last file was moved
        (samples._before(session) / "db").rename(session.duckdb_path)
    else:
        session.duckdb_path.write_text("half")
    root = session.workspace.root
    [schema] = root.glob("schemas/**/*.yaml")
    schema.write_text("half")
    (root / "dbt/models/silver/stg_acme__widgets__new.sql").write_text("half")
    mine = root / "dbt/models/mine.sql"  # someone's own work, saved during the pull
    mine.write_text("select 1 as id")
    before[str(mine)] = b"select 1 as id"
    (session.lake / "raw/acme/__extract_run_datetime=2026-06-30T00:00:00Z").mkdir(parents=True)
    receipt = session.lake / "runs/dt=2026-06-30/half.json"
    receipt.parent.mkdir(parents=True)
    receipt.write_text("{}")
    status = dated.ok("scout_status")
    assert len(status["samples"]) == 1 and "cut off" in status["unfinished_pull"]
    dated.answer = NO  # undone before the question, so that it describes what is there
    dated.ok("scout_pull", **JUNE)
    assert _state() == before

    entry = _entries()[-1]
    assert "Scout stopped" in entry.summary and entry.receipts == ("runs/dt=2026-06-30/half.json",)
    dated.ok("scout_pull", **JUNE)
    assert _entries()[-1].seq == entry.seq  # noted once
    status = dated.ok("scout_status")
    assert len(status["samples"]) == 1 and status["unfinished_pull"] is None


def test_a_second_stop_does_not_repeat_the_note(
    dated: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    dated.ok("scout_pull", **JAN)
    before, session = _state(), Session(resolve_workspace(), SOURCE)
    samples._set_aside(session)
    note = samples._note_cut_off

    def stops(*args: Any) -> None:
        note(*args)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(samples, "_note_cut_off", stops)
        with pytest.raises(KeyboardInterrupt):
            samples.recover(session.workspace)
    assert samples.unfinished(session)
    samples.recover(session.workspace)
    assert [e.summary for e in _entries()].count(samples._CUT_OFF) == 1
    assert _state() == before and not samples.unfinished(session)


def test_an_old_sample_that_could_not_be_deleted_is_not_listed(
    dated: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    dated.ok("scout_pull", **JAN)
    with monkeypatch.context() as patch:
        patch.setattr(samples, "_delete_replaced", lambda _session: None)
        dated.ok("scout_pull", **JAN)
    session = Session(resolve_workspace(), SOURCE)
    shutil.rmtree(samples._replaced(session))  # as when the next pull was stopped too
    assert len(dated.ok("scout_status")["samples"]) == 1
    samples._set_aside(session)
    status = dated.ok("scout_status")
    assert status["unfinished_pull"] and len(status["samples"]) == 1
    dated.ok("scout_pull", **JAN)
    assert "Replaces the earlier sample of these days." in dated.questions[-1]
    assert len(list(session.lake.glob("raw/**/manifest.json"))) == 1


def test_what_was_replaced_is_deleted_even_after_a_stop(
    dated: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    dated.ok("scout_pull", **JAN)
    with monkeypatch.context() as patch:
        patch.setattr(samples, "_delete_replaced", lambda _session: None)
        dated.ok("scout_pull", **JAN)
    raw = Session(resolve_workspace(), SOURCE).lake / "raw"
    assert len(list(raw.glob("**/manifest.json"))) == 2
    assert len(dated.ok("scout_status")["samples"]) == 1
    dated.answer = NO
    dated.ok("scout_pull", **JAN)
    assert len(list(raw.glob("**/manifest.json"))) == 1 and len(_rows()) == 1


def test_only_a_first_day_means_that_samples_may_overlap(dated: Scout) -> None:
    dated.set(date_filter={"start": "since"})
    found = dated.ok("scout_pull", **JAN)
    assert "may hold later days too" in found["next_step"] and "add up" not in found["next_step"]
    assert dated.ok("scout_pull", **JUNE)["samples"] == 1
    assert "Replaces the earlier sample. " in dated.questions[-1]


def test_code_that_changes_its_mind_after_the_question(
    dated: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    region, plugin = dated.root / "region.txt", dated.root / "sources/acme/widgets.py"
    region.write_text("a")
    code = """
    def defaults(self):
        from pathlib import Path

        return super().defaults() | {"params": {"region": Path("region.txt").read_text()}}
"""
    plugin.write_text(plugin.read_text() + code)
    dated.ok("scout_pull", **JAN)
    before, approve = _state(), confirm.create_approval

    def changes(*args: Any, **kwargs: Any) -> Any:
        region.write_text("b")
        return approve(*args, **kwargs)

    monkeypatch.setattr(confirm, "create_approval", changes)
    found = dated.ok("scout_pull", **JUNE)
    assert "setup changed" in found["message"] and _state() == before


def test_a_link_in_another_source_is_not_followed(dated: Scout, tmp_path: Any) -> None:
    other = Session(resolve_workspace(), "acme.other")
    dated.ok("scout_pull", **JAN)
    before = other.dir / "before"
    before.mkdir(parents=True)
    there = {"schema": "schemas/acme/other.yaml", "raw": [], "moved": []}
    (before / "there.json").write_text(json.dumps(there))
    real = tmp_path / "real_lake"
    kept = real / "__extract_run_datetime=2026-01-01T00:00:00Z" / "page.json"
    kept.parent.mkdir(parents=True)
    kept.write_text("{}")
    other.lake.mkdir()
    (other.lake / "raw").symlink_to(real)
    asked = len(dated.questions)
    assert "is a link" in dated.error("scout_pull", **JUNE)
    assert kept.is_file() and len(dated.questions) == asked


def test_a_run_that_dies_is_recorded(pages: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    real = run._events

    async def dies(process: Any) -> Any:
        async for event in real(process):
            if "plan" in event or "credential" in event:
                yield event
            elif event.get("step", [0])[0] >= 2:
                return
            else:
                yield event

    monkeypatch.setattr(run, "_events", dies)
    found = pages.ok("scout_pull")
    assert "stopped unexpectedly" in found["message"] and found["stopped_at"] == "schema"
    assert _entries()[-1].kind == "error" and "(schema)" in _entries()[-1].summary


def test_the_days_are_the_ones_the_person_saw(dated: Scout, monkeypatch: Any) -> None:
    """The app calls again with the answer, which can be after midnight."""
    days = iter([date(2026, 3, 1), date(2026, 3, 2)])

    def yesterday(_first: Any, _last: Any) -> tuple[date, date, date]:
        day = next(days)
        return day, day, day + timedelta(days=1)

    monkeypatch.setattr(pull, "chosen_days", yesterday)
    dated.mode = "auto"
    found = dated.ok("scout_pull")
    assert "For 1 March 2026." in dated.questions[0] and next(days, None) is None
    assert (found["first_day"], found["last_day"]) == ("2026-03-01", "2026-03-01")
    assert "2026-03-01" in _entries()[-1].summary


def test_one_page_may_mean_that_paging_was_not_found(pages: Scout, api: Api) -> None:
    pages.set(paging={"how": "json_link", "next_at": "wrong"})
    found = pages.ok("scout_pull")
    assert "Scout found no next page" in found["message"]
    assert "no more pages" not in found["message"] and "only a sample" in found["next_step"]


def test_a_source_with_its_own_code_is_not_called_a_sample(pages: Scout, api: Api) -> None:
    plugin = pages.root / "sources/acme/widgets.py"
    plugin.write_text(plugin.read_text() + "\n    def extra(self):\n        return 1\n")
    found = pages.ok("scout_pull")
    assert "with the source's own code" in found["message"] and found["pages"] is None
    assert "can contact any website and get more" in pages.questions[0]


def test_what_is_refused_before_asking(pages: Scout, api: Api) -> None:
    assert "greater than or equal to 2" in pages.error("scout_pull", pages=1)
    assert "year-month-day" in pages.error("scout_pull", first_day="soon")
    pages.set(website="https://10.0.0.8")
    assert "Use the website's name" in pages.error("scout_pull")
    pages.set(key_name="NOT_SAVED_KEY")
    assert "isn't set up yet" in pages.ok("scout_pull")["message"]
    assert not pages.questions and not api.asked and KEY not in str(pages.questions)
