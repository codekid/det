"""The report for the data team: how it reads, and writing it with scout_report.

The examples in ``reports/`` are what three made-up sources give. After a change to the wording,
look at the difference that ``DET_WRITE_EXAMPLES=1 pytest tests/scout/test_report.py`` makes.
"""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
import os
import re
import time
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml

pytest.importorskip("mcp")
from mcp.types import ElicitResult
from test_look import KEY, NO, SOURCE, Api, Scout, api, certificate, scout  # noqa: F401
from test_sample import (  # noqa: F401
    JAN_DAYS,
    JUNE_DAYS,
    PULL,
    _answered,
    _session,
    pulled,
    pulled_once,
)

from det.runtime.approval import list_approval_records
from det.runtime.naming import to_snake_case
from det.scout import mark_tool
from det.scout.journal import Entry, FileChange, Journal
from det.scout.report import build, write
from det.scout.report.build import fill_in
from det.scout.report.render import (
    CHANGES,
    README,
    SPEC,
    changed_since,
    clean,
    cleaned,
    in_place,
    render,
)
from det.scout.report.revisions import Revision, render_changes
from det.scout.report.spec import SourceSpec, to_yaml
from det.scout.report.transform import ACCEPTANCE, make_checks, make_sql, sql_file, works_on
from det.scout.samples import Sample
from det.scout.samples import saved as saved_samples
from det.scout.settings import Settings, from_config, to_config

WRITE = ElicitResult(action="accept", content={"answer": "Yes, write it"})
SQL = sql_file(SOURCE)
EXAMPLES = Path(__file__).parent / "reports"
SHOP = [
    {"id": "9", "title": "aaaa aaaaa", "stock": "99"},
    {"id": "9", "title": "aaa", "stock": ""},
    {"id": "99", "title": "aaaaaa 9", "stock": "9"},
    {"id": "99", "title": "aaaa", "stock": "999"},
]
QUAKE = [
    {
        "id": "aa9999",
        "properties": {"mag": "9.9", "felt": None},
        "geometry": "[redacted:location]",
    }
]
PERSON = {
    "userId": "[redacted:personal]",
    "person": "[redacted:direct]",
    "<hidden>": "a name that looks like data",
}
SET_BY_AI = "Set records_at to products (worked out by the AI). Why: seen in the answer"
SAMPLED = "Pulled a sample of 60 records from 2 pages. There may be more."
CHANGED = (FileChange("configs/x.yaml", {}, {"a": 1}),)


def _step(seq: int, kind: str, summary: str, reason: str | None = None, **more: Any) -> Entry:
    changes = () if kind in ("pull", "error", "purpose", "sandbox") else CHANGED
    return Entry(seq, "2026-12-01T09:00:00+00:00", kind, summary, reason, changes, **more)


def _field(path: str, *types: str, always: bool = True, unique: bool = False) -> dict[str, Any]:
    column = None if "[]" in path else "__".join(to_snake_case(part) for part in path.split("."))
    return {"path": path, "column": column, "types": list(types)} | {
        "always_present": always,
        "unique": unique,
    }


def _mask(path: str, category: str, confirmed: bool = False) -> dict[str, Any]:
    return {"path": path, "category": category, "confirmed": confirmed}


def _paged() -> dict[str, Any]:
    return {
        "source": "shop.products",
        "purpose": "Stock levels for the weekly buying meeting. The shop team owns it.",
        "settings": {
            "website": "https://api.shop.example",
            "path": "/products",
            "key_name": None,
            "records_at": "products",
            "query": {"select": "id,title,stock"},
            "paging": {
                "how": "offset",
                "param": "skip",
                "size_param": "limit",
                "page_size": 30,
                "total_at": "total",
            },
        },
        "found": {
            "sample": {"records": 60, "names_left_out": 0},
            "fields": [
                _field("id", "integer", unique=True),
                _field("title", "string", unique=True),
                _field("stock", "integer", always=False),
            ],
            "masking": [],
            "sql_works": True,
            "pages": [
                {"page": "first", "of": 30, "ended": False, "records": SHOP[:3]},
                {"page": "last", "of": 30, "ended": True, "records": SHOP[1:]},
            ],
        },
        "records": [{"id": 1, "title": "It's", "stock": 5}, {"id": 2, "title": "b", "stock": ""}],
        "entries": [
            _step(1, "purpose", "Stock levels"),
            _step(2, "request", "Set website to https://api.shop.example", "from the docs"),
            _step(3, "record_path", "Set records_at to data", "a guess", by="scout"),
            _step(4, "record_path", "Undid: Set records_at to data", undoes=3),
            _step(5, "record_path", "Set records_at to products", "seen in the answer", by="scout"),
            _step(6, "pull", "Pulled a sample of 60 records from 2 pages. There may be more."),
        ],
        "samples": [Sample("2026-12-28T09:00:00Z", rows=60, pages=2, setup="s", complete=True)],
        "questions": ["Does the stock change during the day?"],
        "revisions": [
            Revision("2026-12-20", steps=(SET_BY_AI, SAMPLED), turned="whole"),
            Revision(
                "2026-12-29",
                asked="Do you need products that are sold out? *Yes*",
                opened=("Does the stock change during the day?",),
                closed=1,
            ),
        ],
    }


def _dated() -> dict[str, Any]:
    return {
        "source": "quakes.events",
        "purpose": "Comparing days",
        "settings": {
            "website": "https://quakes.example",
            "path": "/{version}/query",
            "path_values": {"version": "v1"},
            "key_name": None,
            "records_at": "features",
            "query": {"format": "geojson"},
            "date_filter": {"start": "starttime", "end": "endtime", "format": "date"},
            "paging": {"how": "single_page"},
        },
        "by_hand": {"query": {"format": "geojson", "type": ["quake", "blast"]}},
        "found": {
            "sample": {"records": 20, "names_left_out": 2},
            "fields": [
                _field("id", "string", unique=True),
                _field("properties.mag", "number"),
                _field("properties.felt", always=False),
                _field("geometry.coordinates", "array"),
                _field("geometry.coordinates[]", "number"),
            ],
            "masking": [_mask("geometry", "location")],
            "sql_works": True,
            "pages": [
                {"page": "only", "of": 7, "ended": False, "records": QUAKE},
            ],
        },
        "records": [
            {
                "id": "a",
                "properties": {"mag": 5, "felt": None},
                "geometry": {"coordinates": [1.5, 2]},
            }
        ],
        "entries": [
            _step(1, "request", "Set website to https://quakes.example", "from the docs"),
            _step(2, "error", "A pull stopped (extract): The API gave no records."),
            _step(3, "pull", "Pulled a sample of 13 records from 1 page, 2026-12-18."),
        ],
        "samples": [
            Sample("r1", "2026-12-18T00:00:00", "2026-12-19T00:00:00", "s", True, 13, 1),
            Sample("r2", "2026-12-21T00:00:00", "2026-12-24T00:00:00", "s", True, 7, 1),
        ],
        "questions": [],
    }


def _with_a_key() -> dict[str, Any]:
    return {
        "source": "crm.contacts",
        "purpose": "Who to invite | ask *Jo* <b>or</b> jo@example.com, +47 912 34 567",
        "settings": {
            "website": "https://api.crm.example",
            "path": "/contacts",
            "key_name": "CRM_API_KEY",
            "headers": {"X-Version": "2"},
            "date_filter": {"start": "since", "format": "iso"},
            "paging": {"how": "auto"},
        },
        "found": {
            "sample": {"records": 1, "names_left_out": 1},
            "fields": [
                _field("userId", "integer"),
                _field("person.name", "string"),
                _field("person.phones[].number", "string"),
            ],
            "masking": [
                _mask("userId", "personal", True),
                _mask("person", "direct"),
                _mask("person.name", "direct", True),
            ],
            "pages": [{"page": "only", "of": 1, "ended": False, "records": [PERSON]}],
        },
        "entries": [_step(1, "pii", "Marked userId as personal", "they said so")],
        "samples": [Sample("r1", "2026-12-18T00:00:00", "2026-12-19T00:00:00", "s", True, 1, 1)],
        "questions": ["Ask anna@example.com\n# about\n- limits", "  "],
    }


def _made(example: dict[str, Any]) -> tuple[SourceSpec, str]:
    saved = from_config(to_config(Settings(**example["settings"]))) | example.get("by_hand", {})
    spec = cleaned(fill_in(example["source"], example["purpose"], saved, example["found"]))
    text = render(
        spec,
        example["entries"],
        example["samples"],
        example["questions"],
        date(2026, 12, 29),
        revised="revisions" in example,
    )
    return spec, text


@pytest.mark.parametrize("make", [_paged, _dated, _with_a_key])
def test_the_examples(make: Any) -> None:
    example = make()
    spec, text = _made(example)
    checks = make_checks(spec, example["samples"])
    files = {README: text, SPEC: to_yaml(spec), ACCEPTANCE: checks}
    if "revisions" in example:
        files[CHANGES] = render_changes(example["revisions"])
    if spec.transforms:
        assert works_on(example["source"], spec.fields, [example["records"]])
        sql = make_sql(example["source"], spec.fields, spec.masking)
        files[spec.transforms[0].file] = sql or ""
    for one, page in zip(spec.examples, example["found"]["pages"], strict=True):
        files[one.file] = json.dumps(page["records"], indent=2) + "\n"
    folder = EXAMPLES / example["source"]
    if os.environ.get("DET_WRITE_EXAMPLES"):
        folder.mkdir(parents=True, exist_ok=True)
        for name, content in files.items():
            (folder / name).parent.mkdir(exist_ok=True)
            (folder / name).write_text(content, encoding="utf-8")
    assert {p.relative_to(folder).as_posix() for p in folder.rglob("*.*")} == set(files)
    for name, content in files.items():
        assert content == (folder / name).read_text(encoding="utf-8")
    # Any stack can use it.
    assert not re.search(
        r"bronze|silver|record_path|paginator|\bdbt\b|duckdb|max_pages", text, re.I
    )
    headings = re.findall(r"^## (\d)\. ", text, re.M)
    assert headings == [str(n) for n in range(1, 10)]


def test_free_text_is_only_text() -> None:
    _, text = _made(_with_a_key())
    assert "jo@example.com" not in text and "912 34 567" not in text and "anna@" not in text
    assert r"Who to invite \| ask \*Jo\* \<b\>or\</b\> \[hidden\]" in text
    assert r"- Ask \[hidden\] \# about - limits" in text


def test_dates_and_counts_in_free_text_stay() -> None:
    text = "Pulled 13 records, 2026-12-18 to 2026-12-19, of 1500000 or 12.500.000 since 01.02.2024"
    assert clean(text) == text


@pytest.mark.parametrize(
    "number",
    ["912 34 567", "91234567", "+47 91 23 45 67", "(555) 123-4567", "555-1234", "0912.345.678"],
)
def test_phone_numbers(number: str) -> None:
    assert clean(f"Ring Jo on {number}, or not") == "Ring Jo on [hidden], or not"


def test_values_in_the_request() -> None:
    example = _paged()
    example["by_hand"] = {
        "query": {"titles": "A|B", "owner": "jane@example.com", "team": "1234567890"}
        | {"a@b.example": 1, "c@d.example": 2, "code": "a``b"},
        "headers": {"User-Agent": "acme jane@example.com"},
        "path": "/@acme.shop/products",
    }
    _, text = _made(example)
    assert "- `titles`: `A|B`" in text and "- `team`: `1234567890`" in text
    assert "jane" not in text and "- `User-Agent`: `acme [hidden]`" in text
    assert "- `[hidden]`: `1`\n- `[hidden] 2`: `2`\n- `code`: ``` a``b ```" in text
    assert "/@acme.shop/products" in text and "Which one should the pipeline send?" in text


def test_steps_that_no_longer_count() -> None:
    first = _step(1, "record_path", "Set records_at to data", "a guess")
    again = Entry(2, first.at, "record_path", first.summary, "a guess")
    undone = _step(3, "record_path", "Undid: Set records_at to data", undoes=1)
    assert in_place([first, again, undone]) == []


def test_what_puts_a_report_out_of_date() -> None:
    first = _step(1, "record_path", "Set records_at to data")
    report = Entry(2, first.at, "report", "Wrote the report.")
    again = Entry(3, first.at, "record_path", first.summary)
    mark = _step(4, "pii", "Marked id as personal")
    back = _step(5, "pii", "Undid: Marked id as personal", undoes=4)
    assert not changed_since([first, report, again], report)
    assert changed_since([first, report, mark], report)
    assert not changed_since([first, report, mark, back], report)
    assert changed_since([first, report, _step(6, "record_path", "Undid", undoes=1)], report)
    assert changed_since([first, report, _step(7, "purpose", "Another")], report)


def test_a_long_value_takes_no_time() -> None:
    example = _paged()
    example["by_hand"] = {"query": {"ids": "a" * 200_000}}
    started = time.monotonic()
    _made(example)
    assert time.monotonic() - started < 5


def test_no_open_questions() -> None:
    _, text = _made(_paged() | {"questions": []})
    assert "## 8. Open questions\n\nNobody noted any.\n\n## 9." in text


def test_an_unknown_number_of_pages() -> None:
    example = _paged() | {"samples": [Sample("r1", rows=60)]}
    assert "can't tell how many pages" in _made(example)[1]


def _files(scout: Scout) -> dict[str, str]:
    folder = scout.root / "scout" / SOURCE
    paths = [path for path in folder.rglob("*") if path.is_file()]
    return {p.relative_to(folder).as_posix(): p.read_text(encoding="utf-8") for p in paths}


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_writing_a_report(pulled: Scout, mode: str) -> None:
    pulled.mode, pulled.answer = mode, NO
    assert "no report was written" in pulled.ok("scout_report")["message"] and not _files(pulled)
    [question] = pulled.questions
    assert question.startswith(f"Write the report about {SOURCE} for your data team?\n")
    assert question.count("\n") == 2 and "replaces" not in question
    pulled.answer = WRITE
    found = pulled.ok("scout_report", open_questions=["Who owns it?"])
    assert found["open_questions"][0] == "Who owns it?" and "hidden" not in found["message"]
    files = _files(pulled)
    names = {README, SPEC, ACCEPTANCE, SQL, "samples/first.json"}
    assert set(files) == names == set(found["files"])
    assert "It holds 1 example record with every value replaced, and no keys." in question
    assert "holds 1 example record with every value replaced." in found["message"]
    assert "cast(json_value(record, '$.id') as bigint) as id," in files[SQL]
    assert "as email,  -- maybe personal" in files[SQL]
    checks = yaml.safe_load(files[ACCEPTANCE])
    assert checks["unique"] == "id" and checks["row_counts"] == []  # one page proves nothing
    everything = "".join(files.values())
    assert KEY not in everything and "jane" not in everything and "Oslo" not in everything
    SourceSpec(**yaml.safe_load(files[SPEC]))
    [entry] = [e for e in Journal(_session()).entries() if e.kind == "report"]
    records = list_approval_records(pulled.root, settings=_session().settings())
    assert [r["status"] for r in records if r["id"] == entry.approval] == ["consumed"]
    status = pulled.ok("scout_status")
    assert status["last_report"] and "The report is in the folder" in status["next_step"]


def test_writing_it_again(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    assert "up to date already" in pulled.ok("scout_report")["message"]
    assert len(pulled.questions) == 1  # nothing to ask
    pulled.ok("scout_mark", reason="they said so", personal=["info"])
    assert "changed since the last report" in pulled.ok("scout_status")["next_step"]
    assert "It replaces the one from before." in _asked(pulled)
    found = pulled.ok("scout_start", purpose="Another reason")
    assert "changed since the last report" in found["next_step"]
    assert "| `info` | `info` | text | yes | yes |" in _files(pulled)[README]
    readme = pulled.root / "scout" / SOURCE / README
    readme.write_text("my own notes")
    pulled.answer = NO
    assert "Changes someone made to README.md will be lost." in _asked(pulled)
    assert readme.read_text() == "my own notes"


def test_sql_that_stops_working_is_taken_out(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report")
    read = build.read_fields

    async def failing(*args: Any, **more: Any) -> dict[str, Any]:
        return await read(*args, **more) | {"sql_works": False}

    monkeypatch.setattr(build, "read_fields", failing)
    pulled.ok("scout_report")
    files = _files(pulled)
    assert set(files) == {README, SPEC, ACCEPTANCE, "samples/first.json"}
    assert "couldn't make SQL that works" in files[README] and SQL not in files[README]
    assert "up to date already" in pulled.ok("scout_report")["message"]


def test_a_new_day_and_the_open_questions(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_report", open_questions=["Who owns it?", "How fresh?"])

    class Tomorrow(date):
        @classmethod
        def today(cls) -> date:
            return date(2030, 1, 1)

    monkeypatch.setattr(write, "date", Tomorrow)
    assert "up to date already" in pulled.ok("scout_report")["message"]
    pulled.ok("scout_mark", reason="they said so", personal=["info"])
    pulled.ok("scout_report")
    readme = _files(pulled)[README]
    assert "- Who owns it?" in readme and "on 2030-01-01" in readme
    found = pulled.ok("scout_report", open_questions=["Who owns it?"])
    assert "no longer in it: How fresh?" in found["next_step"]
    assert "How fresh?" not in _files(pulled)[README]


def _asked(scout: Scout) -> str:
    scout.ok("scout_report")
    return scout.questions[-1]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_notes_added_while_asking_are_kept(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    pulled.mode, pulled.answer = mode, WRITE
    pulled.ok("scout_report")
    readme = pulled.root / "scout" / SOURCE / README
    readme.write_text("first note")
    ask = write.confirm_report

    async def slow(session: Any, ctx: Any, draft: Any) -> Any:
        found = await ask(session, ctx, draft)
        if ctx.request_state is None:
            readme.write_text("second note")
        return found

    monkeypatch.setattr(write, "confirm_report", slow)
    assert "changed" in pulled.error("scout_report") and readme.read_text() == "second note"


def test_both_files_or_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    one, two, new = tmp_path / "one", tmp_path / "two", tmp_path / "new"
    one.write_text("old")
    replace = Path.replace

    def stuck(self: Path, target: Path) -> Path:
        if target == two:
            raise OSError("disk full")
        return replace(self, target)

    monkeypatch.setattr(Path, "replace", stuck)
    with pytest.raises(OSError, match="disk full"):
        write._replace({one: "1", new: "3", two: "2"})
    assert one.read_text() == "old" and [p.name for p in tmp_path.iterdir()] == ["one"]


def test_a_report_missing_from_the_history_is_written_again(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    pulled.answer = WRITE
    questions = ["Who owns it?"]
    for reports in (1, 2):  # the second time over one that was edited, with nothing else new
        with monkeypatch.context() as patch:
            patch.setattr(write.Journal, "append", lambda *_, **__: 1 / 0)
            pulled.error("scout_report", open_questions=questions)
        assert pulled.ok("scout_report")["open_questions"][0] == "Who owns it?"
        assert [e.kind for e in Journal(_session()).entries()].count("report") == reports
        assert "up to date already" in pulled.ok("scout_report")["message"]
        (pulled.root / "scout" / SOURCE / README).write_text("a note")


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_mark_made_while_asking_is_not_missed(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    pulled.mode, pulled.answer = mode, WRITE
    ask, choice = write.confirm_report, {("info",): True}

    async def slow(session: Any, ctx: Any, draft: Any) -> Any:
        found = await ask(session, ctx, draft)
        if ctx.request_state is None:  # the question was shown
            mark_tool._save(_session(), choice, choice, "r")
        return found

    monkeypatch.setattr(write, "confirm_report", slow)
    assert "changed" in pulled.error("scout_report") and not _files(pulled)


def test_text_with_a_key_or_an_address(pulled: Scout) -> None:
    pulled.answer = WRITE
    pulled.ok("scout_start", purpose="For joe@example.com")
    found = pulled.ok("scout_report", open_questions=[f"Is {KEY} right?"])
    assert "[hidden]" in found["message"] and found["open_questions"][0] == "Is [hidden] right?"
    everything = "".join(_files(pulled).values())
    assert "joe@example.com" not in everything and KEY not in everything


def test_nothing_to_report_on(scout: Scout, api: Api) -> None:
    assert "There is no sample" in scout.ok("scout_report")["message"]
    assert "at most 20" in scout.error("scout_report", open_questions=["x"] * 21)
    scout.ok("scout_start", purpose="Weekly widget counts")
    assert not scout.questions and not _files(scout)


def test_a_sample_made_with_other_settings(pulled: Scout) -> None:
    pulled.set(query={"state": "open"})
    assert "current settings" in pulled.ok("scout_report")["message"]


def test_a_linked_report_folder_is_refused(pulled: Scout, tmp_path: Path) -> None:
    (tmp_path / "elsewhere").mkdir()
    (pulled.root / "scout").mkdir(exist_ok=True)
    (pulled.root / "scout" / SOURCE).symlink_to(tmp_path / "elsewhere")
    assert "link" in json.dumps(pulled.error("scout_report"))
    assert not list((tmp_path / "elsewhere").iterdir())


@pytest.mark.parametrize(
    ("there", "gives", "total", "complete"),
    [
        (5, 3, 5, True),
        (6, 3, 6, True),
        (5, 2, 5, False),
        (30, 3, 30, False),
        (5, 3, 6, False),  # pages of 3 and 2, though there is one more
        (6, 3, None, True),  # pages of 3, 3 and 0
        (5, 3, None, False),  # pages of 3, 2 and 0: one may have been skipped
        (3, 2, None, False),  # pages of 2 and 0, because the third was skipped
    ],
)
def test_whether_a_sample_is_everything(
    scout: Scout, api: Api, there: int, gives: int, total: int | None, complete: bool
) -> None:
    """*gives*: how many records come on a page, though Scout asks for 3.

    *total*: how many the API says there are.
    """
    _pages(api, there, gives, total)
    paging = {"how": "offset", "param": "skip", "size_param": "limit", "page_size": 3}
    scout.set(records_at="items", paging=paging | ({"total_at": "total"} if total else {}))
    _counts(scout, [there] if complete else [])


@pytest.mark.parametrize(
    ("there", "more"),
    [
        (9, {"type": "offset", "offset_param": "skip", "limit": 3, "maximum_offset": 6}),
        (6, {"type": "offset", "offset_param": "skip", "limit": 3, "offset": 3}),
        (9, {"type": "page_number", "page_param": "page", "maximum_page": 2}),
        (6, {"type": "page_number", "page_param": "page", "page": 1}),
    ],
)
def test_paging_set_by_hand_to_get_only_a_part(
    scout: Scout, api: Api, there: int, more: dict[str, Any]
) -> None:
    _pages(api, there, 3)
    scout.set(records_at="items", paging={"how": "single_page"})
    [file] = (scout.root / "configs/pipelines").rglob("*.yaml")
    settings = yaml.safe_load(file.read_text())
    settings["source"]["overrides"]["paginator"] = more | {"total_path": None}
    file.write_text(yaml.safe_dump(settings))
    _counts(scout, [])


def test_no_value_is_in_the_report(pulled: Scout) -> None:
    record = {
        "id": 734512,
        "word": "Quixotic",
        "stars": "★★★☆",
        "part": -88.25,
        "place": {"deep": [["Zanzibar", {"more": "Wombat"}]]},
        "code": "K9-XQ7",
        "long": "Lorem ipsum " * 40,
        "info": f"echo {KEY}",
        "email": "someone@else.example",
        "Vermilion@example.com": 1,
    }
    _answered(record, JUNE_DAYS)
    _answered(record, JAN_DAYS)
    # What the person agrees to show in the chat still isn't for the report.
    assert "Quixotic" in json.dumps(pulled.ok("scout_sample", real_values=["word"]))
    pulled.answer = WRITE
    pulled.ok("scout_report")
    files = _files(pulled)
    [shown] = json.loads(files["samples/first.json"])
    assert shown["word"] == "aaaaaaaa" and shown["stars"] == "symbols"
    everything = "".join(files.values())
    values = ["734512", "Quixotic", "★", "88.25", "Zanzibar", "Wombat", "XQ7", "Lorem", KEY]
    assert not [value for value in [*values, "someone", "Vermilion"] if value in everything]


def test_pages_that_are_gone_from_the_report(scout: Scout, api: Api) -> None:
    paging = {"how": "offset", "param": "skip", "size_param": "limit", "page_size": 3}
    scout.set(records_at="items", paging=paging | {"total_at": "total"})
    first, middle, last = (f"samples/{name}.json" for name in ("first", "middle", "last"))
    for there, names in ((8, {first, middle, last}), (5, {first, last})):
        _pages(api, there, 3, there)
        scout.answer = PULL
        scout.ok("scout_pull", pages=5)
        scout.answer = WRITE
        message = scout.ok("scout_report")["message"]
        assert (f"Deleted {middle}, which" in message) == (middle not in names)
        files = _files(scout)
        assert {name for name in files if name.startswith("samples/")} == names
        assert f"[{last}]({last}): 2 of 2 records of the last page\n" in files[README]
        listed = yaml.safe_load(files[SPEC])["examples"]
        assert {one["file"] for one in listed} == names and listed[-1]["ended"]


def test_no_sql_if_a_field_is_named_like_the_key(pulled: Scout) -> None:
    """The source's own code never gets the key, so only Scout can hide it, after the SQL ran."""
    plugin = pulled.root / "sources/acme/widgets.py"
    plugin.write_text(plugin.read_text() + "\nEXTRA = 1\n")
    _answered({"id": 1, "state": "open"}, JAN_DAYS)
    pulled.answer = WRITE
    pulled.ok("scout_report")
    assert sql_file(SOURCE) in _files(pulled)
    _answered({"id": 1, KEY: "open"}, JAN_DAYS)
    pulled.ok("scout_report")
    files = _files(pulled)
    assert sql_file(SOURCE) not in files and KEY not in "".join(files.values())


def _pages(api: Api, there: int, gives: int, total: int | None = None) -> None:
    def body(query: dict[str, str]) -> dict[str, Any]:
        first = int(query.get("skip", int(query.get("page", 0)) * gives))
        items = [{"id": n} for n in range(there)][first : first + gives]
        return {"items": items, "total": total}

    api.body = body


def _counts(scout: Scout, expected: list[int]) -> None:
    scout.answer = PULL
    scout.ok("scout_pull", pages=5)
    [one] = saved_samples(_session())
    assert one.complete == bool(expected) and one.pages > 1
    scout.answer = WRITE
    scout.ok("scout_report")
    counts = yaml.safe_load(_files(scout)[ACCEPTANCE])["row_counts"]
    assert [count["records"] for count in counts] == expected
