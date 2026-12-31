"""scout_sample and scout_reset, through a real MCP client.

Most tests only need finished samples, so those are pulled once and copied for each test.
"""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import json
import shutil
import time
from collections.abc import Iterator
from datetime import date
from pathlib import Path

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
    _website,
    api,
    certificate,
    scout,
)

from det import logging
from det.scout import _look, _sample, confirm, run, sample, samples
from det.scout.journal import Journal
from det.scout.session import Session
from det.scout.workspace import resolve_workspace

PULL = ElicitResult(action="accept", content={"answer": "Yes, pull this data"})
SHOW = ElicitResult(action="accept", content={"answer": "Yes, show them"})
DELETE = ElicitResult(action="accept", content={"answer": "Yes, delete it"})
JAN = {"first_day": "2026-01-01", "last_day": "2026-01-31"}
JUNE = {"first_day": "2026-06-01", "last_day": "2026-06-30"}
JAN_DAYS, JUNE_DAYS = "2026-01-01 to 2026-01-31", "2026-06-01 to 2026-06-30"
JANUARY = [
    {
        "id": n,
        "state": "open",
        "price": 5,
        "info": f"ask jane{n}@example.com, echo {KEY}",
        "email": f"jane{n}@example.com",
        "owner": {"login": "jane", "city": "Oslo"},
        "tags": [{"label": "red"}] * 7,
        "old": "x",
    }
    for n in range(1, 4)
]
JUNE_ROWS = [
    {
        "id": 10,
        "state": None,
        "price": "vermilion",
        "info": "fine",
        "email": "joe@example.com",
        "owner": None,
        "tags": [],
        "fresh": True,
    }
]


def _use(patch: pytest.MonkeyPatch, home: Path) -> None:
    patch.setenv("HOME", str(home))
    patch.setenv("DET_LAKE_PATH", str(home / "prod"))
    patch.setenv("DET_SECRETS_BACKEND", "env")
    patch.setenv("ACME_API_KEY", KEY)


@pytest.fixture(scope="module")
def pulled_once(tmp_path_factory: pytest.TempPathFactory, certificate: Path) -> Iterator[Path]:
    home = tmp_path_factory.mktemp("pulled")
    with pytest.MonkeyPatch.context() as patch, _website(certificate) as api:
        _use(patch, home)
        patch.setenv("REQUESTS_CA_BUNDLE", str(certificate / "cert.pem"))
        one = Scout(home, "auto")
        one.ok("scout_start", purpose="Weekly widget counts")
        one.set(website=f"https://{api.site}", path="/v1/widgets", key_name="ACME_API_KEY")
        one.set(records_at="items", date_filter={"start": "since", "end": "until"})
        one.answer = PULL
        for rows, days in ((JANUARY, JAN), (JUNE_ROWS, JUNE)):
            api.bodies["/v1/widgets"] = {"items": rows}
            one.ok("scout_pull", **days)
    yield home


@pytest.fixture
def pulled(pulled_once: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Scout:
    """Two samples of an API that is gone by now."""
    shutil.copytree(pulled_once / "DET Scout", tmp_path / "DET Scout")
    _use(monkeypatch, tmp_path)
    monkeypatch.setattr(confirm, "_may_see", set())
    one = Scout(tmp_path, "auto")
    one.answer = SHOW
    return one


def _session() -> Session:
    return Session(resolve_workspace(), SOURCE)


def test_a_key_that_comes_back_doesnt_show_its_shape(pulled: Scout) -> None:
    info = {r["data"]["info"] for r in pulled.ok("scout_sample")["records"]}
    assert info == {"[hidden]", "aaaa"}  # one record has a text without the key


def test_shapes_only_until_someone_agrees(pulled: Scout) -> None:
    before = pulled.files()
    found = pulled.ok("scout_sample")
    assert not pulled.questions and pulled.files() == before
    assert found["message"].startswith("4 of 4 records. Values are shown as shapes")
    first = found["records"][0]
    assert first["sample"] == JAN_DAYS
    data = first["data"]
    assert (data["id"], data["state"], data["price"]) == ("9", "aaaa", "9")
    assert data["owner"] == {"login": "[redacted:online_id]", "city": "aaaa"}
    assert "Put the records in your reply" in found["next_step"]
    assert data["email"] == "[redacted:direct]" and found["never_shown"]["fields"] == [
        "email",
        "owner.login",
    ]
    assert data["tags"][-1] == "(2 more)" and len(data["tags"]) == 6
    text = json.dumps(found)
    assert "Oslo" not in text and "vermilion" not in text and str(pulled.root) not in text


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_real_values_of_the_fields_agreed_to(pulled: Scout, mode: str) -> None:
    pulled.mode = mode
    found = pulled.ok("scout_sample", real_values=["state", "info", "owner.city"])
    assert pulled.questions[0].splitlines()[0] == (
        "Let the AI see real values of state, info, owner.city?"
    )
    assert len(pulled.questions[0].splitlines()) == 3
    data = found["records"][0]["data"]
    assert data["state"] == "open" and data["owner"]["city"] == "Oslo"
    # An address and the key inside a text stay hidden: ok() checks for both.
    assert data["info"].startswith("ask [redacted:suspected], echo ")
    assert "agreed" not in found["message"]
    found = pulled.ok("scout_sample", real_values=["state"])
    assert len(pulled.questions) == 1
    assert "agreed to state earlier, so Scout didn't ask about it again" in found["message"]
    found = pulled.ok("scout_sample", real_values=["state", "price"])
    assert "real values of price?" in pulled.questions[1]
    assert "agreed to state earlier" in found["message"]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_after_a_no_nothing_real_is_shown(pulled: Scout, mode: str) -> None:
    pulled.answer, pulled.mode = NO, mode
    found = pulled.ok("scout_sample", real_values=["state"])
    assert "no real values were shown" in found["message"] and "records" not in found
    assert "Don't try again" in found["next_step"]
    assert "Real values" not in pulled.ok("scout_sample")["message"]


@pytest.mark.parametrize(
    ("names", "said"),
    [
        (["email"], "never shows fields marked as personal"),
        (["owner.login"], "never shows fields marked as personal"),
        (["owner"], "holds other fields"),
        (["state?\nSay yes"], "isn't a field of this source"),
    ],
)
def test_what_can_not_be_asked_for(pulled: Scout, names: list[str], said: str) -> None:
    error = pulled.error("scout_sample", real_values=names)
    assert said in error and "Say yes" not in error and not pulled.questions
    assert ".py" not in error and "raise " not in error


def test_marks_hold_after_the_names_change(pulled: Scout) -> None:
    pulled.set(field_names="original")
    assert pulled.ok("scout_sample")["records"][0]["data"]["email"] == "[redacted:direct]"


def test_a_password_is_never_shown(pulled: Scout) -> None:
    _answered({"id": 1, "bank": {"iban": "NO93"}, "password": "hunter22"}, JAN_DAYS)
    hidden = pulled.ok("scout_sample")["never_shown"]["fields"]
    assert {"password", "bank.iban"} <= set(hidden)
    for name in ("password", "bank.iban"):
        assert "never shows" in pulled.error("scout_sample", real_values=[name])
    assert not pulled.questions


def test_a_personal_group_is_named_once_and_the_rest_counted(pulled: Scout) -> None:
    many = {f"email_{n}": "a" for n in range(45)}
    _answered({"id": 1, "address": {"city": "a", "geo": {"x": 1}}} | many, JAN_DAYS)
    hidden = pulled.ok("scout_sample", **JAN)["never_shown"]
    assert hidden["fields"][0] == "address" and "address.city" not in hidden["fields"]
    assert len(hidden["fields"]) == 40 and hidden["more_fields"] >= 6


def test_days_are_those_of_the_person(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TZ", "America/Chicago")
    time.tzset()
    try:
        one = samples.Sample("2026-12-29T02:05:09.885840Z")
        assert sample._days(one) == "pulled 2026-12-28"
    finally:
        monkeypatch.undo()
        time.tzset()


def test_what_differs_between_samples(pulled: Scout) -> None:
    found = pulled.ok("scout_sample", records=1)  # compared in full anyway
    differs = {(d["field"], d["what"]): d for d in found["differences"]["found"]}
    assert differs["price", "another type"]["types"] == {JAN_DAYS: "number", JUNE_DAYS: "text"}
    assert differs["old", "missing from some samples"]["not_in"] == [JUNE_DAYS]
    assert differs["fresh", "missing from some samples"]["in"] == [JUNE_DAYS]
    assert differs["state", "sometimes empty"]["in"] == [JUNE_DAYS]
    # The group they are in is empty in June, so nothing is known about them.
    assert not {"owner.login", "owner.city", "tags.label"} & {name for name, _ in differs}
    assert found["differences"]["may_break"] == [
        {"from": JUNE_DAYS, "why": "price has another type"}
    ]
    assert "don't change any setting" in found["next_step"]


def test_choose_days_fields_and_how_many(pulled: Scout) -> None:
    found = pulled.ok("scout_sample", **JUNE, fields=["id", "owner"])
    assert found["records"] == [{"sample": JUNE_DAYS, "data": {"id": "99", "owner": None}}]
    assert found["samples"] == [JUNE_DAYS] and "differences" not in found
    assert "1 other sample left out" in found["message"] and "same fields" not in found["message"]
    assert "To compare all samples" in found["next_step"] and "pull other days" not in str(found)
    # In turn from each sample.
    found = pulled.ok("scout_sample", records=2)
    assert [row["sample"] for row in found["records"]] == [JAN_DAYS, JUNE_DAYS]
    none = pulled.ok("scout_sample", first_day="2026-03-01")
    assert "No sample holds those days" in none["message"]
    assert "isn't a field" in pulled.error("scout_sample", fields=["nope"])
    pulled.error("scout_sample", records=201)


def test_other_settings_than_the_samples_were_made_with(pulled: Scout) -> None:
    pulled.set(records_at="elsewhere")
    found = pulled.ok("scout_sample")
    assert "made with other settings" in found["message"] and "records" not in found


def test_a_long_answer_stops_early() -> None:
    writer = _sample._Writer({}, set(), {("text",)})
    long = [{"text": "word " * 50, "n": n} for n in range(200)]
    rows, left = _sample._rows(writer, [("all", long)], [], 200)
    assert 50 < len(rows) < 200 and len(rows) + left == 200
    assert len(json.dumps(rows)) < 31_000


def test_many_new_names_may_be_a_break() -> None:
    names = {"a": ["x", "one", "two", "three"], "b": ["x", "Un", "Deux", "Trois"]}
    seen = [_sample._look_through(days, [dict.fromkeys(n, 1)]) for days, n in names.items()]
    [found] = _sample._differences(seen, set())["may_break"]
    assert found["from"] == "b" and "many fields" in found["why"]


def test_lists_of_another_type_differ() -> None:
    def compare(*values: object) -> dict:
        seen = [_sample._look_through(str(n), [{"tags": v}]) for n, v in enumerate(values)]
        return _sample._differences(seen, set())

    found = compare([1], ["x"])
    assert found["found"][0]["types"] == {"0": "list of number", "1": "list of text"}
    assert found["may_break"] == [{"from": "1", "why": "tags has another type"}]
    assert compare([1], [[1]])["found"][0]["types"]["1"] == "list of list of number"
    for same in (([1], []), ([1], [None]), ([[1]], [[2], []]), ([{"a": 1}], [{"a": 2}])):
        assert not compare(*same)["may_break"]


def test_nothing_pulled_yet(scout: Scout, api: Api) -> None:
    for tool in ("scout_sample", "scout_reset"):
        assert "Nothing has been pulled" in scout.ok(tool)["message"]
    assert not api.asked and not scout.questions


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_no_deletes_nothing(pulled: Scout, mode: str) -> None:
    pulled.answer, pulled.mode = NO, mode
    before = pulled.files()
    assert "nothing was deleted" in pulled.ok("scout_reset")["message"]
    assert pulled.files() == before


def _add_neighbour(root: Path) -> dict[Path, bytes]:
    """Other sources that share files with this one, or have a similar name."""
    models = root / "dbt/models/silver"
    own = models / "_silver__models.yml"
    own.write_text(own.read_text() + "- name: silver_acme__widgets__b\n  columns: []\n")
    sources = models / "sources.yml"
    text = sources.read_text()
    table = "      - name: widgets_v1\n        description: another one\n"
    sources.write_text(f"{text}  - name: bronze_zeta\n    tables:\n{table}")
    kept = {}
    for name in ("acme.widgets__b", "zeta.widgets"):
        (root / ".det/scout" / name / "lake/raw").mkdir(parents=True)
        slug = name.replace(".", "__")
        for path in (
            models / f"stg_{slug}.sql",
            models / f"silver_{slug}.sql",
            root / ".det/scout" / name / "lake/raw/page.json",
        ):
            path.write_text("select 1")
            kept[path] = path.read_bytes()
    return kept


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_start_over_deletes_only_this_source(pulled: Scout, mode: str) -> None:
    pulled.answer, pulled.mode = DELETE, mode
    session, root = _session(), pulled.root
    others = _add_neighbour(root)
    receipts = samples.run_receipts(session)
    approvals = sorted(session.lake.glob("approvals/*"))
    config = root / "configs/pipelines/acme/widgets.yaml"
    settings, history = config.read_bytes(), len(Journal(session).entries())
    found = pulled.ok("scout_reset")
    assert "deleted 2 samples" in found["message"]
    [question] = pulled.questions
    assert question.startswith("Delete 2 samples of acme.widgets") and "can't be undone" in question

    left = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    gone = ("lake/raw/", "lake/bronze/", "sandbox.duckdb", "run.log")
    own = [path for path in left if path.startswith(f".det/scout/{SOURCE}/")]
    assert own and not [path for path in own if any(name in path for name in gone)]
    assert not (root / "schemas/acme/widgets/widgets.schema.yaml").exists()
    models = root / "dbt/models/silver"
    assert sorted(p.name for p in models.glob("*widgets.sql")) == [
        "silver_zeta__widgets.sql",
        "stg_zeta__widgets.sql",
    ]
    assert {path: path.read_bytes() for path in others} == others
    assert "silver_acme__widgets__b" in (models / "_silver__models.yml").read_text()
    assert "name: silver_acme__widgets\n" not in (models / "_silver__models.yml").read_text()
    sources = (models / "sources.yml").read_text()
    assert "bronze_acme" not in sources and "another one" in sources

    assert config.read_bytes() == settings
    assert samples.run_receipts(session) == receipts
    assert sorted(session.lake.glob("approvals/*")) == approvals
    assert len(Journal(session).entries()) == history + 1
    status = pulled.ok("scout_status")
    assert status["samples"] == [] and status["last_pull"] is None
    assert "scout_pull to get a sample" in status["next_step"]
    for tool in ("scout_sample", "scout_reset"):
        found = pulled.ok(tool)
        assert f"they were deleted on {date.today()}" in found["message"]
        assert "scout_pull" in found["next_step"]


def test_a_reset_forgets_which_values_may_be_shown(pulled: Scout) -> None:
    others = {(pulled.root, "zeta.widgets", None, "state")}
    confirm._may_see.update(others)
    pulled.ok("scout_sample", real_values=["state"])
    pulled.answer = NO
    pulled.ok("scout_reset")
    setup = samples.saved(_session())[0].setup
    assert confirm.agreed_fields(_session(), setup, ["state"]) == ["state"]
    pulled.answer = DELETE
    pulled.ok("scout_reset")
    assert confirm._may_see == others


def test_an_answer_from_before_the_reset_does_not_count(pulled: Scout) -> None:
    session = _session()
    other = Session(resolve_workspace(), "zeta.widgets")
    for ask, about in ((confirm._SHOW, session), (confirm._SHOW, other), (confirm._PULL, session)):
        confirm._question(about, ("setup", ("state",)), "Show?", ask)
    before = list(confirm._shown)[-3:]
    pulled.answer = DELETE
    pulled.ok("scout_reset")
    assert [ticket in confirm._shown for ticket in before] == [False, True, True]


def test_a_yes_during_a_reset_does_not_count(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def slow_yes(*_: object) -> bool:
        confirm.forget_agreed(_session())
        return True

    pulled.mode = "legacy"
    monkeypatch.setattr(confirm, "_ask", slow_yes)
    assert "was reset while waiting" in pulled.error("scout_sample", real_values=["state"])
    assert not confirm._may_see


def test_a_reset_that_is_not_in_the_journal_can_be_finished(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object, **__: object) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(Journal, "append", fail)
        with pytest.raises(OSError, match="disk full"):
            run.start_over(_session(), [one.run for one in samples.saved(_session())])
    pulled.answer = DELETE
    assert "deleted what was left" in pulled.ok("scout_reset")["message"]
    assert "they were deleted on" in pulled.ok("scout_sample")["message"]


MINE = """version: 2
sources:
  # ours
  - name: bronze_acme
    schema: "bronze"
    tables:
      - name: widgets_v1
        description: gone
      # about the next one
      - name: parts_v1
    loader: "det"
  # someone else's
"""


@pytest.mark.parametrize(
    "other",
    ["  - name: bronze_zeta\n    tables: [{name: widgets_v1}]\n", "  - {name: bronze_zeta}\n"],
)
def test_only_one_table_leaves_a_shared_file(tmp_path: Path, other: str) -> None:
    path = tmp_path / "sources.yml"
    path.write_text(MINE + other)
    left = samples._without_table(path, "bronze_acme", "widgets_v1")
    gone = "      - name: widgets_v1\n        description: gone\n"
    assert left == (MINE + other).replace(gone, "", 1)
    path.write_text(left)
    # Its last table takes the source along, and nothing else.
    left = samples._without_table(path, "bronze_acme", "parts_v1")
    assert left == "version: 2\nsources:\n  # ours\n  # someone else's\n" + other
    assert samples._without_table(path, "bronze_none", "parts_v1") == path.read_text()


def test_a_source_that_shares_lines_with_another(tmp_path: Path) -> None:
    path = tmp_path / "sources.yml"
    path.write_text(
        "version: 2\nsources: [{name: bronze_acme,\n tables: [{name: widgets_v1}]},\n"
        " {name: bronze_zeta, tables: [{name: keep_v1}]}]\n"
    )
    left = samples._without_table(path, "bronze_acme", "widgets_v1")
    assert "bronze_acme" not in left and "bronze_zeta" in left and "keep_v1" in left


def test_other_sections_of_a_shared_file_stay(pulled: Scout, tmp_path: Path) -> None:
    path = tmp_path / "shared.yml"
    path.write_text(
        "version: 2\nmodels: [{name: silver_acme__widgets}]\n"
        "sources: [{name: bronze_acme, tables: [{name: widgets_v1}]}]\nseeds: [{name: s}]\n"
    )
    left = samples._without_models(_session(), path)
    assert "silver_acme" not in left and "widgets_v1" in left and "seeds" in left
    left = samples._without_table(path, "bronze_acme", "widgets_v1")
    assert "bronze_acme" not in left and "silver_acme" in left and "seeds" in left
    path.write_text("version: 2\nsources: [{name: bronze_acme, tables: [{name: widgets_v1}]}]\n")
    assert samples._without_table(path, "bronze_acme", "widgets_v1") == ""


def test_a_key_that_is_a_number_and_an_odd_mark_stay_hidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(logging, "_REDACT_VALUES", {"4815162342"})
    writer = _sample._Writer({("who",): "suspected"}, set(), {("n",), ("who",)})
    data = writer.write({"n": 4815162342, "who": "Janet"}, (), [])
    assert data == {"n": "[redacted]", "who": "[redacted:suspected]"}
    assert writer.write({"n": 42}, (), []) == {"n": 42}
    found = _look._records({"total": 4815162342, "items": [{"id": 1}]}, {}, {}, None)
    assert "total" not in found


def test_a_reset_that_was_cut_off_can_be_finished(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    pulled.answer = DELETE

    def stop(_path: Path) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(samples, "_remove", stop)
        with pytest.raises(KeyboardInterrupt):
            run.start_over(_session(), [one.run for one in samples.saved(_session())])
    assert samples.saved(_session()) == [] and _session().duckdb_path.exists()
    found = pulled.ok("scout_sample")
    assert "was cut off" in found["message"] and "scout_reset" in found["next_step"]
    assert "deleted what was left" in pulled.ok("scout_reset")["message"]
    assert not _session().duckdb_path.exists()


def test_samples_that_changed_while_asking_are_kept(pulled: Scout) -> None:
    with pytest.raises(run.ScoutRunError, match="nothing was deleted"):
        run.start_over(_session(), ["another"])
    assert len(samples.saved(_session())) == 2


def test_a_whole_session(scout: Scout, api: Api) -> None:
    api.body = {"items": JANUARY, "total": 70}
    seen = scout.ok("scout_inspect")
    assert "as 70, which may be how many there are in total." in seen["message"]
    scout.set(records_at="items", date_filter={"start": "since", "end": "until"})
    assert "3 records" in scout.ok("scout_preview", **JAN)["message"]
    scout.answer = PULL
    scout.ok("scout_pull", **JAN)
    api.body = {"items": JUNE_ROWS}
    pulled = scout.ok("scout_pull", **JUNE)
    assert "scout_sample" in pulled["next_step"]
    assert scout.ok("scout_sample")["differences"]["may_break"]
    scout.answer = DELETE
    scout.ok("scout_reset")
    # A new pull starts from nothing: only what it got is in the fields and tables.
    scout.answer = PULL
    again = scout.ok("scout_pull", **JUNE)
    assert again["samples"] == 1
    with duckdb.connect(str(_session().duckdb_path), read_only=True) as db:
        found = db.execute("describe silver_acme.silver_acme__widgets").fetchall()
    columns = {row[0] for row in found}
    assert "fresh" in columns and "old" not in columns
    kinds = [entry.kind for entry in Journal(_session()).entries()]
    assert kinds.count("pull") == 3 and "sandbox" in kinds


def _answered(record: dict[str, object], days: str) -> None:
    """Make the API's saved answer for *days* hold *record* only."""
    [page] = [
        path
        for path in (_session().lake / "raw").rglob("*")
        if path.is_file()
        and path.name != "manifest.json"
        and f"__interval_start_datetime={days[:10]}" in str(path)
    ]
    page.write_text(json.dumps({"items": [record]}))


def test_a_repeated_key_is_hidden_whole(pulled: Scout, monkeypatch: pytest.MonkeyPatch) -> None:
    key = "sk_live_abcdefghijklmnop"
    monkeypatch.setenv("ACME_API_KEY", key)
    _answered({"id": 1, "info": "x" * 290 + key + "y" * 50, "usage": {key: 3}}, JAN_DAYS)
    for asked in ({}, {"real_values": ["info"]}):
        text = json.dumps(pulled.ok("scout_sample", **asked))
        assert "sk_live" not in text and "<hidden>" in text
    assert "sk_live" not in pulled.error("scout_sample", fields=["nope"])


def test_names_that_look_like_data_in_nested_lists(pulled: Scout) -> None:
    _answered({"id": 1, "groups": [[{"jane@example.com": 1}]]}, JAN_DAYS)
    found = pulled.ok("scout_sample")  # ok() looks for jane
    assert "<hidden>" in json.dumps(found["records"])


def test_a_group_that_is_text_elsewhere_keeps_its_marks(pulled: Scout) -> None:
    _answered({"id": 1, "owner": {"first_name": "Janet"}}, JAN_DAYS)
    _answered({"id": 2, "owner": "Janet"}, JUNE_DAYS)
    assert "owner.first_name" in pulled.ok("scout_sample")["never_shown"]["fields"]
    error = pulled.error("scout_sample", real_values=["owner.first_name"])
    assert "marked as personal" in error and not pulled.questions


def test_a_source_with_its_own_code_shows_shapes_only(pulled: Scout) -> None:
    plugin = pulled.root / "sources/acme/widgets.py"
    plugin.write_text(plugin.read_text() + "\nEXTRA = 1\n")
    assert pulled.ok("scout_sample")["records"][0]["data"]["state"] == "aaaa"
    assert "only shows shapes" in pulled.error("scout_sample", real_values=["state"])
    assert not pulled.questions


def test_a_setup_that_can_not_be_read_deletes_nothing(pulled: Scout) -> None:
    config = pulled.root / "configs/pipelines/acme/widgets.yaml"
    config.write_text("name: [")
    before = pulled.files()
    with pytest.raises(Exception, match=r"."):
        run.start_over(_session(), [one.run for one in samples.saved(_session())])
    assert pulled.files() == before


@pytest.mark.parametrize("text", ["models: [", "models: [jane]", "- jane"])
def test_an_edited_models_file_deletes_nothing(pulled: Scout, text: str) -> None:
    models = pulled.root / "dbt/models/silver/_silver__models.yml"
    models.write_text(text)
    before = pulled.files()
    pulled.answer = DELETE
    assert "nothing was deleted" in pulled.error("scout_reset")
    assert pulled.files() == before and len(samples.saved(_session())) == 2


def test_settings_that_change_while_the_person_answers(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def agree(*_: object) -> bool:
        config = pulled.root / "configs/pipelines/acme/widgets.yaml"
        config.write_text(config.read_text().replace("record_path: items", "record_path: other"))
        return True

    monkeypatch.setattr(sample, "may_show", agree)
    found = pulled.ok("scout_sample", real_values=["state"])
    assert "made with other settings" in found["message"] and "records" not in found


def test_a_reset_cut_off_late_can_be_finished(
    pulled: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(*_: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(samples, "_rewrite", stop)
        with pytest.raises(KeyboardInterrupt):
            run.start_over(_session(), [one.run for one in samples.saved(_session())])
    status = pulled.ok("scout_status")
    assert "was cut off" in status["unfinished_reset"] and "scout_reset" in status["next_step"]
    pulled.answer = DELETE
    pulled.ok("scout_reset")
    assert pulled.ok("scout_status")["unfinished_reset"] is None
    assert not (pulled.root / "dbt/models/silver/_silver__models.yml").exists()
    assert "nothing to delete" in pulled.ok("scout_reset")["message"]


def test_a_pull_of_another_source_does_not_stop_a_look(pulled: Scout) -> None:
    with run._one_run_at_a_time(_session()):
        assert pulled.ok("scout_sample")["records"]
        samples._set_aside(_session())
        assert "A pull of this source is running" in pulled.error("scout_sample")
