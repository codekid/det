"""Scout's journal: append-only entries, pull links, and undo."""

from __future__ import annotations

import json
import multiprocessing
import os
import shutil
import threading
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from det.errors import DetConfigError, DetConflictError, DetError, DetNotFoundError
from det.scout.journal import KINDS, Entry, Journal
from det.scout.session import open_session
from det.scout.workspace import Workspace
from det.scout.yaml_edit import join_key

PIPELINE = "configs/pipelines/acme/widgets.yaml"
DOC = {
    "name": "acme.widgets",
    "source": {"type": "acme.widgets", "overrides": {"max_pages": 2, "note": None}},
    "wire_version": 1,
    "dbt": {"silver": {"unique_key": ["__row_hash"]}, "stg": {}},
}


@pytest.fixture
def journal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Journal:
    Workspace(tmp_path.resolve()).ensure()
    for key in ("", "_RAW", "_BRONZE", "_OPS"):
        monkeypatch.delenv(f"DET_LAKE_PATH{key}", raising=False)
    for key in ("DET_LAKE_MODE", "DET_ICEBERG_CATALOG", "DET_ICEBERG_REST_URI"):
        monkeypatch.delenv(key, raising=False)
    path = tmp_path / PIPELINE
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(DOC, sort_keys=False), encoding="utf-8")
    return Journal(open_session(Workspace(tmp_path.resolve()), "acme.widgets"))


def _doc(journal: Journal) -> dict:
    return yaml.safe_load((journal.session.workspace.root / PIPELINE).read_text())


def _change(journal: Journal, values: dict, **kwargs):
    return journal.change(
        "request", "Changed it", reason="because", files={PIPELINE: values}, **kwargs
    )


def test_entries_are_numbered_and_appended(journal: Journal) -> None:
    assert journal.entries() == []
    first = journal.append("purpose", "Track releases", reason="Asked by Ops")
    second = journal.append("inspect", "30 records per page", by="scout")
    assert [first.seq, second.seq] == [1, 2]
    assert journal.entries() == [first, second]
    raw = [json.loads(line) for line in journal.path.read_text().splitlines()]
    assert raw[0]["kind"] == "purpose" and raw[0]["at"].endswith("Z")


def test_rejects_unknown_kind_and_empty_text(journal: Journal) -> None:
    with pytest.raises(ValueError, match="unknown journal kind"):
        journal.append("nope", "x")  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="summary"):
        journal.append("inspect", " ")
    with pytest.raises(ValueError, match="reason"):
        journal.change("naming", "x", reason=" ", files={PIPELINE: {"name": "y"}})
    assert journal.entries() == []


def test_kinds_match_the_design_doc() -> None:
    text = (Path(__file__).resolve().parents[2] / "docs" / "scout.md").read_text()
    listed = text.split("\nKinds: ", 1)[1].split(".\n", 1)[0]
    assert tuple(k.strip().strip("`") for k in listed.split(",")) == KINDS


def test_pull_links_approval_and_receipts(journal: Journal) -> None:
    receipt = "runs/dt=2026-12-25/acme.widgets/extract__x__1.json"
    path = journal.session.lake / receipt
    path.parent.mkdir(parents=True)
    path.write_text("{}")
    entry = journal.append("pull", "Pulled Dec 1-7", approval="apr_1", receipts=[receipt])
    assert journal.entries() == [entry]
    assert entry.approval == "apr_1" and entry.receipts == (receipt,)

    # Receipts can be switched off; the pull still has to be on record.
    entry = journal.append("pull", "Pulled Dec 8", approval="apr_2", reason="Receipts are off")
    for approval, receipts in [(None, [receipt]), ("apr_1", []), ("apr_1", ["runs/none.json"])]:
        with pytest.raises(ValueError, match="receipt"):
            journal.append("pull", "x", approval=approval, receipts=receipts)
    outside = journal.session.lake / ".." / "journal.jsonl"
    assert outside.exists()
    with pytest.raises(ValueError, match="not found in the sandbox lake"):
        journal.append("pull", "x", approval="apr_1", receipts=["../journal.jsonl"])
    assert journal.entries()[-1] == entry and len(journal.entries()) == 2


@pytest.mark.parametrize("old", ["2026-01-01", "2026-01-01 10:00:00+02:00", "{200: ok, 404: no}"])
def test_undo_restores_values_json_cannot_hold(journal: Journal, old: str) -> None:
    path = journal.session.workspace.root / PIPELINE
    path.write_text(path.read_text() + f"extra: {old}\n")
    before = _doc(journal)
    entry = _change(journal, {"extra": {"200": "ok"}})
    assert journal.entries() == [entry]
    journal.undo()
    assert repr(_doc(journal)) == repr(before)


def test_undo_restores_a_blank_section(journal: Journal) -> None:
    path = journal.session.workspace.root / PIPELINE
    path.write_text(path.read_text() + "bronze:\n")
    _change(journal, {"bronze.naming.style": "identity"})
    assert _doc(journal)["bronze"] == {"naming": {"style": "identity"}}
    journal.undo()
    assert _doc(journal) == {**DOC, "bronze": None}


@pytest.mark.parametrize(
    "values",
    [
        {"source.overrides.max_pages": 5},
        {"source.overrides.note": "set"},
        {"source.overrides.note": None, "source.overrides.path": None},
        {"bronze.naming.style": "identity"},
        {"dbt.stg.rename": {"a": "b"}},
        {"dbt.silver.unique_key": ["id"], "bronze.a.b": 1, "bronze.a.c": 2, "wire_version": True},
        {join_key("source", "overrides", "a.b\\c"): 1},
    ],
    ids=["replace", "null", "null_vs_absent", "new_section", "empty_section", "many", "dotted"],
)
def test_undo_round_trip(journal: Journal, values: dict) -> None:
    entry = _change(journal, values)
    changed = _doc(journal)
    assert changed != DOC or values == {"wire_version": True}
    undo = journal.undo()
    assert _doc(journal) == DOC
    assert yaml.safe_dump(_doc(journal)) == yaml.safe_dump(DOC)  # True is not 1
    assert undo.undoes == entry.seq and undo.kind == entry.kind
    assert [e.seq for e in journal.entries()] == [1, 2]
    with pytest.raises(DetNotFoundError) as err:
        journal.undo()
    assert err.value.code == "scout_nothing_to_undo"


def test_undo_steps_back_through_changes_only(journal: Journal) -> None:
    _change(journal, {"source.overrides.max_pages": 5})
    _change(journal, {"source.overrides.max_pages": 9})
    journal.append("inspect", "Looked again")
    journal.undo()
    assert _doc(journal)["source"]["overrides"]["max_pages"] == 5
    _change(journal, {"source.overrides.max_pages": 7})
    journal.undo()
    assert _doc(journal)["source"]["overrides"]["max_pages"] == 5
    journal.undo()
    assert _doc(journal) == DOC
    assert [e.undoes for e in journal.entries()] == [None, None, None, 2, None, 5, 1]


def test_unchanged_value_records_the_decision_only(journal: Journal) -> None:
    entry = _change(journal, {"source.overrides.max_pages": 2})
    assert entry.changes == ()
    with pytest.raises(DetNotFoundError):
        journal.undo()


def test_undo_refuses_to_overwrite_an_outside_edit(journal: Journal) -> None:
    _change(journal, {"source.overrides.max_pages": 5})
    path = journal.session.workspace.root / PIPELINE
    path.write_text(path.read_text().replace("max_pages: 5", "max_pages: 50"))
    with pytest.raises(DetConflictError) as err:
        journal.undo()
    assert err.value.code == "scout_undo_conflict"
    assert _doc(journal)["source"]["overrides"]["max_pages"] == 50
    assert len(journal.entries()) == 1


def test_undo_after_an_interrupted_change_or_undo(journal: Journal) -> None:
    path = journal.session.workspace.root / PIPELINE
    original = path.read_text()
    _change(journal, {"source.overrides.max_pages": 5, "bronze.naming.style": "identity"})
    path.write_text(original)  # recorded, but the file never changed
    journal.undo()
    assert _doc(journal) == DOC


@pytest.mark.parametrize("in_journal", [False, True])
def test_failed_change_leaves_file_and_journal_alone(
    journal: Journal, monkeypatch: pytest.MonkeyPatch, in_journal: bool
) -> None:
    path = journal.session.workspace.root / PIPELINE
    original = path.read_text()

    fsync, reached = os.fsync, []

    def full_disk(fd: int) -> None:
        if journal.path.exists() and os.path.samestat(os.fstat(fd), journal.path.stat()):
            reached.append(fd)
        if reached or not in_journal:
            raise OSError("disk full")
        fsync(fd)

    monkeypatch.setattr("det.scout.journal.os.fsync", full_disk)
    with pytest.raises(OSError, match="disk full"):
        _change(journal, {"wire_version": 2})
    assert path.read_text() == original and journal.path.read_bytes() == b""
    assert bool(reached) == in_journal
    assert [p.name for p in path.parent.iterdir()] == ["widgets.yaml"]


def test_failed_swap_takes_the_entry_back(
    journal: Journal, monkeypatch: pytest.MonkeyPatch
) -> None:
    def denied(*_args: object) -> None:
        raise PermissionError("denied")

    journal.append("inspect", "one")
    monkeypatch.setattr("det.scout.journal.os.replace", denied)
    with pytest.raises(PermissionError):
        _change(journal, {"wire_version": 2})
    assert _doc(journal) == DOC
    assert [e.summary for e in journal.entries()] == ["one"]


@pytest.mark.parametrize(
    "file",
    ["../x.yaml", "/etc/hosts", ".det/scout/x.yaml", "data/lake/x.yaml", "configs/run.sh"],
)
def test_changes_only_config_and_schema_files(journal: Journal, file: str) -> None:
    with pytest.raises(ValueError, match="not a config or schema file"):
        journal.change("naming", "x", reason="y", files={file: {"a": 1}})


def test_rejects_overlapping_paths_and_non_mappings(journal: Journal) -> None:
    with pytest.raises(ValueError, match="overlapping"):
        _change(journal, {"source": {}, "source.overrides.max_pages": 1})
    with pytest.raises(ValueError, match="not a mapping"):
        _change(journal, {"name.first": 1})
    assert _doc(journal) == DOC and journal.entries() == []


def test_half_written_line_is_dropped(journal: Journal) -> None:
    journal.append("inspect", "one")
    with journal.path.open("a") as fh:
        fh.write('{"seq": 2, "at"')
    assert len(journal.entries()) == 1
    assert journal.append("inspect", "two").seq == 2
    assert [e.summary for e in journal.entries()] == ["one", "two"]


def test_damaged_line_is_reported(journal: Journal) -> None:
    journal.append("inspect", "one")
    journal.path.write_text("garbage\n" + journal.path.read_text())
    with pytest.raises(DetError) as err:
        journal.entries()
    assert err.value.code == "scout_journal_damaged"
    assert err.value.details["line"] == 1


def _append_many(journal: Journal, count: int) -> None:
    for _ in range(count):
        journal.append("inspect", "x")


def test_two_processes_never_share_a_number(journal: Journal) -> None:
    ctx = multiprocessing.get_context("spawn")
    workers = [ctx.Process(target=_append_many, args=(journal, 25)) for _ in range(3)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(60)
        assert worker.exitcode == 0
    assert [e.seq for e in journal.entries()] == list(range(1, 76))


def _change_many(journal: Journal, name: str, count: int) -> None:
    for number in range(count):
        _change(journal, {f"{name}.n{number}": number})


def test_two_sessions_editing_one_file_keep_both_edits(journal: Journal) -> None:
    other = Journal(open_session(journal.session.workspace, "acme.orders"))
    ctx = multiprocessing.get_context("spawn")
    workers = [
        ctx.Process(target=_change_many, args=(j, name, 15))
        for j, name in ((journal, "one"), (other, "two"))
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(60)
        assert worker.exitcode == 0
    expected = {f"n{n}": n for n in range(15)}
    assert _doc(journal)["one"] == _doc(journal)["two"] == expected


SCHEMA = "schemas/acme/widgets/widgets.schema.yaml"
RENAME = {
    PIPELINE: {"dbt.stg.rename": {"user": "author"}},
    SCHEMA: {"properties.author": {"type": "string"}, "title": "Widgets"},
}


@pytest.fixture
def schema(journal: Journal) -> Path:
    path = journal.session.workspace.root / SCHEMA
    path.parent.mkdir(parents=True)
    path.write_text("# contract\ntype: object\nproperties:\n  id: {type: integer}  # key\n")
    return path


def test_one_decision_across_files_is_one_undo(journal: Journal, schema: Path) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    originals = pipeline.read_text(), schema.read_text()
    entry = journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert [c.file for c in entry.changes] == [PIPELINE, SCHEMA]
    assert "author" in pipeline.read_text() and "author" in schema.read_text()
    assert journal.entries() == [entry]
    undo = journal.undo()
    assert [c.file for c in undo.changes] == [PIPELINE, SCHEMA]
    assert (pipeline.read_text(), schema.read_text()) == originals


@pytest.mark.parametrize("undoing", [False, True])
def test_a_failure_on_the_second_file_changes_neither(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch, undoing: bool
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    if undoing:
        journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    originals = pipeline.read_text(), schema.read_text(), journal.entries()
    replace = os.replace

    def second_fails(src: Path, dst: Path) -> None:
        if dst == schema:
            raise PermissionError("denied")
        replace(src, dst)

    monkeypatch.setattr("det.scout.journal.os.replace", second_fails)
    with pytest.raises(PermissionError):
        if undoing:
            journal.undo()
        else:
            journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert (pipeline.read_text(), schema.read_text(), journal.entries()) == originals
    assert not list(journal.session.workspace.root.rglob("*.scout-tmp"))


def test_undo_conflict_in_one_file_changes_neither(journal: Journal, schema: Path) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    schema.write_text(schema.read_text().replace("title: Widgets", "title: Mine"))
    changed = pipeline.read_text()
    with pytest.raises(DetConflictError):
        journal.undo()
    assert pipeline.read_text() == changed and len(journal.entries()) == 1


def test_undo_when_only_the_first_file_was_swapped(journal: Journal, schema: Path) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    originals = pipeline.read_text(), schema.read_text()
    journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    schema.write_text(originals[1])  # as if the computer stopped in between
    journal.undo()
    assert (pipeline.read_text(), schema.read_text()) == originals


def test_rejects_one_file_under_two_names(journal: Journal) -> None:
    files = {PIPELINE: {"a": 1}, PIPELINE.replace("acme/", "./acme/"): {"a": 2}}
    with pytest.raises(ValueError, match="listed twice"):
        journal.change("naming", "x", reason="y", files=files)


@pytest.mark.parametrize(
    ("text", "values"),
    [
        ("l:\n  - x # why x\n  - y\n", {"l": ["z"]}),
        ("a: 1\r\nb: 2\r\n", {"a": 3}),
        ("a: { b: 1 }\nc:\n", {"a": 2, "c.d": 1}),
        ("x: &x\n  b: 1\na:\n  <<: *x\n", {"a.b": 2}),
    ],
    ids=["inner_comment", "crlf", "spacing", "merge"],
)
def test_undo_restores_the_file_byte_for_byte(journal: Journal, text: str, values: dict) -> None:
    path = journal.session.workspace.root / PIPELINE
    path.write_bytes(text.encode())
    _change(journal, values)
    assert path.read_bytes() != text.encode()
    journal.undo()
    assert path.read_bytes() == text.encode()


def test_undo_keeps_later_edits_by_the_user(journal: Journal) -> None:
    path = journal.session.workspace.root / PIPELINE
    path.write_text("x: &x\n  b: 1\na:\n  <<: *x\n  c: 1\n")
    _change(journal, {"a.b": 2, "n": 1})
    path.write_text(path.read_text().replace("n: 1", "n: 1  # mine") + "# added\nmore: 1\n")
    journal.undo()
    assert path.read_text() == "x: &x\n  b: 1\na:\n  <<: *x\n  c: 1\n# added\nmore: 1\n"


def test_missing_files_have_codes(journal: Journal) -> None:
    with pytest.raises(DetNotFoundError) as missing:
        journal.change("type", "x", reason="y", files={"schemas/new.yaml": {"a": 1}})
    assert missing.value.code == "scout_file_not_found"
    _change(journal, {"wire_version": 2})
    (journal.session.workspace.root / PIPELINE).unlink()
    with pytest.raises(DetConflictError) as gone:
        journal.undo()
    assert gone.value.code == "scout_undo_conflict"


def test_a_pull_cannot_skip_its_approval(journal: Journal) -> None:
    with pytest.raises(ValueError, match="approval"):
        journal.change("pull", "x", reason="y", files={PIPELINE: {"wire_version": 2}})
    assert journal.entries() == [] and _doc(journal) == DOC


def test_undo_that_cannot_be_recorded_leaves_the_files(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    entry = journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    changed = pipeline.read_text(), schema.read_text()

    def full(*_args: object, **_kwargs: object) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(Journal, "_write", full)
        with pytest.raises(OSError, match="disk full"):
            journal.undo()
    assert (pipeline.read_text(), schema.read_text()) == changed
    assert journal.entries() == [entry]
    journal.undo()


@pytest.mark.parametrize("undoing", [False, True])
def test_an_edit_saved_meanwhile_is_not_overwritten(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch, undoing: bool
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    if undoing:
        journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    first, entries = pipeline.read_text(), journal.entries()
    copymode = shutil.copymode

    def user_saves(src: Path, dst: Path) -> None:
        copymode(src, dst)
        if src == schema:
            schema.write_text("mine: 1\n")

    monkeypatch.setattr("det.scout.journal.shutil.copymode", user_saves)
    with pytest.raises(DetConflictError) as err:
        if undoing:
            journal.undo()
        else:
            journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert err.value.code == "scout_file_changed"
    assert schema.read_text() == "mine: 1\n" and pipeline.read_text() == first
    assert journal.entries() == entries


def test_symlinked_config_folder(
    journal: Journal, tmp_path_factory: pytest.TempPathFactory
) -> None:
    root = journal.session.workspace.root
    shared = tmp_path_factory.mktemp("shared") / "configs"
    shutil.move(root / "configs", shared)
    (root / "configs").symlink_to(shared)
    before = _doc(journal)
    _change(journal, {"wire_version": 2})
    assert _doc(journal)["wire_version"] == 2
    journal.undo()
    assert _doc(journal) == before
    (shared.parent / "other.yaml").write_text("a: 1\n")
    with pytest.raises(ValueError, match="not a config"):
        journal.change("naming", "x", reason="y", files={"configs/../other.yaml": {"a": 2}})


def _failing_replace(
    monkeypatch: pytest.MonkeyPatch, target: Path, before: Callable[[], object]
) -> None:
    replace = os.replace

    def fails(src: Path, dst: Path) -> None:
        if dst == target:
            before()
            raise PermissionError("denied")
        replace(src, dst)

    monkeypatch.setattr("det.scout.journal.os.replace", fails)


def test_a_change_that_cannot_be_taken_back_stays_on_record(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    before = _doc(journal), schema.read_text()
    with monkeypatch.context() as patch:
        # The first file is saved in an editor before the second one fails.
        _failing_replace(
            patch, schema, lambda: pipeline.write_text(pipeline.read_text() + "# mine\n")
        )
        with pytest.raises(DetConflictError) as err:
            journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert err.value.code == "scout_change_incomplete"
    planned, left = journal.entries()
    assert left.replaces == planned.seq and len(planned.changes) == 2
    journal.undo()
    assert (_doc(journal), schema.read_text()) == before
    assert pipeline.read_text().endswith("# mine\n")


def test_read_only_files_are_put_back(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    pipeline.chmod(0o444)
    original = pipeline.read_text()
    _failing_replace(monkeypatch, schema, lambda: None)
    with pytest.raises(PermissionError, match="denied"):
        journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert pipeline.read_text() == original and pipeline.stat().st_mode & 0o777 == 0o444
    assert journal.entries() == []


def test_copies_of_config_are_private(journal: Journal, monkeypatch: pytest.MonkeyPatch) -> None:
    path = journal.session.workspace.root / PIPELINE
    path.chmod(0o600)
    modes: list[int] = []
    fsync = os.fsync

    def record(fd: int) -> None:
        modes.append(os.fstat(fd).st_mode & 0o777)
        fsync(fd)

    monkeypatch.setattr("det.scout.journal.os.fsync", record)
    umask = os.umask(0o022)
    try:
        _change(journal, {"wire_version": 2})
    finally:
        os.umask(umask)
    assert set(modes) == {0o600} and len(modes) == 3  # old copy, new copy, journal
    assert path.stat().st_mode & 0o777 == 0o600


def test_a_planted_temp_file_is_not_followed(journal: Journal, tmp_path: Path) -> None:
    path = journal.session.workspace.root / PIPELINE
    victim = tmp_path / "victim.txt"
    victim.write_text("keep")
    path.with_name(f".{path.name}.scout-tmp").symlink_to(victim)
    _change(journal, {"wire_version": 2})
    assert victim.read_text() == "keep" and not path.is_symlink()


def test_readers_wait_for_a_change_in_progress(
    journal: Journal, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[list[Entry]] = []
    reader = threading.Thread(target=lambda: seen.append(journal.entries()))

    def read_meanwhile() -> None:
        reader.start()
        reader.join(0.3)

    path = journal.session.workspace.root / PIPELINE
    _failing_replace(monkeypatch, path, read_meanwhile)
    with pytest.raises(PermissionError):
        _change(journal, {"wire_version": 2})
    reader.join(10)
    assert seen == [[]]


def test_config_inside_the_lake_is_refused(
    journal: Journal, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = journal.session.workspace.root
    lake = tmp_path_factory.mktemp("lake")
    shutil.move(root / "configs", lake / "configs")
    (root / "configs").symlink_to(lake / "configs")
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    with pytest.raises(DetConfigError) as err:
        _change(journal, {"wire_version": 2})
    assert err.value.code == "scout_workspace_in_lake"
    assert _doc(journal) == DOC


@pytest.mark.parametrize("title", ["Widgets", "Mine"], ids=["planned_value", "other_value"])
def test_undoing_part_of_a_change_leaves_the_users_file(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch, title: str
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    before = _doc(journal)
    edited = schema.read_text() + f"title: {title}\n"
    replace = os.replace

    def user_saves_both(src: Path, dst: Path) -> None:
        replace(src, dst)
        if dst == pipeline:
            pipeline.write_text(pipeline.read_text() + "# mine\n")
            schema.write_text(edited)  # so Scout never gets to change this one

    with monkeypatch.context() as patch:
        patch.setattr("det.scout.journal.os.replace", user_saves_both)
        with pytest.raises(DetConflictError) as err:
            journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert err.value.code == "scout_change_incomplete"
    assert err.value.details == {"files": [PIPELINE]}
    entry = journal.entries()[-1]
    assert [c.file for c in entry.changes] == [PIPELINE]
    assert journal.undo().undoes == entry.seq
    with pytest.raises(DetNotFoundError):  # the replaced entry is not undone as well
        journal.undo()
    assert _doc(journal) == before and pipeline.read_text().endswith("# mine\n")
    assert schema.read_text() == edited


def test_a_partial_change_stays_on_record_if_the_journal_fails_too(
    journal: Journal, schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = journal.session.workspace.root / PIPELINE
    before = _doc(journal), schema.read_text()
    fsync, writes = os.fsync, []

    def second_entry_fails(fd: int) -> None:
        if journal.path.exists() and os.path.samestat(os.fstat(fd), journal.path.stat()):
            writes.append(fd)
            if len(writes) == 2:
                raise OSError("disk full")
        fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr("det.scout.journal.os.fsync", second_entry_fails)
        _failing_replace(
            patch, schema, lambda: pipeline.write_text(pipeline.read_text() + "# mine\n")
        )
        with pytest.raises(DetConflictError) as err:
            journal.change("field_keep", "Renamed user", reason="Clearer", files=RENAME)
    assert err.value.code == "scout_change_incomplete" and len(writes) == 2
    [entry] = journal.entries()
    assert [c.file for c in entry.changes] == [PIPELINE, SCHEMA]
    journal.undo()
    assert (_doc(journal), schema.read_text()) == before
    assert pipeline.read_text().endswith("# mine\n")
