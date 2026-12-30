"""The samples a session keeps, and what a pull makes from them.

Samples from the same setup add up, so that different days can be compared: the fields and the
tables are worked out again from all of them. Another setup, or some of the same days, replaces
what was there. The old result is set aside during a pull, and put back unless the new one works.
"""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import yaml

from det.errors import DetConfigError
from det.logging import get_logger
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.ids import dbt_model_slug, fs_dataset_parts, sql_names_for_config
from det.runtime.pipelines import resolve_pipeline_ref
from det.scout.journal import Journal
from det.scout.sandbox import refuse_links
from det.scout.session import Session
from det.scout.workspace import Workspace

logger = get_logger(__name__)

_CUT_OFF = "A pull was cut off because Scout stopped. What was there before it is back."
STARTED_OVER = "Started over"  # how the journal entry of a reset begins
_RUN = "__extract_run_datetime="


@dataclass(frozen=True)
class Sample:
    run: str  # when it was pulled, which also names its folder
    start: str = ""
    end: str = ""
    # A digest of the settings that decide what the API answers. None: from before this was kept.
    setup: str | None = None
    dated: bool = False
    rows: int = 0
    pages: int = 0
    # Whether these are all the records there were, because Scout saw the last page. False
    # if it can't tell. One page proves nothing: wrong paging settings look the same.
    complete: bool = False

    @property
    def days(self) -> tuple[str, ...]:
        """The first and the last day, and the one after it, as the API may have been asked."""
        if not self.start or not self.end:
            return ()
        after = date.fromisoformat(self.end[:10])
        return self.start[:10], (after - timedelta(days=1)).isoformat(), after.isoformat()


def _list(session: Session) -> Path:
    return session.dir / "samples.json"


def _before(session: Session) -> Path:
    return session.dir / "before"


def run_name(folder: str) -> str:
    """``Sample.run`` for a raw run's folder. DET's results write the same time differently."""
    return folder.removeprefix(_RUN)


def _replaced(session: Session) -> Path:
    """Where ``before`` goes once a pull has worked, until what it replaced is deleted."""
    return session.dir / "replaced"


def run_receipts(session: Session) -> set[str]:
    """DET's receipts of every run in the sandbox, as paths in its lake."""
    return {
        path.relative_to(session.lake).as_posix()
        for path in (session.lake / "runs").rglob("*.json")
    }


def _raw_runs(session: Session) -> dict[str, Path]:
    return {run_name(path.name): path for path in (session.lake / "raw").rglob(f"{_RUN}*")}


def raw_folder(session: Session, sample: Sample) -> Path:
    return _raw_runs(session)[sample.run]


def unfinished(session: Session) -> bool:
    """Whether a pull is running, or was cut off and not undone yet."""
    return (_before(session) / "there.json").is_file()


def _read(path: Path) -> list[Sample]:
    return [Sample(**s) for s in json.loads(path.read_text())] if path.is_file() else []


def saved(session: Session) -> list[Sample]:
    """Every finished sample in the sandbox, oldest first."""
    before = _before(session)
    if unfinished(session):
        there = json.loads((before / "there.json").read_text(encoding="utf-8"))
        path, runs = before / "samples.json", there["raw"]
    else:
        path, runs = _list(session), sorted(_raw_runs(session))
    if path.is_file():  # any run that isn't on it is waiting to be deleted
        return _read(path)
    return [Sample(run) for run in runs]  # from before Scout kept a list


def sort_out(
    session: Session, *, setup: str, start: str, end: str, dated: bool
) -> tuple[list[Sample], list[Sample]]:
    """Which samples a new one joins, and which it replaces."""
    joins: list[Sample] = []
    replaces: list[Sample] = []
    for old in saved(session):
        # Intervals end before their last moment. All of these are written the same way.
        other_days = dated and (old.end <= start or end <= old.start)
        (joins if old.setup == setup and other_days else replaces).append(old)
    return joins, replaces


class Rebuild:
    """A pull in progress."""

    def __init__(self, session: Session) -> None:
        self._session = session
        self.kept = False

    def keep(self, samples: list[Sample]) -> None:
        """The new result works: make it the current one, and delete what it replaces."""
        session, before = self._session, _before(self._session)
        wanted = {sample.run for sample in samples}
        assert wanted <= _raw_runs(session).keys()  # noqa: S101 - or this would delete a sample
        shutil.rmtree(_replaced(session), ignore_errors=True)  # its place is needed
        path = _list(session)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps([asdict(s) for s in samples], indent=1), encoding="utf-8")
        tmp.replace(path)
        before.rename(_replaced(session))  # from here on, nothing is put back
        self.kept = True
        _delete_replaced(session)


def _delete_replaced(session: Session) -> None:
    """Tried again at the next pull if it fails or is cut off: this data isn't masked."""
    wanted = {sample.run for sample in _read(_list(session))}
    try:
        for run, folder in _raw_runs(session).items():
            if run not in wanted:
                shutil.rmtree(folder)
        shutil.rmtree(_replaced(session))
    except OSError as exc:
        logger.warning("could not delete a replaced sample yet", error=repr(exc))


@contextmanager
def rebuild(session: Session) -> Iterator[Rebuild]:
    """Set the current result aside, and put it back unless ``keep`` is called.

    The caller holds the run lock.
    """
    _set_aside(session)
    work = Rebuild(session)
    try:
        yield work
    finally:
        if not work.kept:
            _put_back(session)


def recover(workspace: Workspace) -> None:
    """Finish what a pull left undone when Scout was stopped. Needs the run lock."""
    for folder in _left_over(workspace):
        session = Session(workspace, folder.parent.name)
        refuse_links(session)  # it may not be the source being pulled
        if folder.name == "before":
            _put_back(session, cut_off=True)
        else:
            _delete_replaced(session)


def interrupted(workspace: Workspace) -> bool:
    return bool(_left_over(workspace))


def _left_over(workspace: Workspace) -> list[Path]:
    sessions = workspace.root / ".det" / "scout"
    return [*sessions.glob("*/before"), *sessions.glob("*/replaced")]


def _moved(session: Session) -> dict[str, Path]:
    """Results that are made again from nothing, so they can be moved instead of copied."""
    db = session.duckdb_path
    return {"bronze": session.lake / "bronze", "db": db, "wal": db.with_name(f"{db.name}.wal")}


def _project_files(session: Session, schema: str) -> set[str]:
    """The files in the project that a pull of this source writes, and no others.

    Someone may be editing the rest. Sources share the YAML files and the seed, but there is one
    run at a time.
    """
    root, slug = session.workspace.root, dbt_model_slug(session.source_id)
    models = root / "dbt/models/silver"
    fixed = [
        root / schema,
        models / "sources.yml",
        models / "_silver__models.yml",
        root / "dbt/seeds/ops_slo_expected.csv",
        root / f".det/onboard/{session.source_id}.scaffold-pending",
    ]
    names = [f"{layer}_{slug}{more}.sql" for layer in ("stg", "silver") for more in ("", "__*")]
    found = [path for name in names for path in models.glob(name)]
    return {str(path.relative_to(root)) for path in (*fixed, *found) if path.is_file()}


def _schema(session: Session) -> str:
    root = session.workspace.root
    path = resolve_pipeline_ref(session.source_id, project_root=root).path
    schema = resolve_path(root, load_pipeline_config(path).schema_path)
    return str(schema.resolve().relative_to(root.resolve()))


def _set_aside(session: Session) -> None:
    before = _before(session)
    tmp = before.with_suffix(".tmp")
    for leftover in (tmp, before.with_suffix(".old")):
        shutil.rmtree(leftover, ignore_errors=True)
    tmp.mkdir(parents=True)
    schema = _schema(session)
    for name in _project_files(session, schema):
        copy = tmp / "project" / name
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(session.workspace.root / name, copy)
    if _list(session).is_file():
        shutil.copy2(_list(session), tmp / "samples.json")
    there = {
        "schema": schema,
        "raw": sorted(_raw_runs(session)),
        "receipts": sorted(run_receipts(session)),
        "entries": len(Journal(session).entries()),
        "moved": [name for name, path in _moved(session).items() if path.exists()],
    }
    (tmp / "there.json").write_text(json.dumps(there), encoding="utf-8")
    tmp.rename(before)  # complete, so it can be put back from here on
    for name in there["moved"]:
        _moved(session)[name].rename(before / name)


def clear(session: Session) -> None:
    """Delete everything a pull made for this source, and nothing of another one.

    Settings, journal, approvals and receipts stay. The caller holds the run lock, and calls
    ``cleared`` at the end. If this is cut off before that, the samples are gone from the list,
    and another reset deletes what is left.
    """
    root, models = session.workspace.root, session.workspace.root / "dbt/models/silver"
    # Whatever can fail because of an edited file comes before the first change.
    config = load_pipeline_config(resolve_pipeline_ref(session.source_id, project_root=root).path)
    schema = resolve_path(root, config.schema_path).resolve()
    shared = {
        models / "_silver__models.yml": _without_models(session, models / "_silver__models.yml"),
        models / "sources.yml": _without_table(
            models / "sources.yml", *sql_names_for_config(config)
        ),
    }
    _resetting(session).touch()
    path = _list(session)
    tmp = path.with_suffix(".tmp")
    tmp.write_text("[]", encoding="utf-8")
    tmp.replace(path)
    for made in (session.lake / "raw", *_moved(session).values(), session.run_log):
        _remove(made)
    provider, name = fs_dataset_parts(session.source_id)
    # Someone may have pointed the pipeline at a file that other sources use.
    if schema.is_relative_to(root.resolve() / "schemas" / provider / name):
        _remove(schema)
    _remove(root / f".det/onboard/{session.source_id}.scaffold-pending")
    for sql in (*models.glob("stg_*.sql"), *models.glob("silver_*.sql")):
        if _made_for(session, sql.stem.split("_", 1)[1]):
            sql.unlink()
    for path, text in shared.items():
        _rewrite(path, text)


def cleared(session: Session) -> None:
    """The reset is done and in the journal."""
    _resetting(session).unlink(missing_ok=True)


def _resetting(session: Session) -> Path:
    """There during a reset, or if one was cut off."""
    return session.dir / "resetting"


def left_over(session: Session) -> bool:
    return _resetting(session).exists()


def _made_for(session: Session, model: str) -> bool:
    """Whether a model, named without its layer, is this source's.

    ``acme__widgets__parts`` is a list inside ``acme.widgets``, unless ``acme.widgets__parts`` is
    a source of its own.
    """
    folders = (session.workspace.root / ".det" / "scout").glob("*.*")
    slugs = [dbt_model_slug(folder.name) for folder in folders if folder.is_dir()]
    owners = [slug for slug in slugs if model == slug or model.startswith(f"{slug}__")]
    return max(owners, key=len, default=None) == dbt_model_slug(session.source_id)


def _read_yaml(path: Path) -> tuple[str, dict[str, Any]]:
    text = path.read_text(encoding="utf-8") if path.is_file() else ""
    try:
        doc = yaml.safe_load(text) or {}
        for section in ("models", "sources"):
            for one in doc.get(section) or []:
                one.get("name")
                for table in one.get("tables") or []:
                    table.get("name")
    except (yaml.YAMLError, AttributeError, TypeError):  # its text could quote anything
        raise DetConfigError(
            f"{path.name} in dbt/models/silver was edited and can't be read, so nothing was "
            "deleted. Correct it, then ask for the reset again.",
            code="scout_models_file",
        ) from None
    return text, doc


def _dump(doc: dict[str, Any], section: str, left: list[Any]) -> str:
    """*doc* with *left* in *section*, as DET writes it. Empty if it says nothing any more."""
    doc = {k: v for k, v in (doc | {section: left}).items() if k != section or left}
    if not doc.keys() - {"version"}:
        return ""
    return yaml.safe_dump(doc, sort_keys=False, default_flow_style=False, allow_unicode=True)


def _without_models(session: Session, path: Path) -> str:
    """The text of *path* without this source's models. Empty if nothing else is left."""
    text, doc = _read_yaml(path)
    models = doc.get("models") or []
    left = [m for m in models if not _made_for(session, str(m.get("name")).removeprefix("silver_"))]
    return text if len(left) == len(models) else _dump(doc, "models", left)


def _without_table(path: Path, source: str, table: str) -> str:
    """The text of ``sources.yml`` without one table. Empty if nothing else is left."""
    text, doc = _read_yaml(path)
    sources = doc.get("sources") or []
    left, cut = [], None
    for at, one in enumerate(sources):
        tables = one.get("tables") or []
        others = [t for t in tables if t.get("name") != table]
        if one.get("name") != source or len(others) == len(tables):
            left.append(one)
            continue
        cut = (at, None if not others else [t.get("name") for t in tables].index(table))
        if others:
            left.append(one | {"tables": others})
    if cut is None:
        return text
    dumped = _dump(doc, "sources", left)
    # Writing it again changes quotes and drops comments, so only the lines are taken out if
    # that gives the same.
    shorter = _cut_lines(text, *cut)
    try:
        same = bool(dumped) and yaml.safe_load(shorter) == yaml.safe_load(dumped)
    except yaml.YAMLError:  # its lines hold parts of others too
        same = False
    return shorter if same else dumped


def _cut_lines(text: str, source: int, table: int | None) -> str:
    """*text* without the lines of one source, or of one of its tables."""

    def items(node: yaml.Node, key: str) -> yaml.Node:
        return next(value for name, value in node.value if name.value == key)

    listed = items(yaml.compose(text, Loader=yaml.SafeLoader), "sources")
    if table is not None:
        listed, source = items(listed.value[source], "tables"), table
    lines, own = text.splitlines(keepends=True), listed.value[source]
    end = own.end_mark.line
    while end > own.start_mark.line and lines[end - 1].lstrip()[:1] in ("", "#"):
        end -= 1  # what stands before the next one is about that
    return "".join(lines[: own.start_mark.line] + lines[end:])


def _rewrite(path: Path, text: str) -> None:
    if not text:
        path.unlink(missing_ok=True)
    elif text != path.read_text(encoding="utf-8"):
        _replace_text(path, text)


def _replace_text(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def _put_back(session: Session, *, cut_off: bool = False) -> None:
    """Can be repeated if it is interrupted too."""
    before, root = _before(session), session.workspace.root
    there = json.loads((before / "there.json").read_text(encoding="utf-8"))
    for name, path in _moved(session).items():
        if (before / name).exists():
            _remove(path)
            (before / name).rename(path)
        elif name not in there["moved"]:
            _remove(path)
    for name in _project_files(session, there["schema"]):
        if not (before / "project" / name).is_file():
            (root / name).unlink()
    if (before / "project").is_dir():
        shutil.copytree(before / "project", root, dirs_exist_ok=True)
    if (before / "samples.json").is_file():
        shutil.copy2(before / "samples.json", _list(session))
    else:
        _list(session).unlink(missing_ok=True)
    for run, folder in _raw_runs(session).items():
        if run not in there["raw"]:
            shutil.rmtree(folder, ignore_errors=True)
    if cut_off:  # nobody was there to write it down
        _note_cut_off(session, there)
    done = before.with_suffix(".old")
    shutil.rmtree(done, ignore_errors=True)
    before.rename(done)
    shutil.rmtree(done, ignore_errors=True)


def _note_cut_off(session: Session, there: dict[str, Any]) -> None:
    journal = Journal(session)
    # Scout may have been stopped again, right after writing this.
    if any(e.summary == _CUT_OFF for e in journal.entries()[there["entries"] :]):
        return
    receipts = sorted(run_receipts(session) - set(there["receipts"]))
    journal.append("error", _CUT_OFF, by="scout", receipts=receipts)


def _remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif os.path.lexists(path):
        path.unlink()
