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
from pathlib import Path

from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.ids import dbt_model_slug
from det.runtime.pipelines import resolve_pipeline_ref
from det.scout.sandbox import refuse_links
from det.scout.session import Session
from det.scout.workspace import Workspace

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


def _list(session: Session) -> Path:
    return session.dir / "samples.json"


def _before(session: Session) -> Path:
    return session.dir / "before"


def run_name(folder: str) -> str:
    """``Sample.run`` for a raw run's folder. DET's results write the same time differently."""
    return folder.removeprefix(_RUN)


def _raw_runs(session: Session) -> dict[str, Path]:
    return {run_name(path.name): path for path in (session.lake / "raw").rglob(f"{_RUN}*")}


def saved(session: Session) -> list[Sample]:
    """Every sample in the sandbox, oldest first."""
    path = _list(session)
    listed = [Sample(**s) for s in json.loads(path.read_text())] if path.is_file() else []
    known = {sample.run for sample in listed}
    return [*(Sample(run) for run in sorted(_raw_runs(session)) if run not in known), *listed]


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
        path = _list(session)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps([asdict(s) for s in samples], indent=1), encoding="utf-8")
        tmp.replace(path)
        before.rename(before.with_suffix(".old"))  # from here on, nothing is put back
        self.kept = True
        for run, folder in _raw_runs(session).items():
            if run not in wanted:
                shutil.rmtree(folder, ignore_errors=True)
        shutil.rmtree(before.with_suffix(".old"), ignore_errors=True)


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
    """Put back what a pull set aside if Scout was stopped during it. Needs the run lock."""
    for before in (workspace.root / ".det" / "scout").glob("*/before"):
        session = Session(workspace, before.parent.name)
        refuse_links(session)  # it may not be the source being pulled
        _put_back(session)


def interrupted(workspace: Workspace) -> bool:
    return any((workspace.root / ".det" / "scout").glob("*/before"))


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
        "moved": [name for name, path in _moved(session).items() if path.exists()],
    }
    (tmp / "there.json").write_text(json.dumps(there), encoding="utf-8")
    tmp.rename(before)  # complete, so it can be put back from here on
    for name in there["moved"]:
        _moved(session)[name].rename(before / name)


def _put_back(session: Session) -> None:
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
    done = before.with_suffix(".old")
    shutil.rmtree(done, ignore_errors=True)
    before.rename(done)
    shutil.rmtree(done, ignore_errors=True)


def _remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif os.path.lexists(path):
        path.unlink()
