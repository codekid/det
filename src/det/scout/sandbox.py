"""The sandbox guard: a pull writes only to its session's sandbox and Scout's own project.

The run's environment and destination are checked in ``run.py`` and ``_worker.py``. This
covers the folders themselves, and ties an approval to one sandbox.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

from det.errors import DetConfigError
from det.runtime.approval import onboard_write_argv
from det.scaffold.onboard import PiiMode
from det.scout.session import Session

# Not "onboard": `det onboard` must not accept a Scout approval, because it takes the dbt
# target and database from the user's environment.
PULL_COMMAND = "scout-pull"


def pull_argv(
    session: Session, *, interval_start: str, interval_end: str, pii: PiiMode = "none"
) -> list[str]:
    """What an approval for a pull covers, including where it writes.

    Refuses links out of the sandbox, because the approval itself is saved there. Does not
    cover the secret's name or the host yet: the confirmation (#146) must add both before
    any tool starts a pull.
    """
    refuse_links_out(session)
    argv = onboard_write_argv(
        session.source_id, interval_start, interval_end, pii=pii, lake_path=str(session.lake)
    )
    return ["pull", *argv[1:], "--duckdb", str(session.duckdb_path)]


def refuse_links_out(session: Session) -> None:
    """Raise if a link would send a pull's writes somewhere else.

    Checked before every pull, because a link can appear after the session was opened.
    """
    root = session.workspace.root
    for path in session.write_paths:
        _refuse_outside(path, root)
    for path in _project_dirs(session):
        _refuse_outside(path, root)
    # Session data must also stay out of other sessions' sandboxes.
    _refuse_outside(session.dir, session.dir)
    for folder, home in ((session.dir, session.dir), *((d, root) for d in _project_dirs(session))):
        for link in _links(folder):
            _refuse_outside(link, home)


def _project_dirs(session: Session) -> tuple[Path, ...]:
    onboard = session.workspace.root / ".det" / "onboard"  # run_onboard's markers
    return (*session.workspace.init_dirs, session.report_dir, onboard)


def _links(folder: Path) -> Iterator[Path]:
    for parent, dirs, files in os.walk(folder):
        for name in (*dirs, *files):
            path = Path(parent, name)
            if path.is_symlink():
                yield path


def _refuse_outside(path: Path, home: Path) -> None:
    target = Path(os.path.realpath(path))
    if not target.is_relative_to(home):
        raise DetConfigError(
            f"{path} is a link to {target}, which is outside Scout's sandbox. "
            "Replace it with a real folder or file, then try again.",
            code="scout_target_not_sandbox",
            details={"path": str(path), "target": str(target)},
        )
