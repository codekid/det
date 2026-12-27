"""The sandbox guard: a pull writes only to its session's sandbox and Scout's own project.

The run's environment and destination are checked in ``run.py`` and ``_worker.py``. This
covers the folders themselves, and ties an approval to one sandbox.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import NoReturn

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

    Refuses links, because the approval itself is saved there. Does not
    cover the secret's name or the host yet: the confirmation (#146) must add both before
    any tool starts a pull.
    """
    refuse_links(session)
    argv = onboard_write_argv(
        session.source_id, interval_start, interval_end, pii=pii, lake_path=str(session.lake)
    )
    return ["pull", *argv[1:], "--duckdb", str(session.duckdb_path)]


def refuse_links(session: Session) -> None:
    """Raise if a link could send a pull's writes somewhere else.

    Any link is refused, even to a place inside the project: it can lead on to another
    one. Checked before every pull, because a link can appear after the session was opened.
    """
    onboard = session.workspace.root / ".det" / "onboard"  # run_onboard's markers
    folders = (session.dir, *session.workspace.init_dirs, session.report_dir, onboard)
    for path in (*session.write_paths, *folders):
        if Path(os.path.realpath(path)) != path:
            _refuse(path)
    for folder in folders:
        for parent, dirs, files in os.walk(folder):
            for name in (*dirs, *files):
                if (path := Path(parent, name)).is_symlink():
                    _refuse(path)


def _refuse(path: Path) -> NoReturn:
    target = os.path.realpath(path)
    raise DetConfigError(
        f"{path} is a link, or is inside one, and leads to {target}. Scout could write outside "
        "its sandbox. Replace the link with a real folder or file, then try again.",
        code="scout_target_not_sandbox",
        details={"path": str(path), "target": target},
    )
