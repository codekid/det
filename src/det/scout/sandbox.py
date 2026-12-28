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
from det.runtime.discovery import project_sources_dir
from det.scout.plan import PullPlan
from det.scout.session import Session

# Not "onboard": `det onboard` must not accept a Scout approval, because it takes the dbt
# target and database from the user's environment.
PULL_COMMAND = "scout-pull"


def pull_argv(session: Session, plan: PullPlan) -> list[str]:
    """What an approval for a pull covers: what it fetches, with which keys, and where to.

    Refuses links, because the approval itself is saved in the sandbox.
    """
    refuse_links(session)
    argv = onboard_write_argv(
        session.source_id,
        plan.interval_start,
        plan.interval_end,
        pii=plan.pii,
        lake_path=str(session.lake),
    )
    argv = ["pull", *argv[1:], "--duckdb", str(session.duckdb_path)]
    argv += ["--host", plan.host or "any"]
    for name in (plan.credential, *plan.secrets):
        if name:
            argv += ["--secret-name", name]
    if plan.pages is not None:
        argv += ["--pages", str(plan.pages)]
    for run in plan.joins:
        argv += ["--with-sample", run]
    for run in plan.replaces:
        argv += ["--replace-sample", run]
    return [*argv, "--config-digest", plan.config_digest]


def refuse_links(session: Session) -> None:
    """Raise if a link could send a pull's writes somewhere else.

    Any link is refused, even to a place inside the project: it can lead on to another
    one. Checked before every pull, because a link can appear after the session was opened.
    """
    onboard = session.workspace.root / ".det" / "onboard"  # run_onboard's markers
    # Nothing writes to sources, but a link there would hide plugin code from the approval.
    sources = project_sources_dir(session.workspace.root)
    folders = (session.dir, *session.workspace.init_dirs, session.report_dir, onboard, sources)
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
    if path.name.startswith(".#"):  # how Emacs marks a file with unsaved changes
        raise DetConfigError(
            f"{path.name.removeprefix('.#')} has unsaved changes in an editor. Save or close it "
            "there, then try again.",
            code="scout_target_not_sandbox",
            details={"path": str(path)},
        )
    raise DetConfigError(
        f"{path} is a link, or is inside one, and leads to {target}, so Scout can't be "
        "sure what it reads and writes. Replace the link with a real folder or file, then try "
        "again.",
        code="scout_target_not_sandbox",
        details={"path": str(path), "target": target},
    )
