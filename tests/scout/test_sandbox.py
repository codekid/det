"""The sandbox guard: links, dbt files, and what an approval covers."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import anyio
import pytest

from det.errors import DetConfigError
from det.runtime.approval import ApprovalError, claim_approval, create_approval, onboard_write_argv
from det.scout.plan import PullPlan
from det.scout.run import run_pull
from det.scout.sandbox import PULL_COMMAND, pull_argv, refuse_links
from det.scout.session import Session, open_session
from det.scout.workspace import resolve_workspace

DAY = {"interval_start": "2026-01-01", "interval_end": "2026-01-02"}
PLAN = PullPlan(
    **DAY,
    pii="none",
    credential="ACME_KEY",
    secrets=("OTHER_KEY",),
    host="api.acme.com",
    max_pages=5,
    config_digest="abc",
)


@pytest.fixture
def session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Session:
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "prod"))
    return open_session(resolve_workspace(home=tmp_path), "acme.widgets")


def _pull(session: Session) -> None:
    async def pull() -> None:
        await run_pull(session, PLAN)

    anyio.run(pull)


@pytest.mark.parametrize(
    "link",
    [
        ".det/scout/acme.widgets/lake",
        ".det/scout/acme.widgets/lake/bronze/acme",
        ".det/scout/acme.widgets/sandbox.duckdb",
        ".det/scout/acme.widgets/run.log",
        "schemas/acme",
        "dbt/models",
        "configs/pipelines/acme",
        "scout/acme.widgets",
        ".det/onboard",
        "sources/acme",
        ".det/scout/.run.lock",
    ],
)
def test_a_link_out_of_the_sandbox_stops_the_pull(
    session: Session, tmp_path: Path, link: str
) -> None:
    team, path = tmp_path / "team", session.workspace.root / link
    team.mkdir()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(team / "file" if path.suffix in {".duckdb", ".log", ".lock"} else team)
    with pytest.raises(DetConfigError) as err:
        _pull(session)
    assert err.value.code == "scout_target_not_sandbox" and str(path) in str(err.value)
    assert not any(team.iterdir())


def test_a_link_to_another_sessions_sandbox_is_refused(session: Session) -> None:
    other = open_session(session.workspace, "acme.orders")
    session.lake.symlink_to(other.dir)
    linked = Session(session.workspace, "acme.linked")
    linked.dir.symlink_to(other.dir)
    for each in (session, linked):
        with pytest.raises(DetConfigError) as err:
            refuse_links(each)
        assert err.value.code == "scout_target_not_sandbox"


def test_a_link_inside_the_project_is_refused_too(session: Session, tmp_path: Path) -> None:
    """It can lead to a second link that leaves the project."""
    root = session.workspace.root
    (root / "shared").mkdir()
    (root / "shared/stg_acme__widgets.sql").symlink_to(tmp_path / "team.sql")
    (root / "dbt/models").mkdir(exist_ok=True)
    (root / "dbt/models/silver").symlink_to(root / "shared")
    with pytest.raises(DetConfigError) as err:
        refuse_links(session)
    assert err.value.code == "scout_target_not_sandbox"


def test_restoring_a_dbt_file_leaves_a_hard_linked_one_alone(
    session: Session, tmp_path: Path
) -> None:
    ours, team = session.workspace.root / "dbt/dbt_project.yml", tmp_path / "team.yml"
    packaged = ours.read_text()
    team.write_text("name: team\n")
    ours.unlink()
    ours.hardlink_to(team)
    session.workspace.ensure()
    assert ours.read_text() == packaged and team.read_text() == "name: team\n"
    assert not list(ours.parent.glob("*.tmp")) and not list(ours.parent.glob(".*.tmp"))


def _claim(session: Session, approval: str, command: str, argv: list[str]) -> None:
    claim_approval(
        session.workspace.root, command, argv, approval, require=True, settings=session.settings()
    )


def test_an_approval_works_only_for_its_own_sandbox(session: Session, tmp_path: Path) -> None:
    argv = pull_argv(session, PLAN)
    assert str(session.lake) in argv and str(session.duckdb_path) in argv
    approval = create_approval(
        session.workspace.root,
        command=PULL_COMMAND,
        argv=argv,
        approved_by="me@scout",
        settings=session.settings(),
        source="scout",
    )["id"]

    moved = Session(resolve_workspace(home=tmp_path / "elsewhere"), session.source_id)
    changed = [
        replace(PLAN, **{field: value})
        for field, value in {
            "interval_end": "2026-01-03",
            "credential": "TEAM_KEY",
            "secrets": (),
            "host": "evil.example",
            "config_digest": "def",
        }.items()
    ]
    for other in (pull_argv(moved, PLAN), *(pull_argv(session, plan) for plan in changed)):
        with pytest.raises(ApprovalError) as err:
            _claim(session, approval, PULL_COMMAND, other)
        assert err.value.code == "approval_argv_mismatch"

    # `det onboard` would take the database from the user's environment.
    onboard = onboard_write_argv(session.source_id, *DAY.values(), lake_path=str(session.lake))
    with pytest.raises(ApprovalError) as err:
        _claim(session, approval, "onboard", onboard)
    assert err.value.code == "approval_command_mismatch"

    _claim(session, approval, PULL_COMMAND, argv)


def test_a_linked_approvals_folder_is_refused_before_an_approval(
    session: Session, tmp_path: Path
) -> None:
    session.lake.mkdir()
    (session.lake / "approvals").symlink_to(tmp_path / "team")
    with pytest.raises(DetConfigError) as err:
        pull_argv(session, PLAN)
    assert err.value.code == "scout_target_not_sandbox"
