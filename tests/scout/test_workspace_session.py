"""Scout's workspace resolution, session layout, and staying out of the project lake."""

from __future__ import annotations

from pathlib import Path

import pytest

from det.errors import DetConfigError
from det.scout.session import Session, open_session
from det.scout.workspace import Workspace, resolve_workspace


def _project(path: Path) -> Path:
    (path / "configs" / "pipelines").mkdir(parents=True)
    return path.resolve()


def _files(root: Path) -> set[str]:
    return {str(p.relative_to(root)) for p in root.rglob("*")}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("", "_RAW", "_BRONZE", "_OPS"):
        monkeypatch.delenv(f"DET_LAKE_PATH{key}", raising=False)
    monkeypatch.delenv("DET_LAKE_MODE", raising=False)


def test_always_uses_its_own_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    team = _project(tmp_path / "team")
    monkeypatch.setenv("DET_PROJECT_ROOT", str(team))
    monkeypatch.chdir(team)
    before = _files(team)
    ws = resolve_workspace(home=tmp_path)
    assert ws.root == (tmp_path / "DET Scout").resolve()
    assert not ws.root.exists()
    open_session(ws, "github.releases")
    assert _files(team) == before


def test_opening_a_session_creates_the_project(tmp_path: Path) -> None:
    ws = resolve_workspace(home=tmp_path)
    session = open_session(ws, "github.releases")
    assert session.dir == ws.root / ".det" / "scout" / "github.releases"
    assert session.report_dir == ws.root / "scout" / "github.releases"
    assert (session.dir.parent / ".gitignore").read_text() == "*\n"
    assert {p.name for p in ws.root.iterdir()} == {
        ".det",
        ".det-scout",
        "configs",
        "schemas",
        "dbt",
    }
    # Resuming keeps the session, and repairs or updates the dbt files.
    session.journal_path.write_text("{}\n", encoding="utf-8")
    macro = ws.root / "dbt/macros/det_bronze_from.sql"
    original = macro.read_text()
    macro.write_text("from an older version")
    assert open_session(ws, "github.releases").journal_path.read_text() == "{}\n"
    assert macro.read_text() == original


@pytest.mark.parametrize("linked", [False, True])
def test_a_folder_scout_did_not_create_is_left_alone(tmp_path: Path, linked: bool) -> None:
    team = _project(tmp_path / ("team" if linked else "DET Scout"))
    (team / "dbt").mkdir()
    (team / "dbt/dbt_project.yml").write_text("name: team")
    if linked:
        (tmp_path / "DET Scout").symlink_to(team)
    before = _files(team)
    with pytest.raises(DetConfigError) as err:
        open_session(resolve_workspace(home=tmp_path), "github.releases")
    assert err.value.code == "scout_folder_in_use"
    assert _files(team) == before
    assert (team / "dbt/dbt_project.yml").read_text() == "name: team"


@pytest.mark.parametrize("lake", ["outside", "DET Scout/data/lake"])
@pytest.mark.parametrize("link", ["dbt/macros", "dbt/macros/det_bronze_from.sql"])
def test_a_linked_project_file_is_not_written_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str, lake: str
) -> None:
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / lake))
    ws = resolve_workspace(home=tmp_path)
    open_session(ws, "github.releases")
    path, target = ws.root / link, tmp_path / lake / "target"
    path.rename(tmp_path / "moved")
    if path.suffix:
        target.parent.mkdir(parents=True)
        target.write_text("mine")
    else:
        target.mkdir(parents=True)
    path.symlink_to(target)
    with pytest.raises(DetConfigError) as err:
        open_session(ws, "github.releases")
    assert err.value.code == "scout_link"
    assert target.read_text() == "mine" if path.suffix else not list(target.iterdir())


def test_an_empty_folder_is_fine(tmp_path: Path) -> None:
    (tmp_path / "DET Scout").mkdir()
    (tmp_path / "DET Scout/.DS_Store").touch()
    open_session(resolve_workspace(home=tmp_path), "github.releases")


def test_packaged_macros_match_the_repo() -> None:
    repo = Path(__file__).resolve().parents[2]
    ours, theirs = repo / "src/det/scout/project/dbt/macros", repo / "dbt/macros"
    assert {p.name: p.read_text() for p in ours.iterdir()} == {
        p.name: p.read_text() for p in theirs.glob("*.sql")
    }, "copy dbt/macros/*.sql to src/det/scout/project/dbt/macros/"


@pytest.mark.parametrize("bad", ["../escape", "a/b", "github", "", "/abs.path"])
def test_rejects_ids_that_are_not_provider_source(tmp_path: Path, bad: str) -> None:
    with pytest.raises(ValueError, match="provider.source"):
        Session(Workspace(tmp_path), bad)


@pytest.mark.parametrize(
    "lake",
    [".", ".det", ".det/scout/github.releases/lake", "scout", "scout/github.releases/x", ".DET"],
)
def test_refuses_a_project_lake_that_overlaps_scout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lake: str
) -> None:
    monkeypatch.setenv("DET_LAKE_PATH", lake)
    root = _project(tmp_path / "ws")
    before = _files(root)
    with pytest.raises(DetConfigError) as err:
        open_session(Workspace(root), "github.releases")
    assert err.value.code == "scout_workspace_in_lake"
    assert _files(root) == before


@pytest.mark.parametrize(
    "link",
    [
        ".det",
        ".det/scout/.gitignore",
        ".det/scout/github.releases/lake",
        ".det/scout/github.releases/lake/bronze",
        ".det/scout/github.releases/sandbox.duckdb",
        "scout",
    ],
)
def test_refuses_a_scout_path_symlinked_into_the_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str
) -> None:
    root = _project(tmp_path / "ws")
    lake = tmp_path / "lake"
    lake.mkdir()
    monkeypatch.setenv("DET_LAKE_PATH", str(lake))
    (root / link).parent.mkdir(parents=True, exist_ok=True)
    (root / link).symlink_to(lake / "not-there-yet")
    with pytest.raises(DetConfigError) as err:
        open_session(Workspace(root), "github.releases")
    assert err.value.code == "scout_workspace_in_lake"
    assert not list(lake.iterdir())


@pytest.mark.parametrize("lake", ["configs", "schemas"])
def test_project_folders_stay_out_of_the_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lake: str
) -> None:
    root = (tmp_path / "DET Scout").resolve()
    monkeypatch.setenv("DET_LAKE_PATH", str(root / lake))
    with pytest.raises(DetConfigError):
        open_session(Workspace(root), "github.releases")
    assert not root.exists()


def test_reopening_repairs_an_empty_gitignore(tmp_path: Path) -> None:
    ws = Workspace(tmp_path / "ws")
    ignore = open_session(ws, "github.releases").gitignore
    ignore.write_text("")
    open_session(ws, "github.releases")
    assert ignore.read_text() == "*\n"
    # Keeps extra rules the user added.
    ignore.write_text("*\n!notes.md\n")
    open_session(ws, "github.releases")
    assert ignore.read_text() == "*\n!notes.md\n"
