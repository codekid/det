"""Scout's workspace resolution, session layout, and staying out of the project lake."""

from __future__ import annotations

from pathlib import Path

import pytest

from det.errors import DetConfigError
from det.runtime.approval import create_approval
from det.runtime.registry import clear_registries
from det.runtime.runner import PipelineRunner
from det.scout.session import Session, open_session
from det.scout.workspace import Workspace, resolve_workspace


def _project(path: Path) -> Path:
    (path / "configs" / "pipelines").mkdir(parents=True)
    return path.resolve()


def _files(root: Path) -> set[str]:
    return {str(p.relative_to(root)) for p in root.rglob("*")}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in {"DET_ICEBERG_CATALOG", "DET_ICEBERG_REST_URI"}.union(*LAKES.values()):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def places(tmp_path: Path) -> tuple[Path, Path]:
    cwd, home = tmp_path / "cwd", tmp_path / "home"
    cwd.mkdir()
    home.mkdir()
    return cwd, home


def test_named_project_wins_over_current_folder(tmp_path: Path, places) -> None:
    cwd, home = places
    named = _project(tmp_path / "named")
    _project(cwd)
    ws = resolve_workspace(env={"DET_PROJECT_ROOT": str(named)}, cwd=cwd, home=home)
    assert ws == Workspace(named, managed=False)


def test_current_folder_project(places) -> None:
    cwd, home = places
    _project(cwd)
    assert resolve_workspace(env={}, cwd=cwd, home=home) == Workspace(cwd.resolve(), managed=False)


@pytest.mark.parametrize("named", [None, "missing"])
def test_falls_back_to_managed_folder_without_creating_it(
    tmp_path: Path, places, named: str | None
) -> None:
    cwd, home = places
    env = {"DET_PROJECT_ROOT": str(tmp_path / named)} if named else {}
    ws = resolve_workspace(env=env, cwd=cwd, home=home)
    assert ws == Workspace((home / "DET Scout").resolve(), managed=True)
    assert not ws.root.exists()


def test_managed_session_creates_a_det_project(places) -> None:
    cwd, home = places
    ws = resolve_workspace(env={}, cwd=cwd, home=home)
    session = open_session(ws, "github.releases")
    assert session.dir == ws.root / ".det" / "scout" / "github.releases"
    assert session.report_dir == ws.root / "scout" / "github.releases"
    # The managed folder is now a DET project in its own right.
    assert resolve_workspace(env={}, cwd=ws.root, home=home) == Workspace(ws.root, managed=False)
    # Resuming keeps what is there.
    session.journal_path.write_text("{}\n", encoding="utf-8")
    assert open_session(ws, "github.releases").journal_path.read_text() == "{}\n"


def test_project_session_adds_only_scout_files(places) -> None:
    cwd, home = places
    _project(cwd)
    before = _files(cwd)
    session = open_session(resolve_workspace(env={}, cwd=cwd, home=home), "github.releases")
    assert _files(cwd) - before == {
        ".det",
        ".det/scout",
        ".det/scout/.gitignore",
        ".det/scout/github.releases",
    }
    assert (session.dir.parent / ".gitignore").read_text() == "*\n"
    assert not home.joinpath("DET Scout").exists()


@pytest.mark.parametrize("bad", ["../escape", "a/b", "github", "", "/abs.path"])
def test_rejects_ids_that_are_not_provider_source(tmp_path: Path, bad: str) -> None:
    with pytest.raises(ValueError, match="provider.source"):
        Session(Workspace(tmp_path, managed=False), bad)


def _add_pipeline(root: Path) -> None:
    files = {
        "configs/pipelines/acme/widgets.yaml": (
            "name: acme.widgets\n"
            "source: {type: acme.widgets}\n"
            "schema: schemas/acme/widgets/widgets.schema.yaml\n"
            "destination: {type: filesystem, path: .}\n"
            "wire_version: 1\n"
            "lease: {backend: postgres}\n"
        ),
        "schemas/acme/widgets/widgets.schema.yaml": (
            "type: object\nproperties:\n  id: {type: integer}\nadditionalProperties: false\n"
        ),
        "sources/acme/widgets.py": """
from det.sources.base import SourceRow

class AcmeWidgetsSource:
    name = "acme.widgets"
    def defaults(self):
        return {}
    def extract_to_raw(self, *, data_dir, **_kwargs):
        (data_dir / "x.json").write_text("[]")
        return []
    def records_from_raw(self, **_kwargs):
        yield SourceRow(data={"id": 1}, filename="x.json")
""",
    }
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


SPLIT = {
    "DET_LAKE_PATH_RAW": "{prod}/r",
    "DET_LAKE_PATH_BRONZE": "{prod}/b",
    "DET_LAKE_PATH_OPS": "{prod}/o",
}
LAKES = {
    "default": {},
    "parent": {"DET_LAKE_PATH": "{prod}"},
    "split": SPLIT,
    "both": {"DET_LAKE_PATH": "{prod}", **SPLIT},
    "cloud": {"DET_LAKE_MODE": "cloud", "DET_LAKE_PATH": "s3://prod/lake"},
    "cloud_split": {
        "DET_LAKE_MODE": "cloud",
        "DET_LAKE_PATH_RAW": "gs://prod-raw",
        "DET_LAKE_PATH_BRONZE": "gs://prod-bronze",
        "DET_LAKE_PATH_OPS": "gs://prod-ops",
    },
    "shared_postgres": {"DET_APPROVAL_BACKEND": "postgres", "DET_LOCK_BACKEND": "postgres"},
}


@pytest.mark.parametrize("lake_env", LAKES.values(), ids=LAKES.keys())
@pytest.mark.parametrize("managed", [False, True])
def test_a_real_run_stays_out_of_the_project_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lake_env: dict[str, str], managed: bool
) -> None:
    prod = tmp_path / "prod"
    for key, value in lake_env.items():
        monkeypatch.setenv(key, value.format(prod=prod))
    root = tmp_path / "ws"
    if not managed:
        _project(root)
    session = open_session(Workspace(root.resolve(), managed=managed), "acme.widgets")
    _add_pipeline(root)
    clear_registries()
    outside = {p for p in _files(tmp_path) if ".det/scout/" not in p}

    settings = session.settings()
    result = PipelineRunner(settings=settings).run(
        "acme.widgets", interval_start="2026-01-01", interval_end="2026-01-02"
    )
    create_approval(
        root, command="onboard", argv=["-p", "acme.widgets"], approved_by="me", settings=settings
    )

    assert result.rows == 1
    for layer in ("raw/acme", "bronze/acme", "approvals"):
        assert any((session.lake / layer).rglob("*")), layer
    assert not prod.exists()
    new = {p for p in _files(tmp_path) if ".det/scout/" not in p} - outside
    assert not {p for p in new if "__pycache__" not in p}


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
        open_session(Workspace(root, managed=False), "github.releases")
    assert err.value.code == "scout_workspace_in_lake"
    assert _files(root) == before


@pytest.mark.parametrize(
    "catalog_env",
    [
        {"DET_ICEBERG_CATALOG": "rest", "DET_ICEBERG_REST_URI": "https://catalog.test"},
        {"DET_ICEBERG_REST_URI": "https://catalog.test"},
        {"DET_ICEBERG_CATALOG": "glue"},
    ],
)
def test_refuses_a_shared_iceberg_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, catalog_env: dict[str, str]
) -> None:
    for key, value in catalog_env.items():
        monkeypatch.setenv(key, value)
    root = _project(tmp_path / "ws")
    before = _files(root)
    with pytest.raises(DetConfigError) as err:
        open_session(Workspace(root, managed=False), "github.releases")
    assert err.value.code == "scout_shared_catalog"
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
        open_session(Workspace(root, managed=False), "github.releases")
    assert err.value.code == "scout_workspace_in_lake"
    assert not list(lake.iterdir())


@pytest.mark.parametrize("lake", ["configs", "schemas"])
def test_managed_folders_stay_out_of_the_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lake: str
) -> None:
    root = (tmp_path / "DET Scout").resolve()
    monkeypatch.setenv("DET_LAKE_PATH", str(root / lake))
    with pytest.raises(DetConfigError):
        open_session(Workspace(root, managed=True), "github.releases")
    assert not root.exists()


def test_reopening_repairs_an_empty_gitignore(tmp_path: Path) -> None:
    ws = Workspace(_project(tmp_path / "ws"), managed=False)
    ignore = open_session(ws, "github.releases").gitignore
    ignore.write_text("")
    open_session(ws, "github.releases")
    assert ignore.read_text() == "*\n"
    # Keeps extra rules the user added.
    ignore.write_text("*\n!notes.md\n")
    open_session(ws, "github.releases")
    assert ignore.read_text() == "*\n!notes.md\n"
