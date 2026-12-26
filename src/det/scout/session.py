"""One Scout session per source: its sandbox and report folders, and sandbox settings."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from det.errors import DetConfigError
from det.runtime.ids import validate_canonical_id
from det.runtime.lake import is_lake_uri, resolve_lake_root_specs
from det.runtime.settings import DetSettings
from det.scout.workspace import Workspace


@dataclass(frozen=True)
class Session:
    """Paths for one ``provider.source``. Building one creates nothing."""

    workspace: Workspace
    source_id: str

    def __post_init__(self) -> None:
        # Also keeps the id from escaping the workspace: no slashes, no "..".
        object.__setattr__(self, "source_id", validate_canonical_id(self.source_id))

    @property
    def dir(self) -> Path:
        return self.workspace.root / ".det" / "scout" / self.source_id

    @property
    def lake(self) -> Path:
        """Sandbox lake root; approvals live under it, at ``{lake}/approvals``."""
        return self.dir / "lake"

    @property
    def duckdb_path(self) -> Path:
        return self.dir / "sandbox.duckdb"

    @property
    def run_log(self) -> Path:
        """Technical log of the latest run."""
        return self.dir / "run.log"

    @property
    def journal_path(self) -> Path:
        return self.dir / "journal.jsonl"

    @property
    def report_dir(self) -> Path:
        return self.workspace.root / "scout" / self.source_id

    @property
    def gitignore(self) -> Path:
        """Shared by all sessions in the workspace."""
        return self.dir.parent / ".gitignore"

    @property
    def config_lock(self) -> Path:
        """Held while editing project files, which other sessions may edit too."""
        return self.dir.parent / ".config.lock"

    @property
    def run_lock(self) -> Path:
        """Held during a run: all sessions share the workspace's dbt project."""
        return self.dir.parent / ".run.lock"

    @property
    def write_paths(self) -> tuple[Path, ...]:
        """Everything Scout writes to. Each may already exist as a symlink elsewhere."""
        return (
            self.dir,
            self.lake,
            self.lake / "raw",
            self.lake / "bronze",
            self.lake / "approvals",
            self.duckdb_path,
            self.journal_path,
            self.run_log,
            self.gitignore,
            self.config_lock,
            self.run_lock,
            self.report_dir,
            *self.workspace.init_dirs,
        )

    def settings(self) -> DetSettings:
        """Settings for approvals, secret lookups and reading the sandbox.

        Never run a pipeline or dbt with these: both also read the process env, so runs go
        through ``det.scout.run``.
        """
        lake = str(self.lake)
        return DetSettings.from_env(self.workspace.root).with_overrides(
            lake_mode="local",
            lake_path=lake,
            lake_override=lake,
            # All three layers must be set: a layer left empty falls back to
            # DET_LAKE_PATH_RAW/_BRONZE/_OPS, which is the project's real lake.
            lake_override_raw=str(self.lake / "raw"),
            lake_override_bronze=str(self.lake / "bronze"),
            lake_override_ops=lake,
            # The user's env may keep approvals and locks in a shared Postgres.
            approval_backend="lake",
            locks_enabled=False,
        )


def open_session(workspace: Workspace, source_id: str) -> Session:
    """Open (or resume) the session for *source_id*, creating its sandbox folder."""
    session = Session(workspace, source_id)
    refuse_project_lake(workspace, session.write_paths)
    workspace.ensure()
    session.dir.mkdir(parents=True, exist_ok=True)
    # Sandbox data is unmasked, and the user may keep the workspace in git.
    # Checked on every open, in case an earlier one was interrupted before writing it.
    ignore = session.gitignore
    if not ignore.exists() or "*" not in ignore.read_text(encoding="utf-8").split():
        ignore.write_text("*\n", encoding="utf-8")
    return session


def _contains(parent: Path, child: Path) -> bool:
    """Ignores letter case: macOS treats ``.DET`` and ``.det`` as the same folder."""
    return Path(str(child).casefold()).is_relative_to(str(parent).casefold())


def refuse_project_lake(workspace: Workspace, paths: Iterable[Path]) -> None:
    """Raise if a path Scout writes to and the project's configured lake contain each other."""
    root = workspace.root
    folders = [path.resolve() for path in paths]
    specs = resolve_lake_root_specs(DetSettings.from_env(root))
    for spec in (specs.raw, specs.bronze, specs.ops):
        if is_lake_uri(spec):
            continue
        lake = (root / spec).resolve()
        for folder in folders:
            if _contains(lake, folder) or _contains(folder, lake):
                raise DetConfigError(
                    f"Scout writes to {folder}, which overlaps the project's data lake {lake}. "
                    "Point DET_LAKE_PATH somewhere else, or use a different project folder.",
                    code="scout_workspace_in_lake",
                    details={"folder": str(folder), "lake": str(lake)},
                )
