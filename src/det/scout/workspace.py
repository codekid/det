"""Where Scout works: the user's DET project, or a folder Scout manages itself."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from det.runtime.pipelines import pipelines_dir

MANAGED_DIR_NAME = "DET Scout"


@dataclass(frozen=True)
class Workspace:
    """A DET project root. ``managed`` means Scout owns it (``~/DET Scout``)."""

    root: Path
    managed: bool

    @property
    def init_dirs(self) -> tuple[Path, ...]:
        """Project folders Scout creates: none in a user's own project."""
        return (pipelines_dir(self.root), self.root / "schemas") if self.managed else ()

    def ensure(self) -> None:
        for folder in self.init_dirs:
            folder.mkdir(parents=True, exist_ok=True)


def resolve_workspace(
    *,
    env: Mapping[str, str] | None = None,
    cwd: Path | None = None,
    home: Path | None = None,
) -> Workspace:
    """``DET_PROJECT_ROOT``, else the current folder, else ``~/DET Scout``.

    The first two count only when they are DET projects (their pipelines directory
    exists). Creates nothing.
    """
    environ = os.environ if env is None else env
    named = (environ.get("DET_PROJECT_ROOT") or "").strip()
    candidates = [Path(named).expanduser()] if named else []
    candidates.append(cwd or Path.cwd())
    for candidate in candidates:
        root = candidate.resolve()
        if pipelines_dir(root).is_dir():
            return Workspace(root=root, managed=False)
    return Workspace(root=((home or Path.home()) / MANAGED_DIR_NAME).resolve(), managed=True)
