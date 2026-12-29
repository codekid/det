"""Scout's own DET project, ``~/DET Scout``.

Scout never works inside another DET project, so it has no reason to edit a team's
config, and it ignores ``DET_PROJECT_ROOT`` and the current folder.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from uuid import uuid4

from det.errors import DetConfigError
from det.runtime.pipelines import pipelines_dir

DIR_NAME = "DET Scout"
_MARKER = ".det-scout"


@dataclass(frozen=True)
class Workspace:
    root: Path

    @property
    def init_dirs(self) -> tuple[Path, ...]:
        """Project folders Scout creates."""
        return (
            pipelines_dir(self.root),
            self.root / "configs" / "personal",  # marks.py
            self.root / "schemas",
            self.root / "dbt",
        )

    def ensure(self) -> None:
        """Create the project, and bring its dbt files up to date with this DET version.

        Raises if the folder holds something Scout didn't create.
        """
        marker = self.root / _MARKER
        if not marker.exists():
            held = self.root.exists() and any(p.name != ".DS_Store" for p in self.root.iterdir())
            # Looked for again: another call may be creating the project right now.
            if held and not marker.exists():
                raise DetConfigError(
                    f"{self.root} already exists and wasn't created by Scout. "
                    "Rename or move it, then try again.",
                    code="scout_folder_in_use",
                )
            self.root.mkdir(parents=True, exist_ok=True)
            marker.write_text("DET Scout created this folder and updates files in it.\n")
        for folder in self.init_dirs:
            folder.mkdir(parents=True, exist_ok=True)
        for relative, source in _project_files(files("det.scout") / "project"):
            path, content = self.root / relative, source.read_bytes()
            if path.resolve() != self.root.resolve() / relative:
                raise DetConfigError(
                    f"{path} is a link, or is inside one. Replace it with a real folder or "
                    "file, then try again.",
                    code="scout_link",
                )
            if not path.is_file() or path.read_bytes() != content:
                path.parent.mkdir(parents=True, exist_ok=True)
                # Replaced, not written into: it could be a hard link to someone else's file.
                tmp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
                tmp.write_bytes(content)
                os.replace(tmp, path)


def resolve_workspace(home: Path | None = None) -> Workspace:
    """Creates nothing."""
    return Workspace(((home or Path.home()) / DIR_NAME).resolve())


def _project_files(folder: Traversable, prefix: str = "") -> Iterator[tuple[str, Traversable]]:
    for item in folder.iterdir():
        if item.is_dir():
            yield from _project_files(item, f"{prefix}{item.name}/")
        else:
            yield prefix + item.name, item
