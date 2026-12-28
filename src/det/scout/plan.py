"""What one pull will do. The confirmation shows it, and the approval and the run hold to it."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from det.errors import DetConfigError
from det.runtime.discovery import project_sources_dir
from det.runtime.pipelines import resolve_pipeline_ref
from det.scaffold.onboard import PiiMode

# How the temporary folder of a preview starts.
LOOK_FOLDER = "det-scout-look-"

_DBT_CODE = ("models", "macros", "tests", "seeds", "snapshots")
_HOST = re.compile(r"[A-Za-z0-9.-]+(:\d+)?|\[[0-9A-Fa-f:.]+\](:\d+)?")


@dataclass(frozen=True)
class PullPlan:
    interval_start: str
    interval_end: str
    pii: PiiMode
    # Names, never values.
    credential: str | None
    secrets: tuple[str, ...]
    # None when the source's own code decides which websites it contacts.
    host: str | None
    max_pages: int | None
    config_digest: str


def config_digest(root: Path, source_id: str) -> str:
    """Changes when the pipeline, plugin code or dbt SQL in the project changes.

    Doesn't look inside linked folders: ``refuse_links`` refuses those.
    """
    files = {
        resolve_pipeline_ref(source_id, project_root=root).path,
        *project_sources_dir(root).rglob("*.py"),
        *(path for name in _DBT_CODE for path in (root / "dbt" / name).rglob("*")),
    }
    digest = hashlib.sha256()
    for path in sorted(p for p in files if p.is_file()):
        digest.update(f"{path}\0{hashlib.sha256(path.read_bytes()).hexdigest()}\n".encode())
    return digest.hexdigest()


def url_host(url: str) -> str:
    """The website in *url*, as the person confirming should see it.

    Refuses anything that could look like one site and lead to another, such as
    ``https://api.acme.com@evil.com`` or letters from another alphabet.
    """
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not _HOST.fullmatch(parts.netloc):
        raise DetConfigError(
            "The source's base_url must be a plain web address, such as https://api.example.com.",
            code="scout_base_url",
        )
    host = parts.netloc.lower()
    return host if parts.scheme == "https" else f"http://{host}"
