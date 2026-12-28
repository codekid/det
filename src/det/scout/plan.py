"""What one pull will do. The confirmation shows it, and the approval and the run hold to it."""

from __future__ import annotations

import hashlib
import ipaddress
import re
import socket
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from det.errors import DetConfigError
from det.runtime.discovery import project_sources_dir
from det.runtime.pipelines import resolve_pipeline_ref
from det.scaffold.onboard import PiiMode

_DBT_CODE = ("models", "macros", "tests", "seeds", "snapshots")
_NAT64 = ipaddress.ip_network("64:ff9b::/96")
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
    # A sample: stop quietly after this many pages. None: as set up, and fail if there are more.
    pages: int | None = None
    # Whether the days change what the API is asked for.
    dated: bool = True
    # Whether the API is told the last day too. If not, a sample may hold everything after it.
    bounded: bool = True
    # Leave the plugin's file alone: it was checked to hold no code.
    settings_only: bool = False
    # A digest of what decides the API's answer. None: nothing is kept or replaced.
    setup: str | None = None
    # The samples this one joins, and the ones it replaces (``Sample.run``).
    joins: tuple[str, ...] = ()
    replaces: tuple[str, ...] = ()
    # The days of the replaced ones that this one overlaps, as (start, end).
    overlaps: tuple[tuple[str, str], ...] = ()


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


def host_url(host: str) -> str:
    """The web address of a ``url_host``."""
    return host if host.startswith("http://") else f"https://{host}"


def is_private(address: str) -> bool:
    """Whether an IP address isn't one on the public internet."""
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.is_site_local:
            return True
        if ip.ipv4_mapped or ip in _NAT64:  # these lead to the IPv4 address at their end
            ip = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return not ip.is_global or ip.is_multicast


def is_private_number(host: str) -> bool:
    """Whether a ``url_host`` is a private address written as a number, not a name."""
    # A dot at the end changes nothing in a name, and some systems accept it after a number.
    name = (urlsplit(host_url(host)).hostname or "").rstrip(".")
    try:
        return is_private(name)
    except ValueError:
        pass
    try:  # 127.1 and 2130706433 lead to 127.0.0.1 too
        return is_private(socket.inet_ntoa(socket.inet_aton(name)))
    except OSError:
        return False
