"""Shared helpers for JSON HTTP page sources (example_api, openlibrary, …).

SemVer-stable plugin helpers (not re-exported on top-level ``det``). See ``docs/api.md``.
"""

from __future__ import annotations

import json
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from det.errors import DetError
from det.runtime.ids import parse_canonical_id
from det.runtime.lake import LakeRef
from det.runtime.manifest import sha256_file
from det.runtime.secrets import HTTP_TOKEN_KEYS, resolve_secret, source_secret_names

# Hard cap on the number of pages a paginating source may fetch per run.
# Override via the pipeline YAML ``max_pages`` key or by passing max_pages
# explicitly to ``paginate_capped``.
DEFAULT_MAX_PAGES: int = 2000

__all__ = [
    "DEFAULT_MAX_PAGES",
    "PageCapError",
    "dig",
    "nest_under_path",
    "paginate_capped",
    "source_bearer_token",
    "source_credential_names",
    "write_json_page",
]

_STOP_AT_CAP: ContextVar[bool] = ContextVar("det_stop_at_page_cap", default=False)


class PageCapError(DetError, RuntimeError):
    """A paginating source would fetch more than ``max_pages`` pages."""

    code = "page_cap_reached"


@contextmanager
def stop_at_page_cap() -> Iterator[None]:
    """Within this block ``paginate_capped`` ends quietly at the cap (onboarding preview)."""
    token = _STOP_AT_CAP.set(True)
    try:
        yield
    finally:
        _STOP_AT_CAP.reset(token)


def paginate_capped(
    pages: Iterable[Any],
    *,
    max_pages: int = DEFAULT_MAX_PAGES,
    source_name: str = "",
) -> Generator[tuple[int, Any], None, None]:
    """Yield ``(page_number, page)`` from *pages*, raising after *max_pages* pages.

    Wrap any ``RESTClient.paginate()`` call with this generator to prevent a
    misconfigured paginator or a misbehaving API from looping forever.

    .. code-block:: python

        for page_num, page in paginate_capped(client.paginate(path, params=p)):
            ...
    """
    for page_num, page in enumerate(pages, start=1):
        if page_num > max_pages:
            label = f" ({source_name})" if source_name else ""
            raise PageCapError(
                f"pagination cap of {max_pages} pages exceeded{label}; "
                "increase max_pages in the pipeline config or check for a runaway paginator",
                details={"max_pages": max_pages, "source": source_name or None},
            )
        yield page_num, page
        # Stop before advancing *pages*, so the preview never requests page cap+1.
        if page_num == max_pages and _STOP_AT_CAP.get():
            return


def source_credential_names(config: dict[str, Any], *, source_name: str) -> tuple[str, ...]:
    """Secret names ``source_bearer_token`` tries, in order; empty for a public source."""
    if "auth_env" in config and config.get("auth_env") is None:
        return ()
    provider, _ = parse_canonical_id(source_name)
    return source_secret_names(provider, config.get("auth_env"))


def source_bearer_token(config: dict[str, Any], *, source_name: str) -> str | None:
    """
    Resolve a source credential, or None when the source declares itself public.

    ``auth_env: null`` is the explicit public declaration (NOAA, Open Library).
    Anything else must resolve: a source that declares auth and cannot resolve it
    fails the run rather than quietly fetching the unauthenticated subset.
    """
    if "auth_env" in config and config.get("auth_env") is None:
        return None
    provider, _ = parse_canonical_id(source_name)
    return resolve_secret(
        source_secret_names(provider, config.get("auth_env")),
        keys=HTTP_TOKEN_KEYS,
    )


def dig(payload: Any, path: str) -> Any:
    """Walk a dotted path through nested dicts; return None if any step is missing."""
    cur = payload
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def nest_under_path(rows: list[dict[str, Any]], *, record_path: str) -> dict[str, Any]:
    """Nest a row list under a dotted path (e.g. ``data.events`` → ``{data: {events: …}}``)."""
    body: Any = rows
    for part in reversed(record_path.split(".")):
        body = {part: body}
    return body


def write_json_page(
    *,
    pages_dir: Path | LakeRef,
    data_dir: Path | LakeRef,
    page_num: int,
    body: Any,
    origin: str,
) -> dict[str, Any]:
    """
    Write ``pages/NNNN.json`` under ``data_dir`` and return a raw artifact descriptor.

    ``data_dir`` is the partition ``…/data`` folder; artifact ``path`` is relative to
    its parent (the raw partition root).
    """
    dest = pages_dir / f"{page_num:04d}.json"
    text = json.dumps(body)
    json.loads(text)  # fail closed on non-JSON-serializable bodies
    dest.write_text(text, encoding="utf-8")
    return {
        "path": dest.relative_to(data_dir.parent).as_posix(),
        "origin": origin,
        "sha256": sha256_file(dest),
        "bytes": dest.stat().st_size,
        "format": "json_page",
        "content_encoding": "identity",
        "format_check": "ok",
    }
