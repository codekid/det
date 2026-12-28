"""Suggest ``RestApiSource`` overrides (record_path, paginator) from one probed page.

Structure only: the suggestion names keys and paginator types, never values, so
it is safe to return beside a masked body.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any

_MAX_DEPTH = 3
_NEXT_URL_PATHS = (
    "next",
    "next_url",
    "next_page_url",
    "links.next",
    "paging.next",
    "pagination.next",
    "meta.next",
    "_links.next.href",
)
_NEXT_URL_NAMES = {"next", "nexturl", "nextpage", "nextpageurl", "nextlink"}
_CURSOR_PATHS = (
    "next_cursor",
    "cursor",
    "meta.next_cursor",
    "pagination.next_cursor",
    "response_metadata.next_cursor",
    "paging.cursors.after",
)
_PAGE_TOTAL_PATHS = ("total_pages", "meta.total_pages", "pagination.total_pages", "page_count")
_OFFSET_TOTAL_PATHS = ("total", "total_count", "count", "meta.total", "pagination.total")


def _get(body: Any, dotted: str) -> Any:
    cur = body
    for part in dotted.split("."):
        if not isinstance(cur, Mapping) or part not in cur:
            return None
        cur = cur[part]
    return cur


def _record_lists(node: Any, parts: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], int]]:
    if len(parts) >= _MAX_DEPTH or not isinstance(node, Mapping):
        return
    for key, value in node.items():
        if "." in str(key):  # a dotted path can't lead there
            continue
        here = (*parts, str(key))
        if isinstance(value, list) and value and all(isinstance(v, Mapping) for v in value):
            yield here, len(value)
        else:
            yield from _record_lists(value, here)


def _next_urls(node: Any, parts: tuple[str, ...] = ()) -> Iterator[tuple[str, str]]:
    """Web addresses with a name like ``next``, and where, for APIs that put them elsewhere."""
    if len(parts) >= _MAX_DEPTH or not isinstance(node, Mapping):
        return
    for key, value in node.items():
        name = str(key).lower().replace("_", "").replace("-", "")
        if name in _NEXT_URL_NAMES and str(value).startswith(("https://", "http://")):
            yield ".".join((*parts, str(key))), str(value)
        yield from _next_urls(value, (*parts, str(key)))


def _leads_to(place: str, value: str, body: Any) -> bool:
    """Whether dlt's paginator finds *value* at *place*. Not if a name has a dot or a space."""
    from dlt.common import jsonpath  # noqa: PLC0415

    try:
        return jsonpath.find_values(place, body) == [value]
    except Exception:  # noqa: BLE001 - a name its parser refuses
        return False


def _has_next_link(link_header: str | None) -> bool:
    return bool(link_header) and 'rel="next"' in str(link_header).replace("'", '"')


def suggest_rest_config(
    body: Any,
    headers: Mapping[str, str],
    *,
    params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """``{record_path, paginator, notes}`` for one JSON page (headers lower-cased)."""
    notes: list[str] = []
    record_path: str | None
    if isinstance(body, list):
        record_path = None
    else:
        found = sorted(_record_lists(body), key=lambda item: (-item[1], len(item[0])))
        if found:
            record_path = ".".join(found[0][0])
            if len(found) > 1:
                others = ", ".join(".".join(p) for p, _ in found[1:4])
                notes.append(f"other record lists on this page: {others}")
        else:
            record_path = None
            notes.append("no list of objects found; the endpoint may return one object")

    paginator: Any = None
    if _has_next_link(headers.get("link")):
        paginator = "header_link"
    elif isinstance(body, Mapping):
        next_url = next(
            (p for p in _NEXT_URL_PATHS if isinstance(_get(body, p), str) and _get(body, p)), None
        )
        cursor = next((p for p in _CURSOR_PATHS if _get(body, p) not in (None, "")), None)
        page_total = next((p for p in _PAGE_TOTAL_PATHS if _get(body, p) is not None), None)
        offset_total = next((p for p in _OFFSET_TOTAL_PATHS if _get(body, p) is not None), None)
        if not next_url and not cursor and record_path:  # else it may be one item's own link
            next_url = next((p for p, url in _next_urls(body) if _leads_to(p, url, body)), None)
        sent = {str(k).lower() for k in (params or {})}
        if next_url:
            paginator = {"type": "json_link", "next_url_path": next_url}
        elif cursor:
            paginator = {"type": "cursor", "cursor_path": cursor, "cursor_param": "cursor"}
            notes.append("check the API docs for the cursor query parameter name")
        elif page_total:
            paginator = {"type": "page_number", "base_page": 1, "total_path": page_total}
        elif offset_total and sent & {"offset", "limit"}:
            paginator = {"type": "offset", "limit": 100, "total_path": offset_total}
            notes.append("set limit to the page size the API allows")
    if paginator is None:
        paginator = "single_page"
        notes.append("no pagination signal on this page; probe a later page to confirm")
    return {"record_path": record_path, "paginator": paginator, "notes": notes}
