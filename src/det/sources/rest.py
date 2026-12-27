"""Declarative JSON REST source: subclass with ``name``; configure in pipeline YAML.

SemVer-stable plugin helper (not re-exported on top-level ``det``). A project
plugin is a few lines (``det init-source --rest`` writes it)::

    from det.sources.rest import RestApiSource

    class GithubReposSource(RestApiSource):
        name = "github.repos"

Every knob lives in ``source.overrides`` (see ``REST_KNOBS``). The plugin only
fixes the canonical id, so secret lookup and lake paths follow ``name``.
"""

from __future__ import annotations

import json
import urllib.parse
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import requests

from det.errors import DetConfigError
from det.logging import get_logger
from det.optional_deps import require_dlt_rest
from det.runtime.lake import LakeRef
from det.sources.base import Interval, SourceRow
from det.sources.http import HttpError, check_url
from det.sources.http_json import (
    dig,
    nest_under_path,
    paginate_capped,
    source_bearer_token,
    write_json_page,
)
from det.sources.replay import RecordingSession, ReplaySession, active_fixtures

logger = get_logger(__name__)

__all__ = [
    "PAGINATOR_TYPES",
    "REST_KNOBS",
    "RestApiSource",
    "RestConfigError",
    "build_paginator",
    "rest_request",
]

# paginator ``type`` → dlt.sources.helpers.rest_client.paginators class name.
PAGINATOR_TYPES: dict[str, str] = {
    "header_link": "HeaderLinkPaginator",
    "json_link": "JSONLinkPaginator",
    "offset": "OffsetPaginator",
    "page_number": "PageNumberPaginator",
    "cursor": "JSONResponseCursorPaginator",
    "header_cursor": "HeaderCursorPaginator",
    "single_page": "SinglePagePaginator",
}

REST_KNOBS: dict[str, str] = {
    "base_url": "scheme://host[:port] the API lives on (required)",
    "path": "endpoint path, may hold {placeholders} filled from path_params (required)",
    "path_params": "values for {placeholders} in path (URL-encoded)",
    "params": "static query parameters",
    "headers": "static request headers (never credentials; use auth_env)",
    "record_path": "dotted path to the record list in each page; null = bare JSON array",
    "paginator": f"one of {sorted(PAGINATOR_TYPES)} or {{type: …, <dlt kwargs>}}; 'auto' = dlt",
    "max_pages": "hard page cap per run",
    "interval_params": "{start: <param>, end: <param>, format: iso|date} to send the window",
    "auth_env": "secret name for a bearer token; null = public API",
}

_FORBIDDEN_HEADERS = frozenset({"authorization", "cookie", "proxy-authorization"})
_DEFAULT_MAX_PAGES = 100


class RestConfigError(DetConfigError, ValueError):
    """A ``source.overrides`` value is missing or wrong. The text never quotes a response."""


def build_paginator(spec: Any) -> Any:
    """dlt paginator from a YAML spec, or None to let dlt auto-detect (``auto``)."""
    if spec is None or spec == "auto":
        return None
    if isinstance(spec, str):
        kind, kwargs = spec, {}
    elif isinstance(spec, Mapping) and isinstance(spec.get("type"), str):
        kind = str(spec["type"])
        kwargs = {str(k): v for k, v in spec.items() if k != "type"}
    else:
        raise RestConfigError(f"paginator must be a type name or {{type: …}}, got {spec!r}")
    cls_name = PAGINATOR_TYPES.get(kind)
    if cls_name is None:
        raise RestConfigError(
            f"unknown paginator type {kind!r}; expected one of {sorted(PAGINATOR_TYPES)}"
        )
    _client, _auth, paginators = require_dlt_rest()
    try:
        return getattr(paginators, cls_name)(**kwargs)
    except TypeError as exc:
        raise RestConfigError(f"paginator {kind!r}: {exc}") from None


def _https_bearer(rest_auth: Any, token: str, base_url: str) -> Any:
    """Bearer auth for *base_url*'s host over https only, including next-page links."""
    # Spelled as requests will spell it: bücher.example becomes xn--bcher-kva.example.
    home = str(requests.Request("GET", base_url).prepare().url)

    def site(url: str) -> tuple[str | None, int]:
        parts = urllib.parse.urlsplit(url)
        return parts.hostname, parts.port or 443

    class HttpsBearerTokenAuth(rest_auth.BearerTokenAuth):
        def __call__(self, request: Any) -> Any:
            url = str(request.url or "")
            if urllib.parse.urlsplit(url).scheme != "https":
                raise HttpError(
                    "refusing to send a credential over plain http; "
                    f"the API returned a non-https URL: {url.split('?')[0]}",
                    code="http_insecure",
                )
            if site(url) != site(home):
                raise HttpError(
                    "refusing to send a credential to another website; "
                    f"the API returned a link to {site(url)[0]}",
                    code="http_other_host",
                )
            return super().__call__(request)

    return HttpsBearerTokenAuth(token)


def _format_path(path: str, path_params: Mapping[str, Any]) -> str:
    if not path.startswith("/"):
        raise RestConfigError(f"path must start with '/', got {path!r}")
    quoted = {str(k): urllib.parse.quote(str(v), safe="") for k, v in path_params.items()}
    try:
        return path.format_map(quoted)
    except (KeyError, IndexError) as exc:
        raise RestConfigError(f"path {path!r} needs path_params[{exc.args[0]!r}]") from None


def _interval_value(value: str, fmt: str) -> str:
    if fmt == "date":
        return value[:10]
    if fmt == "iso":
        return value
    raise RestConfigError(f"interval_params.format must be iso or date, got {fmt!r}")


def rest_request(
    config: Mapping[str, Any], interval: Interval | None = None
) -> tuple[str, str, dict[str, Any], dict[str, str]]:
    """``(base_url, path, params, headers)`` for one run, validated."""
    base_url = str(config.get("base_url") or "").rstrip("/")
    if not base_url:
        raise RestConfigError("rest source requires source.overrides.base_url")
    raw_path = config.get("path")
    if not isinstance(raw_path, str) or not raw_path:
        raise RestConfigError("rest source requires source.overrides.path")
    path = _format_path(raw_path, config.get("path_params") or {})
    params: dict[str, Any] = dict(config.get("params") or {})
    window = config.get("interval_params")
    if window and interval is not None:
        fmt = str(window.get("format") or "iso")
        for edge in ("start", "end"):
            if window.get(edge):
                params[str(window[edge])] = _interval_value(getattr(interval, edge), fmt)
    headers = {"Accept": "application/json"}
    for key, value in (config.get("headers") or {}).items():
        if str(key).lower() in _FORBIDDEN_HEADERS:
            raise RestConfigError(f"header {key!r} carries a credential; set auth_env instead")
        headers[str(key)] = str(value)
    return base_url, path, params, headers


class RestApiSource:
    """
    Paginated JSON REST endpoint → one row per record.

    Interval mode: ``partition_only`` unless ``interval_params`` maps the window
    onto query parameters. Wire: each raw page holds the selected records nested
    back under ``record_path`` (bare array when ``record_path`` is null).
    """

    name = ""

    def defaults(self) -> dict[str, Any]:
        return {
            "base_url": None,
            "path": None,
            "path_params": {},
            "params": {},
            "headers": {},
            "record_path": None,
            "paginator": "auto",
            "max_pages": _DEFAULT_MAX_PAGES,
            "interval_params": None,
        }

    def extract_to_raw(
        self,
        *,
        config: dict[str, Any],
        interval: Interval,
        data_dir: Path | LakeRef,
    ) -> list[dict[str, Any]]:
        pages_dir = data_dir / "pages"
        pages_dir.mkdir(parents=True, exist_ok=True)
        base_url, path, params, headers = rest_request(config, interval)
        record_path = config.get("record_path") or None

        check_url(base_url + path)
        RESTClient, rest_auth, _paginators = require_dlt_rest()
        fixtures = active_fixtures()
        token: str | None = None
        session: Any = None
        if fixtures is not None and fixtures.mode == "replay":
            session = ReplaySession(fixtures.root)
        else:
            token = source_bearer_token(config, source_name=self.name)
            if token and urllib.parse.urlsplit(base_url).scheme != "https":
                raise HttpError(
                    "refusing to send a credential over plain http; use an https base_url",
                    code="http_insecure",
                )
            if fixtures is not None and fixtures.staging is not None:
                from dlt.sources.helpers.requests.retry import Client  # noqa: PLC0415

                session = RecordingSession(
                    Client(raise_for_status=False).session,
                    fixtures.staging,
                    token=token,
                    record_path=record_path,
                    mask_record=fixtures.mask_record,
                )
        client = RESTClient(
            base_url=base_url,
            auth=_https_bearer(rest_auth, token, base_url) if token else None,
            paginator=build_paginator(config.get("paginator")),
            headers=headers,
            session=session,
        )
        logger.info("Fetching REST pages", source=self.name, path=path, params=params)
        artifacts: list[dict[str, Any]] = []
        pages = client.paginate(path, params=params or None, data_selector=record_path or "$")
        for page_num, page in paginate_capped(
            pages,
            max_pages=int(config.get("max_pages") or _DEFAULT_MAX_PAGES),
            source_name=self.name,
        ):
            rows = [dict(row) for row in page if isinstance(row, dict)]
            artifacts.append(self._write(pages_dir, data_dir, page_num, rows, record_path))
        if not artifacts:
            artifacts.append(self._write(pages_dir, data_dir, 1, [], record_path))
        return artifacts

    def _write(
        self,
        pages_dir: Path | LakeRef,
        data_dir: Path | LakeRef,
        page_num: int,
        rows: list[dict[str, Any]],
        record_path: str | None,
    ) -> dict[str, Any]:
        return write_json_page(
            pages_dir=pages_dir,
            data_dir=data_dir,
            page_num=page_num,
            body=nest_under_path(rows, record_path=record_path) if record_path else rows,
            origin=self.name,
        )

    def records_from_raw(
        self,
        *,
        config: dict[str, Any],
        raw_dir: Path | LakeRef,
        manifest: Mapping[str, Any],
    ) -> Iterator[SourceRow]:
        record_path = config.get("record_path") or None
        for art in manifest.get("artifacts") or []:
            path = raw_dir / art["path"]
            payload = json.loads(path.read_text(encoding="utf-8"))
            rows = dig(payload, record_path) if record_path else payload
            if not isinstance(rows, list):
                raise ValueError(f"No record list at {record_path or '$'!r} in {path}")
            for row in rows:
                if isinstance(row, dict):
                    yield SourceRow(data=dict(row), filename=Path(art["path"]).name)
