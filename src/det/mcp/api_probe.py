"""MCP ``api_probe_dry_run``: one live GET to a pipeline's API, masked, nothing written.

The MCP server resolves the credential and sends it; the agent only sees the masked
response. Guards against accidental exposure, not a security boundary: whoever can
edit the pipeline YAML or plugin chooses ``base_url``.
"""

from __future__ import annotations

import json
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import requests

from det.errors import error_code
from det.mcp import _helpers as h
from det.mcp.errors import sanitize_detail
from det.mcp.inspect import clamp_sample_limit
from det.mcp.pii import field_paths, mask_policy, pii_meta, redact
from det.mcp.rest_suggest import suggest_rest_config
from det.plugins import load_plugins
from det.runtime.config import resolve_path
from det.runtime.naming import to_snake_case
from det.runtime.registry import get_source
from det.runtime.secrets import SecretError, SecretNotSetError
from det.sources.base import merge_source_config
from det.sources.http import HttpError, check_url
from det.sources.http_json import source_bearer_token, source_credential_names
from det.sources.rest import RestApiSource, rest_request
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import SUSPECTED, UNREVIEWED

MAX_PROBE_BYTES = 256 * 1024
_TIMEOUT = (5.0, 30.0)
_SECRET_MARK = "[redacted:secret]"  # noqa: S105
# Protocol headers worth seeing; everything else (auth, cookies) is dropped.
_PLAIN_HEADERS = ("content-length", "retry-after")
_RATE_PREFIXES = ("x-ratelimit-", "ratelimit-")


def probe_url(base_url: str, path: str) -> str:
    """``base_url`` + relative *path*; the result must stay on base_url's origin."""
    if not path.startswith("/") or any(c.isspace() or c == "\\" for c in path):
        raise ValueError("path must be relative to base_url and start with '/' (e.g. /v1/orders)")
    url = base_url.rstrip("/") + path
    want, got = urllib.parse.urlsplit(base_url), urllib.parse.urlsplit(url)
    if (got.scheme, got.hostname, got.port) != (want.scheme, want.hostname, want.port):
        raise ValueError("path must stay on the pipeline's base_url host")
    return url


class _NoRedirects(requests.Session):
    """``allow_redirects=False`` alone still reads a redirect's whole body into memory."""

    def get_redirect_target(self, resp: requests.Response) -> None:
        return None


def get_once(
    url: str,
    *,
    params: Mapping[str, Any] | None,
    headers: Mapping[str, str],
    token: str | None,
    max_bytes: int = MAX_PROBE_BYTES,
) -> tuple[int, dict[str, str], bytes]:
    """One GET that follows no redirect: status, lower-cased headers, and the body.

    The body is one byte over *max_bytes* if there was more.
    """
    check_url(url)
    headers = dict(headers)
    if token:
        if urllib.parse.urlsplit(url).scheme != "https":
            raise HttpError(
                "refusing to send a credential over plain http; use an https base_url",
                code="http_insecure",
            )
        # shortcut: Bearer only (every in-tree plugin); add a plugin knob for api-key headers.
        headers["Authorization"] = f"Bearer {token}"
    with (
        _NoRedirects() as session,
        session.get(
            url,
            params=params,
            headers=headers,
            auth=lambda request: request,  # else requests adds a login from ~/.netrc
            timeout=_TIMEOUT,
            allow_redirects=False,
            stream=True,
        ) as resp,
    ):
        raw = resp.raw.read(max_bytes + 1, decode_content=True)
        return resp.status_code, {k.lower(): v for k, v in resp.headers.items()}, raw


def _scrub(value: Any, token: str | None) -> Any:
    if not token:
        return value
    if isinstance(value, dict):
        return {_scrub(k, token): _scrub(v, token) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrub(v, token) for v in value]
    if isinstance(value, str):
        return value.replace(token, _SECRET_MARK)
    return value


def _mask_body(
    body: Any,
    record_parts: list[str],
    *,
    envelope_cat: str,
    limit: int,
    pii: dict[tuple[str, ...], str],
    record_kw: dict[str, Any],
) -> tuple[Any, int | None]:
    """Records at *record_parts* masked like samples; the envelope by *envelope_cat*."""
    count: int | None = None

    def walk(node: Any, depth: int) -> Any:
        nonlocal count
        if depth == len(record_parts) and isinstance(node, list):
            count = len(node)
            return [redact(r, pii, **record_kw) for r in node[:limit]]
        if depth == len(record_parts) and isinstance(node, dict):
            count = 1
            return redact(node, pii, **record_kw)
        if depth < len(record_parts) and isinstance(node, dict):
            return {
                k: walk(v, depth + 1) if k == record_parts[depth] else _envelope(v, envelope_cat)
                for k, v in node.items()
            }
        return _envelope(node, envelope_cat)

    return walk(body, 0), count


def _envelope(value: Any, category: str) -> Any:
    """Mask everything outside the records (``$`` path: a top-level scalar is masked too)."""
    return redact(value, {(): category}, path=("$",))


def api_probe_dry_run(
    pipeline: str,
    path: str | None = None,
    *,
    params: dict[str, str] | None = None,
    limit: int = h.DEFAULT_SAMPLE_LIMIT,
    root: Path | None = None,
) -> dict[str, Any]:
    """GET ``base_url + path`` with the pipeline's credential; masked body, no lake writes."""
    h.prepare_tool()
    base = h.root(root)
    config, _ = h.load_pipeline(pipeline, base)
    load_plugins()
    source = get_source(config.source.type, project_root=base)
    effective = merge_source_config(source.defaults(), config.source.overrides)
    base_url = effective.get("base_url")
    if not base_url:
        raise ValueError(f"{config.source.type} has no base_url in defaults() or overrides")
    headers = {"Accept": "application/json"}
    if isinstance(source, RestApiSource):
        _, rest_path, configured, headers = rest_request(effective)
        if path is None:
            path = rest_path
            params = {**{k: str(v) for k, v in configured.items()}, **(params or {})}
    elif path is None:
        raise ValueError("path is required unless the pipeline uses RestApiSource")
    url = probe_url(str(base_url), path)
    check_url(url)

    names = source_credential_names(effective, source_name=config.source.type)
    request: dict[str, Any] = {"method": "GET", "url": url, "params": params or {}}
    # Names tried in order; values never leave the server.
    request["auth"] = {"scheme": "bearer", "secret_names": list(names)} if names else "none"
    out: dict[str, Any] = {"pipeline": config.name, "request": request}

    try:
        token = source_bearer_token(effective, source_name=config.source.type)
    except SecretNotSetError:
        return {
            **out,
            "error": "secret_not_set",
            "next_step": (
                f"Call secret_status for {', '.join(names)} and relay its next_step. "
                "Never ask for the value."
            ),
        }
    except SecretError as exc:
        return {**out, "error": "secret_lookup_failed", "detail": sanitize_detail(exc)}
    try:
        status, resp_headers, raw = get_once(url, params=params, headers=headers, token=token)
    except requests.RequestException as exc:
        return {
            **out,
            "error": "request_failed",
            "code": error_code(exc),
            "detail": _scrub(sanitize_detail(exc), token),
        }

    schema = load_json_schema(resolve_path(base, config.schema_path))
    pii = mask_policy(schema, config.classification)
    tier = config.classification.tier if config.classification else None
    envelope_cat = SUSPECTED if tier in ("public", "internal") else UNREVIEWED
    undeclared: set[tuple[str, ...]] = set()
    suspected: set[tuple[str, ...]] = set()

    shown = {k: resp_headers[k] for k in _PLAIN_HEADERS if k in resp_headers}
    shown.update({k: v for k, v in resp_headers.items() if k.startswith(_RATE_PREFIXES)})
    if "link" in resp_headers:
        shown["link"] = _envelope(_scrub(resp_headers["link"], token), envelope_cat)
    truncated = len(raw) > MAX_PROBE_BYTES
    out.update(
        {
            "status": status,
            "content_type": resp_headers.get("content-type"),
            "headers": _scrub(shown, token),
            "bytes": min(len(raw), MAX_PROBE_BYTES),
            "body_truncated": truncated,
        }
    )
    if 300 <= status < 400:
        out["note"] = "redirect not followed (Location not shown)"
        return out
    if not raw:
        out["note"] = "empty body"
        return out
    try:
        body = json.loads(raw[:MAX_PROBE_BYTES])
    except ValueError:
        out["note"] = (
            "body is not JSON (or was truncated at the byte cap) and cannot be masked; "
            "not shown. Ask the user to run the request themselves to see it."
        )
        return out

    record_path = effective.get("record_path") or ""
    capped = clamp_sample_limit(limit)
    snake = config.bronze.naming.style == "snake_case"
    masked, count = _mask_body(
        _scrub(body, token),
        record_path.split(".") if record_path else [],
        envelope_cat=envelope_cat,
        limit=capped,
        pii=pii,
        record_kw={
            "known": field_paths(schema),
            "key_fn": to_snake_case if snake else str,
            "undeclared": undeclared,
            "suspected": suspected,
        },
    )
    out.update(
        {
            "record_path": record_path or None,
            "record_count": count,
            "records_truncated": count is not None and count > capped,
            "body": masked,
            **pii_meta(pii, undeclared, suspected),
        }
    )
    if isinstance(source, RestApiSource) and 200 <= status < 300 and not truncated:
        suggested = _scrub(suggest_rest_config(body, resp_headers, params=params), token)
        suggested["differs_from_config"] = [
            k for k in ("record_path", "paginator") if (effective.get(k) or None) != suggested[k]
        ]
        out["suggested_overrides"] = suggested
    return out
