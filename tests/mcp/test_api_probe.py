from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import requests

from det.mcp.api_probe import _mask_body, _probe_url, api_probe_dry_run
from det.runtime.registry import clear_registries
from det.scaffold.init_source import init_source, rest_overrides

REPO = Path(__file__).resolve().parents[2]
TOKEN = "tok-live-4f9c2a"


class _FakeResponse:
    def __init__(self, body: bytes, *, status: int = 200, headers: dict[str, str] | None = None):
        self.status_code = status
        self.headers = headers or {"Content-Type": "application/json"}
        self.raw = self
        self._body = body

    def read(self, n: int, decode_content: bool = False) -> bytes:
        return self._body[:n]

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.setenv("EXAMPLE_API_TOKEN", TOKEN)
    calls: dict[str, Any] = {}
    calls["body"] = {
        "data": {
            "orders": [
                {"id": "ord_1", "email": "buyer@example.com", "note": f"echo {TOKEN}"},
                {"id": "ord_2", "email": "x@example.com"},
            ]
        },
        "meta": {"next": "https://api.example.com/v1/orders?cursor=abc"},
    }

    def fake_get(url: str, **kw: Any) -> _FakeResponse:
        calls.update(url=url, **kw)
        return _FakeResponse(
            json.dumps(calls["body"]).encode(),
            headers={
                "Content-Type": "application/json",
                "Set-Cookie": "session=secret",
                "X-RateLimit-Remaining": "99",
            },
        )

    monkeypatch.setattr(requests, "get", fake_get)
    return calls


def test_probe_sends_auth_and_masks_response(sent: dict[str, Any]) -> None:
    out = api_probe_dry_run("example_api.orders", "/v1/orders", params={"limit": "2"}, root=REPO)

    assert sent["url"] == "https://api.example.com/v1/orders"
    assert sent["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert sent["allow_redirects"] is False
    text = json.dumps(out)
    assert TOKEN not in text
    assert "buyer@example.com" not in text
    assert "session=secret" not in text
    assert out["request"]["auth"]["secret_names"][0] == "EXAMPLE_API_TOKEN"
    assert out["headers"] == {"x-ratelimit-remaining": "99"}
    assert out["record_path"] == "data.orders" and out["record_count"] == 2
    assert out["body"]["data"]["orders"][0]["id"] == "ord_1"
    assert out["body"]["meta"]["next"].startswith("[shape:")


def test_probe_masks_tagged_field_in_a_singleton_record() -> None:
    masked, count = _mask_body(
        {"id": 7, "full_name": "Alice"},
        [],
        envelope_cat="unreviewed",
        limit=5,
        pii={("full_name",): "direct"},
        record_kw={"known": {("id",): False, ("full_name",): False}},
    )
    assert count == 1
    assert masked["id"] == 7
    assert "Alice" not in json.dumps(masked)


def test_probe_caps_records(sent: dict[str, Any]) -> None:
    out = api_probe_dry_run("example_api.orders", "/v1/orders", limit=1, root=REPO)
    assert len(out["body"]["data"]["orders"]) == 1
    assert out["records_truncated"] is True


def test_probe_without_secret_points_to_secret_status(
    sent: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("EXAMPLE_API_TOKEN")
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.delenv("EXAMPLE_API", raising=False)
    out = api_probe_dry_run("example_api.orders", "/v1/orders", root=REPO)
    assert out["error"] == "secret_not_set"
    assert "url" not in sent


def test_probe_hides_non_json(sent: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        requests, "get", lambda url, **kw: _FakeResponse(f"<html>{TOKEN}</html>".encode())
    )
    out = api_probe_dry_run("example_api.orders", "/v1/orders", root=REPO)
    assert "body" not in out and TOKEN not in json.dumps(out)


@pytest.mark.parametrize(
    "path", ["@evil.com/x", "v1/orders", "/v1 orders", "/\\evil.com", ":8443/v1"]
)
def test_probe_path_cannot_leave_base_host(path: str) -> None:
    with pytest.raises(ValueError):
        _probe_url("https://api.example.com", path)


def test_probe_rest_pipeline_defaults_path_and_suggests_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    overrides = rest_overrides(
        base_url="https://api.acme.dev", path="/v1/items", auth_env=None, params={"per_page": "5"}
    )
    init_source(name="acme.items", project_root=tmp_path, rest=overrides, skip_dbt=True)
    clear_registries()
    calls: dict[str, Any] = {}

    def fake_get(url: str, **kw: Any) -> _FakeResponse:
        calls.update(url=url, **kw)
        return _FakeResponse(
            json.dumps(
                {"results": [{"id": 1}], "links": {"next": "https://api.acme.dev/v1/items?p=2"}}
            ).encode()
        )

    monkeypatch.setattr(requests, "get", fake_get)
    out = api_probe_dry_run("acme.items", root=tmp_path)
    assert calls["url"] == "https://api.acme.dev/v1/items"
    assert calls["params"] == {"per_page": "5"}
    assert "Authorization" not in calls["headers"]
    suggested = out["suggested_overrides"]
    assert suggested["record_path"] == "results"
    assert suggested["paginator"] == {"type": "json_link", "next_url_path": "links.next"}
    assert suggested["differs_from_config"] == ["record_path", "paginator"]


def test_probe_path_keeps_base_prefix() -> None:
    assert (
        _probe_url("https://api.example.com/v2/", "/orders") == "https://api.example.com/v2/orders"
    )
