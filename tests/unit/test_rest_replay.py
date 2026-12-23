"""Recorded-response replay for RestApiSource (--record / --replay)."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import requests
import structlog
from typer.testing import CliRunner

from det.cli import app
from det.errors import error_code
from det.logging import configure_logging
from det.runtime.approval import extract_write_argv
from det.runtime.registry import clear_registries
from det.runtime.runner import PipelineRunner
from det.runtime.settings import DetSettings
from det.scaffold.init_source import init_source, rest_overrides
from det.sources.base import Interval
from det.sources.replay import (
    INDEX,
    FixtureError,
    RecordingSession,
    ReplayMissError,
    ReplaySession,
    RestFixtures,
    record_masker,
    rest_fixtures,
    staging_dir,
)
from det.sources.rest import RestApiSource

DAY = Interval(start="2026-01-01T00:00:00+00:00", end="2026-01-02T00:00:00+00:00")
PAGES = {
    "/v1/items": [
        {"id": 1, "Name": "Ann", "contact": "ann@example.com"},
        {"id": 4111111111111111, "Name": "Bo", "contact": "n/a"},
    ],
    "/v1/items?page=2": [{"id": 3, "Name": "Cy", "contact": None}],
}


class _Handler(BaseHTTPRequestHandler):
    hits = 0

    def do_GET(self) -> None:  # noqa: N802
        _Handler.hits += 1
        key = self.path.split("&since=")[0].replace("?since=2026-01-01", "")
        rows = PAGES.get(key)
        if rows is None:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Set-Cookie", "session=abc")
        if key == "/v1/items":
            port = self.server.server_address[1]
            self.send_header("Link", f'<http://localhost:{port}/v1/items?page=2>; rel="next"')
        self.end_headers()
        meta = {"owner": "ops@example.com", "cursor": "c-2026-01-01"}
        self.wfile.write(json.dumps({"data": {"items": rows}, "total": 3, "meta": meta}).encode())

    def log_message(self, *args: Any) -> None:
        return


@pytest.fixture
def server() -> Iterator[HTTPServer]:
    _Handler.hits = 0
    srv = HTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.shutdown()
    srv.server_close()


def _url(srv: HTTPServer) -> str:
    return f"http://localhost:{srv.server_address[1]}"


class _Items(RestApiSource):
    name = "acme.items"


def _config(base_url: str, **extra: Any) -> dict[str, Any]:
    return {
        **_Items().defaults(),
        "base_url": base_url,
        "path": "/v1/items",
        "record_path": "data.items",
        "paginator": "header_link",
        "auth_env": None,
        "interval_params": {"start": "since", "format": "date"},
        **extra,
    }


SCHEMA = {"properties": {"name": {"type": "string", "x-det-pii": {"category": "direct"}}}}


def _extract(config: dict[str, Any], data_dir: Path, fixtures: RestFixtures | None):
    with rest_fixtures(fixtures):
        return _Items().extract_to_raw(config=config, interval=DAY, data_dir=data_dir)


def test_record_then_replay_offline_masks_records_and_keeps_pagination(
    server: HTTPServer, tmp_path: Path
) -> None:
    fx_root = tmp_path / "fx" / "acme.items"
    config = _config(_url(server))
    masker = record_masker(SCHEMA, snake=True)
    live = _extract(config, tmp_path / "live", RestFixtures("record", fx_root, masker))
    assert len(live) == 2 and _Handler.hits == 2

    index = json.loads((fx_root / INDEX).read_text())
    assert [e["body"] for e in index["responses"]] == ["001.json", "002.json"]
    first = index["responses"][0]
    assert "since=2026-01-01" in first["request"]
    assert "link" in {k.lower() for k in first["headers"]}
    assert "set-cookie" not in {k.lower() for k in first["headers"]}
    body = json.loads((fx_root / "001.json").read_text())
    assert body["total"] == 3
    # Envelope kept for pagination, but PII-looking strings in it are redacted.
    assert body["meta"] == {"owner": "[redacted:suspected]", "cursor": "c-2026-01-01"}
    assert body["data"]["items"][0] == {
        "id": 1,
        "Name": "[redacted:direct]",
        "contact": "[redacted:suspected]",
    }
    # Numeric ids keep their type even when they pass the card-number check.
    assert body["data"]["items"][1]["id"] == 4111111111111111
    assert body["data"]["items"][1]["contact"] == "n/a"

    server.shutdown()
    replayed = _extract(config, tmp_path / "replay", RestFixtures("replay", fx_root))
    assert [Path(a["path"]).name for a in replayed] == [Path(a["path"]).name for a in live]
    assert _Handler.hits == 2
    page2 = json.loads((tmp_path / "replay" / "pages" / "0002.json").read_text())
    assert page2 == {"data": {"items": [{"id": 3, "Name": "[redacted:direct]", "contact": None}]}}


def test_replay_misses_on_a_changed_request_and_needs_fixtures(
    server: HTTPServer, tmp_path: Path
) -> None:
    fx_root = tmp_path / "fx"
    _extract(_config(_url(server)), tmp_path / "live", RestFixtures("record", fx_root))
    changed = _config(_url(server), params={"per_page": "50"})
    with pytest.raises(ReplayMissError) as miss:
        _extract(changed, tmp_path / "r1", RestFixtures("replay", fx_root))
    assert error_code(miss.value) == "replay_miss"
    assert "per_page=50" in miss.value.details["request"]
    with pytest.raises(FixtureError, match="record first"):
        _extract(changed, tmp_path / "r2", RestFixtures("replay", tmp_path / "missing"))


def test_replay_needs_no_credential(server: HTTPServer, tmp_path: Path, monkeypatch) -> None:
    fx_root = tmp_path / "fx"
    _extract(_config(_url(server)), tmp_path / "live", RestFixtures("record", fx_root))
    monkeypatch.delenv("ACME_TOKEN", raising=False)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    secured = _config(_url(server), auth_env="ACME_TOKEN")
    assert _extract(secured, tmp_path / "r", RestFixtures("replay", fx_root))


def test_recording_scrubs_the_credential_and_drops_unmaskable_bodies(tmp_path: Path) -> None:
    replies = iter(
        [
            (b'{"items": [{"id": 1}], "next": "https://x/?tok=s3cret-tok"}', "application/json"),
            (b"<html>s3cret-tok</html>", "text/html"),
        ]
    )

    class _Inner:
        def send(self, request: Any, **_kw: Any) -> requests.Response:
            body, ctype = next(replies)
            resp = requests.Response()
            resp.status_code = 200
            resp.headers = requests.structures.CaseInsensitiveDict(
                {"Content-Type": ctype, "X-Echo": "s3cret-tok", "Authorization": "Bearer x"}
            )
            resp._content = body  # noqa: SLF001
            return resp

    session = RecordingSession(
        _Inner(), tmp_path, token="s3cret-tok", record_path="items", mask_record=lambda r: r
    )
    for _ in range(2):
        session.send(requests.Request("GET", "https://x/v1?tok=s3cret-tok").prepare())
    written = "".join(p.read_text() for p in tmp_path.iterdir())
    assert "s3cret-tok" not in written
    index = json.loads((tmp_path / INDEX).read_text())
    assert index["responses"][1] | {"headers": None} == {
        "request": "GET https://x/v1?tok=%5Bredacted%3Asecret%5D",
        "status": 200,
        "headers": None,
        "body": None,
        "body_dropped": "not JSON",
    }
    assert "Authorization" not in index["responses"][0]["headers"]


def _invoke(args: list[str]):
    try:
        return CliRunner().invoke(app, args)
    finally:
        structlog.reset_defaults()
        configure_logging("WARNING")


def test_cli_extract_records_then_replays_and_stamps_the_manifest(
    server: HTTPServer, tmp_path: Path
) -> None:
    init_source(
        name="acme.items",
        project_root=tmp_path,
        rest=rest_overrides(
            base_url=_url(server),
            path="/v1/items",
            auth_env=None,
            record_path="data.items",
            paginator="header_link",
        ),
        tier="public",
        skip_dbt=True,
        destination_type="filesystem",
    )
    clear_registries()
    base = ["extract", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    recorded = _invoke([*base, "--record", "fixtures"])
    assert recorded.exit_code == 0, recorded.output
    assert (tmp_path / "fixtures/acme.items" / INDEX).is_file()

    server.shutdown()
    replayed = _invoke([*base, "--replay", "fixtures"])
    assert replayed.exit_code == 0, replayed.output
    manifests = sorted(tmp_path.rglob("meta/manifest.json"))
    stamps = sorted(
        (f["mode"], f["dir"])
        for m in manifests
        if (f := json.loads(m.read_text()).get("rest_fixtures"))
    )
    # Project-relative, so the raw manifest carries no local home path.
    assert stamps == [("record", "fixtures/acme.items"), ("replay", "fixtures/acme.items")]

    both = _invoke([*base, "--record", "a", "--replay", "b"])
    assert both.exit_code != 0 and "cannot be combined" in both.output


def test_fixture_flags_bind_into_the_approval_argv(tmp_path: Path) -> None:
    argv = extract_write_argv("acme.items", "2026-01-01", replay="fixtures")
    assert argv[-2:] == ["--replay", "fixtures"]
    assert extract_write_argv("acme.items", "2026-01-01") != argv


def test_runner_refuses_fixtures_for_a_non_rest_source(tmp_path: Path) -> None:
    settings = DetSettings.from_env(project_root=tmp_path).with_overrides(
        rest_replay_dir="fixtures"
    )
    config = SimpleNamespace(source=SimpleNamespace(type="acme.csv"), name="acme.csv")
    with pytest.raises(Exception) as exc:  # noqa: PT011
        PipelineRunner(settings=settings)._rest_fixtures(config, object())  # noqa: SLF001
    assert error_code(exc.value) == "replay_unsupported"
    with pytest.raises(ValueError, match="cannot be combined"):
        settings.with_overrides(rest_record_dir="other")


def test_failed_rerecord_keeps_the_previous_fixtures(server: HTTPServer, tmp_path: Path) -> None:
    fx_root = tmp_path / "fx"
    _extract(_config(_url(server)), tmp_path / "live", RestFixtures("record", fx_root))
    before = {p.name: p.read_text() for p in fx_root.iterdir()}
    broken = _config(_url(server), path="/v1/missing")
    with pytest.raises(Exception):  # noqa: B017, PT011
        _extract(broken, tmp_path / "again", RestFixtures("record", fx_root))
    assert {p.name: p.read_text() for p in fx_root.iterdir()} == before
    assert not staging_dir(fx_root).exists()


@pytest.mark.parametrize(
    ("entry", "why"),
    [
        ({"request": "GET https://x/", "status": 200, "body": "../secrets.json"}, "body must"),
        ({"request": "GET https://x/", "status": 200, "body": "/etc/passwd"}, "body must"),
        ({"request": "GET https://x/", "status": "200"}, "status must"),
        ({"status": 200}, "missing request"),
        ({"request": "GET https://x/", "status": 200, "headers": []}, "headers must"),
    ],
)
def test_replay_rejects_unsafe_or_malformed_fixtures(tmp_path: Path, entry, why) -> None:
    (tmp_path / "secrets.json").write_text('{"leak": true}')
    fx_root = tmp_path / "fx"
    fx_root.mkdir()
    (fx_root / INDEX).write_text(json.dumps({"format": 1, "responses": [entry]}))
    with pytest.raises(FixtureError, match=why) as exc:
        ReplaySession(fx_root)
    assert error_code(exc.value) == "fixture_invalid"


def _recorded_project(server: HTTPServer, root: Path) -> list[str]:
    init_source(
        name="acme.items",
        project_root=root,
        rest=rest_overrides(
            base_url=_url(server),
            path="/v1/items",
            auth_env=None,
            record_path="data.items",
            paginator="header_link",
        ),
        tier="public",
        skip_dbt=True,
        destination_type="filesystem",
    )
    clear_registries()
    base = ["-p", "acme.items", "-s", "2026-01-01", "--project-root", str(root)]
    assert _invoke(["extract", *base, "--record", "fixtures"]).exit_code == 0
    server.shutdown()
    return base


def test_onboard_and_run_replay_offline(server: HTTPServer, tmp_path: Path, monkeypatch) -> None:
    from det.runtime.dbt_runner import DbtRunResult  # noqa: PLC0415

    base = _recorded_project(server, tmp_path)
    monkeypatch.setattr(
        "det.scaffold.onboard.run_dbt",
        lambda **kw: DbtRunResult(
            command=["dbt", "build"], returncode=0, project_dir=kw["project_root"], select=()
        ),
    )
    onboard = _invoke(["onboard", *base, "--replay", "fixtures"])
    assert onboard.exit_code == 0, onboard.output
    assert "[3/5] load: 3 row(s)" in onboard.output
    run = _invoke(["run", *base, "--replay", "fixtures"])
    assert run.exit_code == 0, run.output
    assert "rows=3" in run.output


def test_replay_under_a_required_approval(server: HTTPServer, tmp_path: Path, monkeypatch) -> None:
    from det.cli.common import _approval_lake_kwargs, _settings  # noqa: PLC0415
    from det.runtime.approval import create_approval  # noqa: PLC0415

    base = _recorded_project(server, tmp_path)
    lake = _approval_lake_kwargs(_settings(tmp_path))
    argv = extract_write_argv(
        "acme.items", "2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00", **lake
    )
    live_ok = create_approval(tmp_path, command="extract", argv=argv, approved_by="t")
    replay_ok = create_approval(
        tmp_path,
        command="extract",
        argv=[*argv, "--replay", "fixtures"],
        approved_by="t",
    )
    monkeypatch.setenv("DET_REQUIRE_APPROVAL", "1")
    wrong = _invoke(["extract", *base, "--replay", "fixtures", "--approval", live_ok["id"]])
    assert wrong.exit_code != 0
    ok = _invoke(["extract", *base, "--replay", "fixtures", "--approval", replay_ok["id"]])
    assert ok.exit_code == 0, ok.output
