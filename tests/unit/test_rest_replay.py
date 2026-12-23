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
    _scrub,
    commit_recording,
    current_generation,
    discard_recording,
    record_masker,
    recording,
    request_key,
    rest_fixtures,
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
    try:
        with rest_fixtures(fixtures):
            out = _Items().extract_to_raw(config=config, interval=DAY, data_dir=data_dir)
    except Exception:
        discard_recording(fixtures)
        raise
    commit_recording(fixtures)
    return out


def _files(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): p.read_text() for p in root.rglob("*") if p.is_file()}


def test_record_then_replay_offline_masks_records_and_keeps_pagination(
    server: HTTPServer, tmp_path: Path
) -> None:
    fx_root = tmp_path / "fx" / "acme.items"
    config = _config(_url(server))
    masker = record_masker(SCHEMA, snake=True)
    live = _extract(config, tmp_path / "live", recording(fx_root, masker))
    assert len(live) == 2 and _Handler.hits == 2

    gen = current_generation(fx_root)
    index = json.loads((gen / INDEX).read_text())
    assert [e["body"] for e in index["responses"]] == ["001.json", "002.json"]
    first = index["responses"][0]
    assert "since=2026-01-01" in first["request"]
    assert "link" in {k.lower() for k in first["headers"]}
    assert "set-cookie" not in {k.lower() for k in first["headers"]}
    body = json.loads((gen / "001.json").read_text())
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
    _extract(_config(_url(server)), tmp_path / "live", recording(fx_root))
    changed = _config(_url(server), params={"per_page": "50"})
    with pytest.raises(ReplayMissError) as miss:
        _extract(changed, tmp_path / "r1", RestFixtures("replay", fx_root))
    assert error_code(miss.value) == "replay_miss"
    assert "per_page=50" in miss.value.details["request"]
    with pytest.raises(FixtureError, match="record first"):
        _extract(changed, tmp_path / "r2", RestFixtures("replay", tmp_path / "missing"))


def test_replay_needs_no_credential(server: HTTPServer, tmp_path: Path, monkeypatch) -> None:
    fx_root = tmp_path / "fx"
    _extract(_config(_url(server)), tmp_path / "live", recording(fx_root))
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
    assert (current_generation(tmp_path / "fixtures/acme.items") / INDEX).is_file()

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
    _extract(_config(_url(server)), tmp_path / "live", recording(fx_root))
    before = _files(fx_root)
    broken = _config(_url(server), path="/v1/missing")
    with pytest.raises(Exception):  # noqa: B017, PT011
        _extract(broken, tmp_path / "again", recording(fx_root))
    assert _files(fx_root) == before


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
    fx_root = _fixture_set(tmp_path / "fx", [entry])
    with pytest.raises(FixtureError, match=why) as exc:
        ReplaySession(fx_root)
    assert error_code(exc.value) == "fixture_invalid"


def _fixture_set(root: Path, entries: list[dict[str, Any]]) -> Path:
    gen = root / "gen-1"
    gen.mkdir(parents=True)
    (gen / INDEX).write_text(json.dumps({"format": 1, "responses": entries}))
    (root / "CURRENT").write_text("gen-1\n")
    return root


def _recorded_project(server: HTTPServer, root: Path, *, offline: bool = True) -> list[str]:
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
    if offline:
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


def test_replay_refuses_links_out_of_the_fixture_folder(tmp_path: Path) -> None:
    (tmp_path / "secrets.json").write_text('{"leak": true}')
    entry = {"request": "GET https://x/", "status": 200, "body": "001.json"}
    fx_root = _fixture_set(tmp_path / "fx", [entry])
    (fx_root / "gen-1" / "001.json").symlink_to(tmp_path / "secrets.json")
    with pytest.raises(FixtureError, match="link"):
        ReplaySession(fx_root)
    (fx_root / "CURRENT").write_text("../outside\n")
    with pytest.raises(FixtureError, match="not a fixture generation"):
        ReplaySession(fx_root)


def test_replay_runs_response_hooks_like_a_live_send(tmp_path: Path) -> None:
    fx_root = _fixture_set(
        tmp_path / "fx", [{"request": "GET https://x/v1", "status": 401, "body": None}]
    )
    seen: list[int] = []
    request = requests.Request(
        "GET", "https://x/v1", hooks={"response": [lambda r, **_kw: seen.append(r.status_code)]}
    ).prepare()
    ReplaySession(fx_root).send(request)
    assert seen == [401]


def test_request_key_scrubs_encoded_credentials_and_matches_masked_cursors() -> None:
    token = "a/b+c="  # noqa: S105
    for sent in ("a%2Fb%2Bc%3D", "a/b+c="):
        key = request_key("GET", f"https://x/v1/{sent}?k={sent}", token)
        assert "a%2Fb" not in key and "a/b" not in key and "a%2Fb%2Bc" not in key
    live = request_key("GET", "https://x/v1?cursor=ann%40example.com&page=2")
    replayed = request_key("GET", "https://x/v1?page=2&cursor=%5Bredacted%3Asuspected%5D")
    assert live == replayed


def test_empty_fixture_dirs_fail_instead_of_running_live(tmp_path: Path) -> None:
    import typer  # noqa: PLC0415

    from det.cli.common import _fixture_kwargs  # noqa: PLC0415
    from det.runtime.approval import ApprovalError  # noqa: PLC0415

    with pytest.raises(typer.BadParameter, match="needs a directory"):
        _fixture_kwargs(tmp_path, None, " ")
    with pytest.raises(ApprovalError, match="needs a directory"):
        extract_write_argv("acme.items", "2026-01-01", replay="")
    with pytest.raises(ValueError, match="needs a directory"):
        DetSettings.from_env(project_root=tmp_path).with_overrides(rest_record_dir="")


def test_runner_publishes_fixtures_only_with_the_raw_manifest(
    server: HTTPServer, tmp_path: Path, monkeypatch
) -> None:
    base = _recorded_project(server, tmp_path, offline=False)
    fx_root = tmp_path / "fixtures/acme.items"
    before = _files(fx_root)

    def refuse(*_a: Any, **_kw: Any) -> None:
        raise RuntimeError("manifest refused")

    monkeypatch.setattr("det.runtime.runner.write_manifest", refuse)
    again = _invoke(["extract", *base, "--record", "fixtures"])
    assert again.exit_code != 0
    assert _files(fx_root) == before


def test_unpinned_load_skips_replayed_raw_runs(server: HTTPServer, tmp_path: Path) -> None:
    base = _recorded_project(server, tmp_path)
    assert _invoke(["extract", *base, "--replay", "fixtures"]).exit_code == 0
    runner = PipelineRunner(settings=DetSettings.from_env(project_root=tmp_path))
    config = runner._load_config("acme.items", None)  # noqa: SLF001
    picked = runner._resolve_raw_dir(  # noqa: SLF001
        config,
        interval_start="2026-01-01T00:00:00+00:00",
        interval_end="2026-01-02T00:00:00+00:00",
        extract_run_datetime=None,
    )
    manifest = json.loads((picked / "meta" / "manifest.json").read_text())
    assert manifest["rest_fixtures"]["mode"] == "record"


def test_pii_suggestions_keep_tags_from_masked_samples() -> None:
    from det.validation.pii import _value_category  # noqa: PLC0415

    assert _value_category(["[redacted:direct]"] * 3) == ("direct", "redacted")
    assert _value_category(["[redacted:suspected]", "[redacted:suspected]", "x"]) == (
        "direct",
        "redacted",
    )


def test_lowercase_escaped_credentials_are_scrubbed_and_still_replay(tmp_path: Path) -> None:
    token = "example+token/value"  # noqa: S105
    link = "https://x/v1?page=2&token=example%2btoken%2fvalue"

    class _Inner:
        def send(self, request: Any, **_kw: Any) -> requests.Response:
            resp = requests.Response()
            resp.status_code = 200
            resp.headers = requests.structures.CaseInsensitiveDict({"Link": f"<{link}>"})
            resp._content = json.dumps({"items": [], "next": link}).encode()  # noqa: SLF001
            return resp

    session = RecordingSession(
        _Inner(), tmp_path, token=token, record_path="items", mask_record=lambda r: r
    )
    session.send(requests.Request("GET", "https://x/v1?token=example%2Btoken%2Fvalue").prepare())
    written = "".join(p.read_text() for p in tmp_path.iterdir()).lower()
    assert "example" not in written
    recorded_link = json.loads((tmp_path / "001.json").read_text())["next"]
    assert request_key("GET", link, token) == request_key("GET", recorded_link)


def test_commit_spares_running_recordings_and_waits_for_replay_loads(tmp_path: Path) -> None:
    import os  # noqa: PLC0415

    from det.sources.replay import _root_lock  # noqa: PLC0415

    root = tmp_path / "fx"

    def record_one() -> RestFixtures:
        fx = recording(root)
        assert fx.staging is not None
        fx.staging.mkdir(parents=True)
        (fx.staging / INDEX).write_text(json.dumps({"format": 1, "responses": []}))
        return fx

    first, second = record_one(), record_one()
    commit_recording(first)
    oldest = current_generation(root)
    slow = record_one()
    os.utime(slow.staging, (0, 0))  # idle for hours, still running
    commit_recording(second)
    previous = current_generation(root)

    third = record_one()
    with _root_lock(root, shared=True):
        worker = threading.Thread(target=commit_recording, args=(third,))
        worker.start()
        worker.join(0.3)
        assert worker.is_alive()  # blocked while a replay is loading
        assert current_generation(root) == previous
    worker.join(5)
    gens = sorted(p.name for p in root.glob("gen-*"))
    assert current_generation(root).name in gens and previous.name in gens
    assert oldest.name not in gens
    assert slow.staging is not None and slow.staging.is_dir()
    commit_recording(slow)
    assert current_generation(root).name.startswith("gen-")


def test_scrub_catches_escaped_unreserved_characters() -> None:
    token = "example+token/value"  # noqa: S105
    link = "https://x/v1?page=2&token=%65xample%2Btoken%2fv%61lue"
    scrubbed = _scrub({"next": link}, token)["next"]
    assert "xample" not in scrubbed and "lue" not in scrubbed
    assert request_key("GET", link, token) == request_key("GET", scrubbed)


def test_replay_locks_through_a_read_only_lock_file(tmp_path: Path) -> None:
    import fcntl  # noqa: PLC0415
    import os  # noqa: PLC0415

    root = _fixture_set(tmp_path / "fx", [])
    lock = root / ".lock"
    lock.write_text("")
    lock.chmod(0o444)
    fd = os.open(lock, os.O_RDONLY)
    fcntl.flock(fd, fcntl.LOCK_EX)  # a commit in progress
    loaded = threading.Event()
    worker = threading.Thread(target=lambda: (ReplaySession(root), loaded.set()))
    worker.start()
    try:
        assert not loaded.wait(0.3)  # replay waits for the commit
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
    worker.join(5)
    assert loaded.is_set()


def _staged(root: Path, entries: list[dict[str, Any]] | None = None) -> RestFixtures:
    fx = recording(root)
    assert fx.staging is not None
    fx.staging.mkdir(parents=True)
    (fx.staging / INDEX).write_text(json.dumps({"format": 1, "responses": entries or []}))
    return fx


def test_unlocked_replay_retries_when_commits_prune_its_generation(
    tmp_path: Path, monkeypatch
) -> None:
    from contextlib import nullcontext  # noqa: PLC0415

    from det.sources import replay  # noqa: PLC0415

    root = tmp_path / "fx"
    commit_recording(_staged(root))
    real_lock, real_current = replay._root_lock, replay.current_generation  # noqa: SLF001
    # Replay cannot open any lock file; commits still lock normally.
    monkeypatch.setattr(
        replay,
        "_root_lock",
        lambda r, *, shared: nullcontext(False) if shared else real_lock(r, shared=False),
    )
    calls = 0

    def racing_current(r: Path) -> Path:
        nonlocal calls
        calls += 1
        if calls == 1:
            stale = real_current(r)
            commit_recording(_staged(root))
            commit_recording(_staged(root))  # second commit prunes `stale`
            assert not stale.exists()
            raise FixtureError(f"{r / 'CURRENT'} names {stale.name!r}, not a fixture generation")
        return real_current(r)

    monkeypatch.setattr(replay, "current_generation", racing_current)
    session = ReplaySession(root)
    assert calls > 1  # first read raced the prune, then reloaded
    assert session._root == real_current(root)  # noqa: SLF001


def test_paginated_replay_offline_with_an_encoded_credential_in_the_link(tmp_path: Path) -> None:
    from dlt.sources.helpers.rest_client import RESTClient  # noqa: PLC0415
    from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator  # noqa: PLC0415

    token = "example+token/value"  # noqa: S105
    next_link = "https://x/v1?page=2&token=%65xample%2Btoken%2fv%61lue"
    pages = {
        "https://x/v1": {"items": [{"id": 1}], "next": next_link},
        next_link: {"items": [{"id": 2}], "next": None},
    }

    class _Live:
        def send(self, request: Any, **_kw: Any) -> requests.Response:
            resp = requests.Response()
            resp.status_code = 200
            resp.headers = requests.structures.CaseInsensitiveDict(
                {"Content-Type": "application/json"}
            )
            key = next_link if "page=2" in request.url else "https://x/v1"
            resp._content = json.dumps(pages[key]).encode()  # noqa: SLF001
            resp.request = request
            return resp

        def __getattr__(self, name: str) -> Any:
            return getattr(requests.Session(), name)

    root = tmp_path / "fx"
    fx = recording(root)
    assert fx.staging is not None

    def paginate(session: Any) -> list[list[dict[str, Any]]]:
        client = RESTClient(
            base_url="https://x",
            paginator=JSONLinkPaginator(next_url_path="next"),
            session=session,
        )
        return [list(page) for page in client.paginate("/v1", data_selector="items")]

    live_session = RecordingSession(
        _Live(), fx.staging, token=token, record_path="items", mask_record=lambda r: r
    )
    live = paginate(live_session)
    commit_recording(fx)
    assert "xample" not in "".join(p.read_text() for p in current_generation(root).iterdir())
    assert paginate(ReplaySession(root)) == live == [[{"id": 1}], [{"id": 2}]]
