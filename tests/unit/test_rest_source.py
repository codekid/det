"""RestApiSource (declarative REST plugin), init-source --rest, probe suggestions."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest
import structlog
import yaml
from typer.testing import CliRunner

from det.cli import app
from det.logging import configure_logging
from det.mcp.dry_run.onboard import onboard_dry_run
from det.mcp.onboarding import onboarding_status
from det.mcp.rest_suggest import suggest_rest_config
from det.runtime.dbt_runner import DbtRunResult
from det.runtime.naming import NamingCollisionError
from det.runtime.registry import clear_registries, get_source
from det.runtime.runner import PipelineRunner
from det.scaffold.init_source import init_source, rest_overrides
from det.sources.base import Interval
from det.sources.http import HttpError
from det.sources.rest import RestApiSource, build_paginator, rest_request

PAGES = {
    "/v1/items": [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
    "/v1/items?page=2": [{"id": 3, "name": "c"}],
}


class _Handler(BaseHTTPRequestHandler):
    seen: list[dict[str, Any]] = []

    def do_GET(self) -> None:  # noqa: N802
        key = self.path.replace("&since=2026-01-01", "").replace("?since=2026-01-01", "")
        _Handler.seen.append({"path": self.path, "auth": self.headers.get("Authorization")})
        rows = PAGES.get(key)
        if rows is None:
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps({"data": {"items": rows}, "total": 3}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        if key == "/v1/items":
            port = self.server.server_address[1]
            self.send_header("Link", f'<http://localhost:{port}/v1/items?page=2>; rel="next"')
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: Any) -> None:
        return


@pytest.fixture
def api() -> Iterator[str]:
    _Handler.seen = []
    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://localhost:{server.server_address[1]}"
    server.shutdown()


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
        **extra,
    }


def test_rest_source_follows_link_pages_and_round_trips(api: str, tmp_path: Path) -> None:
    src = _Items()
    config = _config(api, interval_params={"start": "since", "format": "date"})
    data_dir = tmp_path / "data"
    arts = src.extract_to_raw(
        config=config,
        interval=Interval(start="2026-01-01T00:00:00+00:00", end="2026-01-02T00:00:00+00:00"),
        data_dir=data_dir,
    )
    assert [a["path"] for a in arts] == ["data/pages/0001.json", "data/pages/0002.json"]
    assert "since=2026-01-01" in _Handler.seen[0]["path"]
    first = json.loads((data_dir / "pages" / "0001.json").read_text())
    assert first == {"data": {"items": PAGES["/v1/items"]}}
    rows = list(src.records_from_raw(config=config, raw_dir=tmp_path, manifest={"artifacts": arts}))
    assert [r.data["id"] for r in rows] == [1, 2, 3]


def test_rest_source_refuses_token_over_http(api: str, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.setenv("ACME_TOKEN", "tok-123")
    with pytest.raises(HttpError, match="plain http"):
        _Items().extract_to_raw(
            config=_config(api, auth_env="ACME_TOKEN"),
            interval=Interval(start="2026-01-01", end="2026-01-02"),
            data_dir=tmp_path / "data",
        )
    assert _Handler.seen == []


def test_rest_bearer_refuses_a_plain_http_next_link() -> None:
    import requests  # noqa: PLC0415

    from det.optional_deps import require_dlt_rest  # noqa: PLC0415
    from det.sources.rest import _https_bearer  # noqa: PLC0415

    _client, rest_auth, _p = require_dlt_rest()
    auth = _https_bearer(rest_auth, "tok-123", "https://api.example.com/v1")
    ok = auth(requests.Request("GET", "https://api.example.com/v1?page=2").prepare())
    assert ok.headers["Authorization"] == "Bearer tok-123"
    plain = requests.Request("GET", "http://api.example.com/v1?page=2").prepare()
    with pytest.raises(HttpError, match="plain http"):
        auth(plain)
    assert "Authorization" not in plain.headers
    auth(requests.Request("GET", "https://API.example.com:443/v1?page=3").prepare())
    for url in ("https://other.example/v1?page=2", "https://api.example.com:8443/v1"):
        other = requests.Request("GET", url).prepare()
        with pytest.raises(HttpError, match="another website") as err:
            auth(other)
        assert err.value.code == "http_other_host" and "Authorization" not in other.headers
    accented = "https://bücher.example/v1"
    request = requests.Request("GET", accented).prepare()
    assert "Authorization" in _https_bearer(rest_auth, "tok-123", accented)(request).headers


def test_cli_init_source_rejects_duplicate_params(tmp_path: Path) -> None:
    out = _invoke(
        [
            "init-source", "-n", "acme.items", "--rest", "--base-url", "https://x.example",
            "--path", "/v1", "--public", "--param", "page=1", "--param", "page=2",
            "--dry-run", "--project-root", str(tmp_path),
        ]
    )  # fmt: skip
    assert out.exit_code != 0
    assert "more than once" in str(out.output) + str(out.exception)


def test_rest_request_validates_knobs() -> None:
    base, path, params, headers = rest_request(
        {
            "base_url": "https://api.example.com/",
            "path": "/users/{owner}/repos",
            "path_params": {"owner": "a b"},
            "params": {"per_page": 100},
            "headers": {"X-Api-Version": "1"},
        }
    )
    assert (base, path, params) == (
        "https://api.example.com",
        "/users/a%20b/repos",
        {"per_page": 100},
    )
    assert headers["X-Api-Version"] == "1"
    with pytest.raises(ValueError, match="path_params"):
        rest_request({"base_url": "https://x", "path": "/u/{owner}"})
    with pytest.raises(ValueError, match="auth_env"):
        rest_request({"base_url": "https://x", "path": "/u", "headers": {"Authorization": "x"}})
    with pytest.raises(ValueError, match="unknown paginator"):
        build_paginator("nope")
    assert build_paginator("auto") is None
    assert type(build_paginator({"type": "offset", "limit": 10})).__name__ == "OffsetPaginator"


def test_init_source_rest_writes_stub_and_overrides(tmp_path: Path, api: str) -> None:
    overrides = rest_overrides(
        base_url=api,
        path="/v1/items",
        auth_env=None,
        record_path="data.items",
        paginator="header_link",
    )
    init_source(
        name="acme.items",
        project_root=tmp_path,
        rest=overrides,
        tier="public",
        skip_dbt=True,
        destination_type="filesystem",
    )
    plugin = (tmp_path / "sources" / "acme" / "items.py").read_text()
    assert "class AcmeItemsSource(RestApiSource)" in plugin
    doc = yaml.safe_load((tmp_path / "configs" / "pipelines" / "acme" / "items.yaml").read_text())
    assert doc["classification"] == {"tier": "public"}
    assert doc["source"]["overrides"]["auth_env"] is None
    assert doc["source"]["overrides"]["paginator"] == "header_link"
    clear_registries()
    assert isinstance(get_source("acme.items", project_root=tmp_path), RestApiSource)

    schema = tmp_path / "schemas" / "acme" / "items" / "items.schema.yaml"
    schema.write_text(
        yaml.safe_dump(
            {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
                "required": ["id"],
                "additionalProperties": False,
            }
        )
    )
    result = PipelineRunner(tmp_path).run(
        "configs/pipelines/acme/items.yaml",
        interval_start="2026-01-01",
        interval_end="2026-01-02",
    )
    assert result.rows == 3


def test_onboarding_status_tracks_a_fresh_rest_pipeline(tmp_path: Path, api: str) -> None:
    overrides = rest_overrides(
        base_url=api, path="/v1/items", auth_env=None, record_path="data.items"
    )
    init_source(
        name="acme.items",
        project_root=tmp_path,
        rest=overrides,
        tier="public",
        skip_dbt=True,
        destination_type="filesystem",
    )
    clear_registries()
    before = onboarding_status("acme.items", root=tmp_path)
    by_id = {s["id"]: s["status"] for s in before["steps"]}
    assert by_id["plugin"] == "done" and by_id["classification"] == "done"
    assert by_id["secret"] == "skipped"
    assert by_id["raw"] == by_id["schema"] == by_id["bronze"] == by_id["dbt_models"] == "todo"
    assert before["next_step"]["id"] == "raw"
    assert "[ ] 4. Extract to raw: no raw runs" in before["checklist"]

    schema = tmp_path / "schemas" / "acme" / "items" / "items.schema.yaml"
    schema.write_text(
        yaml.safe_dump(
            {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
                "required": ["id"],
                "additionalProperties": False,
            }
        )
    )
    PipelineRunner(tmp_path).run(
        "configs/pipelines/acme/items.yaml", interval_start="2026-01-01", interval_end="2026-01-02"
    )
    after = onboarding_status("acme.items", root=tmp_path)
    steps = {s["id"]: s for s in after["steps"]}
    assert steps["raw"]["status"] == "done" and steps["raw"]["facts"]["artifacts"] == 2
    assert steps["schema"]["status"] == "done"
    assert steps["bronze"]["status"] == "done" and steps["bronze"]["facts"]["rows"] == 3
    assert after["next_step"]["id"] == "dbt_models"


def _invoke(args: list[str]):
    try:
        return CliRunner().invoke(app, args)
    finally:
        structlog.reset_defaults()
        configure_logging("WARNING")


def test_cli_init_source_rest_flags(tmp_path: Path) -> None:
    base = ["init-source", "-n", "acme.items", "--project-root", str(tmp_path), "--dry-run"]
    rest = ["--rest", "--base-url", "https://api.acme.dev", "--path", "/v1/items"]
    out = _invoke([*base, *rest, "--auth-env", "ACME_TOKEN", "--param", "per_page=50"])
    assert out.exit_code == 0, out.output
    assert "class AcmeItemsSource(RestApiSource)" in out.output
    assert "auth_env: ACME_TOKEN" in out.output and "per_page: '50'" in out.output
    assert not (tmp_path / "sources").exists()

    both = _invoke([*base, *rest, "--auth-env", "A", "--public"])
    assert both.exit_code == 1 and "exactly one" in both.output
    value = _invoke([*base, *rest, "--auth-env", "ghp_abc123"])
    assert value.exit_code == 1 and "never a value" in value.output
    stray = _invoke([*base, "--base-url", "https://a"])
    assert stray.exit_code == 1 and "need --rest" in stray.output


@pytest.mark.parametrize(
    ("body", "headers", "params", "record_path", "paginator"),
    [
        ([{"id": 1}], {"link": '<https://x/?page=2>; rel="next"'}, None, None, "header_link"),
        (
            {"data": [{"id": 1}], "links": {"next": "https://x/?p=2"}},
            {},
            None,
            "data",
            {"type": "json_link", "next_url_path": "links.next"},
        ),
        (
            {"results": [{"id": 1}], "meta": {"next_cursor": "abc"}},
            {},
            None,
            "results",
            {"type": "cursor", "cursor_path": "meta.next_cursor", "cursor_param": "cursor"},
        ),
        (
            {"items": [{"id": 1}], "total": 9},
            {},
            {"limit": "1"},
            "items",
            {"type": "offset", "limit": 100, "total_path": "total"},
        ),
        ({"id": 1, "name": "x"}, {}, None, None, "single_page"),
    ],
)
def test_suggest_rest_config(body, headers, params, record_path, paginator) -> None:
    out = suggest_rest_config(body, headers, params=params)
    assert out["record_path"] == record_path
    assert out["paginator"] == paginator


def _fresh_rest_pipeline(root: Path, api: str, *, skip_dbt: bool = True) -> None:
    init_source(
        name="acme.items",
        project_root=root,
        rest=rest_overrides(
            base_url=api,
            path="/v1/items",
            auth_env=None,
            record_path="data.items",
            paginator="header_link",
        ),
        tier="public",
        skip_dbt=skip_dbt,
        destination_type="filesystem",
    )
    clear_registries()


def test_onboard_dry_run_drafts_schema_from_one_page_and_binds_pii(
    tmp_path: Path, api: str
) -> None:
    _fresh_rest_pipeline(tmp_path, api)
    out = onboard_dry_run("acme.items", interval_start="2026-01-01", root=tmp_path)
    assert "error" not in out, out
    assert out["schema"]["action"] == "write"
    assert out["schema"]["fields"] == ["id", "name"]
    assert out["schema"]["drafted_from_rows"] == 2
    assert [s["step"] for s in out["steps"]] == [
        "extract",
        "schema",
        "load",
        "scaffold-dbt",
        "dbt",
    ]
    assert len(_Handler.seen) == 1
    assert not (tmp_path / "data").exists()
    argv = out["approval_plan"]["argv"]
    assert argv[:3] == ["onboard", "-p", "acme.items"] and "--pii" in argv
    suggested = onboard_dry_run(
        "acme.items", interval_start="2026-01-01", pii="suggested", root=tmp_path
    )
    assert suggested["approval_plan"]["plan_digest"] != out["approval_plan"]["plan_digest"]
    with pytest.raises(ValueError, match="pii"):
        onboard_dry_run("acme.items", interval_start="2026-01-01", pii="all", root=tmp_path)


def _fake_dbt(returncode: int):
    def run(**kwargs: Any) -> DbtRunResult:
        return DbtRunResult(
            command=["dbt", "build"],
            returncode=returncode,
            project_dir=kwargs["project_root"] / "dbt",
            select=(),
        )

    return run


def test_cli_onboard_runs_the_chain_and_prints_the_checklist(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    _fresh_rest_pipeline(tmp_path, api)
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))
    args = ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    out = _invoke(args)
    assert out.exit_code == 0, out.output
    assert "[1/5] extract: 2 artifact(s)" in out.output
    assert "[2/5] schema: drafted schemas/acme/items/items.schema.yaml from 3 rows" in out.output
    assert "[3/5] load: 3 row(s)" in out.output
    assert "[4/5] scaffold-dbt:" in out.output and "silver/stg_acme__items.sql" in out.output
    assert "[5/5] dbt build: ok" in out.output
    assert "[x] 4. Extract to raw" in out.output
    schema = yaml.safe_load((tmp_path / "schemas/acme/items/items.schema.yaml").read_text())
    assert set(schema["properties"]) == {"id", "name"}

    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(2))
    again = _invoke([*args, "-s", "2026-01-02"])
    assert again.exit_code == 1
    assert "[2/5] schema: kept schemas/acme/items/items.schema.yaml" in again.output
    assert "[4/5] scaffold-dbt: models already present" in again.output
    assert "FAILED dbt build: exited 2" in again.output
    assert "[x] 6. Load to bronze: 2 bronze run(s)" in again.output


def test_run_onboard_reports_each_step_and_codes_failures(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    from det.errors import error_code  # noqa: PLC0415
    from det.runtime.settings import DetSettings  # noqa: PLC0415
    from det.scaffold.onboard import OnboardStepError, run_onboard  # noqa: PLC0415

    _fresh_rest_pipeline(tmp_path, api)
    pipeline = tmp_path / "configs/pipelines/acme/items.yaml"
    settings = DetSettings.from_env(project_root=tmp_path)
    kw = {"project_root": tmp_path, "settings": settings, "interval_end": "2026-01-02"}
    steps: list[tuple[int, int, str]] = []
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))
    def record(n: int, total: int, step: str, _detail: str) -> None:
        steps.append((n, total, step))

    result = run_onboard(pipeline, interval_start="2026-01-01", on_step=record, **kw)
    names = ["extract", "schema", "load", "scaffold-dbt", "dbt build"]
    assert steps == [(i, 5, s) for i, s in enumerate(names, start=1)]
    assert result.schema_drafted and result.load.rows == 3

    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(2))
    with pytest.raises(OnboardStepError) as dbt_failed:
        run_onboard(pipeline, interval_start="2026-01-02", **{**kw, "interval_end": "2026-01-03"})
    assert (dbt_failed.value.step, error_code(dbt_failed.value)) == ("dbt build", "dbt_failed")

    def collide(*_a: Any, **_k: Any) -> None:
        raise NamingCollisionError("dup")

    monkeypatch.setattr(PipelineRunner, "load", collide)
    with pytest.raises(OnboardStepError) as load_failed:
        run_onboard(pipeline, interval_start="2026-01-03", **{**kw, "interval_end": "2026-01-04"})
    assert (load_failed.value.step, error_code(load_failed.value)) == ("load", "naming_collision")


def _onboard_kw(root: Path, day: int) -> dict[str, Any]:
    from det.runtime.settings import DetSettings  # noqa: PLC0415

    return {
        "project_root": root,
        "settings": DetSettings.from_env(project_root=root),
        "interval_start": f"2026-01-{day:02d}",
        "interval_end": f"2026-01-{day + 1:02d}",
    }


def test_run_onboard_failed_step_gets_no_callback_and_chain_codes(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    import sys  # noqa: PLC0415

    from det.errors import error_code  # noqa: PLC0415
    from det.runtime.dbt_runner import DbtNotInstalledError  # noqa: PLC0415
    from det.scaffold.onboard import OnboardStepError, run_onboard  # noqa: PLC0415

    _fresh_rest_pipeline(tmp_path, api)
    pipeline = tmp_path / "configs/pipelines/acme/items.yaml"

    def fails(day: int) -> tuple[OnboardStepError, list[str]]:
        seen: list[str] = []
        with pytest.raises(OnboardStepError) as info:
            run_onboard(
                pipeline, on_step=lambda _n, _t, s, _d: seen.append(s), **_onboard_kw(tmp_path, day)
            )
        return info.value, seen

    with monkeypatch.context() as m:
        m.setitem(sys.modules, "det.mcp.generate", None)
        err, seen = fails(1)
    assert (err.step, error_code(err), seen) == ("schema", "missing_extra", ["extract"])

    with monkeypatch.context() as m:
        m.setattr("det.scaffold.onboard.records_from_run", lambda *_a, **_k: [])
        err, _ = fails(2)
    assert (err.step, error_code(err)) == ("schema", "empty_response")

    def not_installed(**_k: Any) -> None:
        raise DbtNotInstalledError("dbt missing")

    monkeypatch.setattr("det.scaffold.onboard.run_dbt", not_installed)
    err, seen = fails(3)
    assert (err.step, error_code(err)) == ("dbt build", "dbt_not_installed")
    assert seen == ["extract", "schema", "load", "scaffold-dbt"]


def test_run_onboard_survives_a_failing_progress_callback(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    from det.scaffold.onboard import run_onboard  # noqa: PLC0415

    _fresh_rest_pipeline(tmp_path, api)
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))

    def broken(*_a: Any) -> None:
        raise BrokenPipeError("client went away")

    result = run_onboard(
        tmp_path / "configs/pipelines/acme/items.yaml",
        on_step=broken,
        **_onboard_kw(tmp_path, 1),
    )
    assert result.load.rows == 3


def test_run_onboard_resolves_a_relative_pipeline_and_uses_one_lake(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    from det.runtime.settings import get_active_settings  # noqa: PLC0415
    from det.scaffold.onboard import run_onboard  # noqa: PLC0415

    root = tmp_path / "project"
    root.mkdir()
    _fresh_rest_pipeline(root, api)
    lake = tmp_path / "sandbox-lake"
    kw = _onboard_kw(root, 1)
    kw["settings"] = kw["settings"].with_overrides(lake_override=str(lake))
    dbt_lakes: list[str | None] = []

    def fake_dbt(**kwargs: Any) -> DbtRunResult:
        active = get_active_settings()
        dbt_lakes.append(active.lake_override if active else None)
        assert "lake_path" not in kwargs
        return _fake_dbt(0)(**kwargs)

    monkeypatch.setattr("det.scaffold.onboard.run_dbt", fake_dbt)
    monkeypatch.chdir(tmp_path)  # relative ref must not resolve against cwd
    result = run_onboard(Path("configs/pipelines/acme/items.yaml"), **kw)
    assert result.load.rows == 3
    assert str(result.load.partition_dir).startswith(str(lake))
    assert dbt_lakes == [str(lake)]


def test_onboard_step_error_pickle_keeps_the_cause_code() -> None:
    import pickle  # noqa: PLC0415

    from det.errors import error_code, error_details  # noqa: PLC0415
    from det.scaffold.onboard import OnboardStepError  # noqa: PLC0415

    cause = NamingCollisionError("dup", details={"column": "a_b"})
    try:
        raise OnboardStepError("load", "NamingCollisionError: dup") from cause
    except OnboardStepError as err:
        clone = pickle.loads(pickle.dumps(err))  # noqa: S301 - round-trip of our own object
    assert (clone.step, error_code(clone), error_details(clone)) == (
        "load",
        "naming_collision",
        {"column": "a_b"},
    )


def test_onboard_step_error_pickles() -> None:
    import pickle  # noqa: PLC0415

    from det.errors import error_code  # noqa: PLC0415
    from det.scaffold.onboard import OnboardStepError  # noqa: PLC0415

    err = OnboardStepError("load", "boom", code="dbt_failed", details={"returncode": 2})
    clone = pickle.loads(pickle.dumps(err))  # noqa: S301 - round-trip of our own object
    assert (clone.step, str(clone), error_code(clone), clone.details) == (
        "load",
        "boom",
        "dbt_failed",
        {"returncode": 2},
    )


def test_cli_onboard_reports_failures_outside_the_steps(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    _fresh_rest_pipeline(tmp_path, api)

    def bookkeeping(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("approval store unavailable")

    monkeypatch.setattr("det.cli.onboard_cmd._claimed_approval_work", bookkeeping)
    out = _invoke(
        ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    )
    assert out.exit_code == 1
    assert "FAILED RuntimeError: approval store unavailable" in out.output


def test_cli_onboard_regenerates_models_rendered_from_the_stub(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    _fresh_rest_pipeline(tmp_path, api, skip_dbt=False)
    stg = tmp_path / "dbt" / "models" / "silver" / "stg_acme__items.sql"
    def columns() -> set[str]:
        return {
            line.strip().rstrip(",").rsplit(" as ", 1)[-1] for line in stg.read_text().splitlines()
        }

    assert stg.is_file() and "name" not in columns()
    plan = onboard_dry_run("acme.items", interval_start="2026-01-01", root=tmp_path)
    scaffold = next(s for s in plan["steps"] if s["step"] == "scaffold-dbt")
    assert scaffold["do"].startswith("regenerate")
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))
    out = _invoke(
        ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    )
    assert out.exit_code == 0, out.output
    assert "silver/stg_acme__items.sql" in out.output
    assert {"id", "name"} <= columns()


def test_cli_onboard_retry_after_failed_load_still_regenerates_stub_models(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    _fresh_rest_pipeline(tmp_path, api, skip_dbt=False)
    stg = tmp_path / "dbt" / "models" / "silver" / "stg_acme__items.sql"
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))
    args = ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]

    def boom(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("load broke")

    with monkeypatch.context() as m:
        m.setattr(PipelineRunner, "load", boom)
        failed = _invoke(args)
    assert failed.exit_code == 1 and "FAILED load" in failed.output
    assert " name" not in stg.read_text()

    retry = _invoke([*args[:3], "-s", "2026-01-02", *args[5:]])
    assert retry.exit_code == 0, retry.output
    assert "[2/5] schema: kept" in retry.output
    assert " name" in stg.read_text()


def test_cli_onboard_interrupted_between_sql_and_yaml_writes_regenerates_on_retry(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    _fresh_rest_pipeline(tmp_path, api, skip_dbt=False)
    silver = tmp_path / "dbt" / "models" / "silver"
    sources = silver / "sources.yml"
    pending = tmp_path / ".det" / "onboard" / "acme.items.scaffold-pending"
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))

    def killed(*_a: Any, **_k: Any) -> None:
        raise KeyboardInterrupt  # not an Exception: no handler in onboard runs

    args = ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    with monkeypatch.context() as m:
        m.setattr("det.scaffold.dbt._merge_sources_table", killed)
        _invoke(args)
    assert " name" in (silver / "stg_acme__items.sql").read_text()  # SQL already rewritten
    assert "payload" in sources.read_text()  # YAML still from the stub
    assert pending.is_file()
    plan = onboard_dry_run("acme.items", interval_start="2026-01-02", root=tmp_path)
    scaffold = next(s for s in plan["steps"] if s["step"] == "scaffold-dbt")
    assert plan["schema"]["action"] == "keep" and scaffold["do"].startswith("regenerate")

    retry = _invoke([*args[:3], "-s", "2026-01-02", *args[5:]])
    assert retry.exit_code == 0, retry.output
    assert "payload" not in sources.read_text()
    assert "- name: name" in sources.read_text()
    assert not pending.exists()


def test_cli_onboard_writes_json_for_a_non_yaml_schema_suffix(
    tmp_path: Path, api: str, monkeypatch
) -> None:
    from det.validation.jsonschema_validator import load_json_schema  # noqa: PLC0415

    _fresh_rest_pipeline(tmp_path, api)
    pipeline = tmp_path / "configs/pipelines/acme/items.yaml"
    doc = yaml.safe_load(pipeline.read_text())
    doc["schema"] = "schemas/acme/items/items.schema"
    pipeline.write_text(yaml.safe_dump(doc))
    monkeypatch.setattr("det.scaffold.onboard.run_dbt", _fake_dbt(0))
    out = _invoke(
        ["onboard", "-p", "acme.items", "-s", "2026-01-01", "--project-root", str(tmp_path)]
    )
    assert out.exit_code == 0, out.output
    schema = load_json_schema(tmp_path / "schemas/acme/items/items.schema")
    assert set(schema["properties"]) == {"id", "name"}


def test_onboarding_secret_step_skips_an_empty_fixture_list(monkeypatch) -> None:
    from det.mcp.onboarding import _secret_step  # noqa: PLC0415
    from det.runtime.config import load_pipeline_config  # noqa: PLC0415

    repo = Path(__file__).resolve().parents[2]
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.delenv("EXAMPLE_API_TOKEN", raising=False)
    config = load_pipeline_config(repo / "configs/pipelines/example_api/orders.yaml")
    config.source.overrides["fixture_records"] = []
    assert _secret_step(config, repo).status == "skipped"


def test_onboarding_secret_step_ignores_fixture_records_on_rest_sources(
    tmp_path: Path, monkeypatch
) -> None:
    from det.mcp.onboarding import _secret_step  # noqa: PLC0415
    from det.runtime.config import load_pipeline_config  # noqa: PLC0415

    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    for name in ("ACME_TOKEN", "DET_ACME", "ACME"):
        monkeypatch.delenv(name, raising=False)
    init_source(
        name="acme.items",
        project_root=tmp_path,
        rest=rest_overrides(base_url="https://x.example", path="/v1", auth_env="ACME_TOKEN"),
        skip_dbt=True,
        destination_type="filesystem",
    )
    clear_registries()
    config = load_pipeline_config(tmp_path / "configs/pipelines/acme/items.yaml")
    config.source.overrides["fixture_records"] = []
    assert _secret_step(config, tmp_path).status == "todo"


def test_onboarding_build_step_matches_exact_model_ids(tmp_path: Path) -> None:
    from det.mcp.onboarding import _build_step  # noqa: PLC0415

    target = tmp_path / "dbt" / "target"
    target.mkdir(parents=True)
    models = [tmp_path / f"{p}_acme__items.sql" for p in ("stg", "silver")]
    for m in models:
        m.write_text("select 1")

    def write(
        results: list[str], deps: dict[str, list[str]], status: dict[str, str] | None = None
    ) -> None:
        (target / "run_results.json").write_text(
            json.dumps(
                {
                    "metadata": {"generated_at": "2999-01-01T00:00:00Z"},
                    "results": [
                        {"unique_id": u, "status": (status or {}).get(u, "success")}
                        for u in results
                    ],
                }
            )
        )
        nodes = {u: {"depends_on": {"nodes": d}} for u, d in deps.items()}
        (target / "manifest.json").write_text(json.dumps({"nodes": nodes}))

    archive = ["model.det.stg_acme__items_archive", "model.det.silver_acme__items_archive"]
    write(archive, {})
    assert _build_step("acme.items", "acme__items", models, tmp_path).status == "todo"

    write(["model.det.stg_acme__items"], {})
    step = _build_step("acme.items", "acme__items", models, tmp_path)
    assert step.status == "todo" and "silver_acme__items" in step.detail

    mine = ["model.det.stg_acme__items", "model.det.silver_acme__items"]
    tests = [
        "test.det.unique_silver_acme__items_id.1",
        "test.det.unique_silver_acme__items_archive_id.2",
    ]
    write(
        [*mine, *tests],
        {tests[0]: ["model.det.silver_acme__items"], tests[1]: [archive[1]]},
    )
    step = _build_step("acme.items", "acme__items", models, tmp_path)
    assert step.status == "done" and step.facts["tests"] == 1

    write(mine, {}, {"model.det.silver_acme__items": "skipped"})
    step = _build_step("acme.items", "acme__items", models, tmp_path)
    assert step.status == "failing" and "silver_acme__items" in step.detail

    write([*mine, tests[0]], {}, {tests[0]: "fail"})
    (target / "manifest.json").unlink()
    step = _build_step("acme.items", "acme__items", models, tmp_path)
    assert step.status == "unknown" and "manifest.json" in step.detail
