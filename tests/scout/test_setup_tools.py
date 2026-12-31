"""Setting up a source through a real MCP client: start, set, undo, status."""

from __future__ import annotations

import json
import os
import shlex
import threading
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("mcp")
import anyio
import requests
from mcp import Client

from det.runtime.config import load_pipeline_config
from det.scout import server
from det.scout.journal import Journal
from det.scout.server import create_server
from det.scout.session import Session
from det.scout.settings import REST_NAMES
from det.scout.workspace import resolve_workspace
from det.sources.rest import REST_KNOBS, build_paginator

SOURCE = "acme.widgets"
CONFIG = "configs/pipelines/acme/widgets.yaml"


class Scout:
    def __init__(self, home: Path, mode: str) -> None:
        self.root = home / "DET Scout"
        self.mode = mode

    def raw(self, tool: str, **arguments: Any) -> tuple[bool, str]:
        async def call() -> tuple[bool, str]:
            async with Client(create_server(), mode=self.mode) as client:
                result = await client.call_tool(tool, arguments)
                return bool(result.is_error), result.content[0].text

        return anyio.run(call)

    def ok(self, tool: str, **arguments: Any) -> dict[str, Any]:
        failed, text = self.raw(tool, **arguments)
        assert not failed, text
        found = json.loads(text)
        assert found["message"] and found["next_step"]
        return found

    def error(self, tool: str, **arguments: Any) -> str:
        failed, text = self.raw(tool, **arguments)
        assert failed, text
        return text

    def set(self, **settings: Any) -> dict[str, Any]:
        return self.ok(
            "scout_set", source=SOURCE, settings=settings, reason="docs", decided_by="scout"
        )

    def refused(self, **settings: Any) -> str:
        return self.error(
            "scout_set", source=SOURCE, settings=settings, reason="docs", decided_by="scout"
        )

    def undo(self) -> dict[str, Any]:
        last = self.ok("scout_status", source=SOURCE)["can_undo"]
        return self.ok("scout_undo", source=SOURCE, step=last["step"])

    def config(self) -> str:
        return (self.root / CONFIG).read_text()


@pytest.fixture(params=["auto", "legacy"])
def scout(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: Any) -> Scout:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "prod"))
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.delenv("ACME_API_KEY", raising=False)
    assert resolve_workspace().root == tmp_path / "DET Scout"
    return Scout(tmp_path, request.param)


@pytest.fixture
def started(scout: Scout) -> Scout:
    scout.ok("scout_start", source=SOURCE, purpose="Weekly widget counts")
    return scout


def test_set_up_a_source_from_start_to_finish(scout: Scout) -> None:
    assert scout.ok("scout_status")["sources"] == []
    found = scout.ok("scout_start", source=SOURCE, purpose="Weekly widget counts")
    assert found["message"] == "Started acme.widgets. 0 of 2 setup steps are done."
    assert "website and path" in found["next_step"]
    assert "key_name" not in found["settings"]

    found = scout.set(website="https://api.acme.com/", path="/v1/{team}/widgets")
    assert found["next_step"].startswith("Ask for team")
    found = scout.set(path_values={"team": "blue"})
    assert "needs a key" in found["next_step"]
    found = scout.set(key_name=None)
    assert found["message"] == "Set key_name to none (no key needed). 2 of 2 setup steps are done."
    assert found["settings"]["key_name"] is None
    assert "Setup is complete" in found["next_step"]

    saved = load_pipeline_config(scout.root / CONFIG)
    assert saved.destination.type == "filesystem"
    overrides = saved.source.overrides
    assert overrides["base_url"] == "https://api.acme.com"
    assert overrides["path_params"] == {"team": "blue"}
    assert overrides["auth_env"] is None
    status = scout.ok("scout_status", source=SOURCE)
    assert status["purpose"] == "Weekly widget counts"
    assert [e["by"] for e in status["recent"]] == ["user", "scout", "scout", "scout"]
    assert scout.ok("scout_status")["sources"] == [SOURCE]


def test_every_setting_is_saved_and_taken_back_exactly(started: Scout) -> None:
    texts = [started.config()]
    for settings in (
        {"website": "https://api.acme.com", "path": "/v1"},
        {"query": {"state": "open", "limit": 50, "all": "true"}},
        {"headers": {"X-Version": "2"}},
        {"records_at": "data.items"},
        {"paging": {"how": "header_link"}, "max_pages": 3},
        {"date_filter": {"start": "since"}},
        {"date_filter": None, "query": None},
        {"field_names": "original"},
        {"field_names": "tidy", "max_pages": 4},
    ):
        found = started.set(**settings)
        for name, value in settings.items():
            shown = found["settings"][name]
            if name == "date_filter" and value:
                assert shown == {"start": "since", "format": "date"}
            else:
                assert shown == (value if value is not None or name != "query" else {})
        texts.append(started.config())
    while len(texts) > 1:
        assert started.config() == texts.pop()
        assert started.undo()["message"].startswith("Undid: Set ")
    assert started.config() == texts[0]
    assert "nothing to undo" in started.error("scout_undo", source=SOURCE, step=2)


def test_starting_again_keeps_the_work(started: Scout) -> None:
    started.set(website="https://api.acme.com", path="/v1")
    before = started.config()
    again = started.ok("scout_start", source=SOURCE, purpose="Weekly widget counts")
    assert again["message"].startswith("Picked up acme.widgets.")
    assert len(again["recent"]) == 2
    changed = started.ok("scout_start", source=SOURCE, purpose="Daily counts, for finance")
    assert changed["purpose"] == "Daily counts, for finance"
    assert started.config() == before


def test_saving_the_same_value_leaves_nothing_to_undo(started: Scout) -> None:
    started.set(max_pages=5)
    assert started.set(max_pages=5)["message"].startswith("Nothing changed")
    started.undo()
    assert "nothing to undo" in started.error("scout_undo", source=SOURCE, step=2)


@pytest.mark.parametrize(
    ("settings", "says"),
    [
        ({}, "at least one setting"),
        ({"website": "https://api.acme.com@evil.example"}, "plain web address"),
        ({"website": "https://api.acme.com?team=1"}, "what comes after the ? in query"),
        ({"path": "v1"}, "start with one /"),
        ({"path": "//evil.example"}, "start with one /"),
        ({"path": "/v1/{"}, "matching braces"),
        ({"path": "/v1/{a.b}"}, "matching braces"),
        ({"query": {"api_key": "x"}}, "set key_name instead"),
        ({"headers": {"X-Api-Key": "x"}}, "set key_name instead"),
        ({"key_name": "DET_LAKE_PATH"}, "DET's own settings"),
        ({"max_pages": 1000}, "100"),
        ({"key_name": ""}, "at least 1 character"),
        ({"key_name": " "}, "Never put the key itself"),
        ({"website": ""}, "at least 1 character"),
        ({"website": "https://api.acme.com/{team}"}, "in path"),
        ({"path": "/v1/{id:int}"}, "matching braces"),
        ({"path": "/v1/{id!r}"}, "matching braces"),
        ({"website": "https://api.acme.com:99999"}, "65535 or less"),
        ({"headers": {"": "2"}}, "can't be sent"),
        ({"headers": {"X-Version": "2\r\nX-Injected: 1"}}, "can't be sent"),
        ({"headers": {"X-Version": " 2"}}, "can't be sent"),
        ({"path_values": {"id": " "}}, "can't be empty"),
        ({"website": "https://api.acme\n.com"}, "spaces or line breaks"),
        ({"path": "/v1/my orders"}, "spaces or line breaks"),
        ({"records_at": "a[["}, "a place in the answer"),
        ({"date_filter": {"start": "date", "end": "date"}}, "give only start"),
        ({"query": {"key": "x"}}, "set key_name instead"),
        ({"query": {"user_token": "x"}}, "set key_name instead"),
        ({"query": {"X-Amz-Signature": "x"}}, "set key_name instead"),
        ({"headers": {"X-Figma-Token": "x"}}, "set key_name instead"),
        ({"headers": {"X-Auth": "x"}}, "set key_name instead"),
        ({"headers": {"X-Key": "x"}}, "set key_name instead"),
        ({"headers": {"jwt": "x"}}, "set key_name instead"),
        ({"query": {"access_token": "x"}}, "set key_name instead"),
        ({"query": {"appid": "0123456789abcdef0123456789abcdef"}}, "set key_name instead"),
        ({"headers": {"X-Auth-Token": "x"}}, "set key_name instead"),
        ({"paging": {"how": "offset"}}, "needs param, size_param, page_size"),
        ({"paging": {"how": "single_page", "param": "page"}}, "doesn't take param"),
        ({"paging": {"how": "json_link", "next_at": "a[["}}, "a place in the answer"),
        ({"base_url": "https://api.acme.com"}, "base_url"),
    ],
)
def test_bad_settings_are_refused_and_change_nothing(
    started: Scout, settings: dict[str, Any], says: str
) -> None:
    before = started.config()
    assert says in started.refused(**settings)
    assert started.config() == before
    assert len(started.ok("scout_status", source=SOURCE)["recent"]) == 1


@pytest.mark.parametrize("key", ["sk-live-abc123", "AKIAIOSFODNN7EXAMPLE", "ghp_abcDEF123"])
def test_a_key_given_as_its_name_is_not_saved_or_repeated(started: Scout, key: str) -> None:
    text = started.refused(key_name=key)
    assert "Never put the key itself" in text
    assert key not in text
    assert not [p for p in started.root.rglob("*") if p.is_file() and key in p.read_text()]


def test_a_missing_key_is_saved_in_the_terminal(started: Scout, monkeypatch: Any) -> None:
    started.set(website="https://api.acme.com", path="/v1")
    found = started.set(key_name="ACME_API_KEY")
    assert "det secrets set ACME_API_KEY" in found["next_step"]
    assert "never to paste the key" in found["next_step"]
    monkeypatch.setenv("ACME_API_KEY", "fake-key-value")
    found = started.ok("scout_status", source=SOURCE)
    assert all(step["done"] for step in found["steps"])
    assert "fake-key-value" not in json.dumps(found)


@pytest.mark.parametrize("source", ["widgets", "Acme.Widgets", "../x.y", "a.b.c", "a.b\n", ""])
def test_a_bad_name_is_refused_everywhere(scout: Scout, source: str) -> None:
    assert "joined by a dot" in scout.error("scout_start", source=source, purpose="x")
    assert "joined by a dot" in scout.error("scout_status", source=source)
    assert not scout.root.exists()


def test_a_source_must_be_started_first(scout: Scout) -> None:
    assert "scout_start first" in scout.error("scout_undo", source=SOURCE, step=2)
    assert "scout_start first" in scout.refused(max_pages=2)
    assert not scout.root.exists()


def test_a_name_det_already_uses_is_refused(scout: Scout) -> None:
    text = scout.error("scout_start", source="noaa.storm_events", purpose="Storms")
    assert "Choose another name" in text


def test_the_tools_never_run_plugin_code(started: Scout) -> None:
    ran = started.root / "ran"
    for name in ("widgets", "gadgets"):
        plugin = started.root / f"sources/acme/{name}.py"
        plugin.write_text(f"open({str(ran)!r}, 'w')")
    started.ok("scout_start", source="acme.gadgets", purpose="Gadgets")
    started.set(max_pages=2)
    started.ok("scout_status", source=SOURCE)
    started.undo()
    assert not ran.exists()
    assert "open(" in (started.root / "sources/acme/gadgets.py").read_text()


def test_a_link_out_of_the_project_is_refused(started: Scout, tmp_path: Path) -> None:
    outside = tmp_path / "team.yaml"
    config = started.root / CONFIG
    config.rename(outside)
    config.symlink_to(outside)
    before = outside.read_text()
    assert "is a link" in started.refused(max_pages=2)
    assert outside.read_text() == before


def test_an_edit_outside_scout_stops_undo(started: Scout) -> None:
    started.set(max_pages=5)
    config = started.root / CONFIG
    config.write_text(config.read_text().replace("max_pages: 5", "max_pages: 7"))
    assert started.error("scout_undo", source=SOURCE, step=2)
    assert "max_pages: 7" in config.read_text()


def test_the_journal_says_who_decided_and_what_kind(started: Scout) -> None:
    started.ok(
        "scout_set",
        source=SOURCE,
        settings={"key_name": None},
        reason="It is public",
        decided_by="user",
    )
    started.set(paging={"how": "json_link", "next_at": "next"})
    started.set(paging={"how": "auto"}, path="/v1")
    entries = Journal(Session(resolve_workspace(), SOURCE)).entries()
    assert [(e.kind, e.by) for e in entries] == [
        ("purpose", "user"),
        ("connect", "user"),
        ("pagination", "scout"),
        ("request", "scout"),
    ]


def test_every_det_setting_has_a_plain_name() -> None:
    assert set(REST_NAMES) == set(REST_KNOBS)


@pytest.mark.parametrize(
    "paging",
    [
        {"how": "auto"},
        {"how": "single_page"},
        {"how": "header_link"},
        {"how": "json_link", "next_at": "meta.next"},
        {"how": "cursor", "next_at": "meta.cursor", "param": "after"},
        {"how": "offset", "param": "skip", "size_param": "take", "page_size": 50},
        {"how": "page_number", "param": "page", "first_page": 1, "total_at": "meta.pages"},
    ],
)
def test_every_way_of_paging_works_in_a_pull(started: Scout, paging: dict[str, Any]) -> None:
    assert started.set(paging=paging)["settings"]["paging"] == paging
    overrides = load_pipeline_config(started.root / CONFIG).source.overrides
    assert (build_paginator(overrides["paginator"]) is None) == (paging["how"] == "auto")


def test_page_numbers_reach_the_api(started: Scout) -> None:
    """No total in the answer: it stops at the first empty page."""
    started.set(paging={"how": "page_number", "param": "p", "first_page": 1})
    spec = load_pipeline_config(started.root / CONFIG).source.overrides["paginator"]
    paginator = build_paginator(spec)
    request = requests.Request("GET", "https://api.acme.com/v1", params={})
    paginator.init_request(request)
    asked = [request.params["p"]]
    for rows in ([{"id": 1}], []):
        response = requests.Response()
        response._content = json.dumps(rows).encode()
        paginator.update_state(response, rows)
        paginator.update_request(request)
        asked.append(request.params["p"])
    assert asked[:2] == [1, 2]
    assert not paginator.has_next_page


def test_ordinary_parameters_are_allowed_and_sent_as_apis_expect(started: Scout) -> None:
    query = {"author": "octocat", "page_token": "a", "nextToken": "b", "sort_key": "id"}
    query |= {"appid": 440, "all": True}
    started.set(query=query)
    saved = load_pipeline_config(started.root / CONFIG).source.overrides["params"]
    assert saved == query | {"all": "true"}


def test_a_key_needs_an_https_website(started: Scout, monkeypatch: Any) -> None:
    monkeypatch.setenv("ACME_API_KEY", "fake-key-value")
    found = started.set(website="HTTP://api.acme.com", path="/v1", key_name="ACME_API_KEY")
    assert "https://" in found["next_step"]
    assert found["message"].endswith("1 of 2 setup steps are done.")
    assert "Setup is complete" in started.set(key_name=None)["next_step"]


@pytest.mark.parametrize("custom", [False, True])
def test_the_terminal_saves_a_key_file_where_scout_looks(
    started: Scout, monkeypatch: Any, tmp_path: Path, custom: bool
) -> None:
    """Even on a Mac, where the Keychain is the default."""
    monkeypatch.setattr("det.scout.tools.suggested_backend", lambda: "keychain")

    async def no_browser(*_: Any) -> bool:
        return False

    monkeypatch.setattr("det.scout.secrets_page.open_browser", no_browser)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)
    wanted = started.root / ".env.secrets"
    if custom:
        wanted = tmp_path / "my keys.env"
        monkeypatch.setenv("DET_SECRETS_FILE", str(wanted))
    started.set(website="https://api.acme.com", path="/v1")
    assert "scout_connect_secret" in started.set(key_name="ACME_API_KEY")["next_step"]
    found = started.ok("scout_connect_secret", source=SOURCE)
    assert "couldn't open a page" in found["message"]
    command = found["next_step"].split("terminal: ")[1].split(" Never ask")[0]
    setting, *words = shlex.split(command)
    assert words == ["det", "secrets", "set", "ACME_API_KEY", "--backend", "file"]
    assert setting == f"DET_SECRETS_FILE={wanted}"
    wanted.write_text("ACME_API_KEY=fake-key-value\n")
    assert "Setup is complete" in started.ok("scout_status", source=SOURCE)["next_step"]


def test_an_address_is_saved_clean(started: Scout) -> None:
    found = started.set(website=" https://api.acme.com/\n", path="/v1/{id}/{id} ")
    assert found["settings"]["website"] == "https://api.acme.com"
    assert found["next_step"].startswith("Ask for id, then")


def test_a_key_saved_a_moment_ago_is_found(started: Scout, monkeypatch: Any) -> None:
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)
    file = started.root / ".env.secrets"
    file.write_text("OTHER_KEY=other-value\n")
    started.set(website="https://api.acme.com", path="/v1")
    assert "No key is saved" in started.set(key_name="ACME_API_KEY")["next_step"]
    file.write_text("OTHER_KEY=other-value\nACME_API_KEY=fake-key-value\n")
    assert "Setup is complete" in started.ok("scout_status", source=SOURCE)["next_step"]
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    found = started.ok("scout_status", source=SOURCE)
    assert "DET_SECRETS_BACKEND to file for det-scout" in found["next_step"]


def test_a_path_broken_in_the_file_can_still_be_undone(started: Scout) -> None:
    started.set(website="https://api.acme.com", path="/v1/id")
    started.set(max_pages=5)
    config = started.root / CONFIG
    config.write_text(config.read_text().replace("/v1/id", "/v1/{id"))
    found = started.undo()
    assert found["message"].startswith("Undid: Set max_pages to 5.")
    assert "saved path can't be used" in found["next_step"]


def test_sources_can_be_started_at_the_same_time(scout: Scout) -> None:
    names = [f"acme.s{number}" for number in range(8)]
    failed: list[str] = []

    async def main() -> None:
        async with (
            Client(create_server(), mode=scout.mode) as client,
            anyio.create_task_group() as tg,
        ):

            async def start(name: str) -> None:
                found = await client.call_tool("scout_start", {"source": name, "purpose": "x"})
                if found.is_error:
                    failed.append(found.content[0].text)

            for name in names:
                tg.start_soon(start, name)

    anyio.run(main)
    assert not failed
    assert scout.ok("scout_status")["sources"] == names
    assert not list(scout.root.rglob("*.tmp"))


def test_a_failed_start_leaves_no_half_written_file(scout: Scout, monkeypatch: Any) -> None:
    def full(*_args: Any) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr("det.scout.tools.os.link", full)
        scout.error("scout_start", source=SOURCE, purpose="x")
    assert not (scout.root / CONFIG).exists()
    assert scout.ok("scout_start", source=SOURCE, purpose="x")["message"].startswith("Started")


@pytest.mark.parametrize(("given", "used"), [(None, "chosen"), ("", "chosen"), ("env", "env")])
def test_keys_are_looked_for_where_scout_says_to_save_them(
    monkeypatch: Any, given: str | None, used: str
) -> None:
    monkeypatch.setenv("DET_SECRETS_BACKEND", given or "")
    if given is None:
        monkeypatch.delenv("DET_SECRETS_BACKEND")
    monkeypatch.setattr(server, "suggested_backend", lambda: "chosen")
    server.use_default_key_store()
    assert os.environ["DET_SECRETS_BACKEND"] == used


def test_a_repeated_undo_takes_back_only_one_change(started: Scout) -> None:
    started.set(max_pages=5)
    step = started.set(max_pages=7)["can_undo"]["step"]
    found = started.ok("scout_undo", source=SOURCE, step=step)
    assert found["can_undo"]["what"] == "Set max_pages to 5"
    again = started.error("scout_undo", source=SOURCE, step=step)
    assert "Nothing was undone" in again
    assert "max_pages: 5" in started.config()


@pytest.mark.parametrize("link", [".gitignore", SOURCE])
def test_start_writes_nothing_through_a_link(scout: Scout, tmp_path: Path, link: str) -> None:
    scout.ok("scout_start", source="acme.other", purpose="x")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "notes").write_text("mine")
    path = scout.root / ".det/scout" / link
    path.unlink(missing_ok=True)
    path.symlink_to(outside / "notes" if link == ".gitignore" else outside)
    assert "is a link" in scout.error("scout_start", source=SOURCE, purpose="x")
    assert (outside / "notes").read_text() == "mine"
    assert len(list(outside.iterdir())) == 1


def test_status_reads_nothing_through_a_link(started: Scout, tmp_path: Path) -> None:
    outside = tmp_path / "team.yaml"
    config = started.root / CONFIG
    config.rename(outside)
    config.symlink_to(outside)
    assert "is a link" in started.error("scout_status", source=SOURCE)


def test_a_file_open_in_emacs_gets_plain_advice(started: Scout) -> None:
    (started.root / CONFIG).with_name(".#widgets.yaml").symlink_to("someone@laptop.1")
    assert "widgets.yaml has unsaved changes" in started.refused(max_pages=2)


def test_status_waits_for_a_change_in_progress(started: Scout) -> None:
    """Settings and history come from the same moment."""
    journal = Journal(Session(resolve_workspace(), SOURCE))
    done = threading.Event()

    def read() -> None:
        journal.with_config(CONFIG)
        done.set()

    reader = threading.Thread(target=read)
    with journal._editing():
        reader.start()
        assert not done.wait(0.3)
    reader.join(10)
    assert done.is_set()


def test_status_is_enough_to_pick_up_a_session(started: Scout) -> None:
    found = started.set(records_at=None)
    assert "records_at to the top level of the answer" in found["message"]
    found = started.ok("scout_status", source=SOURCE)
    limit, marks = found["good_to_know"]
    assert "max_pages (10)" in limit and "doesn't say how much data" in limit
    assert "ask about every field" in marks and found["last_pull"] is None
