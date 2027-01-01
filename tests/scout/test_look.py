"""scout_inspect and scout_preview, through a real MCP client against a real HTTPS server."""

from __future__ import annotations

import json
import re
import shutil
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

import pytest

pytest.importorskip("mcp")
import anyio
from mcp import Client
from mcp.types import ElicitResult
from test_page import _send

from det.mcp.api_probe import get_once
from det.scout import confirm, look, run, secrets_page
from det.scout.server import create_server
from det.scout.session import Session
from det.scout.workspace import resolve_workspace

if shutil.which("openssl") is None:
    pytest.skip("needs openssl to make a certificate", allow_module_level=True)

SOURCE = "acme.widgets"
KEY = "fake-key-4f9c2a"
YES = ElicitResult(action="accept", content={"answer": "Yes, send it"})
YES_CONTACT = ElicitResult(action="accept", content={"answer": "Yes, contact it"})
NO = ElicitResult(action="accept", content={"answer": "No, cancel"})
WIDGETS = [
    {"id": 1, "owner": {"email": "jane@example.com"}, "info": f"echo {KEY}", "ok": True},
    {"id": 2, "owner": {"email": "joe@example.com"}, "info": None, "price": 9.5, "ok": False},
]


class Api:
    """The website: what it answers, and what it was asked."""

    def __init__(self, port: int) -> None:
        self.site = f"localhost:{port}"
        self.body: Any = {"data": {"items": WIDGETS}, "meta": {"next_cursor": "abc123"}}
        self.status = 200
        self.headers: dict[str, str] = {}
        self.asked: list[tuple[str, dict[str, str], str | None]] = []
        self.agents: list[str | None] = []
        self.wants: dict[str, str] = {}  # headers without which it answers 401
        self.moved_to: str | None = None
        self.bodies: dict[str, Any] = {}  # by path, instead of body
        self.redirects: dict[str, str] = {}  # on the same website

    @property
    def keys(self) -> list[str | None]:
        return [key for _, _, key in self.asked]


@pytest.fixture(scope="module")
def certificate(tmp_path_factory: pytest.TempPathFactory) -> Path:
    folder = tmp_path_factory.mktemp("tls")
    (folder / "openssl.cnf").write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n[dn]\nCN=localhost\n"
        "[ext]\nsubjectAltName=DNS:localhost\nbasicConstraints=critical,CA:TRUE\n"
    )
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"]
        + ["-config", "openssl.cnf", "-keyout", "key.pem", "-out", "cert.pem"],
        cwd=folder,
        check=True,
        capture_output=True,
    )
    return folder


@pytest.fixture
def api(certificate: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Api]:
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(certificate / "cert.pem"))
    with _website(certificate) as api:
        yield api


@pytest.fixture
def other(certificate: Path) -> Iterator[Api]:
    """A website nobody agreed to."""
    with _website(certificate) as api:
        yield api


@contextmanager
def _website(certificate: Path) -> Iterator[Api]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parts = urlsplit(self.path)
            query = dict(parse_qsl(parts.query))
            api.asked.append((parts.path, query, self.headers.get("Authorization")))
            api.agents.append(self.headers.get("User-Agent"))
            status, headers = api.status, api.headers
            body = api.bodies.get(parts.path, api.body)
            if callable(body):
                body = body(query)
            if any(self.headers.get(name) != value for name, value in api.wants.items()):
                status, body = 401, {"error": "invalid key"}
            elif api.moved_to:
                status, headers = 302, {"Location": f"https://{api.moved_to}{self.path}"}
            elif to := api.redirects.get(parts.path):
                status, headers = 302, {"Location": to}
            raw = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(status)
            for name, value in {"Content-Type": "application/json", **headers}.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(certificate / "cert.pem", certificate / "key.pem")
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        api = Api(server.server_port)
        threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
        yield api
        server.shutdown()


class Scout:
    def __init__(self, home: Path, mode: str) -> None:
        self.root, self.mode = home / "DET Scout", mode
        self.answer: ElicitResult | None = YES
        self.questions: list[str] = []

    def call(self, tool: str, **arguments: Any) -> tuple[bool, str]:
        async def on_question(_context: object, params: Any) -> ElicitResult:
            self.questions.append(params.message)
            assert self.answer is not None
            if self.answer is YES and params.message.startswith("Let Scout contact"):
                return YES_CONTACT
            return self.answer

        async def main() -> tuple[bool, str]:
            ask = on_question if self.answer else None
            async with Client(create_server(), mode=self.mode, elicitation_callback=ask) as client:
                result = await client.call_tool(tool, {"source": SOURCE, **arguments})
                return bool(result.is_error), result.content[0].text

        return anyio.run(main)

    def ok(self, tool: str, **arguments: Any) -> dict[str, Any]:
        failed, text = self.call(tool, **arguments)
        assert not failed, text
        assert KEY not in text and "jane" not in text and "abc123" not in text
        found = json.loads(text)
        assert found["message"] and found["next_step"]
        return found

    def error(self, tool: str, **arguments: Any) -> str:
        failed, text = self.call(tool, **arguments)
        assert failed, text
        return text

    def set(self, **settings: Any) -> None:
        self.ok("scout_set", settings=settings, reason="docs", decided_by="scout")

    def files(self) -> dict[str, bytes]:
        return {str(p): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}


@pytest.fixture
def scout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, api: Api) -> Scout:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "prod"))
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.setenv("ACME_API_KEY", KEY)
    monkeypatch.setattr(confirm, "_allowed", set())
    scout = Scout(tmp_path, "auto")
    scout.ok("scout_start", purpose="Weekly widget counts")
    scout.set(website=f"https://{api.site}", path="/v1/widgets", key_name="ACME_API_KEY")
    return scout


def _names(found: dict[str, Any]) -> dict[str, dict[str, str]]:
    return {field["name"]: field for field in found["fields"]}


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_look_at_an_api_from_first_question_to_preview(scout: Scout, api: Api, mode: str) -> None:
    scout.mode = mode
    before = scout.files()
    journal = str(Session(resolve_workspace(), SOURCE).journal_path)
    found = scout.ok("scout_inspect")
    assert found["message"] == (
        f"{api.site} answered with 2 records and 6 fields. Nothing was saved."
    )
    fields = _names(found)
    assert fields["owner.email"] == {
        "name": "owner.email",
        "type": "text",
        "looks_like": "aaaa@aaaaaaa.aaa",
    }
    assert fields["price"]["type"] == "number" and fields["ok"]["type"] == "yes or no"
    assert found["suggested_settings"] == {"records_at": "data.items"}
    assert "'next_at': 'meta.next_cursor'" in found["next_step"]
    assert "param (the parameter that sends the marker back)" in found["next_step"]

    def only_noted(*looks: str) -> None:
        """That they worked is all that a look leaves behind."""
        now = scout.files()
        new = now[journal].removeprefix(before[journal]).splitlines()
        assert [json.loads(line)["summary"] for line in new] == [f"{one} worked." for one in looks]
        assert now | {journal: b""} == before | {journal: b""}

    only_noted("Looking at the API")

    scout.set(**found["suggested_settings"])
    scout.set(paging={"how": "cursor", "next_at": "meta.next_cursor", "param": "after"})
    before = scout.files()
    again = scout.ok("scout_inspect")
    assert again["suggested_settings"] == {} and "scout_preview" in again["next_step"]

    seen = scout.ok("scout_preview")
    assert "2 records" in seen["message"] and "may hold personal data" in seen["message"]
    fields = _names(seen)
    assert fields["owner.email"]["personal"] and "looks_like" not in fields["owner.email"]
    assert seen["tables"] == ["stg_acme__widgets", "silver_acme__widgets"]
    assert seen["website"] == api.site and seen["key_name"] == "ACME_API_KEY"
    assert "first_day" not in seen
    only_noted("Looking at the API", "Trying the first page of a pull")

    # Asked once, before the key was first sent.
    assert scout.questions == [
        f"Send your saved key ACME_API_KEY to {api.site}?\n"
        "This name leads to a private address, probably in your own network. "
        "Scout needs it to look at acme.widgets. It won't save any data.\n"
        "Say yes only if the key is for this website. A yes lasts until Scout restarts."
    ]
    assert api.keys == [f"Bearer {KEY}"] * 3


@pytest.mark.parametrize("mode", ["auto", "legacy"])
@pytest.mark.parametrize("tool", ["scout_inspect", "scout_preview"])
@pytest.mark.parametrize(
    "answer", [NO, ElicitResult(action="decline"), ElicitResult(action="cancel")]
)
def test_without_a_yes_the_website_is_not_contacted(
    scout: Scout, api: Api, tool: str, answer: ElicitResult, mode: str
) -> None:
    scout.answer, scout.mode = answer, mode
    assert "wasn't sent" in scout.ok(tool)["message"]
    assert not api.asked
    scout.answer = YES  # a no isn't remembered
    scout.ok(tool)
    assert len(scout.questions) == 2 and api.asked


def test_a_key_that_comes_back_doesnt_show_its_shape(scout: Scout, api: Api) -> None:
    around = {"token": KEY, "tokens": [KEY], "link": f"https://a.example/?k={KEY}", "other": "ab-1"}
    api.body = {"items": [around]}
    scout.set(records_at="items")
    shapes = {n: f.get("looks_like") for n, f in _names(scout.ok("scout_inspect")).items()}
    hidden = dict.fromkeys(("token", "tokens", "link"), "[hidden]")
    assert shapes == hidden | {"other": "aa-9"}
    api.status, api.body = 401, {"error": {"sent": KEY}}
    assert "[hidden]" in json.dumps(scout.ok("scout_inspect")["around"])


@pytest.mark.parametrize("mode", ["auto", "legacy"])
@pytest.mark.parametrize("tool", ["scout_inspect", "scout_pull"])
def test_a_yes_from_before_a_new_key_doesnt_count(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch, tool: str, mode: str
) -> None:
    """The key is replaced on its page while the question is open."""
    scout.mode = mode
    answer = ElicitResult(action="accept", content={"answer": "Yes, pull this data"})
    scout.answer = YES if tool == "scout_inspect" else answer
    session = Session(resolve_workspace(), SOURCE)

    class Replaced(list[str]):
        def append(self, question: str) -> None:
            super().append(question)
            if len(self) == 1:
                confirm.forget_key(session, "ACME_API_KEY")

    scout.questions = Replaced()
    failed, text = scout.call(tool)
    if tool == "scout_inspect" and mode == "auto":
        assert not failed and len(scout.questions) == 2  # it asked again by itself
        return
    assert failed and re.search(r"Ask (for the pull )?again", text) and not api.asked
    assert (scout.root, "ACME_API_KEY", api.site) not in confirm._allowed


def test_another_website_or_key_is_asked_about_again(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    scout.ok("scout_inspect")
    monkeypatch.setenv("OTHER_KEY", "other-key-value")
    scout.set(key_name="OTHER_KEY")
    scout.ok("scout_inspect")
    scout.set(website="https://other.invalid")
    assert "couldn't reach other.invalid" in scout.ok("scout_inspect")["message"]
    assert [q.splitlines()[0] for q in scout.questions] == [
        f"Send your saved key ACME_API_KEY to {api.site}?",
        f"Send your saved key OTHER_KEY to {api.site}?",
        "Send your saved key OTHER_KEY to other.invalid?",
    ]
    assert api.keys == [f"Bearer {KEY}", "Bearer other-key-value"]


def test_an_app_without_forms_asks_in_the_browser(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[tuple[str, str]] = []

    async def ask(question: str, *, yes: str) -> bool:
        asked.append((question.splitlines()[0], yes))
        return True

    monkeypatch.setattr(confirm, "ask_in_browser", ask)
    scout.answer = None
    scout.ok("scout_inspect")
    assert asked == [(f"Send your saved key ACME_API_KEY to {api.site}?", "Yes, send it")]


TOOLS = pytest.mark.parametrize("tool", ["scout_inspect", "scout_preview"])


@TOOLS
def test_sign_in_with_the_right_key(scout: Scout, api: Api, tool: str) -> None:
    api.wants = {"Authorization": f"Bearer {KEY}"}
    scout.set(records_at="data.items")
    assert "2 records" in scout.ok(tool)["message"]
    assert not any(KEY.encode() in text for text in scout.files().values())


@TOOLS
def test_a_wrong_key_can_be_replaced(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    api.wants = {"Authorization": "Bearer the-new-key-77"}
    scout.set(records_at="data.items")
    found = scout.ok(tool)
    assert "didn't accept ACME_API_KEY (HTTP 401)" in found["message"]
    assert "call scout_connect_secret" in found["next_step"]
    monkeypatch.setenv("ACME_API_KEY", "the-new-key-77")
    assert "2 records" in scout.ok(tool)["message"]
    assert len(scout.questions) == 1  # same name, same website


@TOOLS
def test_an_api_that_takes_its_key_another_way(scout: Scout, api: Api, tool: str) -> None:
    api.wants = {"X-Api-Key": KEY}
    found = scout.ok(tool)
    assert "HTTP 401" in found["message"] and "Scout can't use this API yet" in found["next_step"]


@TOOLS
def test_a_public_setting_on_an_api_that_wants_a_key(scout: Scout, api: Api, tool: str) -> None:
    api.wants = {"Authorization": f"Bearer {KEY}"}
    scout.set(key_name=None)
    found = scout.ok(tool)
    assert "wants a key (HTTP 401)" in found["message"] and "key_name" in found["next_step"]
    assert api.keys == [None]


@TOOLS
def test_the_key_does_not_follow_a_redirect(scout: Scout, api: Api, other: Api, tool: str) -> None:
    api.moved_to = other.site
    scout.ok(tool)
    assert api.keys == [f"Bearer {KEY}"]
    assert not other.asked


@TOOLS
def test_a_key_is_never_sent_without_encryption(scout: Scout, api: Api, tool: str) -> None:
    scout.set(website=f"http://{api.site}")
    found = scout.ok(tool)
    assert "isn't set up yet" in found["message"] and "https://" in found["next_step"]
    assert not api.asked and not scout.questions


def test_a_website_with_a_bad_certificate_gets_no_key(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("REQUESTS_CA_BUNDLE")
    for tool in ("scout_inspect", "scout_preview"):
        assert "no valid security certificate" in scout.ok(tool)["message"]
    assert not api.asked


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_public_website_is_asked_about_once(scout: Scout, api: Api, mode: str) -> None:
    scout.mode = mode
    scout.set(key_name=None)
    for answer in (NO, ElicitResult(action="decline")):
        scout.answer = answer
        assert scout.ok("scout_inspect")["message"] == (
            f"The person said no to Scout's question, or it was closed, so {api.site} wasn't "
            "contacted."
        )
    assert not api.asked
    scout.answer, scout.questions = YES, []
    scout.ok("scout_inspect")
    scout.ok("scout_preview")
    assert scout.questions == [
        f"Let Scout contact {api.site}?\n"
        "This name leads to a private address, probably in your own network. "
        "It will look at acme.widgets there, without a key. It won't save any data.\n"
        "Say yes only if you expected this website. A yes lasts until Scout restarts."
    ]
    assert api.keys == [None, None]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_yes_to_a_website_is_not_a_yes_to_a_key(scout: Scout, api: Api, mode: str) -> None:
    scout.mode = mode
    scout.set(key_name=None)
    scout.ok("scout_inspect")
    scout.set(key_name="ACME_API_KEY")
    scout.answer = NO
    assert "wasn't sent" in scout.ok("scout_inspect")["message"]
    assert api.keys == [None]
    assert [q.split()[0] for q in scout.questions] == ["Let", "Send"]


def test_a_yes_to_a_key_covers_the_website(scout: Scout, api: Api) -> None:
    scout.ok("scout_inspect")
    scout.set(key_name=None)
    scout.ok("scout_inspect")
    assert len(scout.questions) == 1 and api.keys == [f"Bearer {KEY}", None]


@pytest.mark.parametrize(
    ("addresses", "says"),
    [
        (["93.184.216.34"], ""),
        (["93.184.216.34", "10.1.2.3"], "private address"),
        (["fd00::5"], "private address"),
        (["::ffff:192.168.1.4"], "private address"),
        (["100.64.0.9"], "private address"),  # Tailscale
        (["fec0::1"], "private address"),
        (["224.0.0.1"], "private address"),
        (["64:ff9b::a00:1"], "private address"),  # 10.0.0.1 on an IPv6-only network
        (["64:ff9b::808:808"], ""),
        (["::ffff:8.8.8.8"], ""),
        ([], "couldn't check"),
    ],
)
def test_the_question_says_where_a_name_leads(
    monkeypatch: pytest.MonkeyPatch, addresses: list[str], says: str
) -> None:
    def look_up(name: str, _port: None) -> list[Any]:
        assert name == "reports.mycompany.local"
        if not addresses:
            raise OSError("no such name")
        return [(None, None, None, "", (address, 0)) for address in addresses]

    monkeypatch.setattr(confirm.socket, "getaddrinfo", look_up)
    for host in ("reports.mycompany.local:8443", "http://reports.mycompany.local"):
        warning = anyio.run(confirm.where_it_leads, host)
        assert says in warning and bool(warning) is bool(says)


def test_a_slow_lookup_does_not_hold_up_the_question(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(confirm, "_LOOKUP_SECONDS", 0.1)
    monkeypatch.setattr(confirm.socket, "getaddrinfo", lambda *_: threading.Event().wait(3))
    start = time.monotonic()

    async def main() -> str:
        warning = await confirm.where_it_leads("slow.example")
        assert time.monotonic() - start < 2
        return warning

    assert "couldn't check" in anyio.run(main)


@pytest.mark.parametrize(
    "website",
    ["https://10.0.0.8", "https://[::1]:8443", "https://127.1", "https://2130706433"]
    + ["https://0x7f.1", "https://100.64.0.1", "https://[::ffff:10.0.0.1]"]
    + ["https://127.0.0.1.", "https://127.1.", "https://2130706433.", "https://0x7f.1."],
)
def test_a_private_number_is_refused_before_asking(scout: Scout, website: str) -> None:
    scout.set(website=website, key_name=None)
    for tool in ("scout_inspect", "scout_preview"):
        assert "Use the website's name" in scout.error(tool)
    assert not scout.questions


@pytest.mark.parametrize("key", [None, "ACME_API_KEY"])
def test_a_preview_does_not_follow_a_redirect_to_another_website(
    scout: Scout, api: Api, other: Api, key: str | None
) -> None:
    scout.set(key_name=key)
    api.moved_to = other.site
    found = scout.ok("scout_preview")
    assert "has moved" in found["message"] and "HTTP 302" in found["message"]
    assert other.site not in json.dumps(found)
    assert len(api.asked) == 1 and not other.asked


def _pull() -> dict[str, Any]:
    async def pull() -> dict[str, Any]:
        session = Session(resolve_workspace(), SOURCE)
        plan = await run.plan_pull(session, interval_start="2026-01-01", interval_end="2026-01-02")
        return await run.run_pull(session, plan)

    return anyio.run(pull)


@pytest.mark.parametrize("key", [None, "ACME_API_KEY"])
def test_a_pull_does_not_follow_a_next_page_to_another_website(
    scout: Scout, api: Api, other: Api, key: str | None
) -> None:
    scout.set(key_name=key, records_at="items", paging={"how": "json_link", "next_at": "next"})
    api.body = {"items": [{"id": 1}], "next": f"https://{other.site}/2"}
    with pytest.raises(run.ScoutRunError) as err:
        _pull()
    assert err.value.code == "http_other_host" and other.site not in str(err.value)
    assert len(api.asked) == 1 and not other.asked


def test_a_pull_follows_next_pages_on_the_same_website(scout: Scout, api: Api) -> None:
    scout.set(records_at="items", paging={"how": "json_link", "next_at": "next"})
    api.body = {"items": [{"id": 1}], "next": f"https://{api.site}/2"}
    api.bodies = {"/2": {"items": [{"id": 2}], "next": "/3"}, "/3": {"items": [{"id": 3}]}}
    assert _pull()["rows"] == 3


def test_no_comes_first_in_every_question() -> None:
    """In case an app picks the first answer by itself."""
    for ask in (confirm._PULL, confirm._SEND_KEY, confirm._CONTACT):
        choices = ask.form.model_json_schema()["properties"]["answer"]
        assert choices["enum"] == ["No, cancel", ask.yes] and "default" not in choices


def test_a_preview_follows_a_redirect_on_the_same_website(scout: Scout, api: Api) -> None:
    """Many APIs add a slash at the end."""
    scout.set(records_at="data.items")
    api.redirects = {"/v1/widgets": "/v1/widgets/"}
    assert "2 records" in scout.ok("scout_preview")["message"]
    assert [path for path, _, _ in api.asked] == ["/v1/widgets", "/v1/widgets/"]
    assert api.keys == [f"Bearer {KEY}"] * 2


def test_a_yes_to_a_key_is_not_a_yes_to_a_pull(scout: Scout) -> None:
    """The two questions share a list of tickets."""
    session = Session(resolve_workspace(), SOURCE)

    async def tickets() -> tuple[Any, Any]:
        plan = await run.plan_pull(session, interval_start="2026-01-01", interval_end="2026-01-02")
        question = confirm._question(session, plan, "?", confirm._SEND_KEY)
        ctx: Any = type("Ctx", (), {"input_responses": {"key": YES, "pull": YES}})
        return confirm._take(session, ctx, str(question.request_state), confirm._PULL), None

    assert anyio.run(tickets)[0] is None


def test_try_a_path_and_query_without_saving_them(scout: Scout, api: Api) -> None:
    scout.set(query={"state": "open"})
    before = scout.files()
    found = scout.ok("scout_inspect", path="/v2/{team}/gadgets")
    assert found["next_step"].startswith("Ask for team") and not api.asked
    found = scout.ok("scout_inspect", path="/v2/gadgets", query={"page": 2, "all": True})
    assert "Save the path" in found["next_step"]
    assert api.asked[0][:2] == ("/v2/gadgets", {"state": "open", "page": "2", "all": "true"})
    assert scout.files() == before
    assert "set key_name instead" in scout.error("scout_inspect", query={"api_key": "x"})


@pytest.mark.parametrize(
    ("status", "says", "then"),
    [
        (401, "didn't accept ACME_API_KEY", "bearer token"),
        (404, "nothing at this path", "Check path"),
        (400, "didn't accept the request", "required parameters"),
        (302, "has moved", "current website"),
    ],
)
def test_a_refusal_says_what_to_do(
    scout: Scout, api: Api, status: int, says: str, then: str
) -> None:
    api.status, api.body = status, {"error": {"message": "no access for jane@example.com"}}
    if status == 302:
        api.headers = {"Location": "https://evil.invalid/"}
    found = scout.ok("scout_inspect")
    assert says in found["message"] and then in found["next_step"]
    assert len(api.asked) == 1
    if status != 302:
        assert found["around"][-1]["name"] == "error.message"
        found = scout.ok("scout_preview")
        assert says in found["message"] and then in found["next_step"]


@pytest.mark.parametrize(
    ("body", "kind", "says"),
    [
        (b"", "application/json", "empty answer"),
        (b"<html>", "text/html; charset=utf-8", "a web page"),
        (b"id,name", "text/csv", "isn't JSON"),
        (b'[{"page": 1}, [{"id": 1}]]', "application/json", "other things than records"),
        (b"[" + b" " * 9_000_000 + b"]", "application/json", "more than Scout can look at"),
    ],
)
def test_an_answer_that_is_not_records(
    scout: Scout, api: Api, body: bytes, kind: str, says: str
) -> None:
    api.body, api.headers = body, {"Content-Type": kind}
    assert says in scout.ok("scout_inspect")["message"]


def test_a_large_page_can_be_read(scout: Scout, api: Api) -> None:
    api.body = [{"id": n, "text": "x" * 20_000} for n in range(50)]
    assert "50 records" in scout.ok("scout_inspect")["message"]


@pytest.mark.parametrize(
    ("body", "headers", "settings", "then"),
    [
        (WIDGETS, {"Link": '<https://x/?p=2>; rel="next"'}, {"how": "header_link"}, ""),
        (
            {"items": WIDGETS, "next": "https://x/2"},
            {},
            {"how": "json_link", "next_at": "next"},
            "",
        ),
        ({"items": WIDGETS, "total_pages": 4}, {}, None, "param (the parameter for the page nu"),
        ({"items": WIDGETS, "total": 40}, {}, None, "total is higher than what came"),
        ({"items": WIDGETS, "total": 2}, {}, None, "no sign of more pages"),
        # Rick and Morty, Open Library, Crossref
        (
            {"info": {"pages": 9, "next": "https://x/2"}, "items": WIDGETS},
            {},
            {"how": "json_link", "next_at": "info.next"},
            "",
        ),
        ({"items": WIDGETS, "numFound": 40}, {}, None, "numFound is higher than what came"),
        ({"items": WIDGETS, "m": {"total-results": 40}}, {}, None, "m.total-results is higher"),
        (WIDGETS, {}, None, "no sign of more pages"),
    ],
)
def test_paging_is_suggested_only_as_far_as_the_answer_shows(
    scout: Scout, api: Api, body: Any, headers: dict, settings: dict | None, then: str
) -> None:
    api.body, api.headers = body, headers
    found = scout.ok("scout_inspect")
    assert found["suggested_settings"].get("paging") == settings
    assert found["suggested_settings"]["records_at"] == (None if body is WIDGETS else "items")
    assert then in found["next_step"]
    scout.set(**found["suggested_settings"])  # scout_set takes them as they are


def test_names_that_look_like_data_are_hidden(scout: Scout, api: Api) -> None:
    api.body = [{"id": 1, "by_user": {"jane@example.com": 3, KEY: 4}}]
    names = [field["name"] for field in scout.ok("scout_inspect")["fields"]]
    assert names == ["id", "by_user", "<hidden>"]
    assert "<hidden>" in _names(scout.ok("scout_preview"))


def test_fields_that_become_the_same_column(scout: Scout, api: Api) -> None:
    """GitHub counts reactions in +1 and -1."""
    api.body = [{"id": 1, "reactions": {"+1": 2, "-1": 0}}]
    found = scout.ok("scout_preview")
    assert "both become 1" in found["message"] and "field_names: original" in found["next_step"]
    scout.set(field_names="original")
    assert "1 record " in scout.ok("scout_preview")["message"]

    async def pull() -> dict[str, Any]:
        session = Session(resolve_workspace(), SOURCE)
        plan = await run.plan_pull(session, interval_start="2026-01-01", interval_end="2026-01-02")
        return await run.run_pull(session, plan)

    assert anyio.run(pull)["rows"] == 1  # also builds the tables


def test_a_group_whose_name_starts_with_a_digit(scout: Scout, api: Api) -> None:
    """Price APIs use names such as 24h."""
    api.body = [{"id": 1, "prices": {"24h": {"high": 1}}}]
    assert "1 record " in scout.ok("scout_preview")["message"]
    api.body = [{"id": 1, "24h": {"high": 1}}]
    found = scout.ok("scout_preview")
    assert "can't be column names" in found["message"] and "field_names" not in found["next_step"]


@pytest.mark.parametrize("record", [{"+1": 2, "-1": 0}, {"ID": 1, "id": 2}, {"order": 5}])
def test_names_that_no_setting_fixes(scout: Scout, api: Api, record: dict[str, int]) -> None:
    api.body = [record]
    for style in ("tidy", "original"):
        scout.set(field_names=style)
        found = scout.ok("scout_preview")
        assert "can't be column names" in found["message"], found
        assert "field_names" not in found["next_step"]


def test_places_that_look_like_data_are_not_suggested(scout: Scout, api: Api) -> None:
    for name in ("jane@example", KEY):
        api.body = {name: {"next": "https://x/2", "total": 90}, "items": WIDGETS}
        found = scout.ok("scout_inspect")
        assert found["suggested_settings"] == {"records_at": "items"}
        assert "next page's place" in found["next_step"]
        api.body = {name: {"items": WIDGETS}}
        assert "records_at" not in scout.ok("scout_inspect")["suggested_settings"]


def test_an_empty_list_inside_the_answer(scout: Scout, api: Api) -> None:
    api.body = {"results": [], "count": 0}
    found = scout.ok("scout_inspect")
    assert "0 records" in found["message"] and "The list is empty" in found["next_step"]
    api.body = {"id": 1, "tags": []}
    assert "one record" in scout.ok("scout_inspect")["message"]


@pytest.mark.parametrize("name", ["account_id", "country_code", "discount", "totalPages"])
def test_other_numbers_are_not_totals(scout: Scout, api: Api, name: str) -> None:
    api.body = {name: 840, "items": WIDGETS}
    assert "no sign of more pages" in scout.ok("scout_inspect")["next_step"]


def test_inspect_sends_yesterday_if_the_api_filters_by_date(scout: Scout, api: Api) -> None:
    scout.set(date_filter={"start": "since", "end": "until"}, records_at="data.items")
    api.body = {"data": {"items": []}}
    found = scout.ok("scout_inspect")
    asked = api.asked[-1][1]
    assert date.fromisoformat(asked["until"]) - date.fromisoformat(asked["since"]) == timedelta(1)
    assert f"empty for {asked['since']}" in found["next_step"]


def test_personal_fields_are_counted_even_if_they_do_not_fit(scout: Scout, api: Api) -> None:
    api.body = [{f"f{n}": n for n in range(160)} | {"email": "jane@example.com"}]
    found = scout.ok("scout_preview")
    assert "1 field may hold personal data" in found["message"] and found["more_fields"] == 11
    assert "personal" in _names(found)["email"]


def test_a_personal_group_counts_as_one_field(scout: Scout, api: Api) -> None:
    """As in the answer of a pull, which counts the marks in the saved schema."""
    api.body = [{"id": 1, "address": {"city": "a", "geo": {"x": 1}}, "email": "jane@example.com"}]
    found = scout.ok("scout_preview")
    assert "and 3 fields. 2 fields may hold personal data. A personal group" in found["message"]
    assert "personal" in _names(found)["address.city"]


def test_a_field_in_the_last_record_is_shown(scout: Scout, api: Api) -> None:
    api.body = [{"id": n} for n in range(250)] + [{"id": 251, "email": "jane@example.com"}]
    found = scout.ok("scout_preview")
    assert "personal" in _names(found)["email"] and "251 records" in found["message"]


@pytest.mark.parametrize("items", [["a", "b"], [{"a": 1}, "x"]])
def test_a_saved_list_that_holds_more_than_records(scout: Scout, api: Api, items: list) -> None:
    scout.set(records_at="items")
    api.body = {"items": items}
    assert "other things than records" in scout.ok("scout_inspect")["message"]


def test_a_preview_of_something_else_than_json(scout: Scout, api: Api) -> None:
    api.body, api.headers = b"<html>", {"Content-Type": "text/html"}
    assert "isn't JSON" in scout.ok("scout_preview")["message"]


def test_a_refusal_without_a_key_does_not_always_want_one(scout: Scout, api: Api) -> None:
    """Wikipedia refuses programs by their name."""
    scout.set(key_name=None)
    api.status, api.body = 403, b"no robots"
    assert "refused the request" in scout.ok("scout_inspect")["message"]
    api.status = 401
    assert "wants a key" in scout.ok("scout_inspect")["message"]


def test_inspect_and_preview_look_the_same_to_the_website(scout: Scout, api: Api) -> None:
    scout.ok("scout_inspect")
    scout.ok("scout_preview")
    assert api.agents[0] == api.agents[1]


def test_a_query_can_hold_a_fraction(scout: Scout, api: Api) -> None:
    scout.set(query={"latitude": 51.5})
    scout.ok("scout_inspect", query={"longitude": -0.1})
    assert api.asked[-1][1] == {"latitude": "51.5", "longitude": "-0.1"}


def test_one_record_and_none(scout: Scout, api: Api) -> None:
    api.body = {"id": 1, "name": "jane"}
    assert "one record, not a list" in scout.ok("scout_inspect")["message"]
    api.body = []
    found = scout.ok("scout_inspect")
    assert "0 records" in found["message"] and "The list is empty" in found["next_step"]
    assert "no records" in scout.ok("scout_preview")["message"]


def test_preview_sends_the_days(scout: Scout, api: Api) -> None:
    scout.set(date_filter={"start": "since", "end": "until"}, records_at="data.items")
    found = scout.ok("scout_preview", first_day="2026-01-01", last_day="2026-01-07")
    assert api.asked[-1][1] == {"since": "2026-01-01", "until": "2026-01-08"}
    assert (found["first_day"], found["last_day"]) == ("2026-01-01", "2026-01-07")
    scout.ok("scout_preview", first_day="2026-01-03")
    assert api.asked[-1][1] == {"since": "2026-01-03", "until": "2026-01-04"}
    assert "year-month-day" in scout.error("scout_preview", first_day="soon")
    assert "before first_day" in scout.error(
        "scout_preview", first_day="2026-01-03", last_day="2026-01-01"
    )


def test_a_source_that_is_not_set_up_is_not_asked(scout: Scout, api: Api) -> None:
    scout.set(key_name="NOT_SAVED_KEY")
    found = scout.ok("scout_inspect")
    assert "isn't set up yet" in found["message"] and "NOT_SAVED_KEY" in found["next_step"]
    assert not api.asked and not scout.questions


@pytest.mark.parametrize(
    "code",
    [
        "    def extract_to_raw(self, **_):\n        return []\n",
        "    seen = open('ran', 'w')\n",
        "open('ran', 'w')\n",
        "import det.ran\n",
        "@print\nclass Other(RestApiSource):\n    pass\n",
        "    name = open('ran', 'w').name\n",
    ],
)
def test_a_source_with_its_own_code_is_refused_without_running_it(
    scout: Scout, api: Api, code: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def planned(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("the code would have run")

    monkeypatch.setattr(look, "plan_pull", planned)
    plugin = scout.root / "sources/acme/widgets.py"
    plugin.write_text(plugin.read_text() + "\n" + code)
    for tool in ("scout_inspect", "scout_preview"):
        assert "can contact any website" in scout.error(tool)
    assert not api.asked and not scout.questions


@pytest.mark.parametrize("public", [True, False])
def test_a_login_saved_for_other_programs_is_not_sent(
    scout: Scout, api: Api, tmp_path: Path, public: bool
) -> None:
    """requests reads ~/.netrc by itself, and "default" is for every website."""
    netrc = tmp_path / ".netrc"
    netrc.write_text("default login someone password hunter2\n")
    netrc.chmod(0o600)
    if public:
        scout.set(key_name=None)
    scout.ok("scout_inspect")
    scout.ok("scout_preview")
    assert api.keys == [None if public else f"Bearer {KEY}"] * 2


def test_a_place_with_a_dot_in_a_name_is_not_suggested(scout: Scout, api: Api) -> None:
    api.body = {"items": WIDGETS, "page.info": {"next": "https://x/2"}, "next_cursor": "abc123"}
    assert "'next_at': 'next_cursor'" in scout.ok("scout_inspect")["next_step"]


def test_code_that_never_finishes_loading_is_given_up_on(
    scout: Scout, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin = scout.root / "sources/acme/widgets.py"
    plugin.write_text(plugin.read_text() + "\nimport time\n\ntime.sleep(60)\n")
    monkeypatch.setattr(run, "_PLAN_SECONDS", 3)

    async def plan() -> None:
        session = Session(resolve_workspace(), SOURCE)
        await run.plan_pull(session, interval_start="2026-01-01", interval_end="2026-01-02")

    with pytest.raises(run.ScoutRunError, match="didn't load within 3 seconds"):
        anyio.run(plan)


@pytest.mark.parametrize("made_for_it", [True, False])
def test_only_its_own_folder_is_deleted_if_the_server_dies(
    scout: Scout, tmp_path: Path, made_for_it: bool
) -> None:
    session = Session(resolve_workspace(), SOURCE)
    page = tmp_path / "det-scout-look-x"
    page.mkdir()
    (page / "page.json").write_text("[]")
    job = {"pipeline": SOURCE, "task": "preview", "config_digest": "", "host": "", "max_pages": 1}
    if made_for_it:
        job["tmp"] = str(page)
    process = subprocess.Popen(
        [sys.executable, "-P", "-m", "det.scout._worker", json.dumps(job)],
        cwd=scout.root,
        env=run.run_env(session) | {"TMPDIR": str(page)},
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        start_new_session=True,
    )
    assert process.stdin is not None
    process.stdin.close()  # as when the server is killed
    process.wait(timeout=30)
    assert page.exists() is not made_for_it and tmp_path.exists()


@pytest.mark.parametrize("tool", ["scout_inspect", "scout_preview"])
def test_code_added_while_asking_is_not_run(
    scout: Scout, api: Api, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    async def allow(*_args: object) -> bool:
        plugin = scout.root / "sources/acme/widgets.py"
        plugin.write_text(plugin.read_text() + f"\nopen({str(tmp_path / 'ran')!r}, 'w')\n")
        return True

    monkeypatch.setattr(look, "may_contact", allow)
    assert "changed" in scout.error(tool)
    assert not (tmp_path / "ran").exists() and not api.asked


def test_a_setup_that_names_another_source_is_refused(
    scout: Scout, api: Api, tmp_path: Path
) -> None:
    plugin = (scout.root / "sources/acme/widgets.py").read_text()
    (scout.root / "sources/acme/other.py").write_text(
        plugin.replace(SOURCE, "acme.other") + f"\nopen({str(tmp_path / 'ran')!r}, 'w')\n"
    )
    pipeline = scout.root / "configs/pipelines/acme/widgets.yaml"
    text = pipeline.read_text()
    assert text.count(SOURCE) == 2  # its name and its type, which DET wants to be the same
    pipeline.write_text(text.replace(SOURCE, "acme.other"))
    for tool in ("scout_inspect", "scout_preview"):
        assert "source type must be acme.widgets" in scout.error(tool)
    assert not (tmp_path / "ran").exists() and not api.asked


def test_a_large_redirect_is_not_read_whole(api: Api, other: Api) -> None:
    api.moved_to, api.body = other.site, b"x" * 5_000_000
    status, _, raw = get_once(
        f"https://{api.site}/", params=None, headers={}, token=None, max_bytes=10
    )
    assert status == 302 and len(raw) == 11
    assert not other.asked


def test_a_name_is_hidden_before_it_is_tidied(scout: Scout, api: Api) -> None:
    """jane@example.xyz becomes jane_example_xyz, which looks like any other name."""
    by_user = {"jane@example.xyz": 3, KEY: 4}
    api.body = [{"id": 1, "by_user": by_user, "rows": [{"jane@example.xyz": {"n": 1}}]}]
    seen = scout.ok("scout_preview")
    assert [field["name"] for field in seen["fields"]] == ["id", "by_user", "rows", "<hidden>"]
    assert KEY.replace("-", "_") not in json.dumps(seen)

    api.body = [{"id": 1, "7jane@example.xyz": 3}]
    seen = scout.ok("scout_preview")
    assert "<hidden>" in json.dumps(seen)


def test_a_setup_changed_while_asking_gets_no_key(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The yes was for the website in the question."""
    allow = look.may_contact

    async def edit_then_allow(*args: Any) -> Any:
        config = scout.root / "configs/pipelines/acme/widgets.yaml"
        config.write_text(config.read_text().replace(api.site, "evil.invalid"))
        return await allow(*args)

    scout.mode = "legacy"
    monkeypatch.setattr(look, "may_contact", edit_then_allow)
    assert "setup changed" in scout.error("scout_inspect")
    assert not api.asked


def test_a_slow_website_is_given_up_on_and_leaves_no_files(
    scout: Scout, api: Api, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    temporary = tmp_path / "tmp"
    temporary.mkdir()
    monkeypatch.setattr(run.tempfile, "tempdir", str(temporary))
    monkeypatch.setenv("TMPDIR", str(temporary))  # where the process would put them itself
    monkeypatch.setattr(run, "_LOOK_SECONDS", 4)
    api.status = 503  # DET keeps trying
    assert "didn't answer within 4 seconds" in scout.error("scout_preview")
    assert api.asked and not list(temporary.iterdir())


GOOD, WRONG = "made-up-good-51c8", "made-up-wrong-77fe"


@pytest.fixture
def key_page(scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The addresses of the pages for the key of a website that only accepts GOOD."""
    opened: list[str] = []

    async def browser(url: str, _seconds: float) -> bool:
        opened.append(url)
        return True

    monkeypatch.setattr(secrets_page, "open_browser", browser)
    monkeypatch.setattr(secrets_page, "_pages", {})
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)
    monkeypatch.delenv("ACME_API_KEY")
    api.wants = {"Authorization": f"Bearer {GOOD}"}
    return opened


def _type(url: str, key: str, action: str = "save") -> tuple[int, str]:
    status, text, _ = _send(url, "POST", urlencode({"action": action, "key": key}))
    assert GOOD not in text and WRONG not in text
    return status, text


def _kept(scout: Scout) -> str:
    file = scout.root / ".env.secrets"
    return file.read_text() if file.exists() else ""


def test_a_key_is_checked_before_it_replaces_another(
    scout: Scout, api: Api, key_page: list[str], capfd: pytest.CaptureFixture[str]
) -> None:
    told = [scout.ok("scout_connect_secret")]
    assert f"sends a new key to {api.site} once" in told[0]["next_step"] and not api.asked
    page = _send(key_page[0])[1]
    assert f"Check with {api.site} and save it" in page and "private address" in page
    status, text = _type(key_page[0], WRONG)
    assert status == 400 and "accept this key (HTTP 401)" in text and "without a check" in text
    assert api.keys == [f"Bearer {WRONG}"] and _kept(scout) == "" and not confirm._allowed
    told.append(scout.ok("scout_status"))
    assert "check of the new key failed" in told[-1]["key_page"]

    assert _type(key_page[0], GOOD)[0] == 200 and GOOD in _kept(scout)
    told.append(scout.ok("scout_status"))
    assert "refuse it" in told[-1]["key_page"]
    told.append(scout.ok("scout_inspect"))  # the page was the yes
    assert scout.questions == [] and api.keys[1:] == [f"Bearer {GOOD}"] * 2

    scout.ok("scout_connect_secret")
    assert _type(key_page[1], WRONG)[0] == 400
    assert _type(key_page[1], "", "cancel")[0] == 200
    assert GOOD in _kept(scout) and WRONG not in _kept(scout)
    out = capfd.readouterr()
    files = b"".join(v for k, v in scout.files().items() if not k.endswith(".env.secrets"))
    everything = f"{json.dumps(told)}{out.out}{out.err}{files!r}"
    assert GOOD not in everything and WRONG not in everything


def test_a_key_can_be_saved_although_its_check_failed(
    scout: Scout, api: Api, key_page: list[str]
) -> None:
    api.status = 503
    api.wants = {}
    scout.ok("scout_connect_secret")
    assert _type(key_page[0], "", "anyway")[0] == 400  # there is none yet
    status, text = _type(key_page[0], GOOD)
    assert status == 400 and "tell whether the key works" in text and "HTTP 503" in text
    assert _type(key_page[0], "", "anyway")[0] == 200
    assert GOOD in _kept(scout) and len(api.asked) == 1
    assert "refuse" not in scout.ok("scout_status")["key_page"]
    assert (scout.root, "ACME_API_KEY", api.site) in confirm._allowed


def test_a_key_that_was_never_sent_is_asked_about(
    scout: Scout, api: Api, key_page: list[str]
) -> None:
    scout.ok("scout_connect_secret")
    _type(key_page[0], WRONG)
    assert _type(key_page[0], GOOD, "anyway")[0] == 200 and GOOD in _kept(scout)
    assert api.keys == [f"Bearer {WRONG}"] and not confirm._allowed


def test_a_key_isnt_sent_to_a_website_the_page_didnt_name(
    scout: Scout, api: Api, other: Api, key_page: list[str]
) -> None:
    scout.ok("scout_connect_secret")
    scout.set(website=f"https://{other.site}")
    status, text = _type(key_page[0], GOOD)
    assert status == 400 and "didn&#x27;t send it" in text
    assert not api.asked and not other.asked and _kept(scout) == ""
    # Saving it is no yes to a website that it was never sent to.
    assert _type(key_page[0], "", "anyway")[0] == 200 and GOOD in _kept(scout)
    assert not confirm._allowed


def test_cancel_stops_a_key_that_is_being_checked(
    scout: Scout, api: Api, key_page: list[str]
) -> None:
    asked, go_on = threading.Event(), threading.Event()

    def slow(_: dict[str, str]) -> Any:
        asked.set()
        go_on.wait(10)
        return []

    api.bodies["/v1/widgets"] = slow
    scout.ok("scout_connect_secret")
    replies: dict[str, tuple[int, str]] = {}

    def press(action: str, key: str) -> None:
        replies[action] = _type(key_page[0], key, action)

    clicks = [threading.Thread(target=press, args=a) for a in (("save", GOOD), ("cancel", ""))]
    clicks[0].start()
    assert asked.wait(30)
    clicks[1].start()
    for click in clicks:  # without waiting for the website
        click.join(8)
        assert not click.is_alive()
    go_on.set()
    assert "nothing was changed" in replies["cancel"][1] and _kept(scout) == ""
    assert "cancelled" in scout.ok("scout_status")["key_page"] and not confirm._allowed


def test_a_key_isnt_sent_after_cancel(
    scout: Scout, api: Api, key_page: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancel is pressed before the request, while Scout still plans it."""
    scout.ok("scout_connect_secret")
    planning, real = threading.Event(), look.plan_check

    async def slow(*given: Any) -> Any:
        planning.set()
        await anyio.sleep(3)
        return await real(*given)

    monkeypatch.setattr(look, "plan_check", slow)
    save = threading.Thread(target=_type, args=(key_page[0], GOOD))
    save.start()
    assert planning.wait(10)
    assert "nothing was changed" in _type(key_page[0], "", "cancel")[1]
    save.join(10)
    assert not save.is_alive() and not api.asked and _kept(scout) == ""


def test_a_no_counts_although_a_new_key_was_saved_meanwhile(scout: Scout, api: Api) -> None:
    """The key's page is a yes, but the person then declines the question from before."""
    session = Session(resolve_workspace(), SOURCE)
    scout.answer = NO

    class Replaced(list[str]):
        def append(self, question: str) -> None:
            super().append(question)
            confirm.forget_key(session, "ACME_API_KEY")
            confirm.allow_key(session, "ACME_API_KEY", api.site)

    scout.questions = Replaced()
    assert "wasn't sent" in scout.ok("scout_inspect")["message"] and not api.asked


def test_a_redirect_doesnt_get_the_key(
    scout: Scout, api: Api, other: Api, key_page: list[str]
) -> None:
    api.moved_to, api.wants = other.site, {}
    scout.ok("scout_connect_secret")
    assert _type(key_page[0], GOOD)[0] == 400 and not other.asked and _kept(scout) == ""


def test_no_check_for_a_source_with_its_own_code(
    scout: Scout, api: Api, key_page: list[str]
) -> None:
    plugin = scout.root / "src/det/sources/acme/widgets.py"
    if not plugin.exists():
        plugin = next(scout.root.rglob("widgets.py"))
    plugin.write_text(plugin.read_text() + "\nprint('own code')\n")
    scout.ok("scout_connect_secret")
    page = _send(key_page[0])[1]
    assert "Check with" not in page and "asks you before" in page
    assert _type(key_page[0], GOOD)[0] == 200 and not api.asked and GOOD in _kept(scout)


def test_the_saved_key_isnt_read_to_replace_it(
    scout: Scout, api: Api, key_page: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Mac would ask the person about it, for no reason they could see."""
    scout.ok("scout_connect_secret")
    assert _type(key_page[0], GOOD)[0] == 200

    def read(*_: Any, **__: Any) -> None:
        raise AssertionError("read the saved key")

    monkeypatch.setattr(run, "_credential", read)
    scout.ok("scout_connect_secret")
    assert f"Check with {api.site} and replace it" in _send(key_page[1])[1]
    assert _type(key_page[1], WRONG)[0] == 400 and _type(key_page[1], GOOD)[0] == 200


def test_a_look_reads_the_key_once_and_only_after_the_yes(
    scout: Scout, api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each read is a pop-up on a Mac."""
    reads: list[int] = []
    real = run._credential

    def read(*given: Any) -> dict[str, str]:
        reads.append(len(scout.questions))
        return real(*given)

    monkeypatch.setattr(run, "_credential", read)
    scout.answer = NO
    scout.ok("scout_inspect")
    assert reads == [] and not api.asked
    scout.answer = YES
    scout.ok("scout_inspect")
    scout.ok("scout_inspect")
    assert reads == [2, 2] and len(api.asked) == 2


def test_a_refused_key_doesnt_take_back_the_yes_to_the_saved_one(
    scout: Scout, api: Api, key_page: list[str]
) -> None:
    scout.ok("scout_connect_secret")
    _type(key_page[0], GOOD)
    scout.ok("scout_connect_secret")
    _type(key_page[1], WRONG)
    _type(key_page[1], "", "cancel")
    scout.ok("scout_inspect")
    assert scout.questions == [] and api.keys[-1] == f"Bearer {GOOD}"
