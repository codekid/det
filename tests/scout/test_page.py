"""The one-time browser page, for clients without forms."""

from __future__ import annotations

import http.client
import threading
import time
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlsplit

import anyio
import anyio.to_thread
import pytest

from det.errors import DetError
from det.scout import page
from det.scout.page import ask_in_browser

QUESTION = "Pull <b>acme</b>?\n\nWebsite: api.acme.com"


def _ask(
    monkeypatch: pytest.MonkeyPatch, person: Callable[[str], object], wait: float = 10
) -> bool:
    """Ask, with *person* given the page's address as the browser would be."""
    errors: list[BaseException] = []

    def browse(url: str) -> None:
        try:
            person(url)
        except BaseException as exc:  # noqa: BLE001 - reported by the test itself
            errors.append(exc)

    thread: list[threading.Thread] = []

    async def opened(url: str, _seconds: float) -> bool:
        thread.append(threading.Thread(target=browse, args=(url,)))
        thread[0].start()
        return True

    monkeypatch.setattr(page, "open_browser", opened)

    async def main() -> bool:
        return await ask_in_browser(QUESTION, yes="Yes, pull", wait_seconds=wait)

    try:
        return anyio.run(main)
    finally:
        thread[0].join(5)
        assert not errors, errors


def _send(
    url: str, method: str = "GET", body: str = "", path: str | None = None, **headers: str
) -> tuple[int, str, http.client.HTTPMessage]:
    parts = urlsplit(url)
    connection = http.client.HTTPConnection(parts.netloc, timeout=5)
    sent = {"Origin": f"http://{parts.netloc}"} if method == "POST" else {}
    connection.request(method, path or parts.path, body or None, sent | headers)
    reply = connection.getresponse()
    return reply.status, reply.read().decode(), reply.headers


@pytest.mark.parametrize("answer", ["yes", "no"])
def test_the_button_is_the_answer(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    def person(url: str) -> None:
        status, text, headers = _send(url)
        assert status == 200 and "Pull &lt;b&gt;acme&lt;/b&gt;?" in text and "api.acme.com" in text
        assert headers["Cache-Control"] == "no-store"
        assert "frame-ancestors 'none'" in headers["Content-Security-Policy"]
        assert _send(url, "POST", f"answer={answer}")[0] == 200

    assert _ask(monkeypatch, person) is (answer == "yes")


def test_only_the_page_itself_can_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    def person(url: str) -> None:
        assert _send(url, path="/")[0] == 404
        assert _send(url, "POST", "answer=yes", path="/guess")[0] == 404
        assert _send(url, Host="evil.example")[0] == 404
        assert _send(url, "POST", "answer=yes", Origin="https://evil.example")[0] == 400
        assert _send(url, "POST", "answer=yes", Origin="null")[0] == 400
        assert _send(url, "POST", "answer=maybe")[0] == 400
        assert _send(url, "POST", "answer=yes&answer=no")[0] == 400
        assert _send(url, "POST", "answer=yes" + "&" * 200)[0] == 400
        assert _send(url)[0] == 200  # opening the page is not an answer
        _send(url, "POST", "answer=no")

    assert _ask(monkeypatch, person) is False


def test_the_page_is_gone_afterwards(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def person(url: str) -> None:
        seen.append(url)
        _send(url, "POST", "answer=yes")

    assert _ask(monkeypatch, person)
    with pytest.raises(OSError):
        _send(seen[0], "POST", "answer=yes")


def test_no_answer_is_not_a_yes(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    seen: list[str] = []

    def person(url: str) -> None:
        seen.append(urlsplit(url).path[1:])
        _send(url)

    with pytest.raises(DetError) as err:
        _ask(monkeypatch, person, wait=0.5)
    assert err.value.code == "scout_confirm_timeout"
    # The model reads errors, and could read the client's log.
    out = capfd.readouterr()
    assert seen[0] not in f"{err.value} {err.value.details} {out.out} {out.err}"


def test_an_answer_that_comes_too_late_is_not_thanked(monkeypatch: pytest.MonkeyPatch) -> None:
    """A browser keeps spare connections, which stay open after the page has closed."""
    replies: list[tuple[int, str]] = []

    def person(url: str) -> None:
        parts = urlsplit(url)
        connection = http.client.HTTPConnection(parts.netloc, timeout=5)
        connection.connect()
        time.sleep(1)
        connection.request("POST", parts.path, "answer=yes", {"Origin": f"http://{parts.netloc}"})
        reply = connection.getresponse()
        replies.append((reply.status, reply.read().decode()))

    with pytest.raises(DetError, match="Nobody answered"):
        _ask(monkeypatch, person, wait=0.3)
    assert replies[0][0] == 410 and "expired" in replies[0][1]


def test_time_runs_out_even_if_scout_is_slow_to_close_the_page() -> None:
    with page._serve("", 0) as server:
        status, text, _ = _send(f"http://{server.host}{server.path}", "POST", "answer=yes")
        assert status == 410 and "expired" in text and server.answer is None


@pytest.mark.parametrize(("first", "second"), [("yes", "no"), ("no", "yes")])
def test_a_second_different_answer_is_told_it_does_not_count(first: str, second: str) -> None:
    with page._serve("", 10) as server:
        url = f"http://{server.host}{server.path}"
        assert _send(url, "POST", f"answer={first}")[0] == 200
        assert _send(url, "POST", f"answer={first}")[0] == 200  # a double click
        status, text, _ = _send(url, "POST", f"answer={second}")
        assert status == 409 and f"first answer: {first.title()}" in text
        assert server.answer is (first == "yes")


@pytest.mark.parametrize("answer", ["yes", "no"])
def test_an_answer_counts_even_if_the_opener_never_finished(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    async def slow(url: str, _seconds: float) -> bool:
        await anyio.to_thread.run_sync(_send, url, "POST", f"answer={answer}")
        return False

    monkeypatch.setattr(page, "open_browser", slow)
    assert anyio.run(lambda: ask_in_browser(QUESTION, yes="Yes")) is (answer == "yes")


def _browser(monkeypatch: pytest.MonkeyPatch, folder: Path, script: str) -> None:
    """Make *script* the browser. If it fails, Python would open a real one instead."""
    program = folder / "browser"
    program.write_text(f"#!/bin/sh\n{script}\n")
    program.chmod(0o755)
    monkeypatch.setenv("BROWSER", f"{program} %s")


def test_what_the_browser_prints_stays_out_of_the_log(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    _browser(monkeypatch, tmp_path, f'echo "$1" | tee "{tmp_path}/seen" >&2; echo "$1"')
    with pytest.raises(DetError) as err:
        anyio.run(lambda: ask_in_browser(QUESTION, yes="Yes", wait_seconds=3))
    assert err.value.code == "scout_confirm_timeout"
    assert (tmp_path / "seen").read_text().startswith("http://127.0.0.1:")
    out = capfd.readouterr()
    assert "127.0.0.1" not in f"{err.value} {err.value.details} {out.out} {out.err}"


def test_a_browser_that_never_returns_does_not_hang(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Such as a text browser, which runs until the person quits it."""
    _browser(monkeypatch, tmp_path, "exec sleep 8")
    start = time.monotonic()
    with pytest.raises(DetError) as err:
        anyio.run(lambda: ask_in_browser(QUESTION, yes="Yes", wait_seconds=1))
    assert err.value.code == "scout_confirm_unsupported" and time.monotonic() - start < 5


def test_cancelling_closes_the_page_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    async def opened(url: str, _seconds: float) -> bool:
        seen.append(url)
        return True

    monkeypatch.setattr(page, "open_browser", opened)

    async def main() -> None:
        with anyio.move_on_after(0.3):
            await ask_in_browser(QUESTION, yes="Yes")

    start = time.monotonic()
    anyio.run(main)
    assert time.monotonic() - start < 5
    with pytest.raises(OSError):
        _send(seen[0])
