"""Ask a yes-or-no question on a one-time page in the person's own browser.

For clients that can't show a form. The page's address holds a random token and must never
reach the model, which could otherwise answer for the person: no error or log here names it.
``secrets_page`` uses the same kind of page for a key.
"""

from __future__ import annotations

import hmac
import secrets
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from html import escape
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

import anyio
import anyio.to_thread

from det.errors import DetError

# Shorter than Claude Desktop waits for a tool, so the person's yes still has a pull behind it.
WAIT_SECONDS = 120
OPEN_SECONDS = 20
_OPENER = "import sys, webbrowser; sys.exit(not webbrowser.open(sys.stdin.read()))"
_MAX_BODY = 100

_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>DET Scout</title>
<meta name="viewport" content="width=device-width">
<style nonce="{nonce}">
:root {{ color-scheme: light dark; }}
body {{ font: 17px/1.6 system-ui, sans-serif;
  max-width: 36rem; margin: 12vh auto; padding: 0 1.5rem; }}
h1 {{ font-size: 1.5rem; line-height: 1.3; }}
p {{ white-space: pre-line; overflow-wrap: anywhere; }}
button {{ font: inherit; padding: .6rem 1.4rem; margin: 1rem .6rem 0 0; border-radius: .5rem;
  border: 1px solid #8888; background: none; color: inherit; cursor: pointer; }}
input {{ font: inherit; width: 100%; box-sizing: border-box; padding: .6rem; margin-top: .4rem;
  border-radius: .5rem; border: 1px solid #8888; }}
button[value=yes], button[value=save] {{ background: #1f5fd0; border-color: #1f5fd0; color: #fff; }}
small {{ display: block; margin-top: 2rem; opacity: .7; }}
</style></head><body>{body}</body></html>"""

_FORM = """<h1>{title}</h1><p>{details}</p>
<form method="post"><button name="answer" value="yes">{yes}</button>
<button name="answer" value="no">No, cancel</button></form>
<small>DET Scout opened this page because your AI app asked for it.
It works for {minutes} minutes.</small>"""


class OneTimePage(ThreadingHTTPServer):
    """A page at a random address that only this computer can open."""

    daemon_threads = True

    def __init__(
        self, handler: type[PageHandler], form: str, wait_seconds: float, max_body: int
    ) -> None:
        super().__init__(("127.0.0.1", 0), handler)
        self.form = form
        self.max_body = max_body
        self.host = f"127.0.0.1:{self.server_port}"
        self.path = f"/{secrets.token_urlsafe(32)}"
        self.answered = threading.Event()
        self.deadline = time.monotonic() + wait_seconds
        self.lock = threading.Lock()

    @property
    def url(self) -> str:
        """Never for the model or a log."""
        return f"http://{self.host}{self.path}"

    def handle_error(self, request: object, client_address: object) -> None:
        """Say nothing: a browser may drop a connection, and a traceback could show the path."""


class _Question(OneTimePage):
    def __init__(self, form: str, wait_seconds: float) -> None:
        super().__init__(_Handler, form, wait_seconds, _MAX_BODY)
        self.answer: bool | None = None

    def give_answer(self, answer: bool) -> bool | None:
        """The answer that counts: the first one, or None if it came too late."""
        with self.lock:
            if self.answer is None and time.monotonic() < self.deadline:
                self.answer = answer
            return self.answer

    def close_question(self) -> bool | None:
        """Take no more answers. A connection the browser already holds outlives the server."""
        with self.lock:
            self.deadline = float("-inf")
            return self.answer


class PageHandler(BaseHTTPRequestHandler):
    server: OneTimePage
    timeout = 10

    def do_GET(self) -> None:
        if self._allowed():
            self._reply(HTTPStatus.OK, self.server.form)

    def do_POST(self) -> None:
        if not self._allowed():
            return
        # A browser says which page sent the form; another site's must not count.
        size = self.headers.get("Content-Length", "")
        if self.headers.get("Origin") != f"http://{self.server.host}" or not (
            size.isdecimal() and int(size) <= self.server.max_body
        ):
            return self._reply(HTTPStatus.BAD_REQUEST, "<h1>That didn't work</h1>")
        self.answer(parse_qs(self.rfile.read(int(size)).decode(errors="replace")))

    def answer(self, given: dict[str, list[str]]) -> None:
        """Take what the person sent, and reply."""
        raise NotImplementedError

    def _allowed(self) -> bool:
        # The Host check stops a website that points its own name at this computer.
        if self.headers.get("Host") == self.server.host and hmac.compare_digest(
            self.path.encode(), self.server.path.encode()
        ):
            return True
        self._reply(HTTPStatus.NOT_FOUND, "<h1>Not found</h1>")
        return False

    def _reply(self, status: HTTPStatus, body: str) -> None:
        nonce = secrets.token_urlsafe(16)
        page = _PAGE.format(nonce=nonce, body=body).encode()
        self.send_response(status)
        for name, value in {
            "Content-Type": "text/html; charset=utf-8",
            "Content-Length": str(len(page)),
            "Cache-Control": "no-store",
            "Content-Security-Policy": f"default-src 'none'; style-src 'nonce-{nonce}'; "
            "form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
            "Referrer-Policy": "same-origin",
            "X-Content-Type-Options": "nosniff",
        }.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(page)

    def log_message(self, format: str, *args: object) -> None:
        """Say nothing: the default writes the path to stderr, which clients keep as a log."""


class _Handler(PageHandler):
    server: _Question

    def answer(self, given: dict[str, list[str]]) -> None:
        answer = given.get("answer")
        if answer not in (["yes"], ["no"]):
            return self._reply(HTTPStatus.BAD_REQUEST, "<h1>That didn't work</h1>")
        counted = self.server.give_answer(answer == ["yes"])
        if counted is None:
            return self._reply(
                HTTPStatus.GONE, "<h1>This page has expired</h1><p>Your answer wasn't used.</p>"
            )
        if counted != (answer == ["yes"]):
            first = "Yes" if counted else "No"
            return self._reply(
                HTTPStatus.CONFLICT,
                "<h1>This was already answered</h1>"
                f"<p>Scout is using the first answer: {first}.</p>",
            )
        done = "Thanks, your answer was sent" if counted else "Cancelled"
        try:
            self._reply(
                HTTPStatus.OK, f"<h1>{done}</h1><p>Close this tab and go back to your AI app.</p>"
            )
        finally:
            self.server.answered.set()


async def ask_in_browser(question: str, *, yes: str, wait_seconds: float = WAIT_SECONDS) -> bool:
    """Open *question* in the browser and wait for the answer. Its first line is the heading."""
    title, _, details = question.partition("\n")
    form = _FORM.format(
        title=escape(title),
        details=escape(details.strip()),
        yes=escape(yes),
        minutes=round(wait_seconds / 60),
    )
    with _serve(form, wait_seconds) as server:
        opened = await open_browser(server.url, min(OPEN_SECONDS, wait_seconds))
        if opened or server.answered.is_set():
            left = max(0, server.deadline - time.monotonic())
            await anyio.to_thread.run_sync(server.answered.wait, left, abandon_on_cancel=True)
        answer = server.close_question()
    if answer is not None:  # counts even if the opener never finished: the person saw the page
        return answer
    if not opened:
        raise DetError(
            "Scout couldn't open a page in your browser to ask you, so nothing was done.",
            code="scout_confirm_unsupported",
        )
    raise DetError(
        "Nobody answered on the page Scout opened in the browser, so nothing was done. "
        "Try again to get a new page.",
        code="scout_confirm_timeout",
    )


async def open_browser(url: str, seconds: float) -> bool:
    """Open *url* in the browser, from a process that can't touch this one's streams.

    An opener that fails may print the address, and stderr is the client's log. A text
    browser would read the MCP messages on stdin. The address goes in on stdin because
    other programs can see a process's arguments.
    """
    with anyio.move_on_after(seconds):
        try:
            done = await anyio.run_process(
                [sys.executable, "-I", "-c", _OPENER],
                input=url.encode(),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        except OSError:
            return False
        return done.returncode == 0
    return False


@contextmanager
def _serve(form: str, wait_seconds: float) -> Iterator[_Question]:
    with _Question(form, wait_seconds) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.close_question()
            server.answered.set()  # ends the wait if the pull was cancelled
            server.shutdown()
