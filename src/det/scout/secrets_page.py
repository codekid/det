"""A one-time page in the person's own browser where they enter a key.

The key goes from the page to the key store and nowhere else: no answer, error, log or journal
entry holds it, and the page never shows it again. Always this page, also in clients with forms: an
answer in a form passes through the client. As with ``page``, the model must never get the address.

The page outlives the tool call that opened it, because getting a key can take longer than a client
waits. ``about`` says how it went.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from html import escape
from http import HTTPStatus
from pathlib import Path
from typing import Literal

import anyio.to_thread

from det.errors import DetError
from det.logging import get_logger
from det.runtime.secrets import KEYCHAIN_MAX_LEN
from det.scout.page import OPEN_SECONDS, OneTimePage, PageHandler, open_browser
from det.scout.secret_names import MIN_LEN, hide_value

logger = get_logger(__name__)

PAGE_SECONDS = 10 * 60
_MAX_BODY = 20_000  # each character can take several once it is sent

_FORM = """<h1>{title}</h1><p>{details}</p>{problem}
<form method="post" autocomplete="off"><label>Key
<input type="password" name="key" required autofocus autocomplete="off" spellcheck="false"></label>
<button name="action" value="save">{save}</button>
<button name="action" value="cancel" formnovalidate>Cancel</button></form>
<small>DET Scout opened this page because your AI app asked for it. The key goes to {store}
and not to the AI. The page works once, for {minutes} minutes.</small>"""
_BACK = "<p>Close this tab and go back to your AI app.</p>"

_ABOUT = {
    "open": "The page for the key is open in the browser, and nothing was saved there yet.",
    "failed": "Scout couldn't save the key. The page is still open, so the person can try again.",
    "saving": "The key is being saved right now. Call scout_status again in a moment.",
    "saved": "The person saved the key on the page.",
    "cancelled": "The person cancelled on the page, so nothing was changed.",
    "expired": "The page for the key was closed before anyone saved one.",
}
_MAYBE_GONE = (
    "Scout couldn't save the new key, and the one that was saved before may be gone. The person "
    "can enter one on a new page."
)
State = Literal["open", "failed", "saved", "cancelled", "expired"]

_pages: dict[tuple[Path, str], KeyPage] = {}
_pages_lock = threading.Lock()


class KeyPage(OneTimePage):
    def __init__(
        self,
        *,
        describe: Callable[[bool], tuple[str, str]],
        store: str,
        replaces: bool,
        saved_now: Callable[[], bool],
        save: Callable[[str, bool], None],
        seconds: float = PAGE_SECONDS,
    ) -> None:
        """*describe* gives the title and the text for a key that *replaces* another, or doesn't.
        *saved_now* looks again whether it would, and *save* is told so."""
        super().__init__(_Handler, "", seconds, _MAX_BODY)
        self.describe = describe
        self.store = store
        self.minutes = round(seconds / 60)
        self.replaces = replaces
        self.form = self.filled_in()
        self.saved_now = saved_now
        self.save = save
        self.state: State = "open"
        self.maybe_gone = False  # the key from before, after a save that failed
        self.saving = False
        self.seen = False

    def filled_in(self, problem: str = "") -> str:
        title, details = self.describe(self.replaces)
        shown = f'<p role="alert"><strong>{escape(problem)}</strong></p>' if problem else ""
        return _FORM.format(
            title=escape(title),
            details=escape(details),
            store=escape(self.store),
            save="Replace the key" if self.replaces else "Save the key",
            minutes=self.minutes,
            problem=shown,
        )

    def replaces_after_all(self) -> bool:
        """Whether a key was saved under this name since the page was opened."""
        if self.replaces or not self.saved_now():
            return False
        self.replaces = True
        self.form = self.filled_in()
        return True

    @property
    def takes_a_key(self) -> bool:
        return self.state in ("open", "failed") and time.monotonic() < self.deadline

    def close(self) -> None:
        """Take no key any more. Waits for one that is being saved."""
        with self.lock:
            if self.state in ("open", "failed"):
                self.state = "expired"
        self.answered.set()


class _Handler(PageHandler):
    server: KeyPage

    def do_GET(self) -> None:
        self.server.seen = True
        super().do_GET()

    def answer(self, given: dict[str, list[str]]) -> None:
        page = self.server
        action, keys = given.get("action"), given.get("key", [""])
        if action not in (["save"], ["cancel"]) or len(keys) != 1:
            return self._reply(HTTPStatus.BAD_REQUEST, "<h1>That didn't work</h1>")
        key = keys[0].strip()
        with page.lock:  # a double click must not save twice
            if not page.takes_a_key:
                return self._used()
            if action == ["cancel"]:
                page.state = "cancelled"
            elif problem := what_is_wrong(key):
                return self._reply(HTTPStatus.BAD_REQUEST, page.filled_in(problem))
            else:
                hide_value(key)  # before anything can fail with it
                changes = False
                page.saving = True
                try:
                    if page.replaces_after_all():
                        problem = "Another key was saved under this name meanwhile. Nothing was "
                        problem += "changed yet. Enter yours again to replace it."
                        return self._reply(HTTPStatus.CONFLICT, page.filled_in(problem))
                    changes = page.replaces
                    page.save(key, page.replaces)
                except Exception as exc:
                    page.state = "failed"
                    # Not its text, which could hold what a program printed.
                    logger.warning("scout could not save a key", error_type=type(exc).__name__)
                    problem = "Scout couldn't save the key. Try again."
                    if changes:
                        page.maybe_gone = True
                    if page.maybe_gone:
                        problem += " The key that was saved before may be gone."
                    return self._reply(HTTPStatus.INTERNAL_SERVER_ERROR, page.filled_in(problem))
                else:
                    page.state = "saved"
                finally:
                    page.saving = False
        try:
            if page.state == "saved":
                done = "The key is saved"
            elif page.maybe_gone:
                done = "Cancelled, but the key that was saved before may be gone"
            else:
                done = "Cancelled, nothing was changed"
            self._reply(HTTPStatus.OK, f"<h1>{done}</h1>{_BACK}")
        finally:
            page.answered.set()

    def _used(self) -> None:
        if self.server.state == "saved":
            what = "The key you entered first is saved. This page works only once."
        else:
            what = "Nothing was saved here. Ask for a new page in your AI app."
            if self.server.maybe_gone:
                what += " The key that was saved before may be gone."
        self._reply(HTTPStatus.GONE, f"<h1>This page is closed</h1><p>{what}</p>")


def what_is_wrong(key: str) -> str | None:
    """Why *key* can't be saved, without repeating it. It is sent as ``Authorization: Bearer``."""
    if len(key) < MIN_LEN:
        return "Enter the whole key."
    if len(key) > KEYCHAIN_MAX_LEN:
        return "That is too long for a key. Scout can't use a file or a certificate."
    if key.lower().startswith("bearer "):
        return "Leave out the word Bearer, and enter only what comes after it."
    if key[0] in "{[":
        return "Enter only the key itself, not the whole text around it."
    if not key.isascii() or not key.isprintable() or " " in key:
        return "A key has no spaces or special letters in it. Copy it again."
    return None


def close_earlier(root: Path, name: str) -> None:
    """Close the last page for this key. Can take a while if it is saving one."""
    with _pages_lock:
        page = _pages.get((root, name))
    if page is not None:
        page.close()


async def open_page(root: Path, name: str, page: KeyPage) -> None:
    """Show *page* in the browser, and keep it open after this returns.

    An earlier page for the same key stops working.
    """
    with _pages_lock:
        earlier, _pages[root, name] = _pages.get((root, name)), page
    if earlier is not None:
        await anyio.to_thread.run_sync(earlier.close)
    threading.Thread(target=_serve, args=(page,), daemon=True).start()
    opened = False
    try:
        opened = await open_browser(page.url, OPEN_SECONDS)
    finally:
        # The person may have seen it even if the opener never finished.
        if not opened and not page.seen:
            page.answered.set()
    if not opened and not page.seen:
        raise DetError(
            "Scout couldn't open a page in the browser, so no key was saved.",
            code="scout_page_not_opened",
        )


def _serve(page: KeyPage) -> None:
    with page:
        threading.Thread(target=page.serve_forever, args=(0.05,), daemon=True).start()
        page.answered.wait(max(0, page.deadline - time.monotonic()))
        page.close()
        page.shutdown()


def about(root: Path, name: str) -> str | None:
    """How the last page for this key went, in this run of Scout."""
    with _pages_lock:
        page = _pages.get((root, name))
    if page is None:
        return None
    if page.saving:  # its time may be up meanwhile, and the key is saved all the same
        return _ABOUT["saving"]
    if page.state in ("open", "failed") and not page.takes_a_key:
        return _MAYBE_GONE if page.maybe_gone else _ABOUT["expired"]
    if page.maybe_gone and page.state in ("cancelled", "expired"):
        return _MAYBE_GONE
    return _ABOUT[page.state]
