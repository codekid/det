"""A one-time page in the person's own browser where they enter, replace or remove a key.

The key goes from the page to the key store and nowhere else: no answer, error, log or journal
entry holds it, and the page never shows it again. It can be sent to its website once before it is
saved, so that a wrong key doesn't replace a good one. Always this page, also in clients with forms:
an answer in a form passes through the client. As with ``page``, the model must never get the
address.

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
<button name="action" value="save">{save}</button>{more}
<button name="action" value="cancel" formnovalidate>Cancel</button></form>
<small>DET Scout opened this page because your AI app asked for it. The key goes to {store}
and not to the AI. The page works once, for {minutes} minutes.</small>"""
_ANYWAY = '<button name="action" value="anyway" formnovalidate>Save it without a check</button>'
_REMOVE = '<button name="action" value="remove" formnovalidate>Remove the saved key</button>'
_SURE = """<h1>Remove the saved key?</h1><p>{details}</p>
<form method="post"><button name="action" value="really_remove">Yes, remove it</button>
<button name="action" value="cancel">No, cancel</button></form>"""
_BACK = "<p>Close this tab and go back to your AI app.</p>"

_ABOUT = {
    "open": "The page for the key is open in the browser, and nothing was saved there yet.",
    "failed": "Scout couldn't change the saved key. The page is still open, so the person can try "
    "again.",
    "refused": "The check of the new key failed, so it wasn't saved. The page is still open and "
    "says why, so the person can try again.",
    "saving": "The key is being checked or saved right now. Call scout_status again in a moment.",
    "saved": "The person saved the key on the page.",
    "gone": "The person saved a key on the page, but it isn't saved any more.",
    "removed": "The person removed the saved key on the page.",
    "cancelled": "The person cancelled on the page, so nothing was changed.",
    "expired": "The page for the key was closed before anyone saved one.",
}
_MAYBE_GONE = (
    "Scout couldn't save the new key, and the one that was saved before may be gone. The person "
    "can enter one on a new page."
)
State = Literal["open", "failed", "refused", "saved", "removed", "cancelled", "expired"]
_OPEN = ("open", "failed", "refused")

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
        save: Callable[[str, bool, bool], None],
        remove: Callable[[], None],
        about_removing: str = "",
        host: str = "",
        check: Callable[[str, threading.Event], tuple[bool, str | None]] | None = None,
        seconds: float = PAGE_SECONDS,
    ) -> None:
        """*describe* gives the title and the text for a key that *replaces* another, or doesn't.
        *saved_now* looks again whether it would, and *save* is told so, and whether the key was
        sent to *host*. *check* sends it there, and says what went wrong, unless it
        is cancelled meanwhile. None if Scout can't."""
        super().__init__(_Handler, "", seconds, _MAX_BODY)
        self.describe = describe
        self.store = store
        self.minutes = round(seconds / 60)
        self.replaces = replaces
        self.website = host
        self.check = check
        self.tried = ""  # the key that failed its check, so that it can be saved without one
        self.tried_sent = False  # whether the website got it
        self.cancelled = threading.Event()  # pressed, maybe while a key is being checked
        self.form = self.filled_in()
        self.saved_now = saved_now
        self.save = save
        self.remove = remove
        self.about_removing = about_removing
        self.asked_to_remove = False
        self.accepted = False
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
            save=escape(self._button()),
            more=(_ANYWAY if self.tried else "") + (_REMOVE if self.replaces else ""),
            minutes=self.minutes,
            problem=shown,
        )

    def _button(self) -> str:
        does = "replace" if self.replaces else "save"
        if self.check:
            return f"Check with {self.website} and {does} it"
        return f"{does.capitalize()} the key"

    def replaces_after_all(self) -> bool:
        """Whether a key was saved under this name since the page was opened."""
        if self.replaces or not self.saved_now():
            return False
        self.replaces = True
        self.form = self.filled_in()
        return True

    @property
    def takes_a_key(self) -> bool:
        return self.state in _OPEN and time.monotonic() < self.deadline

    def close(self) -> None:
        """Take no key any more. Waits for one that is being saved."""
        with self.lock:
            if self.state in _OPEN:
                self.state = "expired"
            self.tried = ""
        self.answered.set()


class _Handler(PageHandler):
    server: KeyPage

    def do_GET(self) -> None:
        self.server.seen = True
        super().do_GET()

    def answer(self, given: dict[str, list[str]]) -> None:
        page = self.server
        actions, keys = given.get("action", []), given.get("key", [""])
        action = actions[0] if len(actions) == 1 else ""
        if action not in ("save", "anyway", "remove", "really_remove", "cancel") or len(keys) != 1:
            return self._reply(HTTPStatus.BAD_REQUEST, "<h1>That didn't work</h1>")
        if action == "cancel":  # before waiting: a check can take a while
            page.cancelled.set()
        with page.lock:  # a double click must not save twice
            if page.state == "cancelled" and action == "cancel":
                pass  # it stopped the check
            elif not page.takes_a_key:
                return self._used()
            elif action == "cancel":
                page.state = "cancelled"
            else:
                page.saving = True
                try:
                    if again := self._change(action, keys[0].strip()):
                        return self._reply(*again)
                finally:
                    page.saving = False
            page.tried = ""
        try:
            if page.state == "saved":
                done = "The key is saved"
            elif page.state == "removed":
                done = "The key is removed"
            elif page.maybe_gone:
                done = "Cancelled, but the key that was saved before may be gone"
            else:
                done = "Cancelled, nothing was changed"
            self._reply(HTTPStatus.OK, f"<h1>{done}</h1>{_BACK}")
        finally:
            page.answered.set()

    def _change(self, action: str, key: str) -> tuple[HTTPStatus, str] | None:
        """Save or remove the key. What to show instead if the page has to stay open."""
        page = self.server
        if action in ("remove", "really_remove"):
            return self._remove(sure=action == "really_remove")
        if action == "anyway" and not key:
            key = page.tried
        if problem := what_is_wrong(key):
            return HTTPStatus.BAD_REQUEST, page.filled_in(problem)
        hide_value(key)  # before anything can fail with it
        changes = False
        try:
            if page.replaces_after_all():
                return self._another_key()
            sent = key == page.tried and page.tried_sent
            page.accepted = False
            if action == "save" and page.check:
                page.tried = ""
                sent, problem = page.check(key, page.cancelled)
                if page.cancelled.is_set():
                    page.state = "cancelled"
                    return None
                if problem:
                    page.tried, page.tried_sent, page.state = key, sent, "refused"
                    problem += "" if page.maybe_gone else " Nothing was changed."
                    problem += " Enter a key to try again, or save this one "
                    problem += "without a check."
                    return HTTPStatus.BAD_REQUEST, page.filled_in(problem)
                if page.replaces_after_all():  # the check can take a while
                    return self._another_key()
                page.accepted = True
            changes = page.replaces
            page.save(key, page.replaces, sent)
        except Exception as exc:
            return self._failed(exc, "save", maybe_gone=changes)
        page.state = "saved"
        return None

    def _remove(self, *, sure: bool) -> tuple[HTTPStatus, str] | None:
        page = self.server
        if not page.replaces or (sure and not page.asked_to_remove):
            return HTTPStatus.BAD_REQUEST, "<h1>That didn't work</h1>"
        if not sure:
            page.asked_to_remove = True
            return HTTPStatus.OK, _SURE.format(details=escape(page.about_removing))
        try:
            page.remove()
        except Exception as exc:
            return self._failed(exc, "remove", maybe_gone=True)
        page.state = "removed"
        return None

    def _another_key(self) -> tuple[HTTPStatus, str]:
        problem = "Another key was saved under this name meanwhile. Nothing was changed yet. Enter "
        problem += "yours again to replace it."
        return HTTPStatus.CONFLICT, self.server.filled_in(problem)

    def _failed(self, exc: Exception, what: str, *, maybe_gone: bool) -> tuple[HTTPStatus, str]:
        page = self.server
        page.state = "failed"
        # Not its text, which could hold what a program printed.
        logger.warning(f"scout could not {what} a key", error_type=type(exc).__name__)
        problem = f"Scout couldn't {what} the key. Try again."
        page.maybe_gone = page.maybe_gone or maybe_gone
        if page.maybe_gone:
            problem += " The key that was saved before may be gone."
        return HTTPStatus.INTERNAL_SERVER_ERROR, page.filled_in(problem)

    def _used(self) -> None:
        if self.server.state == "saved":
            what = "The key you entered first is saved. This page works only once."
        elif self.server.state == "removed":
            what = "The key is removed. This page works only once."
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


def busy(root: Path, name: str) -> bool:
    """Whether a key from the last page is being checked or saved, which can take a while."""
    with _pages_lock:
        page = _pages.get((root, name))
    return page is not None and page.saving


def about(root: Path, name: str, is_saved: Callable[[], bool | None] = lambda: None) -> str | None:
    """How the last page for this key went, in this run of Scout.

    *is_saved* tells whether there is a key now: it can also be changed outside Scout.
    """
    with _pages_lock:
        page = _pages.get((root, name))
    if page is None:
        return None
    if page.saving:  # its time may be up meanwhile, and the key is saved all the same
        return _ABOUT["saving"]
    if page.state in _OPEN and not page.takes_a_key:
        return _MAYBE_GONE if page.maybe_gone else _ABOUT["expired"]
    if page.maybe_gone and page.state in ("cancelled", "expired"):
        return _MAYBE_GONE
    if page.state == "saved":
        if is_saved() is False:
            return _ABOUT["gone"]
        if page.accepted:
            return f"{_ABOUT['saved']} {page.website} didn't refuse it."
    if page.state == "removed" and is_saved():
        return None  # another one was saved since
    return _ABOUT[page.state]
