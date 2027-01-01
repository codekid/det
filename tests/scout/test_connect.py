"""scout_connect_secret: the page where a person enters a key, through a real MCP client."""

# ruff: noqa: F811 - fixtures from another file

from __future__ import annotations

import http.client
import json
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlencode, urlsplit

import anyio
import pytest

pytest.importorskip("mcp")
from test_page import _send
from test_setup_tools import SOURCE, Scout, scout, started  # noqa: F401

from det.runtime.secrets import SecretError
from det.scout import confirm, connect, secrets_page
from det.scout.journal import Journal
from det.scout.session import Session
from det.scout.workspace import resolve_workspace

TYPED = "made-up-key-7d1e"
OTHER = "made-up-key-90ab"


@pytest.fixture
def pages(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The address of each page, as the browser got it."""
    seen: list[str] = []

    async def opened(url: str, _seconds: float) -> bool:
        seen.append(url)
        return True

    monkeypatch.setattr(secrets_page, "open_browser", opened)
    monkeypatch.setattr(secrets_page, "_pages", {})
    return seen


@pytest.fixture
def ready(started: Scout, monkeypatch: pytest.MonkeyPatch) -> Scout:
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)
    monkeypatch.setattr(confirm, "_allowed", set())
    monkeypatch.setattr(connect, "plan_check", _no_check)
    started.set(website="https://api.acme.com", path="/v1", key_name="ACME_API_KEY")
    return started


async def _no_check(*_: Any) -> None:
    """No request to a website that doesn't exist. test_look.py checks keys with a real one."""


def _open(scout: Scout) -> dict[str, Any]:
    return scout.ok("scout_connect_secret", source=SOURCE)


def _status(scout: Scout) -> dict[str, Any]:
    return scout.ok("scout_status", source=SOURCE)


def _press(url: str, action: str = "save", key: str = "", **headers: str) -> tuple[int, str]:
    status, text, _ = _send(url, "POST", urlencode({"action": action, "key": key}), **headers)
    assert not key or key not in text
    return status, text


def _saved(scout: Scout) -> str:
    file = scout.root / ".env.secrets"
    return file.read_text() if file.exists() else ""


def _gone(url: str) -> None:
    for _ in range(100):
        try:
            _send(url)
        except (OSError, http.client.HTTPException):
            return
        time.sleep(0.05)
    raise AssertionError("the page is still there")


def test_enter_a_key_and_then_replace_it(
    ready: Scout, pages: list[str], capfd: pytest.CaptureFixture[str]
) -> None:
    told = [_open(ready)]
    status, text, headers = _send(pages[0])
    assert status == 200 and "Enter your key for api.acme.com" in text
    assert SOURCE in text and "ACME_API_KEY" in text and ".env.secrets" in text
    assert 'type="password"' in text and "already saved" not in text
    assert headers["Cache-Control"] == "no-store"
    told.append(_status(ready))
    assert "is open" in told[-1]["key_page"] and not told[-1]["steps"][1]["done"]

    assert _press(pages[0], key=f" {TYPED}\n")[0] == 200
    _gone(pages[0])
    told.append(_status(ready))
    assert told[-1]["steps"][1]["done"] and "saved the key" in told[-1]["key_page"]
    assert f"ACME_API_KEY='{TYPED}'" in _saved(ready)

    told.append(_open(ready))
    assert "replace or remove the saved key" in told[-1]["message"]
    text = _send(pages[1])[1]
    assert "already saved under this name" in text and TYPED not in text
    assert _press(pages[1], key=OTHER)[0] == 200
    assert OTHER in _saved(ready) and TYPED not in _saved(ready)
    told.append(_status(ready))

    entries = Journal(Session(resolve_workspace(), SOURCE)).entries()
    keys = [e.summary for e in entries if e.kind == "connect"]
    assert keys == ["Saved the key ACME_API_KEY", "Replaced the key ACME_API_KEY"]
    # Neither the key nor the address, which the AI could use to answer for the person.
    out = capfd.readouterr()
    files = "".join(
        p.read_text(errors="replace")
        for p in ready.root.rglob("*")
        if p.is_file() and p.name != ".env.secrets"
    )
    everything = f"{json.dumps(told)}{out.out}{out.err}{files}"
    for secret in (TYPED, OTHER, *(urlsplit(url).path[1:] for url in pages), "127.0.0.1"):
        assert secret not in everything


@pytest.mark.parametrize(
    ("key", "says"),
    [
        ("", "whole key"),
        ("abc", "whole key"),
        ("k" * 1501, "too long"),
        ("Bearer made-up-key", "word Bearer"),
        ('{"token": "made-up"}', "only the key itself"),
        ("made up key", "no spaces"),
        ("made-up-k\u00e9y", "no spaces"),
        ("made-up\nkey", "no spaces"),
    ],
)
def test_a_wrong_key_can_be_corrected(ready: Scout, pages: list[str], key: str, says: str) -> None:
    _open(ready)
    status, text = _press(pages[0], key=key)
    assert status == 400 and says in text and _saved(ready) == ""
    assert _press(pages[0], key=TYPED)[0] == 200 and TYPED in _saved(ready)


def test_only_the_page_itself_can_save(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    body = urlencode({"action": "save", "key": TYPED})
    assert _send(pages[0], "POST", body, path="/guess")[0] == 404
    assert _press(pages[0], key=TYPED, Host="evil.example")[0] == 404
    assert _press(pages[0], key=TYPED, Origin="https://evil.example")[0] == 400
    assert _press(pages[0], action="other", key=TYPED)[0] == 400
    assert _send(pages[0], "POST", f"{body}&key=another-key")[0] == 400
    assert _send(pages[0], "POST", body + "&" * 20_000)[0] == 400
    assert _saved(ready) == ""


def test_cancel(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    status, text = _press(pages[0], "cancel", TYPED)
    assert status == 200 and "nothing was changed" in text and _saved(ready) == ""
    assert "cancelled" in _status(ready)["key_page"]


def test_a_new_page_closes_the_one_before(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    _open(ready)
    _gone(pages[0])
    assert _press(pages[1], key=TYPED)[0] == 200


def _page(save: Callable[[str], None], seconds: float = 10) -> secrets_page.KeyPage:
    return secrets_page.KeyPage(
        describe=lambda _: ("Key", ""),
        store="here",
        replaces=True,
        saved_now=lambda: True,
        save=lambda key, *_: save(key),
        remove=lambda: None,
        seconds=seconds,
    )


def _serving(page: secrets_page.KeyPage) -> None:
    threading.Thread(target=page.serve_forever, args=(0.05,), daemon=True).start()


def test_a_double_click_saves_once() -> None:
    saved: list[str] = []

    def save(key: str) -> None:
        time.sleep(0.3)
        saved.append(key)

    with _page(save) as page:
        _serving(page)
        replies: list[int] = []
        clicks = [
            threading.Thread(target=lambda: replies.append(_press(page.url, key=TYPED)[0]))
            for _ in range(2)
        ]
        for click in clicks:
            click.start()
        for click in clicks:
            click.join(5)
        assert saved == [TYPED] and sorted(replies) == [200, 410]
        assert "you entered first is saved" in _press(page.url, key=OTHER)[1]
        page.shutdown()


def test_a_page_whose_time_is_up_saves_nothing() -> None:
    saved: list[str] = []
    with _page(saved.append, seconds=0) as page:
        _serving(page)
        status, text = _press(page.url, key=TYPED)
        assert status == 410 and "Nothing was saved" in text and saved == []
        page.shutdown()


def test_a_page_nobody_uses_closes_by_itself(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    make = secrets_page.KeyPage
    monkeypatch.setattr(connect, "KeyPage", lambda **given: make(**given, seconds=0.3))
    _open(ready)
    _gone(pages[0])
    assert "closed before" in _status(ready)["key_page"] and _saved(ready) == ""


def test_a_key_that_cant_be_saved(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch, capfd: Any
) -> None:
    def full(*_: Any, **__: Any) -> None:
        raise SecretError(f"printed {TYPED}")

    _open(ready)
    with monkeypatch.context() as patch:
        patch.setattr(connect, "write_secrets_file", full)
        status, text = _press(pages[0], key=TYPED)
    assert (
        status == 500 and "The key that was saved" not in text and "save the key. Try again" in text
    )
    assert "try again" in _status(ready)["key_page"]
    out = capfd.readouterr()
    assert TYPED not in out.out + out.err
    assert _press(pages[0], key=TYPED)[0] == 200 and TYPED in _saved(ready)


@pytest.mark.parametrize("then", ["cancel", "expire"])
def test_a_failed_replacement_is_not_called_no_change(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch, then: str
) -> None:
    def full(*_: Any, **__: Any) -> None:
        raise SecretError("no")

    _open(ready)
    _press(pages[0], key=TYPED)
    _open(ready)
    monkeypatch.setattr(connect, "write_secrets_file", full)
    assert "saved before may be gone" in _press(pages[1], key=OTHER)[1]
    if then == "cancel":
        text = _press(pages[1], "cancel")[1]
        assert "nothing was changed" not in text and "may be gone" in text
    else:
        secrets_page.close_earlier(ready.root, "ACME_API_KEY")
    assert "before may be gone" in _status(ready)["key_page"]


def test_a_key_saved_elsewhere_while_the_page_is_open(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    assert "Enter your key" in _send(pages[0])[1]
    (ready.root / ".env.secrets").write_text("ACME_API_KEY=from-elsewhere\n")
    status, text = _press(pages[0], key=TYPED)
    assert status == 409 and "already saved under this name" in text
    assert "from-elsewhere" in _saved(ready) and "Replace your key" in _send(pages[0])[1]
    assert _press(pages[0], key=TYPED)[0] == 200 and TYPED in _saved(ready)
    entries = Journal(Session(resolve_workspace(), SOURCE)).entries()
    assert entries[-1].summary == "Replaced the key ACME_API_KEY"


def test_a_yes_to_the_old_key_isnt_one_to_the_new(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    mine = (ready.root, "ACME_API_KEY", "api.acme.com")
    others: set[Any] = {
        (ready.root, "OTHER_KEY", "api.acme.com"),
        (ready.root, None, "api.acme.com"),
    }
    allowed = {mine, *others}
    monkeypatch.setattr(confirm, "_allowed", allowed)
    _open(ready)
    assert mine in allowed
    _press(pages[0], key=TYPED)
    assert allowed == others


def test_a_save_that_outlasts_the_page_is_not_called_expired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    saving, go_on = threading.Event(), threading.Event()

    def slow(_: str) -> None:
        saving.set()
        go_on.wait(10)

    with _page(slow, seconds=0.5) as page:
        monkeypatch.setattr(secrets_page, "_pages", {(Path("x"), "K"): page})
        _serving(page)
        click = threading.Thread(target=_press, args=(page.url, "save", TYPED))
        click.start()
        assert saving.wait(5)
        time.sleep(0.6)
        assert "or saved right now" in (secrets_page.about(Path("x"), "K") or "")
        go_on.set()
        click.join(5)
        assert "saved the key" in (secrets_page.about(Path("x"), "K") or "")
        page.shutdown()


def test_a_slow_save_doesnt_stop_scout(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    saving, go_on = threading.Event(), threading.Event()

    def slow(*_: Any, **__: Any) -> None:
        saving.set()
        go_on.wait(10)

    monkeypatch.setattr(connect, "write_secrets_file", slow)
    _open(ready)
    click = threading.Thread(target=_press, args=(pages[0], "save", TYPED))
    click.start()
    assert saving.wait(5)

    async def main() -> bool:
        async with anyio.create_task_group() as tg:
            tg.start_soon(connect.connect, resolve_workspace(), SOURCE)
            started = time.monotonic()
            for _ in range(10):  # late if something else holds the event loop
                await anyio.sleep(0.05)
            quick = time.monotonic() - started < 3
            go_on.set()
        return quick

    assert anyio.run(main)
    click.join(5)
    assert len(pages) == 1  # the key that is being saved isn't replaced by another page


def test_the_page_warns_about_another_account(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(connect, "saved_samples", lambda _: ["a sample"])
    assert "another account" not in _open(ready)["next_step"]
    assert "another account" not in _send(pages[0])[1]
    _press(pages[0], key=TYPED)
    assert "another account" in _open(ready)["next_step"]
    assert "another account" in _send(pages[1])[1]


def test_a_key_is_saved_even_if_the_journal_cant_be_written(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(*_: Any, **__: Any) -> None:
        raise OSError("disk full")

    _open(ready)
    with monkeypatch.context() as patch:
        patch.setattr(Journal, "append", full)
        assert _press(pages[0], key=TYPED)[0] == 200
    assert _status(ready)["steps"][1]["done"]


def test_the_keychain(ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    """A stand-in for it: tests never touch the real one."""
    kept: dict[str, str] = {}
    monkeypatch.setattr(connect, "remove_from_keychain", kept.pop)

    def look(name: str, **_: Any) -> dict[str, Any]:
        stores = {"env": False, "file": None, "keychain": name in kept}
        found = {"set": name in kept, "unknown": False, "hint": None, "stores": stores}
        return found | {"file_error": None, "keychain_error": None, "secrets_file": "unused"}

    monkeypatch.setenv("DET_SECRETS_BACKEND", "keychain")
    monkeypatch.setattr(connect, "secret_status", look)
    monkeypatch.setattr("det.scout.tools.secret_status", look)
    monkeypatch.setattr(connect, "store_keychain", kept.__setitem__)
    assert "Allow, not Always Allow" in _open(ready)["next_step"]
    text = _send(pages[0])[1]
    assert "Keychain" in text and "choose Allow." in text
    assert _press(pages[0], key=TYPED)[0] == 200
    assert kept == {"ACME_API_KEY": TYPED} and _saved(ready) == ""
    _open(ready)
    assert "other DET projects on this Mac" in _send(pages[1])[1]
    assert "other DET projects on this Mac" in _press(pages[1], "remove")[1] and kept
    assert _press(pages[1], "really_remove")[0] == 200 and kept == {}


def test_when_no_page_is_opened(
    started: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.delenv("DET_SECRETS_FILE", raising=False)

    def refused() -> str:
        found = _open(started)
        assert "o page was opened" in found["message"] or "opened no page" in found["message"]
        return found["message"] + found["next_step"]

    assert "website" in refused()
    started.set(website="https://api.acme.com", path="/v1")
    assert "key_name" in refused()
    started.set(key_name=None)
    assert "needs no key" in refused()
    started.set(key_name="ACME_API_KEY")
    started.set(website="http://api.acme.com")
    assert "https://" in refused()
    started.set(website="https://api.acme.com")
    with monkeypatch.context() as patch:
        patch.setenv("ACME_API_KEY", TYPED)
        assert "own settings" in refused()
    with monkeypatch.context() as patch:
        patch.setenv("DET_SECRETS_BACKEND", "env")
        assert "det secrets set ACME_API_KEY" in refused()
    (started.root / ".env.secrets").write_text("export WRONG\n")
    assert "couldn't check" in refused()
    assert pages == []


def test_remove_a_key(ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    (ready.root / ".env.secrets").write_text("# mine\nOTHER_KEY=stays\n")
    _open(ready)
    assert "Remove" not in _send(pages[0])[1] and _press(pages[0], "remove")[0] == 400
    _press(pages[0], key=TYPED)
    mine = (ready.root, "ACME_API_KEY", "api.acme.com")
    allowed: set[Any] = {mine}
    monkeypatch.setattr(confirm, "_allowed", allowed)
    _open(ready)
    assert "Remove the saved key" in _send(pages[1])[1]
    assert _press(pages[1], "really_remove")[0] == 400  # not without the question
    status, text = _press(pages[1], "remove")
    assert status == 200 and "doesn't cancel" in text.replace("&#x27;", "'")
    assert TYPED in _saved(ready) and mine in allowed
    assert "is removed" in _press(pages[1], "really_remove")[1]
    assert _saved(ready) == "# mine\nOTHER_KEY=stays\n" and allowed == set()
    found = _status(ready)
    assert "removed the saved key" in found["key_page"] and not found["steps"][1]["done"]
    entries = Journal(Session(resolve_workspace(), SOURCE)).entries()
    assert entries[-1].summary == "Removed the key ACME_API_KEY"


def test_changing_your_mind_about_removing(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    _press(pages[0], key=TYPED)
    _open(ready)
    _press(pages[1], "remove")
    assert "nothing was changed" in _press(pages[1], "cancel")[1] and TYPED in _saved(ready)


def test_a_key_that_cant_be_removed(
    ready: Scout, pages: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_: Any, **__: Any) -> None:
        raise SecretError("no")

    _open(ready)
    _press(pages[0], key=TYPED)
    _open(ready)
    with monkeypatch.context() as patch:
        patch.setattr(connect, "remove_from_secrets_file", broken)
        _press(pages[1], "remove")
        status, text = _press(pages[1], "really_remove")
    assert status == 500 and "remove the key. Try again" in text
    assert "try again" in _status(ready)["key_page"]
    _press(pages[1], "remove")
    assert _press(pages[1], "really_remove")[0] == 200 and TYPED not in _saved(ready)


def test_the_status_notices_a_change_outside_scout(ready: Scout, pages: list[str]) -> None:
    _open(ready)
    _press(pages[0], key=TYPED)
    (ready.root / ".env.secrets").write_text("")
    assert "isn't saved any more" in _status(ready)["key_page"]
    (ready.root / ".env.secrets").write_text(f"ACME_API_KEY={OTHER}\n")
    _open(ready)
    _press(pages[1], "remove")
    _press(pages[1], "really_remove")
    (ready.root / ".env.secrets").write_text(f"ACME_API_KEY={OTHER}\n")
    assert _status(ready)["key_page"] is None
