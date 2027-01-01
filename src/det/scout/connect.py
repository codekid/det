"""``scout_connect_secret``: the page where the person enters, replaces or removes a key."""

from __future__ import annotations

import os
import threading
from typing import Any
from urllib.parse import urlsplit

import anyio
import anyio.to_thread

from det.errors import DetError
from det.logging import get_logger
from det.runtime.secrets import (
    invalidate_secret,
    remove_from_keychain,
    remove_from_secrets_file,
    resolve_secrets_backend,
    secret_status,
    store_keychain,
    write_secrets_file,
)
from det.scout.confirm import allow_key, forget_key, where_it_leads
from det.scout.journal import Journal
from det.scout.look import check_key, plan_check
from det.scout.samples import saved as saved_samples
from det.scout.secrets_page import PAGE_SECONDS, KeyPage, busy, close_earlier, open_page
from det.scout.session import Session
from det.scout.tools import find_setup, missing_steps, terminal_command
from det.scout.workspace import Workspace

logger = get_logger(__name__)

_NEVER_IN_CHAT = "Never ask for the key in the chat."


async def connect(workspace: Workspace, source: str) -> dict[str, Any]:
    """Open the page, and return while it is open.

    The AI gives only the source. It could still have saved the name of an unrelated key, so the
    page says which one it is, and whether it would be replaced.
    """
    session, saved, options, left = await anyio.to_thread.run_sync(
        find_setup, workspace, source, {}
    )
    name = saved.get("key_name")
    if "key_name" in saved and name is None:
        return {
            "message": f"{source} is set up as an API that needs no key, so no page was opened.",
            "next_step": "If it does need one, save a key_name with scout_set first.",
        }
    if name is None or "Say where the data is" in missing_steps(session, saved):
        return {
            "message": "Scout has to know the website and the name for the key first, because the "
            "page tells the person what the key is for. No page was opened.",
            "next_step": left,
        }
    if busy(workspace.root, name):
        return {
            "message": "A key that the person just entered is still being checked or saved, so no "
            "new page was opened.",
            "next_step": "Call scout_status in a moment to see how it went.",
        }
    # It may start to save a key right now, which this page would then replace.
    await anyio.to_thread.run_sync(close_earlier, workspace.root, name)
    if refused := await anyio.to_thread.run_sync(_refused, session, name, left):
        return refused
    backend = resolve_secrets_backend()
    found = await anyio.to_thread.run_sync(_look, session, name)
    replaces = bool(found["stores"][backend])
    sampled = bool(await anyio.to_thread.run_sync(saved_samples, session))
    plan = await plan_check(session, options, name)
    check_with = plan.host if plan else None
    warning = await where_it_leads(check_with) if check_with else ""
    page = _page(
        session,
        name,
        str(saved["website"]),
        store=f"the file {found['secrets_file']}" if backend == "file" else "this Mac's Keychain",
        keychain=backend == "keychain",
        replaces=replaces,
        sampled=sampled,
        check_with=check_with,
        warning=warning,
    )
    try:
        await open_page(workspace.root, name, page)
    except DetError as exc:
        command = terminal_command(name, found["secrets_file"])
        return {
            "message": str(exc),
            "next_step": f"Ask the person to run this in their own terminal: {command} "
            f"{_NEVER_IN_CHAT}",
        }
    steps = [
        "Tell the person that a page has opened in their browser where they can enter the key, and "
        f"that it works for {PAGE_SECONDS // 60} minutes. {_NEVER_IN_CHAT} When they say that they "
        "are done, call scout_status."
    ]
    if backend == "keychain":
        steps.append(
            "Say that the Mac will ask before Scout reads the key, and that they should choose "
            "Allow, not Always Allow."
        )
    if replaces and sampled:
        steps.append(
            "If the new key is for another account, they should press Cancel. Then save another "
            "key_name with scout_set first, or samples of both accounts would be mixed."
        )
    if check_with:
        steps.append(
            f"The page sends a new key to {check_with} once, to check it before it is saved."
        )
    does = "replace or remove the saved key" if replaces else "enter the key"
    return {
        "message": f"Scout opened a page in the person's browser to {does}. Nothing is saved until "
        "they press the button there.",
        "next_step": " ".join(steps),
        "key_name": name,
    }


def _look(session: Session, name: str) -> dict[str, Any]:
    invalidate_secret(name)
    return secret_status(name, project_root=session.workspace.root)


def _refused(session: Session, name: str, left: str | None) -> dict[str, Any] | None:
    """Why a key that is saved on a page wouldn't be used, or shouldn't be."""
    backend = resolve_secrets_backend()
    if (os.environ.get(name) or "").strip():
        return {
            "message": f"{name} is set in this app's own settings for det-scout, and Scout uses "
            "that one before any saved key. No page was opened.",
            "next_step": "To use another key, the person has to change it there, or remove it and "
            f"restart the app. Then a page can be used. {_NEVER_IN_CHAT}",
        }
    if backend == "env":
        return {
            "message": "Scout is set to look for keys only in this app's settings, so one saved on "
            "a page wouldn't be found. No page was opened.",
            "next_step": left or "Call scout_status to see what is left to do.",
        }
    if _look(session, name)[f"{backend}_error"]:
        return {
            "message": f"Scout couldn't check whether {name} is saved already, so it opened no "
            "page: the person should know if they would replace a key.",
            "next_step": "Tell the person, and try again once.",
        }
    return None


def _page(
    session: Session,
    name: str,
    website: str,
    *,
    store: str,
    keychain: bool,
    replaces: bool,
    sampled: bool,
    check_with: str | None,
    warning: str,
) -> KeyPage:
    root = session.workspace.root
    host = check_with or urlsplit(website).netloc
    others = "other DET projects on this Mac" if keychain else "anything else that uses it"

    def describe(replaces: bool) -> tuple[str, str]:
        details = [
            f"For {session.source_id}. It will be saved as {name} in {store}.",
            f"{warning}The button sends the key to {host} once, to check it. Press it only if the "
            "key is for this website. Scout may then use it there until Scout restarts."
            if check_with
            else f"Scout asks you before it first sends the key to {host}.",
        ]
        if keychain:
            details.append(
                "When the Mac asks whether “security” may use it, choose Allow. Always Allow would "
                "let other programs read the key without asking you."
            )
        if replaces:
            details.append(
                "A key is already saved under this name. Replacing or removing it changes it for "
                f"{others} too."
            )
        if replaces and sampled:
            details.append(
                "Is the new key for another account? Then press Cancel and tell your AI app, or "
                "the samples of both accounts would be mixed."
            )
        return f"{'Replace' if replaces else 'Enter'} your key for {host}", "\n".join(details)

    def saved_now() -> bool:
        found = _look(session, name)
        if found["keychain_error" if keychain else "file_error"]:
            raise DetError("Scout couldn't look for a saved key.", code="scout_key_unknown")
        return bool(found["stores"]["keychain" if keychain else "file"])

    def note(what: str) -> None:
        try:
            Journal(session).append("connect", what, by="user")
        except (DetError, OSError) as exc:  # the key is saved or removed all the same
            logger.warning("scout journal", error_type=type(exc).__name__)

    def check(key: str, cancelled: threading.Event) -> tuple[bool, str | None]:
        async def until_cancelled() -> tuple[bool, str | None]:
            found: tuple[bool, str | None] = (False, None)
            async with anyio.create_task_group() as tasks:

                async def watch() -> None:
                    while not cancelled.is_set():
                        await anyio.sleep(0.1)
                    tasks.cancel_scope.cancel()  # also ends the process that sends the key

                tasks.start_soon(watch)
                found = await check_key(session.workspace, session.source_id, name, host, key)
                tasks.cancel_scope.cancel()
            return found

        # A page is answered in a thread of its own, without an event loop.
        return anyio.run(until_cancelled)

    def remove() -> None:
        if keychain:
            remove_from_keychain(name)
        else:
            remove_from_secrets_file(name, project_root=root)
        forget_key(session, name)
        note(f"Removed the key {name}")

    def save(key: str, replaces: bool, sent: bool) -> None:
        if keychain:
            store_keychain(name, key)
        else:
            write_secrets_file(name, key, project_root=root)
        forget_key(session, name)
        if sent:  # the page said that the button is a yes to this website
            allow_key(session, name, host)
        note(f"{'Replaced' if replaces else 'Saved'} the key {name}")

    return KeyPage(
        describe=describe,
        store=store,
        replaces=replaces,
        saved_now=saved_now,
        save=save,
        remove=remove,
        about_removing=f"{name} will be deleted from {store}, also for {others}. This doesn't "
        f"cancel the key at {host}: if nobody should use it any more, do that in your account "
        "there.",
        host=host,
        check=check if check_with else None,
    )
