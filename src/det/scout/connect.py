"""``scout_connect_secret``: let the person enter a source's key on a page (``secrets_page``)."""

from __future__ import annotations

import os
from typing import Any
from urllib.parse import urlsplit

import anyio.to_thread

from det.errors import DetError
from det.logging import get_logger
from det.runtime.secrets import (
    invalidate_secret,
    resolve_secrets_backend,
    secret_status,
    store_keychain,
    write_secrets_file,
)
from det.scout.confirm import forget_key
from det.scout.journal import Journal
from det.scout.samples import saved as saved_samples
from det.scout.secrets_page import PAGE_SECONDS, KeyPage, close_earlier, open_page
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
    session, saved, _, left = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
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
    # It may be saving a key right now, which this page would then replace.
    await anyio.to_thread.run_sync(close_earlier, workspace.root, name)
    if refused := await anyio.to_thread.run_sync(_refused, session, name, left):
        return refused
    backend = resolve_secrets_backend()
    found = await anyio.to_thread.run_sync(_look, session, name)
    replaces = bool(found["stores"][backend])
    sampled = bool(await anyio.to_thread.run_sync(saved_samples, session))
    page = _page(
        session,
        name,
        str(saved["website"]),
        store=f"the file {found['secrets_file']}" if backend == "file" else "this Mac's Keychain",
        keychain=backend == "keychain",
        replaces=replaces,
        sampled=sampled,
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
    does = "replace the saved key" if replaces else "enter the key"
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
) -> KeyPage:
    root = session.workspace.root
    host = urlsplit(website).netloc

    def describe(replaces: bool) -> tuple[str, str]:
        details = [
            f"For {session.source_id}. It will be saved as {name} in {store}.",
            f"Scout asks you before it first sends the key to {host}.",
        ]
        if keychain:
            details.append(
                "When the Mac asks whether “security” may use it, choose Allow. Always Allow would "
                "let other programs read the key without asking you."
            )
        if replaces:
            others = "other DET projects on this Mac" if keychain else "anything else that uses it"
            details.append(
                f"A key is already saved under this name. Replacing it changes it for {others} too."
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

    def save(key: str, replaces: bool) -> None:
        if keychain:
            store_keychain(name, key)
        else:
            write_secrets_file(name, key, project_root=root)
        forget_key(session, name)
        done = "Replaced" if replaces else "Saved"
        try:
            Journal(session).append("connect", f"{done} the key {name}", by="user")
        except (DetError, OSError) as exc:  # the key is saved all the same
            logger.warning("scout journal", error_type=type(exc).__name__)

    return KeyPage(
        describe=describe, store=store, replaces=replaces, saved_now=saved_now, save=save
    )
