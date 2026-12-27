"""The tools an AI app calls. Each returns a plain ``message`` and ``next_step``.

This process never loads a source's plugin: its code may have been edited, so it only runs in
the separate process that plans or pulls (``run.py``).
"""

from __future__ import annotations

import os
import re
import shlex
from pathlib import Path
from typing import Any
from uuid import uuid4

from det.errors import DetConfigError, DetNotFoundError
from det.runtime.ids import fs_dataset_parts
from det.runtime.secrets import (
    invalidate_secret,
    resolve_secrets_backend,
    secret_status,
    suggested_backend,
)
from det.scaffold.init_source import init_source
from det.scout.journal import By, Entry, Journal, undoable
from det.scout.sandbox import refuse_links
from det.scout.session import Session, open_session
from det.scout.settings import (
    NEW_SOURCE,
    Settings,
    check_path,
    from_config,
    kind,
    missing_path_values,
    to_config,
)
from det.scout.workspace import Workspace
from det.scout.yaml_edit import YamlDoc, join_key

_RECENT = 10
_NAME = re.compile(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*")


def start(workspace: Workspace, source: str, purpose: str) -> dict[str, Any]:
    """Begin a source, or pick up where it was left."""
    if not purpose.strip():
        raise DetConfigError(
            "Ask the person what data they need and why, and pass their answer as purpose.",
            code="scout_purpose",
        )
    _check_name(source)
    # Made as if in an empty project, so no plugin already here is loaded.
    try:
        new = init_source(
            name=source,
            project_root=Path("/nonexistent"),
            rest=NEW_SOURCE,
            destination_type="filesystem",
            skip_dbt=True,
            dry_run=True,
        )
    except ValueError as exc:
        raise DetConfigError(
            f"DET already has a source called {source}. Choose another name.",
            code="scout_source_name",
        ) from exc
    refuse_links(Session(workspace, source))  # before anything is written
    session = open_session(workspace, source)
    created = _create(_plugin_path(session), new.plugin_text)
    # Last, because the source exists once this file does.
    created = _create(_pipeline_path(session), new.pipeline_text or "") or created
    journal = Journal(session)
    purposes = [e.summary for e in journal.entries() if e.kind == "purpose"]
    if purposes[-1:] != [purpose.strip()]:
        journal.append("purpose", purpose.strip())
    found = _report(session)
    begun = "Started" if created and not purposes else "Picked up"
    return found | {"message": f"{begun} {source}. {found['message']}"}


def change(
    workspace: Workspace, source: str, settings: Settings, reason: str, decided_by: By
) -> dict[str, Any]:
    """Save choices about a source as one step that can be undone."""
    session = _existing(workspace, source)
    if not settings.model_fields_set:
        raise DetConfigError("Give at least one setting to change.", code="scout_no_settings")
    if not reason.strip():
        raise DetConfigError(
            "Say in a few words why, for the report the data team will read.", code="scout_reason"
        )
    values = to_config(settings)
    plain = from_config(values)
    entry = Journal(session).change(
        kind(settings),
        "Set " + ", ".join(f"{name} to {_show(value)}" for name, value in plain.items()),
        reason=reason.strip(),
        by=decided_by,
        files={
            _pipeline_file(source): {
                join_key("source", "overrides", key): value for key, value in values.items()
            }
        },
    )
    said = f"{entry.summary}." if entry.changes else "Nothing changed: that was already saved."
    found = _report(session)
    return found | {"message": f"{said} {found['message']}"}


def undo(workspace: Workspace, source: str, step: int) -> dict[str, Any]:
    """Take back *step*, which must be the latest change that is still in place."""
    session = _existing(workspace, source)
    entry = Journal(session).undo(seq=step)
    found = _report(session)
    return found | {"message": f"{entry.summary}. {found['message']}"}


def status(workspace: Workspace, source: str | None) -> dict[str, Any]:
    """Where a source stands, or which sources there are."""
    if source is not None:
        return _report(_existing(workspace, source))
    folder = workspace.root / ".det" / "scout"
    names = sorted(p.name for p in folder.glob("*.*") if _started(workspace, p.name))
    if not names:
        return {
            "message": "Nothing has been started yet.",
            "next_step": "Ask what data the person needs, from which tool, and why. Then call "
            "scout_start.",
            "sources": [],
        }
    return {
        "message": f"Started so far: {', '.join(names)}.",
        "next_step": "Ask which one to continue, then call scout_status with it as source.",
        "sources": names,
    }


def _check_name(source: str) -> None:
    if not _NAME.fullmatch(source):
        raise DetConfigError(
            "source must be two short lowercase names joined by a dot: the tool, then the data, "
            "such as github.releases.",
            code="scout_source_name",
        )


def _started(workspace: Workspace, source: str) -> bool:
    if not _NAME.fullmatch(source):
        return False
    session = Session(workspace, source)
    return session.journal_path.is_file() and _pipeline_path(session).is_file()


def _existing(workspace: Workspace, source: str) -> Session:
    _check_name(source)
    if not _started(workspace, source):
        raise DetNotFoundError(
            f"{source} hasn't been started. Call scout_start first, or scout_status without a "
            "source to see what there is.",
            code="scout_not_started",
        )
    session = Session(workspace, source)
    refuse_links(session)
    return session


def _pipeline_file(source: str) -> str:
    provider, name = fs_dataset_parts(source)
    return f"configs/pipelines/{provider}/{name}.yaml"


def _pipeline_path(session: Session) -> Path:
    return session.workspace.root / _pipeline_file(session.source_id)


def _plugin_path(session: Session) -> Path:
    provider, name = fs_dataset_parts(session.source_id)
    return session.workspace.root / "sources" / provider / f"{name}.py"


def _create(path: Path, text: str) -> bool:
    """Write a new file. False if there is one already, which is left alone."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # Written elsewhere first, so that stopping half-way can't leave part of a file.
    tmp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        os.link(tmp, path)  # unlike a rename, never replaces a file
    except FileExistsError:
        return False
    finally:
        tmp.unlink(missing_ok=True)
    return True


def _report(session: Session) -> dict[str, Any]:
    text, entries = Journal(session).with_config(_pipeline_file(session.source_id))
    overrides = YamlDoc(text).get(join_key("source", "overrides"))[1]
    saved = from_config(overrides if isinstance(overrides, dict) else {})
    last = undoable(entries)
    steps, next_step = _steps(session, saved)
    done = sum(step["done"] for step in steps)
    return {
        "message": f"{done} of {len(steps)} setup steps are done.",
        "next_step": next_step,
        "source": session.source_id,
        "purpose": next((e.summary for e in reversed(entries) if e.kind == "purpose"), None),
        "settings": saved,
        "steps": steps,
        "can_undo": {"step": last.seq, "what": last.summary} if last else None,
        "recent": [_line(entry) for entry in entries[-_RECENT:]],
    }


def _steps(session: Session, saved: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
    # Someone may have edited the path in the file.
    wrong = _path_problem(saved)
    missing = [] if wrong else missing_path_values(saved)
    if not saved.get("website") or not saved.get("path"):
        address = "Find the API's website and path in its documentation, then call scout_set."
    elif wrong:
        address = f"The saved path can't be used. {wrong} Correct it with scout_set."
    elif missing:
        address = f"Ask for {', '.join(missing)}, then call scout_set with path_values."
    elif str(saved["website"]).lower().startswith("http://") and saved.get("key_name"):
        address = (
            "DET never sends a key to an http:// website, because others could read it on the way. "
            "Find the API's https:// address, then call scout_set with website."
        )
    else:
        address = None
    key = _key_step(session, saved)
    steps = [
        {"step": "Say where the data is", "done": address is None},
        {"step": "Say how to sign in", "done": key is None},
    ]
    return steps, address or key or (
        "Setup is complete. This version of Scout can't contact the website or get data yet, so "
        "tell the person that is as far as it goes."
    )


def _path_problem(saved: dict[str, Any]) -> str | None:
    try:
        check_path(str(saved.get("path") or "/"))
    except DetConfigError as exc:
        return str(exc)
    return None


def _key_step(session: Session, saved: dict[str, Any]) -> str | None:
    """What is left to do about the key. None if nothing."""
    if "key_name" not in saved:
        return (
            "Find out whether the API needs a key. Call scout_set with key_name: a name to save "
            "the key under, or null if the API is public."
        )
    name = saved["key_name"]
    if name is None:
        return None
    invalidate_secret(name)  # it may have been saved in a terminal since the last look
    found = secret_status(name, project_root=session.workspace.root)
    if found["set"]:
        return None
    if found["unknown"]:
        return (
            f"Scout couldn't check whether {name} is saved. Tell the person, and don't ask for it."
        )
    backend = resolve_secrets_backend()
    if found["hint"] and backend == "env":
        store = next(s for s in ("keychain", "file") if found["stores"][s])
        return (
            f"{name} is saved, but Scout is set to look somewhere else. Ask the person to set "
            f"DET_SECRETS_BACKEND to {store} for det-scout in this app's MCP settings, and then "
            "restart the app."
        )
    store = suggested_backend() if backend == "env" else backend
    command = f"det secrets set {name} --backend {store}"
    if store == "file":  # the terminal may be set to use another file
        command = f"DET_SECRETS_FILE={shlex.quote(found['secrets_file'])} {command}"
    return (
        f"No key is saved under {name} where Scout looks. Ask the person to run this in their own "
        f"terminal, and never to paste the key in the chat: {command}"
    )


def _line(entry: Entry) -> dict[str, Any]:
    line = {"at": entry.at, "what": entry.summary, "why": entry.reason, "by": entry.by}
    return {name: value for name, value in line.items() if value is not None}


def _show(value: Any) -> str:
    if value is None or value == {}:
        return "nothing"
    if isinstance(value, dict):
        return ", ".join(f"{k}={v}" for k, v in value.items())
    return str(value)
