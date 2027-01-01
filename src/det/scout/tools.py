"""The tools an AI app calls. Each returns a plain ``message`` and ``next_step``.

This process never loads a source's plugin: its code may have been edited, so it only runs in
the separate process that plans or pulls (``run.py``).
"""

from __future__ import annotations

import ast
import os
import re
import shlex
from collections.abc import Mapping
from functools import partial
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
from det.scout.marks import load_marks, to_saved
from det.scout.report.render import INCOMPLETE, changed_since
from det.scout.samples import Sample, left_over, unfinished
from det.scout.samples import saved as saved_samples
from det.scout.sandbox import refuse_links
from det.scout.secrets_page import about
from det.scout.session import Session, open_session
from det.scout.settings import (
    NAMING_KEY,
    NEW_SOURCE,
    Settings,
    check_path,
    from_config,
    kind,
    missing_path_values,
    naming_config,
    plain_naming,
    to_config,
)
from det.scout.workspace import Workspace
from det.scout.yaml_edit import YamlDoc, join_key

_RECENT = 10
_UNFINISHED = (
    "A pull is running, or was cut off. If it was cut off, the next scout_pull first puts back "
    "what was there."
)
_UNFINISHED_RESET = (
    "Deleting this source's samples was cut off, so real data may still be on this computer."
)
GUESSED_MARKS = (
    "Marks for personal data are only a guess and can miss some, so ask about every field, and "
    "save the answers with scout_mark."
)
_PLUGIN_IMPORTS = {
    "from __future__ import annotations",
    "from det.sources.rest import RestApiSource",
}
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
    created = create(_plugin_path(session), new.plugin_text)
    # Last, because the source exists once this file does.
    created = create(_pipeline_path(session), new.pipeline_text or "") or created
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
    session = existing(workspace, source)
    if not settings.model_fields_set:
        raise DetConfigError("Give at least one setting to change.", code="scout_no_settings")
    if not reason.strip():
        raise DetConfigError(
            "Say in a few words why, for the report the data team will read.", code="scout_reason"
        )
    values, naming = to_config(settings), naming_config(settings)
    plain = from_config(values) | plain_naming(naming.get(NAMING_KEY))
    saved = {join_key("source", "overrides", key): value for key, value in values.items()}
    entry = Journal(session).change(
        kind(settings),
        "Set " + ", ".join(f"{name} to {_show(name, value)}" for name, value in plain.items()),
        reason=reason.strip(),
        by=decided_by,
        files={_pipeline_file(source): saved | naming},
    )
    said = f"{entry.summary}." if entry.changes else "Nothing changed: that was already saved."
    found = _report(session)
    return found | {"message": f"{said} {found['message']}"}


def undo(workspace: Workspace, source: str, step: int) -> dict[str, Any]:
    """Take back *step*, which must be the latest change that is still in place."""
    session = existing(workspace, source)
    entry = Journal(session).undo(seq=step)
    found = _report(session)
    return found | {"message": f"{entry.summary}. {found['message']}"}


def status(workspace: Workspace, source: str | None) -> dict[str, Any]:
    """Where a source stands, or which sources there are."""
    if source is not None:
        return _report(existing(workspace, source))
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


def find_setup(
    workspace: Workspace, source: str, changes: Mapping[str, Any]
) -> tuple[Session, dict[str, Any], dict[str, Any], str | None]:
    """The session, its saved settings, and what is left to do before its API can be asked.

    *changes* are source options for one request, under DET's names. They come back third, with
    the saved query parameters added.
    """
    session = existing(workspace, source)
    text, _ = Journal(session).with_config(_pipeline_file(source))
    overrides = _options(YamlDoc(text))
    options = dict(changes)
    if "params" in options:
        options["params"] = {**(overrides.get("params") or {}), **options["params"]}
    steps, next_step = _steps(session, from_config({**overrides, **options}))
    ready = all(step["done"] for step in steps)
    return session, from_config(overrides), options, None if ready else next_step


def missing_steps(session: Session, saved: dict[str, Any]) -> tuple[str, ...]:
    """The steps of the setup that aren't done."""
    return tuple(step["step"] for step in _steps(session, saved)[0] if not step["done"])


def only_settings(session: Session) -> bool:
    """Whether the source's plugin is what Scout wrote: a name, and no code of its own.

    Told from the text, so nothing in it runs.
    """
    try:
        body = ast.parse(_plugin_path(session).read_bytes()).body
    except (OSError, SyntaxError, ValueError):
        return False
    imports = [ast.unparse(node) for node in body if isinstance(node, ast.ImportFrom)]
    rest = [n for n in body if not isinstance(n, ast.ImportFrom) and not _is_text(n)]
    if not set(imports) <= _PLUGIN_IMPORTS or len(rest) != 1:
        return False
    plugin = rest[0]
    return (
        isinstance(plugin, ast.ClassDef)
        and not plugin.decorator_list
        and not plugin.keywords
        and [ast.unparse(base) for base in plugin.bases] == ["RestApiSource"]
        and all(_is_text(n) or _is_name(n) for n in plugin.body)
    )


def _is_text(node: ast.stmt) -> bool:
    return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)


def _is_name(node: ast.stmt) -> bool:
    return (
        isinstance(node, ast.Assign)
        and [ast.unparse(target) for target in node.targets] == ["name"]
        and isinstance(node.value, ast.Constant)
    )


def _options(doc: YamlDoc) -> dict[str, Any]:
    options = doc.get(join_key("source", "overrides"))[1]
    return options if isinstance(options, dict) else {}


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


def existing(workspace: Workspace, source: str) -> Session:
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


def create(path: Path, text: str) -> bool:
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
    doc = YamlDoc(text)
    saved = from_config(_options(doc)) | plain_naming(doc.get(NAMING_KEY)[1])
    last = undoable(entries)
    steps, next_step = _steps(session, saved)
    done = sum(step["done"] for step in steps)
    samples = saved_samples(session)
    pulls = [e for e in entries if e.kind == "pull"] if samples else []  # none after a reset
    # Not after a change or a failure: the sample may be from other settings.
    news = [e for e in entries if e.changes or e.undoes is not None or e.kind in ("pull", "error")]
    if pulls and news[-1] is pulls[-1] and done == len(steps):
        next_step = (
            "A sample was pulled (last_pull). scout_sample shows records and what differs between "
            "samples, scout_pull gets another one, and scout_reset deletes them. "
            "scout_report writes the report for the data team."
        )
    reports = [e for e in entries if e.kind == "report"]
    outdated = bool(reports) and changed_since(entries, reports[-1])
    if outdated and samples and done == len(steps):
        next_step = (
            "Something changed since the last report. Offer to bring it up to date with "
            "scout_report, after a new scout_pull if the change affects the data."
        )
    elif reports and INCOMPLETE in reports[-1].summary:
        next_step += f" An incomplete report is in the folder {session.report_dir}"
        next_step += (
            ", and is out of date. If the source still can't be finished, offer to bring it up to "
            "date with scout_report and incomplete."
            if outdated
            else ". Once nothing is missing any more, scout_report writes a whole one."
        )
    elif reports and not outdated and done == len(steps):
        next_step = (
            f"The report is in the folder {session.report_dir}. If the data team has questions, "
            "change what is needed and write it again with scout_report."
        )
    if cut_off := left_over(session):
        next_step = f"{_UNFINISHED_RESET} Offer to finish it with scout_reset."
    return {
        "message": f"{done} of {len(steps)} setup steps are done.",
        "next_step": next_step,
        "source": session.source_id,
        "purpose": next((e.summary for e in reversed(entries) if e.kind == "purpose"), None),
        "settings": saved,
        "steps": steps,
        "key_page": about(session.workspace.root, name, partial(_is_saved, session, name))
        if (name := saved.get("key_name"))
        else None,
        "marks": _marks(session),
        "can_undo": {"step": last.seq, "what": last.summary} if last else None,
        "last_pull": _line(pulls[-1]) if pulls else None,
        "last_report": _line(reports[-1]) if reports else None,
        "samples": [_sample(sample) for sample in samples],
        "unfinished_pull": _UNFINISHED if unfinished(session) else None,
        "unfinished_reset": _UNFINISHED_RESET if cut_off else None,
        "recent": [_line(entry) for entry in entries[-_RECENT:]],
        # An AI that picks up an earlier session may call nothing else.
        "good_to_know": [about_max_pages(saved.get("max_pages")), GUESSED_MARKS],
    }


def _marks(session: Session) -> dict[str, Any]:
    try:
        marks = to_saved(load_marks(session.workspace.root, session.source_id))
    except DetConfigError as exc:  # no reason to hide what else there is to say
        return {"problem": str(exc)}
    return {
        "personal": [name for name, personal in marks.items() if personal],
        "not_personal": [name for name, personal in marks.items() if not personal],
    }


def _sample(sample: Sample) -> dict[str, Any]:
    about: dict[str, Any] = {"pulled_at": sample.run}
    if sample.setup is None:  # from before Scout kept a list
        return about
    if sample.dated:
        about |= {"from": sample.start[:10], "up_to_but_not": sample.end[:10]}
    return about | {"records": sample.rows, "pages": sample.pages}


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
        "Setup is complete. Call scout_inspect to see what the website answers, then scout_preview "
        "to see what a pull would get, then scout_pull to get a sample."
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
    invalidate_secret(name)  # it may have been saved since the last look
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
    if backend == "env":  # one saved on a page wouldn't be found
        return (
            f"No key is saved under {name} where Scout looks. Ask the person to run this in their "
            "own terminal, and never to paste the key in the chat: "
            f"{terminal_command(name, found['secrets_file'])}"
        )
    return (
        f"No key is saved under {name} where Scout looks. Help the person find it, then call "
        "scout_connect_secret, which opens a page where they can enter it. They must never paste "
        "it in the chat."
    )


def _is_saved(session: Session, name: str) -> bool | None:
    """None if Scout can't tell."""
    found = secret_status(name, project_root=session.workspace.root)
    return None if found["unknown"] else found["set"]


def terminal_command(name: str, secrets_file: str) -> str:
    """How to save a key without the page."""
    backend = resolve_secrets_backend()
    store = suggested_backend() if backend == "env" else backend
    command = f"det secrets set {name} --backend {store}"
    if store == "file":  # the terminal may be set to use another file
        command = f"DET_SECRETS_FILE={shlex.quote(secrets_file)} {command}"
    return command


def _line(entry: Entry) -> dict[str, Any]:
    line = {"at": entry.at, "what": entry.summary, "why": entry.reason, "by": entry.by}
    return {name: value for name, value in line.items() if value is not None}


def about_max_pages(pages: int | None) -> str:
    return (
        f"max_pages ({pages}) is a safety limit for the data team's pulls, which fail if there are "
        "more pages. It doesn't say how much data there is, and scout_pull has its own number."
    )


def _show(name: str, value: Any) -> str:
    if value is None and name == "key_name":
        return "none (no key needed)"
    if value is None and name == "records_at":
        return "the top level of the answer"
    if value is None or value == {}:
        return "none"
    if isinstance(value, dict):
        return ", ".join(f"{k}={v}" for k, v in value.items())
    return str(value)
