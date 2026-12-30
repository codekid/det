"""``scout_mark``, and ``scout_undo``, which could take a mark back.

Hiding more needs no question. Hiding less does, whichever tool does it.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

import anyio.to_thread
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.errors import DetConfigError, DetConflictError
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.naming import to_snake_case
from det.runtime.pipelines import resolve_pipeline_ref
from det.scout import tools
from det.scout.confirm import declined, forget_agreed, may_unmark
from det.scout.journal import Journal, undoable
from det.scout.look import Result
from det.scout.marks import (
    EMPTY,
    KEY,
    Marks,
    from_saved,
    load_marks,
    loosened,
    marks_file,
    parse_marks,
    read_text,
    said,
    tidy_name,
    to_saved,
    with_choices,
)
from det.scout.session import Session
from det.scout.workspace import Workspace
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import FREE_TEXT, PERSONAL, guess_from_name, iter_props, pii_paths

_MAX_ASKED = 10  # fields in one question, so that a person reads them all
_MAX_NAMED = 6  # why they are hidden, in one question
_TRIES = 5
_LOOKS_LIKE = {
    "direct": "a name or contact detail",
    "online_id": "an online account or device",
    "financial": "a bank, card or tax number",
    "credential": "a password or key",
    "special": "health or other sensitive data",
    "criminal": "a criminal record",
    "location": "a place or address",
    "quasi": "a personal trait, such as age",
    "free_text": "free text, which can mention anyone",
}


async def mark(
    workspace: Workspace,
    ctx: Context,
    source: str,
    reason: str,
    personal: Sequence[str],
    not_personal: Sequence[str],
) -> Result:
    """Save what the person said about each field. Asks before a field loses protection."""
    session = await anyio.to_thread.run_sync(tools.existing, workspace, source)
    hide = list(dict.fromkeys(tidy_name(name) for name in personal))
    clear = list(dict.fromkeys(tidy_name(name) for name in not_personal))
    if not hide and not clear:
        raise DetConfigError("Name at least one field.", code="scout_no_settings")
    if both := [".".join(path) for path in hide if path in clear]:
        raise DetConfigError(
            f"{both[0]} can't be both personal and not personal.", code="scout_field_name"
        )
    if not reason.strip():
        raise DetConfigError(
            "Say in a few words why, for the report the data team will read.", code="scout_reason"
        )
    if len(clear) > _MAX_ASKED:
        raise DetConfigError(
            f"Name at most {_MAX_ASKED} fields in not_personal, so that the person can check each.",
            code="scout_too_many_fields",
        )

    both_kinds = dict.fromkeys(hide, True) | dict.fromkeys(clear, False)
    done: list[str] = []
    # First, so that a no to the question doesn't lose it.
    if hide:
        hidden = dict.fromkeys(hide, True)
        if await anyio.to_thread.run_sync(_save, session, hidden, both_kinds, reason.strip()):
            forget_agreed(session)
        done.append(f"{_names(hide)}: personal, so real values are never shown.")
    if clear:
        weaker = await anyio.to_thread.run_sync(_weaker, session, both_kinds)
        if weaker:
            likely = await anyio.to_thread.run_sync(_looks_like, session, clear, hide)
            allowed = await may_unmark(session, ctx, clear, weaker, likely)
            if isinstance(allowed, InputRequiredResult):
                return allowed
            if not allowed:
                no = declined(f"nothing changed for {_names(clear)}")
                return no | {"message": " ".join([*done, no["message"]])}
        # What the person agreed to, even if something else was marked meanwhile.
        if await anyio.to_thread.run_sync(
            _save, session, both_kinds, both_kinds, reason.strip(), weaker
        ):
            forget_agreed(session)
        done.append(f"{_names(clear)}: not personal. Scout still asks before it shows real values.")
    found = await anyio.to_thread.run_sync(tools.status, workspace, source)
    return found | {"message": f"{' '.join(done)} {found['message']}"}


async def undo(workspace: Workspace, ctx: Context, source: str, step: int) -> Result:
    session = await anyio.to_thread.run_sync(tools.existing, workspace, source)
    weaker = await anyio.to_thread.run_sync(_weaker_after_undo, session, step)
    if weaker:
        likely = await anyio.to_thread.run_sync(_looks_like, session, weaker)
        allowed = await may_unmark(session, ctx, weaker, weaker, likely)
        if isinstance(allowed, InputRequiredResult):
            return allowed
        if not allowed:
            return declined("nothing was undone")
        if await anyio.to_thread.run_sync(_weaker_after_undo, session, step) != weaker:
            raise _changed()
    before = await anyio.to_thread.run_sync(_text, session)
    done = await anyio.to_thread.run_sync(tools.undo, workspace, source, step)
    if await anyio.to_thread.run_sync(_text, session) != before:
        forget_agreed(session)
    return done


def _save(
    session: Session,
    choices: Marks,
    whole: Marks,
    why: str,
    agreed: Sequence[tuple[str, ...]] | None = None,
) -> bool:
    """Save *choices*. False if all of the *whole* call is saved already.

    *agreed* are the fields that may lose protection by it, and no others.
    """
    file = marks_file(session.source_id)
    path = session.workspace.root / file
    if not path.exists():
        tools.create(path, EMPTY)
    for _ in range(_TRIES):
        text = read_text(path)
        marks = parse_marks(text)
        new = with_choices(marks, choices)
        if marks in (new, with_choices(marks, whole)):
            return False
        if agreed is not None and not set(loosened(marks, new)) <= set(agreed):
            raise _changed()
        # Not those saved just before, while the person was asked about the others.
        changed = {
            name: value
            for name, value in choices.items()
            if with_choices(marks, {name: value}) != marks
        }
        parts = [
            f"{_names([p for p in changed if changed[p] is value])} as {what}"
            for value, what in ((True, "personal"), (False, "not personal"))
            if value in changed.values()
        ]
        try:
            Journal(session).change(
                "pii",
                f"Marked {' and '.join(parts)}",
                reason=why,
                files={file: {KEY: to_saved(new)}},
                expected={file: text},
            )
            return True
        except DetConflictError as exc:
            if exc.code != "scout_file_changed":
                raise
    raise _changed()


def _text(session: Session) -> str | None:
    """None if it can't be read, which must not stop the undo of something else."""
    try:
        return read_text(session.workspace.root / marks_file(session.source_id))
    except DetConfigError:
        return None


def _changed() -> DetConflictError:
    return DetConflictError(
        "The marks for personal data changed at the same time, so this wasn't saved. Try again.",
        code="scout_plan_changed",
    )


def _weaker(session: Session, choices: Marks) -> list[tuple[str, ...]]:
    marks = load_marks(session.workspace.root, session.source_id)
    return loosened(marks, with_choices(marks, choices))


def _weaker_after_undo(session: Session, step: int) -> list[tuple[str, ...]]:
    """Fields that would lose protection. Empty if *step* can't be undone: undoing it says why."""
    last = undoable(Journal(session).entries())
    if last is None or last.seq != step:
        return []
    file = marks_file(session.source_id)
    change = next((c for c in last.changes if c.file == file), None)
    if change is None:
        return []
    now = load_marks(session.workspace.root, session.source_id)
    return loosened(now, from_saved(change.before.get(KEY) or {}))


def _names(paths: Sequence[tuple[str, ...]]) -> str:
    return ", ".join(".".join(path) for path in paths)


def _looks_like(
    session: Session, paths: Sequence[tuple[str, ...]], still: Sequence[tuple[str, ...]] = ()
) -> str:
    """Why *paths* are hidden: what the person marked, and what Scout took them for.

    Also for the fields in them, but for those that are *still* hidden after this.
    """
    root = session.workspace.root
    config = load_pipeline_config(resolve_pipeline_ref(session.source_id, project_root=root).path)
    file = resolve_path(root, config.schema_path)
    drafted: dict[tuple[str, ...], str] = {}
    pulled: set[tuple[str, ...]] = set()
    if file.is_file():
        schema = load_json_schema(file)
        tags = pii_paths(schema).items()
        drafted = {tuple(to_snake_case(part) for part in path): kind for path, kind in tags}
        pulled = {tuple(to_snake_case(part) for part in path) for path, _ in iter_props(schema)}
    marks = load_marks(root, session.source_id)

    def inside(names: Iterable[tuple[str, ...]], path: tuple[str, ...]) -> list[tuple[str, ...]]:
        kept = [n for n in names if n[: len(path)] == path]
        return [n for n in kept if not any(n[: len(s)] == s for s in still)]

    by_person: list[tuple[str, ...]] = []
    by_scout: dict[tuple[str, ...], str] = {}
    for path in paths:
        if marks.get(path) is None and said(marks, path):  # as part of a group
            by_person.append(path)
        by_person += inside((name for name, personal in marks.items() if personal), path)
        above = next((path[:n] for n in range(1, len(path)) if path[:n] in drafted), None)
        kind = drafted[above] if above else guess_from_name(path)
        # Once there are values, the name alone doesn't tell: it can be a number of comments.
        if kind and not (kind == FREE_TEXT and path in pulled and path not in drafted):
            by_scout[path] = kind
        by_scout |= {name: drafted[name] for name in inside(drafted, path)}
    lines = []
    if by_person:
        lines.append(f"You marked {_some([_names([p]) for p in dict.fromkeys(by_person)])}.")
    guesses = [
        f"{_names([path])} for {_LOOKS_LIKE.get(kind, 'personal data')}"
        for path, kind in by_scout.items()
        if kind != PERSONAL and path not in by_person
    ]
    if guesses:
        lines.append(f"Scout took {_some(guesses)}.")
    return " ".join(lines)


def _some(names: list[str]) -> str:
    more = len(names) - _MAX_NAMED
    return ", ".join(names[:_MAX_NAMED]) + (f" and {more} more" if more > 0 else "")
