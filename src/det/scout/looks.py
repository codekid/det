"""What the journal keeps of looks at an API, and what it says about where a source got stuck.

A look with the saved settings is noted whether it fails or works. One with another path or query
is only noted if it fails: that it works says nothing about the saved ones.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from det.scout.journal import Entry, Journal
from det.scout.session import Session

Task = Literal["inspect", "preview"]
_WHAT: dict[Task, str] = {
    "inspect": "Looking at the API",
    "preview": "Trying the first page of a pull",
}


@dataclass(frozen=True)
class Progress:
    problem: Entry | None  # the last thing that failed and that nothing since has settled
    changed: bool  # whether the settings changed after it
    worked: bool  # whether a look or a pull worked with the settings there are now
    worked_since: bool  # whether that was after the problem


def note(session: Session, task: Task, problem: str | None, trying: str = "") -> None:
    """Write down how a look went. *trying*: what was other than the saved settings."""
    if problem is None and trying:
        return
    what = f"{_WHAT[task]} stopped{trying}. {problem}" if problem else f"{_WHAT[task]} worked."
    journal = Journal(session)
    # The same again, with the same settings, is nothing new.
    for entry in reversed(journal.entries()):
        if _sets(entry) or entry.kind in ("pull", "error"):
            break
        if entry.kind == "inspect" and entry.summary.startswith(_WHAT[task]):
            if entry.summary == what:
                return
            break
    journal.append("inspect", what, by="scout")


def progress(entries: Sequence[Entry]) -> Progress:
    failed: dict[str, Entry] = {}
    worked = changed = 0
    for entry in entries:
        if _sets(entry):
            changed = entry.seq
        elif entry.kind == "pull":
            failed, worked = {}, entry.seq
        elif entry.kind == "error":
            failed["pull"] = entry
        elif entry.kind == "inspect":
            task, rest = _read(entry.summary)
            if rest == " worked.":
                worked = entry.seq
                # A preview does all that an inspect does, and checks more.
                failed = {k: e for k, e in failed.items() if k == "pull" or _still_open(task, k)}
            elif rest.startswith(" stopped. "):
                failed[f"{task}"] = entry
            elif rest:
                failed[f"{task} other"] = entry
    # One with settings nobody saved only matters if nothing else failed.
    with_saved = [e for k, e in failed.items() if not k.endswith("other")]
    last = max(with_saved or failed.values(), key=lambda e: e.seq, default=None)
    after = last.seq if last else 0
    return Progress(
        problem=last,
        changed=last is not None and changed > after,
        worked=worked > changed,
        worked_since=worked > max(changed, after),
    )


def _read(summary: str) -> tuple[Task | None, str]:
    """Which look it was, and how it went."""
    for task, what in _WHAT.items():
        if summary.startswith(what):
            return task, summary.removeprefix(what)
    return None, ""


def _still_open(task: str | None, failed: str) -> bool:
    """Whether *failed* is still open after *task* worked."""
    return task == "inspect" and failed.startswith("preview")


def _sets(entry: Entry) -> bool:
    """Whether it changed a setting. Marks and the purpose don't matter to the API."""
    return entry.kind not in ("pii", "purpose") and bool(entry.changes)
