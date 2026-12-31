"""``CHANGELOG.md`` of a report: what changed since the one before.

A revision is kept as its texts, with what was hidden in them. The journal still has the values, and
once a sample is deleted Scout wouldn't know them any more. The texts are checked again for each
report, so the values of a field that is marked as personal later also disappear from them.

An open question is only quoted while it is open. Someone may have dropped it because of a name in
it that Scout can't know.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from det.scout.journal import Entry
from det.scout.looks import progress
from det.scout.report.render import (
    CHANGES,
    _escape,
    _spaced,
    _text,
    in_place,
    told_step,
    without_known,
)

__all__ = [
    "CHANGES",
    "Revision",
    "from_saved",
    "render_changes",
    "revise",
    "still_open",
    "texts",
    "unique",
    "with_texts",
]


@dataclass(frozen=True)
class Revision:
    day: str
    asked: str = ""  # what the data team asked for
    steps: tuple[str, ...] = ()
    opened: tuple[str, ...] = ()  # open questions that still are
    opened_then: int = 0  # those that aren't any more
    closed: int = 0
    turned: Literal["", "whole", "incomplete"] = ""
    stopped: bool = False  # whether an incomplete report says something else about why it is

    def __bool__(self) -> bool:
        return self != Revision(self.day)


def from_saved(saved: Iterable[Mapping[str, Any]]) -> tuple[Revision, ...]:
    lists = ("steps", "opened")
    return tuple(Revision(**{**one, **{name: tuple(one[name]) for name in lists}}) for one in saved)


def texts(revisions: Iterable[Revision]) -> list[str]:
    return [t for one in revisions for t in (one.asked, *one.steps, *one.opened)]


def unique(questions: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(questions))


def with_texts(revisions: Iterable[Revision], checked: Iterable[str]) -> tuple[Revision, ...]:
    """The same with what became of their ``texts``."""
    left = iter(checked)
    return tuple(
        replace(
            one,
            asked=next(left),
            steps=tuple(next(left) for _ in one.steps),
            opened=unique([next(left) for _ in one.opened]),
        )
        for one in revisions
    )


def still_open(revisions: Iterable[Revision], questions: Sequence[str]) -> tuple[Revision, ...]:
    """The same without the text of questions that aren't among the *questions* any more."""
    found = []
    for one in revisions:
        left = tuple(q for q in one.opened if q in questions)
        gone = len(one.opened) - len(left)
        found.append(replace(one, opened=left, opened_then=one.opened_then + gone))
    return tuple(found)


def revise(
    day: str,
    entries: Sequence[Entry],
    since: int,
    *,
    asked: str,
    questions: tuple[Sequence[str], Sequence[str]],
    partial: tuple[bool, bool],
    why: tuple[str | None, str],
) -> Revision:
    """What is new after the step *since*. The pairs are how it was, and how it is now. *why* it was
    incomplete can be unknown."""
    before, now = questions
    was_partial, is_partial = partial
    turned: Literal["", "whole", "incomplete"] = ""
    if was_partial != is_partial:
        turned = "incomplete" if is_partial else "whole"
    then = [e for e in entries if e.seq <= since]
    return Revision(
        day=day,
        asked=asked,
        steps=tuple(map(_told, _steps_since(entries, since))),
        opened=tuple(q for q in now if q not in before),
        closed=sum(q not in now for q in before),
        turned=turned,
        stopped=was_partial
        and is_partial
        and (why[0] not in (None, why[1]) or progress(then) != progress(entries)),
    )


def _told(entry: Entry) -> str:
    return f"What it is for: {entry.summary}" if entry.kind == "purpose" else told_step(entry)


def _steps_since(entries: Sequence[Entry], since: int) -> list[Entry]:
    """Not what was undone before anyone read of it, nor pulls that failed."""
    count = {e.seq for e in in_place(entries) if e.kind != "error"}
    # Taking back something that an earlier report said is a change too.
    count |= {e.seq for e in entries if e.undoes is not None and e.undoes <= since}
    purposes = [e for e in entries if e.kind == "purpose"]
    before = [e.summary for e in purposes if e.seq <= since]
    if purposes and purposes[-1].summary not in before[-1:]:
        count.add(purposes[-1].seq)
    return [e for e in entries if e.seq > since and e.seq in count]


def render_changes(revisions: Sequence[Revision]) -> str:
    lines = ["# Changes to this report", "The newest are first. Setting names are Scout's own."]
    for at, one in reversed(list(enumerate(revisions))):
        number = sum(earlier.day == one.day for earlier in revisions[: at + 1])
        lines.append(f"## {one.day}{f', number {number}' if number > 1 else ''}")
        if one.asked:
            lines.append(f"**The data team asked:** {_text(one.asked)}")
        changes = []
        if one.turned == "whole":
            changes.append("- The report is a whole one now. The one before was incomplete.")
        elif one.turned:
            changes.append("- The report is incomplete now. The one before was a whole one.")
        if one.stopped:
            changes.append("- What the report says about where Scout stopped is new.")
        changes += [f"- {_escape(without_known(step))}" for step in one.steps]
        changes += [f"- New open question: {_text(q)}" for q in one.opened]
        if number := one.opened_then:
            what = (
                "question was added, and has" if number == 1 else "questions were added, and have"
            )
            changes.append(f"- {number} open {what} been dropped since")
        if number := one.closed:
            what = "question is" if number == 1 else "questions are"
            changes.append(f"- {number} earlier {what} no longer open")
        lines += changes or ["No setting, sample, mark or open question changed."]
    return "\n".join(_spaced(lines)) + "\n"
