"""``scout_sample`` and ``scout_reset``: look at the pulled samples, or delete them.

The samples are read in a separate process (``run.read_samples``), which contacts no website.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import Any

import anyio.to_thread
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.errors import DetConfigError
from det.scout.confirm import agreed_fields, confirm_reset, declined, forget_agreed, may_show
from det.scout.journal import Journal
from det.scout.look import Result, chosen_days, count, marks_not_found
from det.scout.marks import load_marks
from det.scout.run import read_samples, recover_interrupted, start_over
from det.scout.samples import STARTED_OVER, Sample, left_over
from det.scout.samples import saved as saved_samples
from det.scout.session import Session
from det.scout.tools import existing, only_settings
from det.scout.workspace import Workspace

RECORDS = 10
MAX_RECORDS = 200
_MAX_ASKED = 10  # fields in one question, so that a person reads them all
_TRIES = 3
_MAX_NAMES = 40
_OTHER_SETTINGS = {
    "message": "The samples were made with other settings than the ones saved now, so Scout can't "
    "tell where their records are.",
    "next_step": "Take the change back with scout_undo, or offer to pull again with scout_pull: "
    "the new sample replaces them.",
}


async def sample(
    workspace: Workspace,
    ctx: Context,
    source: str,
    first_day: str | None,
    last_day: str | None,
    fields: list[str] | None,
    real_values: list[str] | None,
    records: int,
) -> Result:
    session = await anyio.to_thread.run_sync(existing, workspace, source)
    await anyio.to_thread.run_sync(recover_interrupted, session)
    kept = sorted(await anyio.to_thread.run_sync(saved_samples, session), key=lambda s: s.start)
    if not kept:
        return await anyio.to_thread.run_sync(_no_samples, session)
    chosen = _chosen(kept, first_day, last_day)
    if not any(wanted for _, wanted in chosen):
        return {
            "message": "No sample holds those days.",
            "next_step": "Choose days from samples, or pull those days with scout_pull.",
            "samples": [_days(one) for one in kept],
        }
    plain = await anyio.to_thread.run_sync(only_settings, session)

    async def read(show: Sequence[str]) -> dict[str, Any]:
        """Again if the marks change meanwhile: a field marked just now must not be shown."""
        for _ in range(_TRIES):
            marks = await anyio.to_thread.run_sync(load_marks, workspace.root, source)
            found = await read_samples(
                session,
                chosen,
                days=_days,
                settings_only=plain,
                show=show,
                only=fields or [],
                limit=records,
            )
            if marks == await anyio.to_thread.run_sync(load_marks, workspace.root, source):
                return found
        raise DetConfigError(
            "The marks for personal data keep changing, so nothing was shown. Try again.",
            code="scout_plan_changed",
        )

    asked = list(dict.fromkeys(real_values or []))
    setup = kept[-1].setup  # samples of another one are replaced, never kept together
    show = agreed_fields(session, setup, asked)
    found = await read(show)
    if "records" not in found:
        return dict(_OTHER_SETTINGS)
    _check_names("fields", fields or [], found["fields"])
    if asked:
        if not plain:  # its code could change what a field holds, and must not get the key
            raise DetConfigError(
                "This source has its own code, so Scout only shows shapes. Leave out real_values.",
                code="scout_look_custom_code",
            )
        # Checked before asking: the question must only hold names of real fields.
        _check_names("real_values", asked, found["fields"])
        _check_showable(asked, found["fields"])
        if show != asked:
            allowed = await may_show(session, ctx, setup, asked)
            if isinstance(allowed, InputRequiredResult):
                return allowed
            if not allowed:
                return declined(
                    "no real values were shown", ", or which fields they'd rather keep private"
                )
            found = await read(asked)
            if "records" not in found:  # changed while the person was answering
                return dict(_OTHER_SETTINGS)
            _check_showable(asked, found["fields"])  # one may have been marked meanwhile
    shown = [one for one, wanted in chosen if wanted]
    return _answer(shown, len(kept) - len(shown), found, asked, show)


def _no_samples(session: Session) -> dict[str, Any]:
    if left_over(session):
        return {
            "message": f"There are no samples of {session.source_id}: deleting them was cut off.",
            "next_step": "Offer to finish it with scout_reset.",
        }
    deleted = [e for e in Journal(session).entries() if e.summary.startswith(STARTED_OVER)]
    if deleted:
        day = _local_day(deleted[-1].at)
        return {
            "message": f"There are no samples of {session.source_id}: they were deleted on {day}.",
            "next_step": "Offer to get a new one with scout_pull.",
        }
    return {
        "message": f"Nothing has been pulled for {session.source_id} yet.",
        "next_step": "Call scout_status to see what is left to do before scout_pull.",
    }


def _answer(
    shown: list[Sample],
    others: int,
    found: dict[str, Any],
    asked: list[str],
    agreed: list[str],
) -> dict[str, Any]:
    """*others*: how many samples there are besides those *shown*. *agreed*: the fields of *asked*
    that the person had said yes to before this call.
    """
    rows = found["records"]
    marked = {name for name, kind in found["fields"].items() if kind == "personal"}
    # A group stands for all that is in it.
    personal = [name for name in found["fields"] if name in marked and not _parents(name) & marked]
    message = f"{len(rows)} of {count(found['of'], 'record')}. "
    if asked:
        message += f"Real values: {', '.join(asked)}. Everything else is"
    else:
        message += "Values are"
    message += " shown as shapes, not real values."
    if agreed:
        message += (
            f" The person agreed to {', '.join(agreed)} earlier, so Scout didn't ask about "
            f"{'it' if len(agreed) == 1 else 'them'} again."
        )
    if left := found["too_long"]:
        message += f" {count(left, 'more record')} would have made the answer too long."
    steps = [lost.strip()] if (lost := marks_not_found(found)) else []
    if left:
        steps.append("To see more records, name only some fields.")
    if other := found["other_settings"]:
        message += f" {count(other, 'sample')} made with other settings can't be read."
    steps.append(
        "Put the records in your reply, as a table of the fields that matter most: the app may "
        "not show this answer to the person. Tell them in plain words what the records hold."
    )
    if not asked:
        steps.append(
            "If they want real values, ask which fields, leave out any that could hold names or "
            "other personal data, and pass the rest as real_values."
        )
    if others:
        message += f" {count(others, 'other sample')} left out."
        steps.append("To compare all samples, leave out first_day and last_day.")
    different = found["differences"]
    if different and different["may_break"]:
        steps.append(
            "Tell them that the data may have changed its format (may_break). That is for the data "
            "team to decide on: don't change any setting for it."
        )
    elif different and not different["found"]:
        message += " The samples have the same fields and types."
    elif len(shown) == 1 and not others and shown[0].dated:
        steps.append("To see whether the data differs over time, pull other days too.")
    answer: dict[str, Any] = {
        "message": message,
        "next_step": " ".join(steps),
        "samples": [_days(one) for one in shown],
        "records": rows,
    }
    if personal:
        answer["never_shown"] = {"why": "marked as personal data", "fields": personal[:_MAX_NAMES]}
        if len(personal) > _MAX_NAMES:
            answer["never_shown"]["more_fields"] = len(personal) - _MAX_NAMES
    if different and different["found"]:
        answer["differences"] = {name: value for name, value in different.items() if value}
    return answer


def _parents(name: str) -> set[str]:
    parts = name.split(".")
    return {".".join(parts[:n]) for n in range(1, len(parts))}


def _chosen(kept: list[Sample], first: str | None, last: str | None) -> list[tuple[Sample, bool]]:
    """Every sample, and whether it holds some of the days asked for."""
    if first is None and last is None:
        return [(one, True) for one in kept]
    if not all(one.dated for one in kept):
        raise DetConfigError(
            "This source has no date_filter, so its sample isn't of any days. Leave out first_day "
            "and last_day.",
            code="scout_dates",
        )
    start, _, end = chosen_days(first, last)
    return [
        (one, one.start[:10] < end.isoformat() and start.isoformat() < one.end[:10]) for one in kept
    ]


def _local_day(at: str) -> date:
    """The day on the person's own calendar. Scout saves times in UTC."""
    return datetime.fromisoformat(at).astimezone().date()


def _days(one: Sample) -> str:
    if not one.dated:
        return f"pulled {_local_day(one.run)}"
    last = date.fromisoformat(one.end[:10]) - timedelta(days=1)
    return " to ".join(dict.fromkeys((one.start[:10], last.isoformat())))


def _check_names(setting: str, names: Sequence[str], fields: Mapping[str, str]) -> None:
    if any(name not in fields for name in names):  # not repeated: it could be anything
        some = ", ".join(list(fields)[:40])
        raise DetConfigError(
            f"{setting} holds a name that isn't a field of this source. Its fields: {some}.",
            code="scout_no_such_field",
        )


def _check_showable(names: Sequence[str], fields: Mapping[str, str]) -> None:
    if personal := [name for name in names if fields[name] == "personal"]:
        raise DetConfigError(
            f"Scout never shows fields marked as personal data: {', '.join(personal)}. Leave them "
            "out of real_values. Only if the person says that a mark is wrong, call scout_mark.",
            code="scout_personal_field",
        )
    if groups := [name for name in names if fields[name] == "group"]:
        raise DetConfigError(
            f"{groups[0]} holds other fields. Name the ones to show, such as {groups[0]}.id.",
            code="scout_field_group",
        )
    if len(names) > _MAX_ASKED:
        raise DetConfigError(
            f"Name at most {_MAX_ASKED} fields in real_values, so that the person can check each.",
            code="scout_too_many_fields",
        )


async def reset(workspace: Workspace, ctx: Context, source: str) -> Result:
    session = await anyio.to_thread.run_sync(existing, workspace, source)
    await anyio.to_thread.run_sync(recover_interrupted, session)
    kept = await anyio.to_thread.run_sync(saved_samples, session)
    if not kept and not left_over(session):
        nothing = await anyio.to_thread.run_sync(_no_samples, session)
        return nothing | {"message": f"{nothing['message']} There is nothing to delete."}
    runs = await confirm_reset(session, ctx, tuple(one.run for one in kept))
    if isinstance(runs, InputRequiredResult):
        return runs
    if runs is None:
        return declined("nothing was deleted")
    forget_agreed(session)
    entry = await anyio.to_thread.run_sync(start_over, session, runs)
    return {
        "message": f"{entry.summary} The settings, marks and history are still there.",
        "next_step": "Ask what the person wants to change. scout_set changes a setting, and "
        "scout_pull gets a new sample.",
    }
