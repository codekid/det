"""``scout_inspect`` and ``scout_preview``: a first look at an API's answer. They save none of it.

The journal only says how a look went, without any value, because a source often gets stuck here.

Both ask the person before Scout first contacts a website or sends it a key, and contact it from
a separate process (``run.look``).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, timedelta
from functools import partial
from typing import Any, Literal

import anyio.to_thread
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.errors import DetConfigError, DetError
from det.scout.confirm import declined, may_contact, refuse_private_number
from det.scout.looks import note
from det.scout.plan import PullPlan
from det.scout.run import ScoutRunError, look, plan_pull
from det.scout.session import Session
from det.scout.settings import Settings, plain_paging, to_config
from det.scout.tools import GUESSED_MARKS, about_max_pages, find_setup, only_settings
from det.scout.workspace import Workspace

# What Scout can't tell from an answer, and scout_set needs.
_LOOK_UP = {
    "cursor": "param (the parameter that sends the marker back)",
    "page_number": "param (the parameter for the page number) and first_page (0 or 1)",
    "offset": "param, size_param and page_size (the parameters for skipping records and for the "
    "page size, and the largest size allowed)",
}
_UNREACHABLE = {
    "ConnectionError": "Scout couldn't reach {host}.",
    "SSLError": "{host} has no valid security certificate, so Scout didn't send anything.",
    "ConnectTimeout": "{host} didn't answer in time.",
    "ReadTimeout": "{host} didn't answer in time.",
}
_HIDDEN_PLACE = (
    "The {what}'s place in the answer has a name that looks like data, so Scout doesn't show it. "
    "Find {setting} in the API's documentation."
)
_NOT_YET = (
    "tell the person that Scout can't use this API yet, and offer to write what is known for "
    "their data team: scout_report with incomplete"
)
_CHECK_WEBSITE = "Check the website's spelling and the internet connection, then try again."

Result = dict[str, Any] | InputRequiredResult


async def inspect(
    workspace: Workspace,
    ctx: Context,
    source: str,
    path: str | None,
    query: dict[str, str | int | float | bool] | None,
) -> Result:
    """Ask the API once and say what came back, and which settings it suggests."""
    given = {k: v for k, v in {"path": path, "query": query}.items() if v is not None}
    changes = to_config(Settings.model_validate(given))
    day, _ = _days(None, None)
    asked = await _ask_api(workspace, ctx, source, "inspect", changes, day, day)
    if not isinstance(asked, tuple):
        return asked
    plan, saved, found = asked
    noted = partial(note, Session(workspace, source), "inspect", trying=_trying(changes, saved))
    if problem := website_problem(plan.host, plan.credential, status=found["status"]):
        await anyio.to_thread.run_sync(noted, problem["message"])
        return problem | _only(found, "around")
    if found["answer"] != "json":
        problem = _not_records(plan, found["answer"])
        await anyio.to_thread.run_sync(noted, problem["message"])
        return problem
    empty = "The list of records was empty." if found["records"] == 0 else None
    await anyio.to_thread.run_sync(noted, empty)

    settings, look_up = _suggest(found, saved)
    records, fields = found["records"], len(found["fields"]) + found["more_fields"]
    what = "one record, not a list," if records is None else count(records, "record")
    if records == 0:
        steps = ["The list is empty. Try another path or query, or ask whether there is any data."]
        if saved.get("date_filter"):
            steps = [f"The list is empty for {day}. Call scout_preview with other days."]
    else:
        steps = ["Tell the person in plain words what the fields seem to hold."]
    if path is not None:
        steps.append("Save the path with scout_set if it is the right one.")
    if settings:
        steps.append("Save suggested_settings with scout_set.")
    steps += look_up
    if not settings and not look_up and records != 0:
        steps.append("Then call scout_preview to see what a pull would get.")
    # Told apart by its name only, so it may count something else.
    total = (
        f" It gives {found['total_at']} as {found['total']}, which may be how many there are in "
        "total."
        if found.get("total")
        else ""
    )
    return {
        "message": f"{plan.host} answered with {what} and {count(fields, 'field')}.{total} "
        "Nothing was saved.",
        "next_step": " ".join(steps),
        "suggested_settings": settings,
        **_only(found, "records", "fields", "more_fields", "around"),
    }


async def preview(
    workspace: Workspace,
    ctx: Context,
    source: str,
    first_day: str | None,
    last_day: str | None,
) -> Result:
    """Fetch the first page as a pull would, and say what a pull would save."""
    first, last = _days(first_day, last_day)
    asked = await _ask_api(workspace, ctx, source, "preview", {}, first, last)
    if not isinstance(asked, tuple):
        return asked
    plan, saved, found = asked
    days = {"first_day": first.isoformat(), "last_day": last.isoformat()}
    problem = None
    if not found["records"]:
        problem = "It answered, but a pull would find no records."
    elif "bad_names" in found:
        problem = "Some field names can't be column names, so a pull would fail."
    await anyio.to_thread.run_sync(note, Session(workspace, source), "preview", problem)
    if not found["records"]:
        dates = " Try other days." if saved.get("date_filter") else ""
        return {
            "message": f"{plan.host} answered, but a pull would find no records there.",
            "next_step": "Call scout_inspect to see where the records are, and correct records_at "
            f"with scout_set.{dates}",
            **days,
        }
    if "bad_names" in found:
        return _bad_names(found["bad_names"], found["original_helps"])
    inside, personal = found["inside_personal"], found["personal"]
    fields = len(found["fields"]) + found["more_fields"] - inside
    looks = f" {count(personal, 'field')} may hold personal data." if personal else ""
    if inside:
        looks += " A personal group, such as an address, counts as one field."
    lost = marks_not_found(found)
    return {
        "message": f"The first page has {count(found['records'], 'record')} and "
        f"{count(fields, 'field')}.{looks} Nothing was saved.",
        "next_step": f"{lost}Show the person the fields. Ask whether anything is missing, "
        f"and which fields hold personal data. {GUESSED_MARKS} Then offer to get a "
        "sample with scout_pull.",
        "website": plan.host,
        "key_name": plan.credential,
        "max_pages": plan.max_pages,
        "about_max_pages": about_max_pages(plan.max_pages),
        **(days if saved.get("date_filter") else {}),
        **_only(
            found, "fields", "more_fields", "fields_already_saved", "tables", "marks_not_found"
        ),
    }


async def plan_check(session: Session, options: Mapping[str, Any], name: str) -> PullPlan | None:
    """What a check of a new key would contact. None if Scout can't check one safely."""
    if not await anyio.to_thread.run_sync(only_settings, session):
        return None
    day, _ = _days(None, None)
    try:
        plan = await _plan(session, options, day, day, new_key=name)
    except DetError:
        return None
    return plan if plan.credential == name else None


async def check_key(
    workspace: Workspace, source: str, name: str, host: str, key: str
) -> tuple[bool, str | None]:
    """Send *key*, which isn't saved yet, to *host* once.

    Whether the website surely got it, and what went wrong, for the person.
    The caller has the person's yes for this key, name and website.
    """
    session, _, options, _ = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
    plan = await plan_check(session, options, name)
    if plan is None or plan.host != host:
        return False, (
            "Scout couldn't check the key and didn't send it. The source's settings may have "
            "changed since this page was opened: ask for a new page in your AI app."
        )
    status = kind = None
    try:
        status = (await look(session, plan, "inspect", options=options, typed=key))["status"]
    except DetError as exc:
        status, kind = exc.details.get("status"), exc.details.get("type")
        if not isinstance(status, int) or 200 <= status < 300:
            found = website_problem(host, name, kind=kind)
            why = found["message"] if found else f"The request to {host} failed."
            if exc.code == "scout_no_answer":
                why = f"{host} didn't answer in time."
            return isinstance(status, int), f"Scout couldn't tell whether the key works. {why}"
    if status in (401, 403):
        problem = f"{host} didn't accept this key (HTTP {status}). Check that you copied all of it."
        return True, problem
    if found := website_problem(host, name, status=status):
        return True, f"Scout couldn't tell whether the key works. {found['message']}"
    return True, None


def _trying(changes: Mapping[str, Any], saved: Mapping[str, Any]) -> str:
    """What was other than the saved settings, without saying what it was.

    *changes* are under DET's names. The saved query is sent too, so a part of it is no change.
    """
    query = saved.get("query") or {}
    other = []
    if changes.get("path", saved.get("path")) != saved.get("path"):
        other.append("another path")
    if {**query, **(changes.get("params") or {})} != query:
        other.append("other query parameters")
    return f" with {' and '.join(other)}" if other else ""


def marks_not_found(found: Mapping[str, Any]) -> str:
    """A field can also be missing because it is rare, so this is no error."""
    if not (names := found.get("marks_not_found")):
        return ""
    return (
        f"The person's choice about {', '.join(names)} fits no field here. Check the name, and "
        "correct it with scout_mark if it is wrong. "
    )


async def _ask_api(
    workspace: Workspace,
    ctx: Context,
    source: str,
    task: Literal["inspect", "preview"],
    changes: Mapping[str, Any],
    first: date,
    last: date,
) -> Result | tuple[PullPlan, dict[str, Any], dict[str, Any]]:
    """The plan, the saved settings and what was found, or the answer to give instead."""
    session, saved, options, left = await anyio.to_thread.run_sync(
        find_setup, workspace, source, changes
    )
    if left:
        return {"message": f"{source} isn't set up yet, so nothing was asked.", "next_step": left}
    # Its file is never loaded here, so say so if that would leave something out.
    if not await anyio.to_thread.run_sync(only_settings, session):
        raise _own_code()
    plan = await _plan(session, options, first, last)
    allowed = await may_contact(session, ctx, plan)
    if isinstance(allowed, InputRequiredResult):
        return allowed
    if not allowed:
        if key := plan.credential:
            so, wrong = f"{key} wasn't sent to {plan.host}", "the website or the key"
        else:
            so, wrong = f"{plan.host} wasn't contacted", "the website"
        return declined(so, f", such as {wrong}")
    try:
        return plan, saved, await look(session, plan, task, options=options)
    except ScoutRunError as exc:
        status, kind = exc.details.get("status"), exc.details.get("type")
        found = website_problem(plan.host, plan.credential, status=status, kind=kind)
        if exc.details.get("type") == "JSONDecodeError":
            found = _not_records(plan, "not_json")
        # Other failures are Scout's own or the settings', and say nothing about the website.
        problem = found["message"] if found else None
        if exc.code == "scout_no_answer":
            problem = f"{plan.host} didn't answer in time."
        elif exc.code == "http_other_host":
            problem = f"{plan.host} leads to another website, and Scout doesn't follow it."
        if problem:
            trying = _trying(changes, saved)
            await anyio.to_thread.run_sync(note, session, task, problem, trying)
        if found is None:
            raise
        return found


async def _plan(
    session: Session,
    options: Mapping[str, Any],
    first: date,
    last: date,
    new_key: str | None = None,
) -> PullPlan:
    plan = await plan_pull(
        session,
        interval_start=first.isoformat(),
        interval_end=(last + timedelta(days=1)).isoformat(),
        options=options,
        settings_only=True,
        new_key=new_key,
    )
    if plan.host is None:
        raise _own_code()
    refuse_private_number(plan)
    return plan


def chosen_days(first: str | None, last: str | None) -> tuple[date, date, date]:
    """The first and last day, and the day after, where DET's interval ends."""
    start, end = _days(first, last)
    return start, end, end + timedelta(days=1)


def _own_code() -> ScoutRunError:
    return ScoutRunError(
        "This source has its own code, which can contact any website, so Scout can't try it "
        "safely without a pull.",
        code="scout_look_custom_code",
    )


def _days(first: str | None, last: str | None) -> tuple[date, date]:
    """Both included. The day before today if neither is given."""
    try:
        end = date.fromisoformat(last or first or str(date.today() - timedelta(days=1)))
        start = date.fromisoformat(first) if first else end
    except ValueError as exc:
        raise DetConfigError(
            "Give days as year-month-day, such as 2026-01-31.", code="scout_dates"
        ) from exc
    if end < start:
        raise DetConfigError("last_day can't be before first_day.", code="scout_dates")
    return start, end


def website_problem(
    host: str | None, key: str | None, *, status: Any = None, kind: Any = None
) -> dict[str, Any] | None:
    """What to say if the website couldn't be reached or refused."""
    if kind in _UNREACHABLE and status is None:
        return {"message": _UNREACHABLE[kind].format(host=host), "next_step": _CHECK_WEBSITE}
    if not isinstance(status, int) or 200 <= status < 300:
        return None
    if status == 403 and not key:
        what = "refused the request"
        do = (
            "Check in the API's documentation whether it needs a key (key_name) or a header such "
            "as User-Agent (headers), and that this is the API's address and not a website for "
            "people."
        )
    elif status in (401, 403):
        what = f"didn't accept {key}" if key else "wants a key"
        do = (
            "Ask the person to check that the key is still valid and may read this data. If they "
            "have another one, call scout_connect_secret so that they can enter it. Scout "
            "can only send a key as a "
            f"bearer token: if the API's documentation asks for another way, {_NOT_YET}."
            if key
            else "Find out how to get a key, then call scout_set with key_name."
        )
    elif status in (404, 410):
        what, do = "has nothing at this path", "Check path in the API's documentation."
    elif status == 429:
        what, do = "says it was asked too often", "Wait a few minutes, then try again."
    elif 300 <= status < 400:
        what = "says the data has moved, and Scout doesn't follow it to another address"
        do = "Find the current website and path in the API's documentation."
    elif status >= 500:
        what, do = "has a problem of its own", "Try again later."
    else:
        what = "didn't accept the request"
        do = "Look for required parameters in the API's documentation, then set query."
    return {"message": f"{host} {what} (HTTP {status}).", "next_step": do, "status": status}


def _not_records(plan: PullPlan, answer: str) -> dict[str, Any]:
    what, do = {
        "empty": ("sent an empty answer", "Check path in the API's documentation."),
        "web_page": (
            "sent a web page, not data",
            "Find the API's address in its documentation. It often differs from the website "
            "people visit.",
        ),
        "mixed": (
            "sent a list that holds other things than records, and a pull would lose those",
            "Look for another path or format in the API's documentation. If there is none, "
            f"{_NOT_YET}.",
        ),
        "too_big": (
            "sent more than Scout can look at",
            "Find the parameter for the page size in the API's documentation, and ask for fewer "
            "records with query.",
        ),
    }.get(
        answer,
        (
            "sent something that isn't JSON",
            "Look for a JSON version in the API's documentation. Scout can't read other formats: "
            f"if there is none, {_NOT_YET}.",
        ),
    )
    return {"message": f"{plan.host} {what}.", "next_step": do}


def _bad_names(names: list[str], original_helps: bool) -> dict[str, Any]:
    if original_helps:
        return {
            "message": "Some field names clash or can't be part of a column name once DET has "
            "tidied them, so a pull would fail. For example, +1 and -1 both become 1.",
            "next_step": "Call scout_set with field_names: original to keep the names as the API "
            "sends them, then call scout_preview again.",
        }
    which = f": {', '.join(names[:10])}" if names else ""
    return {
        "message": f"Some field names can't be column names, so a pull would fail{which}.",
        "next_step": "Tell the person that Scout can't pull this data yet, unless the API's "
        "documentation shows a way to leave those fields out.",
    }


def _suggest(
    found: Mapping[str, Any], saved: Mapping[str, Any]
) -> tuple[dict[str, Any], list[str]]:
    """Settings the answer points to that aren't saved yet, and what it can't tell."""
    settings: dict[str, Any] = {}
    look_up: list[str] = []
    if found.get("records_at_hidden"):
        look_up.append(_HIDDEN_PLACE.format(what="list", setting="records_at"))
    elif found["records"] is not None and saved.get("records_at", "") != found["records_at"]:
        settings["records_at"] = found["records_at"]
    if saved.get("paging") not in (None, {"how": "auto"}) or not found["records"]:
        return settings, look_up

    if found.get("paging_hidden"):
        return settings, [*look_up, _HIDDEN_PLACE.format(what="next page", setting="paging")]
    paging, total_at = plain_paging(found["paging"]), found["total_at"]
    how = paging["how"]
    if how in _LOOK_UP:
        # Without what suggest_rest_config had to guess.
        known = {k: v for k, v in paging.items() if k in ("how", "next_at", "total_at")}
        look_up.append(
            f"The answer comes in pages. Find {_LOOK_UP[how]} in the API's documentation, then "
            f"call scout_set with paging: {known} and those."
        )
    elif how != "single_page":
        settings["paging"] = paging
    elif total_at:
        look_up.append(
            f"The answer holds only some of the records: {total_at} is higher than what came. "
            "Find out how to ask for more in the API's documentation, then set paging."
        )
    else:
        look_up.append(
            "The answer shows no sign of more pages, but some APIs don't say. Check the API's "
            "documentation, then set paging: single_page if there is only one."
        )
    return settings, look_up


def count(number: int, thing: str) -> str:
    return f"{number} {thing}{'' if number == 1 else 's'}"


def _only(found: Mapping[str, Any], *names: str) -> dict[str, Any]:
    return {name: found[name] for name in names if found.get(name)}
