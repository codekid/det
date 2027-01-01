"""Ask the person before a pull, record their yes as an approval, then pull.

Also asks before Scout first contacts a website or sends it a key (``may_contact``), shows the AI
real values (``may_show``), deletes samples (``confirm_reset``) or writes the report
(``confirm_report``).

The question goes to the client's own form, or to a page in the browser if it has none. Never
to the chat, where the model could answer it.

On protocol 2026-07-28 a tool can't wait for a form: it returns the question, and the client
calls it again with the answer. Older clients answer while the tool waits.
"""

from __future__ import annotations

import getpass
import secrets as tokens
import socket
import time
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

import anyio
import anyio.to_thread
from mcp.server.elicitation import AcceptedElicitation, render_elicitation_schema
from mcp.server.mcpserver import Context
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    InputRequiredResult,
)
from pydantic import BaseModel, Field, ValidationError

from det.runtime.approval import (
    approval_heartbeat,
    claim_approval,
    consume_approval,
    create_approval,
)
from det.scaffold.onboard import PiiMode
from det.scout.page import ask_in_browser
from det.scout.plan import PullPlan, config_digest, host_url, is_private, is_private_number
from det.scout.run import OnStep, ScoutRunError, plan_pull, run_pull
from det.scout.sandbox import PULL_COMMAND, pull_argv
from det.scout.session import Session

if TYPE_CHECKING:
    from det.scout.report.write import Draft

# Plans shown in a form and not answered yet, by one-time ticket. Taking a plan out when its
# answer arrives means one yes can't start two pulls, even if the client repeats the call.
_shown: dict[str, tuple[_Ask, Session, Any, float]] = {}
_MAX_SHOWN = 20
_ANSWER_SECONDS = 10 * 60
_LOOKUP_SECONDS = 3
SAMPLE_PAGES = 3


class _Answer(BaseModel):
    # A choice with no default, because a tick box can be submitted while it's off. Cursor sent
    # "accept" with the box off in a test where the person was asked to tick it.
    # No comes first in every question, in case an app picks the first answer by itself.
    answer: Literal["No, cancel", "Yes, pull this data"] = Field(title="Pull this data?")


class _KeyAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, send it"] = Field(title="Send this key?")


class _ContactAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, contact it"] = Field(title="Contact this website?")


class _ShowAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, show them"] = Field(title="Show real values?")


class _ResetAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, delete it"] = Field(title="Delete this data?")


class _UnmarkAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, not personal"] = Field(title="Not personal data?")


class _ReportAnswer(BaseModel):
    answer: Literal["No, cancel", "Yes, write it"] = Field(title="Write this report?")


@dataclass(frozen=True)
class _Ask:
    """A kind of question. The form has a yes that says what it agrees to."""

    name: str
    form: type[
        _Answer
        | _KeyAnswer
        | _ContactAnswer
        | _ShowAnswer
        | _ResetAnswer
        | _UnmarkAnswer
        | _ReportAnswer
    ]
    yes: str


_PULL = _Ask("pull", _Answer, "Yes, pull this data")
_SEND_KEY = _Ask("key", _KeyAnswer, "Yes, send it")
_CONTACT = _Ask("website", _ContactAnswer, "Yes, contact it")
_SHOW = _Ask("values", _ShowAnswer, "Yes, show them")
_RESET = _Ask("reset", _ResetAnswer, "Yes, delete it")
_UNMARK = _Ask("marks", _UnmarkAnswer, "Yes, not personal")
_REPORT = _Ask("report", _ReportAnswer, "Yes, write it")
# Which websites Scout may contact, in which project, and with which key (None: without one).
# Only in memory: the AI could edit a file.
_allowed: set[tuple[Path, str | None, str]] = set()
# Fields the AI may see real values of, as (project, source, setup, field). With another setup
# the same name can hold something else. In memory for the same reason.
_may_see: set[tuple[Path, str, str | None, str]] = set()
_forgotten: Counter[tuple[Path, str]] = Counter()  # how often, by project and source
_new_keys: Counter[tuple[Path, str]] = Counter()  # how often one was saved, by project and name


async def confirm_and_pull(
    session: Session,
    ctx: Context,
    *,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    secrets: Sequence[str] = (),
    pages: int = SAMPLE_PAGES,
    settings_only: bool = False,
    on_step: OnStep | None = None,
) -> dict[str, Any] | InputRequiredResult | None:
    """Pull a sample once the person agrees. None, with nothing written, if they don't.

    A tool must return an ``InputRequiredResult`` as it is: it holds the question, and the
    client will call the tool again with the answer.

    Returns ``run_pull``'s result, the ``approval`` id and the ``plan`` that was agreed to, which
    can differ from the arguments when the client calls again with the answer.

    As with the CLI, a finished pull leaves its approval ``consumed`` and a failed one
    ``claimed``. Either way the next pull asks again.
    """
    if ctx.request_state is not None:
        plan, agreed = _answered(session, ctx, ctx.request_state)
    else:
        plan = await plan_pull(
            session,
            interval_start=interval_start,
            interval_end=interval_end,
            pii=pii,
            secrets=secrets,
            pages=pages,
            settings_only=settings_only,
        )
        # Don't ask about a pull that would be refused.
        pull_argv(session, plan)
        refuse_private_number(plan)
        question = describe(session, plan, await where_it_leads(plan.host) if plan.host else "")
        if _form_needs_second_call(ctx):
            return _question(session, plan, question, _PULL)
        before = _keys_so_far(session, plan)
        agreed = await _ask(ctx, question, _PULL)
        if agreed and _keys_so_far(session, plan) != before:
            raise _another_key()
    if not agreed:
        return None

    root, settings = session.workspace.root, session.settings()
    if config_digest(root, session.source_id) != plan.config_digest:
        raise ScoutRunError(
            "The source's setup changed while waiting for an answer. Ask for the pull again.",
            code="scout_plan_changed",
        )
    argv = pull_argv(session, plan)  # checks for links again: the approval is saved there
    approval = create_approval(
        root,
        command=PULL_COMMAND,
        argv=argv,
        approved_by=f"{getpass.getuser()}@scout",
        settings=settings,
        source="scout",
    )["id"]
    claim_approval(root, PULL_COMMAND, argv, approval, require=True, settings=settings)
    with approval_heartbeat(root, approval, settings=settings):
        result = await run_pull(session, plan, on_step=on_step)
    consume_approval(root, approval, settings=settings)
    return result | {"approval": approval, "plan": plan}  # for the journal


async def may_contact(session: Session, ctx: Context, plan: PullPlan) -> bool | InputRequiredResult:
    """Whether Scout may contact the website in *plan*, with its key if it has one.

    Asks the person if needed. A tool must return an ``InputRequiredResult`` as it is (see
    ``confirm_and_pull``).

    The AI picks the website, so a mistake could lead anywhere, and could give the key to a
    stranger. A yes counts until the server stops. One to a key covers the website too, but not
    the other way round, and neither covers a pull. It isn't an approval: nothing is written.
    """
    if plan.host is None:  # its own code decides, so there is no website to ask about
        return False
    ask = _SEND_KEY if plan.credential else _CONTACT
    if ctx.request_state is not None:
        answered = _take(session, ctx, ctx.request_state, ask)
        # A no counts even if the question is no longer open: a new key's page may have been a yes.
        if not (answered[1] if answered else _says_yes(ctx, ask)):
            return False
        if answered:
            _allow(session, answered[0])
    # A used or old ticket lands here too: this only reads, so asking again does no harm.
    if (session.workspace.root, plan.credential, plan.host) in _allowed:
        return True
    question = describe_contact(session, plan, await where_it_leads(plan.host))
    if _form_needs_second_call(ctx):
        return _question(session, plan, question, ask)
    before = _keys_so_far(session, plan)
    if not await _ask(ctx, question, ask):
        return False
    if _keys_so_far(session, plan) != before:
        raise _another_key()
    _allow(session, plan)
    return True


def agreed_fields(session: Session, setup: str | None, fields: Collection[str]) -> list[str]:
    """Those of *fields* that the person has agreed to show, in samples made with *setup*."""
    about = (session.workspace.root, session.source_id, setup)
    return [name for name in fields if (*about, name) in _may_see]


def forget_agreed(session: Session) -> None:
    """After a reset or a new mark the person is asked about every field again."""
    about = (session.workspace.root, session.source_id)
    _forgotten[about] += 1
    _may_see.difference_update([one for one in _may_see if one[:2] == about])
    # A late yes to a question from before that must not count either.
    for ticket, (ask, shown_for, *_) in list(_shown.items()):
        if (ask, shown_for) == (_SHOW, session):
            del _shown[ticket]


async def may_show(
    session: Session, ctx: Context, setup: str | None, fields: Sequence[str]
) -> bool | InputRequiredResult:
    """Whether the AI may see real values of *fields*. Asks about those not agreed to yet.

    The caller has checked that they are fields of this source and not marked as personal. A tool
    must return an ``InputRequiredResult`` as it is (see ``confirm_and_pull``).
    """
    answered = _take(session, ctx, ctx.request_state, _SHOW) if ctx.request_state else None
    if answered:
        shown, agreed = answered
        if not agreed:
            return False
        _let_see(session, *shown)
    old = agreed_fields(session, setup, fields)
    new = tuple(name for name in fields if name not in old)
    if not new:
        return True
    question = "\n".join(
        (
            f"Let the AI see real values of {', '.join(new)}?",
            f"From {session.source_id}. They leave this computer: the AI's provider gets them too.",
            "Say no if they could hold names or other personal data. A yes lasts until Scout "
            "restarts or the source is reset.",
        )
    )
    if _form_needs_second_call(ctx):
        return _question(session, (setup, new), question, _SHOW)
    about = (session.workspace.root, session.source_id)
    before = _forgotten[about]
    if not await _ask(ctx, question, _SHOW):
        return False
    if _forgotten[about] != before:  # while the question was open
        raise ScoutRunError(
            "The source was reset while waiting for an answer, or its marks for personal data "
            "changed, so no real values were shown.",
            code="scout_plan_changed",
        )
    _let_see(session, setup, new)
    return True


def _let_see(session: Session, setup: str | None, fields: Sequence[str]) -> None:
    about = (session.workspace.root, session.source_id, setup)
    _may_see.update((*about, name) for name in fields)


async def may_unmark(
    session: Session,
    ctx: Context,
    fields: Sequence[tuple[str, ...]],
    weaker: Sequence[tuple[str, ...]],
    likely: str,
) -> bool | InputRequiredResult:
    """Whether *fields* may lose their protection. *likely* says why they are hidden.

    *weaker* are the marks this changes. A yes only counts for the same ones.
    """
    asked = (tuple(fields), tuple(weaker))
    if ctx.request_state is not None:
        answered = _take(session, ctx, ctx.request_state, _UNMARK)
        if answered is None or answered[0] != asked:
            raise _too_late("changed", "change")
        return answered[1]
    names = ", ".join(".".join(path) for path in fields)
    question = "\n".join(
        (
            f"Stop hiding {names} as personal data?",
            f"From {session.source_id}, with everything inside. {likely}".rstrip(),
            "After a yes, the AI may ask you to show real values, and the report won't hide them.",
        )
    )
    if _form_needs_second_call(ctx):
        return _question(session, asked, question, _UNMARK)
    return await _ask(ctx, question, _UNMARK)


async def confirm_reset(
    session: Session, ctx: Context, runs: tuple[str, ...]
) -> tuple[str, ...] | InputRequiredResult | None:
    """The samples the person agreed to delete, or None after a no.

    They can differ from *runs* when the client calls again with the answer.
    """
    if ctx.request_state is not None:
        answered = _take(session, ctx, ctx.request_state, _RESET)
        if answered is None:
            raise _too_late("deleted", "reset")
        shown, agreed = answered
        return shown if agreed else None
    what = f"{len(runs)} sample{'' if len(runs) == 1 else 's'}" if runs else "what is left"
    question = "\n".join(
        (
            f"Delete {what} of {session.source_id} from this computer?",
            "This can't be undone. The tables and fields made from the data go too.",
            "The settings, marks and history stay.",
        )
    )
    if _form_needs_second_call(ctx):
        return _question(session, runs, question, _RESET)
    return runs if await _ask(ctx, question, _RESET) else None


async def confirm_report(
    session: Session, ctx: Context, draft: Draft
) -> bool | InputRequiredResult:
    """Whether to write *draft*, which must be the one the person was shown."""
    if ctx.request_state is not None:
        answered = _take(session, ctx, ctx.request_state, _REPORT)
        if answered is None or (answered[1] and answered[0] != draft):
            raise _too_late("written", "report", "The source or the report changed meanwhile, or ")
        return answered[1]
    replaces = "It replaces the one from before. " if draft.there else ""
    if gone := {name for name, _ in draft.there} - {name for name, _ in draft.files}:
        replaces = f"It replaces the one from before and deletes {len(gone)} of its files. "
    if draft.edited:
        replaces = replaces if gone else ""
        replaces += f"Changes someone made to {' and '.join(draft.edited)} will be lost. "
    if draft.adds:
        replaces += f"It says that the data team asked: {_quoted(draft.adds, 120)} "
    if draft.dropped:
        replaces += _drops(draft.dropped)
    keeps = ""
    if draft.kept:
        keeps = f" The request in it needs a personal value, in {kept_in(draft.kept)}."
    holds = draft.holds if draft.key_unread else f"{draft.holds}, and no keys"
    about = f"It says how to get the data and names {draft.fields} fields. It holds {holds}.{keeps}"
    if not draft.sampled:
        about = f"It says where Scout stopped and what is known so far.{keeps}"
        if not draft.compared:
            about += (
                " Without a sample, Scout can't find names in it, only keys, email addresses and "
                "phone numbers."
            )
    if draft.key_unread:
        about += " Scout couldn't read the saved key, so it can't tell if the key is in there."
    what = "an incomplete report" if draft.partial else "the report"
    question = "\n".join(
        (
            f"Write {what} about {session.source_id} for your data team?",
            f"{replaces}{about}",
            f"Saved to: {session.report_dir}. Nothing is sent.",
        )
    )
    if _form_needs_second_call(ctx):
        return _question(session, draft, question, _REPORT)
    return await _ask(ctx, question, _REPORT)


def _quoted(text: str, longest: int) -> str:
    """On one line and inside its quotes, so that it can't look like Scout's own words."""
    text = " ".join(text.split()).replace('"', "'")
    return f'"{text[:longest]}…"' if len(text) > longest else f'"{text}"'


def _drops(questions: Sequence[str]) -> str:
    first = _quoted(questions[0], 60)
    if len(questions) == 1:
        return f"It drops the open question {first} "
    return f"It drops {len(questions)} earlier open questions, such as {first} "


def kept_in(parts: Sequence[str]) -> str:
    """The names in it come from the AI, so none may look like a line of Scout's own."""
    lines = [" ".join(part.split()) for part in parts[:3]]
    more = f" and {len(parts) - 3} more" if len(parts) > 3 else ""
    return ", ".join(f"{one[:60]}…" if len(one) > 60 else one for one in lines) + more


def _too_late(done: str, what: str, or_else: str = "") -> ScoutRunError:
    that = f"{or_else}that" if or_else else "That"
    return ScoutRunError(
        f"{that} question was already answered, or is more than 10 minutes old, so nothing was "
        f"{done}. Ask for the {what} again.",
        code="scout_confirm_expired",
    )


def _allow(session: Session, plan: PullPlan) -> None:
    assert plan.host is not None  # noqa: S101 - may_contact never asks without one
    for credential in (plan.credential, None):
        _allowed.add((session.workspace.root, credential, plan.host))


def forget_key(session: Session, name: str) -> None:
    """After a new key was saved: a yes was to sending the one before, also one still to come."""
    root = session.workspace.root
    _new_keys[root, name] += 1
    for ticket, (ask, shown_for, plan, _) in list(_shown.items()):
        about_key = ask in (_SEND_KEY, _PULL) and name in _key_names(plan)
        if about_key and shown_for.workspace.root == root:
            _shown.pop(ticket, None)
    _allowed.difference_update([one for one in list(_allowed) if one[:2] == (root, name)])


def allow_key(session: Session, name: str, host: str) -> None:
    """The person agreed on the key's own page, which says so, to send the new key to *host*."""
    for credential in (name, None):
        _allowed.add((session.workspace.root, credential, host))


def _key_names(plan: PullPlan) -> list[str]:
    return [name for name in (plan.credential, *plan.secrets) if name]


def _keys_so_far(session: Session, plan: PullPlan) -> list[int]:
    return [_new_keys[session.workspace.root, name] for name in _key_names(plan)]


def _another_key() -> ScoutRunError:
    return ScoutRunError(
        "Another key was saved while waiting for an answer, so nothing was sent. Ask again.",
        code="scout_plan_changed",
    )


def describe_contact(session: Session, plan: PullPlan, warning: str = "") -> str:
    """Three lines at most, like ``describe``."""
    if plan.credential:
        first = f"Send your saved key {plan.credential} to {plan.host}?"
        why = f"Scout needs it to look at {session.source_id}."
        when = "the key is for this website"
    else:
        first = f"Let Scout contact {plan.host}?"
        why = f"It will look at {session.source_id} there, without a key."
        when = "you expected this website"
    return "\n".join(
        (
            first,
            f"{warning}{why} It won't save any data.",
            f"Say yes only if {when}. A yes lasts until Scout restarts.",
        )
    )


async def where_it_leads(host: str) -> str:
    """A warning if *host* leads to a private address, or if Scout can't tell."""
    name = urlsplit(host_url(host)).hostname
    found: list[Any] = []
    with anyio.move_on_after(_LOOKUP_SECONDS):
        try:
            found = await anyio.to_thread.run_sync(
                socket.getaddrinfo, name, None, abandon_on_cancel=True
            )
        except (OSError, UnicodeError):  # no such name, or not one that can be looked up
            pass
    if not found:
        return "Scout couldn't check where this name leads. "
    if any(is_private(address[0]) for *_, address in found):
        return "This name leads to a private address, probably in your own network. "
    return ""


def refuse_private_number(plan: PullPlan) -> None:
    if plan.host and is_private_number(plan.host):  # DET would refuse most of these after a yes
        raise ScoutRunError(
            "Scout can't contact a private address written as numbers. Use the website's name.",
            code="url_blocked",
        )


def declined(so: str, wrong: str = "") -> dict[str, str]:
    """What a tool says after a no. An AI may take it for a glitch, or press for a yes."""
    return {
        "message": f"The person said no to Scout's question, or it was closed, so {so}.",
        "next_step": f"Don't try again, and don't suggest saying yes. Ask what is wrong{wrong}, "
        "and wait for the answer.",
    }


def describe(session: Session, plan: PullPlan, warning: str = "") -> str:
    """The plan in plain words, most important first.

    Three lines at most: Claude Code hides the rest of a longer question.
    """
    if plan.host:
        pages = f", up to {plan.pages} pages," if plan.pages else ""
        what, code = f"{session.source_id}{pages} from {plan.host}", ""
    else:
        what = session.source_id
        code = "It has its own code, which can contact any website and get more than a sample. "
    keys = _key_names(plan)
    days = f"For {_dates(plan.interval_start, plan.interval_end)}. " if plan.dated else ""
    return "\n".join(
        (
            f"Pull a sample of {what}?",
            f"{warning}{code}{days}{_earlier(plan)}"
            f"Saved key it will use: {', '.join(keys) or 'none'}.",
            f"Saved to: {session.workspace.root}",
        )
    )


def _earlier(plan: PullPlan) -> str:
    joins, replaces = len(plan.joins), len(plan.replaces)
    adds = f"Adds to {joins} earlier sample{'s' if joins > 1 else ''}. " if joins else ""
    if not replaces:
        return adds
    plural = "s" if replaces > 1 else ""
    if len(plan.overlaps) < replaces:  # another setup
        return f"{adds}Replaces the earlier sample{plural}. "
    if plan.overlaps == ((plan.interval_start, plan.interval_end),):
        return f"{adds}Replaces the earlier sample of these days. "
    days = " and ".join(_dates(start, end) for start, end in plan.overlaps)
    some = "have" if plural else "has"
    return f"{adds}Replaces the earlier sample{plural} of {days}, which {some} some of these days. "


def _dates(start: str, end: str) -> str:
    """The end is exclusive, so whole days are shown up to the day before it."""
    first, last = datetime.fromisoformat(start), datetime.fromisoformat(end)
    if any((t.hour, t.minute, t.second, t.microsecond) != (0, 0, 0, 0) for t in (first, last)):
        return f"{start} to {end}"
    last -= timedelta(days=1)
    days = [f"{t.day} {t:%B %Y}" for t in (first, last)]
    return days[0] if first == last else " to ".join(days)


def _form_needs_second_call(ctx: Context) -> bool:
    version = ctx.protocol_version
    return version is not None and version >= "2026-07-28" and has_forms(ctx)


def has_forms(ctx: Context) -> bool:
    """Whether the client says it can show a form."""
    client = ctx.client_capabilities
    elicitation = client.elicitation if client else None
    # Declaring neither mode means forms.
    return elicitation is not None and (elicitation.form is not None or elicitation.url is None)


def _question(session: Session, plan: Any, question: str, ask: _Ask) -> InputRequiredResult:
    while len(_shown) >= _MAX_SHOWN:  # questions nobody answered
        del _shown[next(iter(_shown))]
    ticket = tokens.token_urlsafe(16)
    _shown[ticket] = (ask, session, plan, time.monotonic() + _ANSWER_SECONDS)
    form = ElicitRequestFormParams(
        message=question, requested_schema=render_elicitation_schema(ask.form)
    )
    return InputRequiredResult(
        input_requests={ask.name: ElicitRequest(params=form)}, request_state=ticket
    )


def _answered(session: Session, ctx: Context, ticket: str) -> tuple[PullPlan, bool]:
    """The plan the person was shown, and whether they agreed to it."""
    answered = _take(session, ctx, ticket, _PULL)
    if answered is None:
        raise _too_late("pulled", "pull")
    return answered


def _take(session: Session, ctx: Context, ticket: str, ask: _Ask) -> tuple[Any, bool] | None:
    """What was shown with *ticket*, and the answer. None if that question can't be answered."""
    asked, shown_for, plan, deadline = _shown.pop(ticket, (None, None, None, 0))
    if plan is None or (asked, shown_for) != (ask, session) or time.monotonic() > deadline:
        return None
    return plan, _says_yes(ctx, ask)


def _says_yes(ctx: Context, ask: _Ask) -> bool:
    answer = (ctx.input_responses or {}).get(ask.name)
    if not isinstance(answer, ElicitResult) or answer.action != "accept":
        return False
    try:
        return ask.form.model_validate(answer.content or {}).answer == ask.yes
    except ValidationError:  # accepted, but without a usable answer
        return False


async def _ask(ctx: Context, question: str, ask: _Ask) -> bool:
    try:
        answer = await ctx.elicit(question, ask.form)
    except (MCPError, NotImplementedError) as exc:
        if isinstance(exc, MCPError) and exc.error.code not in (METHOD_NOT_FOUND, INVALID_REQUEST):
            raise
        return await ask_in_browser(question, yes=ask.yes)
    except ValueError:  # accepted, but without a usable answer
        return False
    return isinstance(answer, AcceptedElicitation) and answer.data.answer == ask.yes
