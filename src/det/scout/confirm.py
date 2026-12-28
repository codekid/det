"""Ask the person before a pull, record their yes as an approval, then pull.

Also asks before a key first goes to a website (``may_send_key``).

The question goes to the client's own form, or to a page in the browser if it has none. Never
to the chat, where the model could answer it.

On protocol 2026-07-28 a tool can't wait for a form: it returns the question, and the client
calls it again with the answer. Older clients answer while the tool waits.
"""

from __future__ import annotations

import getpass
import secrets as tokens
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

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
from det.scout.plan import PullPlan, config_digest
from det.scout.run import OnStep, ScoutRunError, plan_pull, run_pull
from det.scout.sandbox import PULL_COMMAND, pull_argv
from det.scout.session import Session

# Plans shown in a form and not answered yet, by one-time ticket. Taking a plan out when its
# answer arrives means one yes can't start two pulls, even if the client repeats the call.
_shown: dict[str, tuple[_Ask, Session, PullPlan, float]] = {}
_MAX_SHOWN = 20
_ANSWER_SECONDS = 10 * 60


class _Answer(BaseModel):
    # A choice with no default, because a tick box can be submitted while it's off. Cursor sent
    # "accept" with the box off in a test where the person was asked to tick it.
    answer: Literal["Yes, pull this data", "No, cancel"] = Field(title="Pull this data?")


class _KeyAnswer(BaseModel):
    answer: Literal["Yes, send it", "No, cancel"] = Field(title="Send this key?")


@dataclass(frozen=True)
class _Ask:
    """A question about a plan. The form has a yes that says what it agrees to."""

    name: str
    form: type[_Answer] | type[_KeyAnswer]
    yes: str
    text: Callable[[Session, PullPlan], str]


async def confirm_and_pull(
    session: Session,
    ctx: Context,
    *,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    secrets: Sequence[str] = (),
    on_step: OnStep | None = None,
) -> dict[str, Any] | InputRequiredResult | None:
    """Pull one interval once the person agrees. None, with nothing written, if they don't.

    A tool must return an ``InputRequiredResult`` as it is: it holds the question, and the
    client will call the tool again with the answer.

    Returns ``run_pull``'s result and the ``approval`` id.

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
        )
        pull_argv(session, plan)  # don't ask about a pull that would be refused
        if _form_needs_second_call(ctx):
            return _question(session, plan)
        agreed = await _ask(ctx, describe(session, plan))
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
    return result | {"approval": approval}  # for the journal


async def may_send_key(
    session: Session, ctx: Context, plan: PullPlan
) -> bool | InputRequiredResult:
    """Whether the key in *plan* may go to the website in it, asking the person if needed.

    A tool must return an ``InputRequiredResult`` as it is (see ``confirm_and_pull``).

    The AI picks the website, so a mistake could give the key to a stranger. A yes counts for
    this key and website until the server stops. It isn't an approval: nothing is written.
    """
    if plan.credential is None or plan.host is None:
        return plan.credential is None
    if ctx.request_state is not None and (
        answered := _take(session, ctx, ctx.request_state, _SEND_KEY)
    ):
        shown, agreed = answered
        if not agreed:
            return False
        _keys_allowed.add(_key_and_site(session, shown))
    # A used or old ticket lands here too: this only reads, so asking again does no harm.
    if _key_and_site(session, plan) in _keys_allowed:
        return True
    if _form_needs_second_call(ctx):
        return _question(session, plan, _SEND_KEY)
    if not await _ask(ctx, describe_key(session, plan), _SEND_KEY):
        return False
    _keys_allowed.add(_key_and_site(session, plan))
    return True


def _key_and_site(session: Session, plan: PullPlan) -> tuple[Path, str | None, str | None]:
    return session.workspace.root, plan.credential, plan.host


def describe_key(session: Session, plan: PullPlan) -> str:
    return "\n".join(
        (
            f"Send your saved key {plan.credential} to {plan.host}?",
            f"Scout needs it to look at {session.source_id}. It won't save any data.",
            "Say yes only if the key is for this website. Scout asks again after a restart.",
        )
    )


def describe(session: Session, plan: PullPlan) -> str:
    """The plan in plain words, most important first.

    Three lines at most: Claude Code hides the rest of a longer question.
    """
    site = f" from {plan.host}" if plan.host else ""
    code = "" if plan.host else "It has its own code, which can contact any website. "
    keys = [name for name in (plan.credential, *plan.secrets) if name]
    pages = f" Stops if there are more than {plan.max_pages} pages." if plan.max_pages else ""
    return "\n".join(
        (
            f"Pull {session.source_id}{site}, {_dates(plan.interval_start, plan.interval_end)}?",
            f"{code}Saved key it will use: {', '.join(keys) or 'none'}.{pages}",
            f"Saved to: {session.workspace.root}",
        )
    )


_PULL = _Ask("pull", _Answer, "Yes, pull this data", describe)
_SEND_KEY = _Ask("key", _KeyAnswer, "Yes, send it", describe_key)
# Which key may go to which website, in which project. Only in memory: the AI could edit a file.
_keys_allowed: set[tuple[Path, str | None, str | None]] = set()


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


def _question(session: Session, plan: PullPlan, ask: _Ask = _PULL) -> InputRequiredResult:
    while len(_shown) >= _MAX_SHOWN:  # questions nobody answered
        del _shown[next(iter(_shown))]
    ticket = tokens.token_urlsafe(16)
    _shown[ticket] = (ask, session, plan, time.monotonic() + _ANSWER_SECONDS)
    form = ElicitRequestFormParams(
        message=ask.text(session, plan), requested_schema=render_elicitation_schema(ask.form)
    )
    return InputRequiredResult(
        input_requests={ask.name: ElicitRequest(params=form)}, request_state=ticket
    )


def _answered(session: Session, ctx: Context, ticket: str) -> tuple[PullPlan, bool]:
    """The plan the person was shown, and whether they agreed to it."""
    answered = _take(session, ctx, ticket, _PULL)
    if answered is None:
        raise ScoutRunError(
            "That question was already answered, or is more than 10 minutes old, so nothing was "
            "pulled. Ask for the pull again.",
            code="scout_confirm_expired",
        )
    return answered


def _take(session: Session, ctx: Context, ticket: str, ask: _Ask) -> tuple[PullPlan, bool] | None:
    """The plan shown with *ticket* and the answer. None if that question can't be answered."""
    asked, shown_for, plan, deadline = _shown.pop(ticket, (None, None, None, 0))
    if plan is None or (asked, shown_for) != (ask, session) or time.monotonic() > deadline:
        return None
    answer = (ctx.input_responses or {}).get(ask.name)
    if not isinstance(answer, ElicitResult) or answer.action != "accept":
        return plan, False
    try:
        return plan, ask.form.model_validate(answer.content or {}).answer == ask.yes
    except ValidationError:  # accepted, but without a usable answer
        return plan, False


async def _ask(ctx: Context, question: str, ask: _Ask = _PULL) -> bool:
    try:
        answer = await ctx.elicit(question, ask.form)
    except (MCPError, NotImplementedError) as exc:
        if isinstance(exc, MCPError) and exc.error.code not in (METHOD_NOT_FOUND, INVALID_REQUEST):
            raise
        return await ask_in_browser(question, yes=ask.yes)
    except ValueError:  # accepted, but without a usable answer
        return False
    return isinstance(answer, AcceptedElicitation) and answer.data.answer == ask.yes
