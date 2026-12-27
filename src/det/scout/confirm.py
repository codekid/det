"""Ask the person before a pull, record their yes as an approval, then pull.

The question goes to the client's own form, never the chat, where the model could answer it.
"""

from __future__ import annotations

import getpass
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from mcp.server.elicitation import AcceptedElicitation
from mcp.server.fastmcp import Context
from mcp.shared.exceptions import McpError
from mcp.types import INVALID_REQUEST, METHOD_NOT_FOUND
from pydantic import BaseModel, Field

from det.errors import DetError
from det.runtime.approval import (
    approval_heartbeat,
    claim_approval,
    consume_approval,
    create_approval,
)
from det.scaffold.onboard import PiiMode
from det.scout.plan import PullPlan, config_digest
from det.scout.run import OnStep, ScoutRunError, plan_pull, run_pull
from det.scout.sandbox import PULL_COMMAND, pull_argv
from det.scout.session import Session


class _Answer(BaseModel):
    # Clients accept only primitive types, and no null defaults.
    approved: bool = Field(
        default=False, title="Yes, pull this data", description="Leave off to cancel."
    )


async def confirm_and_pull(
    session: Session,
    ctx: Context,
    *,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    secrets: Sequence[str] = (),
    on_step: OnStep | None = None,
) -> dict[str, Any] | None:
    """Pull one interval once the person agrees. None, with nothing written, if they don't.

    Returns ``run_pull``'s result and the ``approval`` id.

    As with the CLI, a finished pull leaves its approval ``consumed`` and a failed one
    ``claimed``. Either way the next pull asks again.
    """
    plan = await plan_pull(
        session, interval_start=interval_start, interval_end=interval_end, pii=pii, secrets=secrets
    )
    pull_argv(session, plan)  # don't ask about a pull that would be refused
    if not await _ask(ctx, describe(session, plan)):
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


def describe(session: Session, plan: PullPlan) -> str:
    """The plan in plain words."""
    pages = f" (stops if there are more than {plan.max_pages} pages)" if plan.max_pages else ""
    site = (
        f"{plan.host}{pages}"
        if plan.host
        else "not known. This source has its own code, which can contact any website"
    )
    keys = [name for name in (plan.credential, *plan.secrets) if name]
    return "\n".join(
        (
            f"Pull {session.source_id} into your Scout sandbox?",
            "",
            f"Dates: {_dates(plan.interval_start, plan.interval_end)}",
            f"Website: {site}",
            f"Saved key it will use: {', '.join(keys) or 'none'}",
            f"Saved to: {session.workspace.root}",
        )
    )


def _dates(start: str, end: str) -> str:
    """The end is exclusive, so whole days are shown up to the day before it."""
    first, last = datetime.fromisoformat(start), datetime.fromisoformat(end)
    if any((t.hour, t.minute, t.second, t.microsecond) != (0, 0, 0, 0) for t in (first, last)):
        return f"{start} to {end}"
    last -= timedelta(days=1)
    days = [f"{t.day} {t:%B %Y}" for t in (first, last)]
    return days[0] if first == last else " to ".join(days)


async def _ask(ctx: Context, question: str) -> bool:
    try:
        answer = await ctx.elicit(question, _Answer)
    except (McpError, NotImplementedError) as exc:
        if isinstance(exc, McpError) and exc.error.code not in (METHOD_NOT_FOUND, INVALID_REQUEST):
            raise
        raise DetError(
            "This app can't show a confirmation form, so Scout can't pull data from it yet. "
            "Use Cursor or Claude Code.",
            code="scout_confirm_unsupported",
        ) from exc
    except ValueError:  # accepted, but without a usable answer
        return False
    return isinstance(answer, AcceptedElicitation) and answer.data.approved
