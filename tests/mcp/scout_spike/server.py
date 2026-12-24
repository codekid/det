"""Minimal FastMCP prototype for spike #140.

Tests two things about each MCP client:
  1. Form elicitation  – ``scout_confirm`` asks the user to approve a plan.
  2. Progress notifications – ``scout_progress`` reports 5 steps with a 0.5-s delay.

Usage (manual, in each client under test):
    uv run python -m tests.mcp.scout_spike.server   # or launch via mcp.json

Observed results:
  Cursor          elicit → native form card (approved + note fields);
                  progress → live step message shown in tool call UI (token sent)
  Claude Desktop  elicit → not supported (McpError -32601 METHOD_NOT_FOUND);
                  progress → not supported (no progressToken sent; notifications dropped)
  Claude Code     elicit → native form (accept confirmed; decline/cancel untested);
                  progress → live step message + percentage shown (token sent)

Design rule: always put critical status in the tool's return value. Progress and
elicitation are progressive enhancements; Claude Desktop needs neither.
"""

from __future__ import annotations

import asyncio

from mcp.server.elicitation import AcceptedElicitation
from mcp.server.fastmcp import Context, FastMCP
from mcp.shared.exceptions import McpError
from mcp.types import METHOD_NOT_FOUND
from pydantic import BaseModel, Field

mcp = FastMCP("scout-spike", instructions="Spike server for elicitation/progress testing.")


class _Confirm(BaseModel):
    # MCP elicitation allows only primitive types with non-null defaults.
    approved: bool = Field(description="Approve this action?")
    note: str = Field(default="", description="Optional note (leave blank to skip).")


@mcp.tool(description="Ask the user to confirm a scouting action via elicitation form.")
async def scout_confirm(plan: str, ctx: Context) -> str:
    """Show the user the *plan* and ask them to approve it.

    Returns one of:
        ``accepted``  – user clicked Approve
        ``declined``  – user clicked Decline
        ``cancelled`` – user dismissed without choosing
        ``unsupported`` – client raised NotImplementedError or McpError METHOD_NOT_FOUND
    """
    try:
        result = await ctx.elicit(
            f"Scout action: {plan}\n\nDo you approve?",
            _Confirm,
        )
    except NotImplementedError as exc:
        return f"unsupported: {exc}"
    except McpError as exc:
        if exc.error.code != METHOD_NOT_FOUND:
            raise
        return "unsupported: method not found (client does not implement elicitation)"
    if isinstance(result, AcceptedElicitation):
        note = result.data.note or ""
        return f"accepted (approved={result.data.approved}, note={note!r})"
    return result.action  # "decline" or "cancel"


@mcp.tool(description="Emit 5 progress notifications with a half-second gap, then return.")
async def scout_progress(ctx: Context) -> str:
    """Test whether this client displays MCP progress notifications.

    Returns ``progress_complete`` with a note on whether the client sent a
    ``progressToken``. Without a token, notifications are silently dropped by
    the SDK and never reach the client UI.
    """
    has_token = bool(ctx.request_context.meta and ctx.request_context.meta.progressToken)
    steps = ["connecting", "probing", "sampling", "masking", "done"]
    total = float(len(steps))
    for i, step in enumerate(steps):
        await ctx.report_progress(progress=float(i + 1), total=total, message=step)
        await asyncio.sleep(0.5)
    token_note = "progressToken=yes" if has_token else "progressToken=no (notifications dropped)"
    return f"progress_complete ({token_note})"


def main() -> None:  # pragma: no cover
    mcp.run()


if __name__ == "__main__":  # pragma: no cover
    main()
