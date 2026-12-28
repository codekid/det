"""Small server for trying Scout's confirmation and progress in a real MCP client.

It pulls nothing and writes nothing. ``scout_confirm`` runs Scout's own confirmation code
(``det.scout.confirm``) on a made-up plan, and says how the client asked the question.

Usage: start it from the client's MCP settings, then ask the client to call ``scout_confirm``.

Results are in the client support matrix in ``docs/scout.md``.

Design rule: always put critical status in the tool's return value. Progress and
elicitation are progressive enhancements; Claude Desktop needs neither.
"""

from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

import anyio
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.scout import confirm
from det.scout.plan import PullPlan
from det.scout.server import build_server
from det.scout.session import Session
from det.scout.workspace import Workspace

mcp = build_server("scout-spike", "Test server for Scout's confirmation and progress.")

# One at a time, because watching for the browser page replaces a shared function.
_WATCHING = anyio.Lock()

# Building these creates no files.
_SESSION = Session(Workspace(Path(tempfile.gettempdir()) / "DET Scout test"), "acme.widgets")
_PLAN = PullPlan(
    interval_start="2026-01-01",
    interval_end="2026-01-08",
    pii="none",
    credential="ACME_KEY",
    secrets=(),
    host="api.acme.com",
    max_pages=3,
    config_digest="",
    pages=3,
)


@mcp.tool()
async def scout_confirm(ctx: Context) -> str | InputRequiredResult:
    """Ask the person to confirm a made-up pull. This is a test: nothing is pulled."""
    if ctx.request_state is not None:
        _, agreed = confirm._answered(_SESSION, ctx, ctx.request_state)
        way = "form, answered in a second call"
    elif confirm._form_needs_second_call(ctx):
        return confirm._question(_SESSION, _PLAN, confirm.describe(_SESSION, _PLAN), confirm._PULL)
    else:
        way = "form, answered while the tool waited"
        async with _WATCHING:
            in_browser = confirm.ask_in_browser

            async def noted(question: str, *, yes: str) -> bool:
                nonlocal way
                way = "browser page"
                return await in_browser(question, yes=yes)

            confirm.ask_in_browser = noted
            try:
                agreed = await confirm._ask(ctx, confirm.describe(_SESSION, _PLAN), confirm._PULL)
            finally:
                confirm.ask_in_browser = in_browser
    forms = "yes" if confirm.has_forms(ctx) else "no"
    return (
        f"Answer: {'yes' if agreed else 'no'}. Asked with: {way}. "
        f"Protocol: {ctx.protocol_version}. The app says it has forms: {forms}. "
        "This was a test, so nothing was pulled."
    )


@mcp.tool()
async def scout_progress(ctx: Context) -> str:
    """Send five progress messages, half a second apart, to see whether the client shows them."""
    # Without a token the SDK drops the messages.
    token = (ctx.request_context.meta or {}).get("progress_token")
    steps = ["connecting", "probing", "sampling", "masking", "done"]
    for number, step in enumerate(steps, start=1):
        await ctx.report_progress(progress=number, total=len(steps), message=step)
        await asyncio.sleep(0.5)
    return f"progress_complete (progress token sent: {'no' if token is None else 'yes'})"


def main() -> None:  # pragma: no cover
    mcp.run()


if __name__ == "__main__":  # pragma: no cover
    main()
