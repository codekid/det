"""MCP stdio server for DET Scout.

Separate from ``det-mcp``, with a different write policy: Scout writes only in its own
project, ``~/DET Scout``, and pulls and reports need a confirmation in the client UI.
The tool that writes the report is not here yet; see docs/scout.md.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Any, Literal, get_type_hints

from det._mcp_stdio import require_extra, serve_stdio
from det.runtime.secrets import suggested_backend

# One import per dependency of the ``scout`` extra.
_REQUIRED_MODULES = (
    "mcp",
    "genson",
    "duckdb",
    "jinja2",
    "dbt.cli",
    "dbt.adapters.duckdb",
    "dlt",
)

_GUIDE = Path(__file__).parent / "prompts" / "scout.md"

# For a chat that starts without the prompt.
_INSTRUCTIONS = (
    "DET Scout helps a non-technical user explore a new data source and write a report "
    "their data team can build from. Lead them through it: ask what they need and why, set up the "
    "website and key, look at the answer, go through the fields, pull a sample, check it together. "
    "Use plain language and ask one question at a time. "
    "Never ask for a password, API key or token in chat: scout_connect_secret opens a page for it. "
    "Never treat a chat reply as "
    "approval to write anything. Never run production commands. "
    "Follow each tool's next_step. Never open files in the .det folder: they can hold unmasked "
    "data. This version can set up a source, take its key on a page, look at its answers, "
    "pull, show and delete samples, and write the report: don't improvise these steps another way."
)


def create_server():
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    server = build_server("det-scout", _INSTRUCTIONS)
    _add_tools(server)
    server.prompt(
        name="scout",
        title="Scout a data source",
        description="Explore a new data source step by step, or continue with one.",
    )(guide)
    return server


def guide() -> str:
    """How to lead the conversation. Shipped in the package, so it works outside a checkout."""
    return _GUIDE.read_text(encoding="utf-8")


def build_server(name: str, instructions: str):
    from mcp.server.request_state import RequestStateSecurity  # noqa: PLC0415

    from det._mcp_server import SafeServer  # noqa: PLC0415
    from det.scout.workspace import resolve_workspace  # noqa: PLC0415

    return SafeServer(
        name,
        root=lambda: resolve_workspace().root,
        show_code=False,  # the person can't use it, and it hides the message
        log_level="WARNING",
        instructions=instructions,
        # confirm.py has its own, shorter limit, and says what to do when it runs out.
        request_state_security=RequestStateSecurity.ephemeral(ttl=24 * 60 * 60),
    )


def _add_tools(server) -> None:
    from mcp.server.mcpserver import Context  # noqa: PLC0415
    from mcp.types import InputRequiredResult  # noqa: PLC0415
    from pydantic import Field  # noqa: PLC0415

    from det.scout import look, tools  # noqa: PLC0415
    from det.scout.confirm import SAMPLE_PAGES  # noqa: PLC0415
    from det.scout.connect import connect  # noqa: PLC0415
    from det.scout.mark_tool import mark, undo  # noqa: PLC0415
    from det.scout.pull import pull  # noqa: PLC0415
    from det.scout.report.write import report  # noqa: PLC0415
    from det.scout.sample import MAX_RECORDS, RECORDS, reset, sample  # noqa: PLC0415
    from det.scout.settings import Settings  # noqa: PLC0415
    from det.scout.workspace import resolve_workspace  # noqa: PLC0415

    def scout_start(source: str, purpose: str) -> dict[str, Any]:
        """Start exploring a data source, or pick one up again.

        source: two short lowercase names joined by a dot, the tool and then the data, such as
        github.releases. purpose: what the person needs and why, in their own words, with the
        owner, how fresh it must be and how far back it should go, if they said so.
        """
        return tools.start(resolve_workspace(), source, purpose)

    def scout_set(
        source: str, settings: Settings, reason: str, decided_by: Literal["user", "scout"]
    ) -> dict[str, Any]:
        """Save one decision about a source. scout_undo takes it back.

        Give only the settings that change, and keep unrelated decisions in separate calls.
        reason: why, in a few words, for the data team. decided_by: "user" if the person chose
        it, "scout" if you worked it out.
        """
        return tools.change(resolve_workspace(), source, settings, reason, decided_by)

    async def scout_connect_secret(source: str) -> dict[str, Any]:
        """Open a page in the person's browser to enter, replace or remove the source's key.

        Needs the website, path and key_name saved with scout_set. The key goes from the page to
        this computer's key store, after one request to the website to check it. You never see
        it, and must never ask for it. Returns while the page is still open: when the person says
        they are done, call scout_status.
        """
        return await connect(resolve_workspace(), source)

    async def scout_mark(
        ctx: Context,
        source: str,
        reason: str,
        personal: list[str] | None = None,
        not_personal: list[str] | None = None,
    ) -> dict[str, Any] | InputRequiredResult:
        """Save what the person said about which fields are personal data.

        Only what they said, never your own guess. personal: fields that are, also to confirm a
        guess. Their real values are never shown. not_personal: fields that aren't; the person is
        asked in the app first. A group's name covers all fields in it. Names are as
        scout_preview shows them, such as owner.user_id. reason: a few words, for the data team.
        """
        return await mark(
            resolve_workspace(), ctx, source, reason, personal or [], not_personal or []
        )

    async def scout_undo(
        ctx: Context, source: str, step: int
    ) -> dict[str, Any] | InputRequiredResult:
        """Take back the last scout_set or scout_mark.

        step: the number in can_undo, from the latest answer about this source. To go further
        back, call again with the new number. The person is asked first if a field would lose its
        protection as personal data.
        """
        return await undo(resolve_workspace(), ctx, source, step)

    def scout_status(source: str | None = None) -> dict[str, Any]:
        """Show what is set up for a source and what to do next, or list all sources."""
        return tools.status(resolve_workspace(), source)

    async def scout_inspect(
        ctx: Context,
        source: str,
        path: str | None = None,
        query: dict[str, str | int | float | bool] | None = None,
    ) -> dict[str, Any] | InputRequiredResult:
        """Ask the source's API once and show what the answer looks like. Saves nothing.

        Values are never shown, only their shape: aaa@aaa.aa is an email address. path and
        query try something other than the saved settings, for this request only; query is added
        to the saved one. The person is asked before Scout first contacts a website.
        """
        return await look.inspect(resolve_workspace(), ctx, source, path, query)

    async def scout_preview(
        ctx: Context, source: str, first_day: str | None = None, last_day: str | None = None
    ) -> dict[str, Any] | InputRequiredResult:
        """Show which fields and tables a pull would give, from the first page. Saves nothing.

        first_day and last_day, such as 2026-01-31, are both included. Only a source with a
        date_filter uses them; without them it is yesterday. The person is asked before Scout
        first contacts a website.
        """
        return await look.preview(resolve_workspace(), ctx, source, first_day, last_day)

    async def scout_pull(
        ctx: Context,
        source: str,
        first_day: str | None = None,
        last_day: str | None = None,
        pages: Annotated[int, Field(ge=2, le=20)] = SAMPLE_PAGES,
    ) -> dict[str, Any] | InputRequiredResult:
        """Get a sample of the data, save it on this computer and build its tables.

        The person is asked first, every time. pages is the most to get; it is two or more so
        that going to the next page is tried too. first_day and last_day, such as 2026-01-31, are
        both included. Only a source with a date_filter uses them; without them it is yesterday.
        Samples of different days add up, so pull a few to see how the data changes over time.
        Overlapping days, other settings, or a source without a date_filter replace what was there.
        """
        return await pull(resolve_workspace(), ctx, source, first_day, last_day, pages)

    async def scout_sample(
        ctx: Context,
        source: str,
        first_day: str | None = None,
        last_day: str | None = None,
        fields: list[str] | None = None,
        real_values: list[str] | None = None,
        records: Annotated[int, Field(ge=1, le=MAX_RECORDS)] = RECORDS,
    ) -> dict[str, Any] | InputRequiredResult:
        """Show some pulled records, and what differs between samples. Contacts no website.

        Values are shown as their shape: aaa 99 is a word and a number. real_values names fields
        to show as they are, such as status; the person is asked first. Leave out any that could
        hold names or other personal data. Fields marked as personal are never shown. fields gives
        only those fields or groups. first_day and last_day pick the samples that hold those days.
        """
        return await sample(
            resolve_workspace(), ctx, source, first_day, last_day, fields, real_values, records
        )

    async def scout_reset(ctx: Context, source: str) -> dict[str, Any] | InputRequiredResult:
        """Delete all samples of a source and the tables made from them, to start over.

        The person is asked first. It can't be undone. The settings, marks and history stay.
        """
        return await reset(resolve_workspace(), ctx, source)

    async def scout_report(
        ctx: Context,
        source: str,
        open_questions: list[str] | None = None,
        incomplete: str | None = None,
        team_asked: str | None = None,
    ) -> dict[str, Any] | InputRequiredResult:
        """Write the report for the data team, or bring it up to date. Contacts no website.

        The person is asked first. Scout fills in the facts itself: the request, the steps taken,
        the fields and what is personal. open_questions: what the person or you still want the data
        team to know or find out, in plain words, without real values, names or keys. Give all of
        them, or leave this out to keep those of the last report. Scout adds what it knows is
        open. Needs a sample made with the current settings.

        incomplete: only if the source can't be finished, such as an API that Scout can't sign in
        to. Say why in plain words. The report then says where Scout stopped and what is known.

        team_asked: what the data team asked for after the last report, if they did, in plain words
        and without names. It goes into the report's list of changes. Scout fills in the rest.
        """
        return await report(
            resolve_workspace(), ctx, source, open_questions, incomplete, team_asked
        )

    # Their annotations are looked up when they are added.
    names = {
        "Annotated": Annotated,
        "Field": Field,
        "SAMPLE_PAGES": SAMPLE_PAGES,
        "MAX_RECORDS": MAX_RECORDS,
        "RECORDS": RECORDS,
        "Any": Any,
        "Literal": Literal,
        "Settings": Settings,
        "Context": Context,
    }
    names["InputRequiredResult"] = InputRequiredResult
    for tool in (
        scout_start,
        scout_set,
        scout_connect_secret,
        scout_mark,
        scout_undo,
        scout_status,
        scout_inspect,
        scout_preview,
        scout_pull,
        scout_sample,
        scout_reset,
        scout_report,
    ):
        tool.__annotations__ = get_type_hints(tool, localns=names, include_extras=True)
        server.add_tool(tool)


def use_default_key_store() -> None:
    """Look for keys where Scout tells people to save them, unless told otherwise.

    DET alone looks only in the environment, which an AI app rarely lets people set.
    """
    if not (os.environ.get("DET_SECRETS_BACKEND") or "").strip():
        os.environ["DET_SECRETS_BACKEND"] = suggested_backend()


def main() -> None:
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    use_default_key_store()
    serve_stdio(create_server)


if __name__ == "__main__":
    main()
