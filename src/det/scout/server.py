"""MCP stdio server for DET Scout.

Separate from ``det-mcp``, with a different write policy: Scout writes only in its own
project, ``~/DET Scout``, and pulls and reports need a confirmation in the client UI.
The tools that contact a website and the conversation prompt are not here yet; see
docs/scout.md.
"""

from __future__ import annotations

import os
from typing import Any, Literal, get_type_hints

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

_INSTRUCTIONS = (
    "DET Scout helps a non-technical user explore a new data source and write a report "
    "their data team can build from. Use plain language and ask one question at a time. "
    "Never ask for a password, API key or token in chat. Never treat a chat reply as "
    "approval to write anything. Never run production commands. "
    "Follow each tool's next_step. Never open files in the .det folder: they can hold unmasked "
    "data. This version can set up a source, but can't contact its website or get data yet: say "
    "so instead of improvising the steps another way."
)


def create_server():
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    server = build_server("det-scout", _INSTRUCTIONS)
    _add_tools(server)
    return server


def build_server(name: str, instructions: str):
    from mcp.server.request_state import RequestStateSecurity  # noqa: PLC0415

    from det._mcp_server import SafeServer  # noqa: PLC0415
    from det.scout.workspace import resolve_workspace  # noqa: PLC0415

    return SafeServer(
        name,
        root=lambda: resolve_workspace().root,
        log_level="WARNING",
        instructions=instructions,
        # confirm.py has its own, shorter limit, and says what to do when it runs out.
        request_state_security=RequestStateSecurity.ephemeral(ttl=24 * 60 * 60),
    )


def _add_tools(server) -> None:
    from det.scout import tools  # noqa: PLC0415
    from det.scout.settings import Settings  # noqa: PLC0415
    from det.scout.workspace import resolve_workspace  # noqa: PLC0415

    def scout_start(source: str, purpose: str) -> dict[str, Any]:
        """Start exploring a data source, or pick one up again.

        source: two short lowercase names joined by a dot, the tool and then the data, such as
        github.releases. purpose: what the person needs and why, in their own words, with the
        owner and how fresh it must be if they said so.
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

    def scout_undo(source: str, step: int) -> dict[str, Any]:
        """Take back the last scout_set.

        step: the number in can_undo, from the latest answer about this source. To go further
        back, call again with the new number.
        """
        return tools.undo(resolve_workspace(), source, step)

    def scout_status(source: str | None = None) -> dict[str, Any]:
        """Show what is set up for a source and what to do next, or list all sources."""
        return tools.status(resolve_workspace(), source)

    # Their annotations are looked up when they are added.
    names = {"Any": Any, "Literal": Literal, "Settings": Settings}
    for tool in (scout_start, scout_set, scout_undo, scout_status):
        tool.__annotations__ = get_type_hints(tool, localns=names)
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
