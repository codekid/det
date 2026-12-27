"""MCP stdio server for DET Scout.

Separate from ``det-mcp``, with a different write policy: Scout writes only in its own
project, ``~/DET Scout``, and pulls and reports need a confirmation in the client UI.
Tools and the conversation prompt are not registered yet; see docs/scout.md.
"""

from __future__ import annotations

from det._mcp_stdio import require_extra, serve_stdio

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
    "This version has no tools yet: say so instead of improvising the steps another way."
)


def create_server():
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    return build_server("det-scout", _INSTRUCTIONS)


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


def main() -> None:
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    serve_stdio(create_server)


if __name__ == "__main__":
    main()
