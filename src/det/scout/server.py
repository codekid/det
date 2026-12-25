"""FastMCP stdio server for DET Scout.

Separate from ``det-mcp``, with a different write policy: Scout may write only to its
session sandbox and report folder, after a confirmation in the client UI (starting a
session, which only creates empty folders and setup files, needs none). Tools and the
conversation prompt are not registered yet; see docs/scout.md.
"""

from __future__ import annotations

import warnings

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
    "ruamel.yaml",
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
    from mcp.server.fastmcp import FastMCP  # noqa: PLC0415

    with warnings.catch_warnings():
        # mcp's FastMCP Settings.lifespan forward ref trips pydantic-settings; harmless.
        warnings.filterwarnings("ignore", message=r"Field 'lifespan' has an incomplete")
        return FastMCP("det-scout", log_level="WARNING", instructions=_INSTRUCTIONS)


def main() -> None:
    require_extra("det-scout", "scout", _REQUIRED_MODULES)
    serve_stdio(create_server)


if __name__ == "__main__":
    main()
