"""Stdio plumbing shared by the ``det-mcp`` and ``det-scout`` servers.

Imports nothing from the optional extras at module level, so a missing extra can be
reported in plain words before anything needs it.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Sequence
from importlib.util import find_spec
from io import TextIOWrapper
from typing import Any, TextIO

from det.logging import configure_logging
from det.optional_deps import pip_extra_hint


def _installed(module: str) -> bool:
    try:
        return find_spec(module) is not None
    except (ImportError, ValueError):  # missing parent package, or a half-loaded module
        return False


def require_extra(command: str, extra: str, modules: Sequence[str]) -> None:
    """Exit with an install hint when any of *modules* (from *extra*) is missing."""
    missing = [m for m in modules if not _installed(m)]
    if missing:
        raise SystemExit(
            f"{command} needs the optional '{extra}' extra (missing: {', '.join(missing)}). "
            f"Install it with: {pip_extra_hint(extra)}"
        )


def reserve_stdout_for_protocol() -> TextIO:
    """Keep the real stdout for JSON-RPC; send fd 1 and ``sys.stdout`` to stderr.

    Any non-JSON line on the protocol stream (a structlog default print, a plugin
    ``print``, a child process) makes the client drop the connection.
    """
    sys.stdout.flush()
    channel = os.fdopen(os.dup(1), "wb", buffering=0)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    return TextIOWrapper(channel, encoding="utf-8", line_buffering=True)


def serve_stdio(create_server: Callable[[], Any]) -> None:
    """Build a FastMCP server and run it over stdio with stdout reserved for JSON-RPC."""
    import anyio  # noqa: PLC0415 - ships with the mcp extra
    from mcp.server.stdio import stdio_server  # noqa: PLC0415

    channel = reserve_stdout_for_protocol()
    server = create_server()
    configure_logging(
        os.environ.get("DET_LOG_LEVEL", "WARNING"), log_format="json", stream=sys.stderr
    )

    async def serve() -> None:
        async with stdio_server(stdout=anyio.wrap_file(channel)) as (read, write):
            low = server._mcp_server  # noqa: SLF001 - FastMCP.run_stdio_async with our stream
            await low.run(read, write, low.create_initialization_options())

    anyio.run(serve)
