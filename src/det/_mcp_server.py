"""The MCP server class shared by ``det-mcp`` and ``det-scout``. Needs the ``mcp`` extra."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ResourceError, ToolError

from det.runtime.explain import reached_det, safe_error


class SafeServer(MCPServer):
    """Explains DET's errors to the agent without quoting source data.

    By itself, MCPServer says only that a tool or resource failed. *show_code* adds the line of
    code that raised the error, which helps someone who can change it.
    """

    def __init__(
        self, name: str, *, root: Callable[[], Path], show_code: bool = True, **kwargs: Any
    ) -> None:
        super().__init__(name, **kwargs)
        self._root = root
        self._show_code = show_code

    async def call_tool(self, name, arguments, context=None):
        try:
            return await super().call_tool(name, arguments, context)
        except ToolError as exc:
            # No cause: unknown tool. The rest: the agent's own arguments were invalid.
            if exc.__cause__ is None or not reached_det(exc.__cause__):
                raise
            text = safe_error(exc.__cause__, self._root(), show_code=self._show_code)
            raise ToolError(f"Error executing tool {name}: {text}") from None

    async def read_resource(self, uri, context=None):
        try:
            return await super().read_resource(uri, context)
        except ResourceError as exc:
            if exc.__cause__ is None or not reached_det(exc.__cause__):
                raise
            text = safe_error(exc.__cause__, self._root(), show_code=self._show_code)
            raise ResourceError(f"Error reading resource {uri}: {text}") from None
