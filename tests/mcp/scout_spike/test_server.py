"""Unit tests for the scout-spike MCP server tools (no live MCP client needed)."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from mcp.server.elicitation import (
    AcceptedElicitation,
    CancelledElicitation,
    DeclinedElicitation,
)

from . import server as _server
from .server import _Confirm, scout_confirm, scout_progress


def _ctx(elicit_result=None):
    ctx = MagicMock()
    ctx.elicit = AsyncMock(return_value=elicit_result)
    ctx.report_progress = AsyncMock()
    return ctx


def _run(coro):
    return asyncio.run(coro)


def test_confirm_accepted() -> None:
    result = _run(
        scout_confirm(
            "pull Jan 1–7",
            _ctx(AcceptedElicitation(data=_Confirm(approved=True, note="looks good"))),
        )
    )
    assert result.startswith("accepted") and "looks good" in result
    # Empty note is the default.
    assert "note=''" in _run(
        scout_confirm("x", _ctx(AcceptedElicitation(data=_Confirm(approved=False))))
    )


def test_confirm_declined() -> None:
    assert _run(scout_confirm("pull Jan 1–7", _ctx(DeclinedElicitation()))) == "decline"


def test_confirm_cancelled() -> None:
    assert _run(scout_confirm("pull Jan 1–7", _ctx(CancelledElicitation()))) == "cancel"


def test_confirm_unsupported_notimplemented() -> None:
    ctx = _ctx()
    ctx.elicit = AsyncMock(side_effect=NotImplementedError("elicitation not supported"))
    assert _run(scout_confirm("pull Jan 1–7", ctx)).startswith("unsupported")


def test_confirm_unsupported_method_not_found() -> None:
    from mcp.shared.exceptions import McpError  # noqa: PLC0415
    from mcp.types import METHOD_NOT_FOUND, ErrorData  # noqa: PLC0415

    ctx = _ctx()
    ctx.elicit = AsyncMock(
        side_effect=McpError(ErrorData(code=METHOD_NOT_FOUND, message="Method not found"))
    )
    result = _run(scout_confirm("pull Jan 1–7", ctx))
    assert result.startswith("unsupported") and "method not found" in result


def test_confirm_reraises_non_method_not_found_mcp_errors() -> None:
    from mcp.shared.exceptions import McpError  # noqa: PLC0415
    from mcp.types import ErrorData  # noqa: PLC0415

    ctx = _ctx()
    ctx.elicit = AsyncMock(side_effect=McpError(ErrorData(code=-32600, message="Invalid request")))
    with pytest.raises(McpError):
        _run(scout_confirm("pull Jan 1–7", ctx))


def _ctx_with_token(has_token: bool = True):
    ctx = MagicMock()
    ctx.report_progress = AsyncMock()
    meta = MagicMock()
    meta.progressToken = "tok" if has_token else None
    ctx.request_context.meta = meta
    return ctx


def test_progress_emits_five_steps_with_token() -> None:
    ctx = _ctx_with_token(True)
    with patch(f"{_server.__name__}.asyncio.sleep", AsyncMock()):
        result = _run(scout_progress(ctx))
    assert "progress_complete" in result and "progressToken=yes" in result
    assert ctx.report_progress.call_count == 5
    _, kw = ctx.report_progress.call_args
    assert kw["progress"] == pytest.approx(5.0) and kw["total"] == pytest.approx(5.0)


def test_progress_reports_no_token() -> None:
    ctx = _ctx_with_token(False)
    with patch(f"{_server.__name__}.asyncio.sleep", AsyncMock()):
        result = _run(scout_progress(ctx))
    assert "progressToken=no" in result
