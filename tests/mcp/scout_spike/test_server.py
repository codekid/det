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


def test_confirm_unsupported_client() -> None:
    ctx = _ctx()
    ctx.elicit = AsyncMock(side_effect=NotImplementedError("elicitation not supported"))
    result = _run(scout_confirm("pull Jan 1–7", ctx))
    assert result.startswith("unsupported")


def test_progress_emits_five_steps() -> None:
    ctx = _ctx()
    with patch(f"{_server.__name__}.asyncio.sleep", AsyncMock()):
        result = _run(scout_progress(ctx))
    assert result == "progress_complete"
    assert ctx.report_progress.call_count == 5
    # last call: progress and total must both be 5.0
    _, kw = ctx.report_progress.call_args
    assert kw["progress"] == pytest.approx(5.0) and kw["total"] == pytest.approx(5.0)
