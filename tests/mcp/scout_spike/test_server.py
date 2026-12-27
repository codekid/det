"""The test server, through a real MCP client in one process."""

from __future__ import annotations

from typing import Any

import anyio
import pytest
from mcp import Client
from mcp.types import ElicitResult

from det.scout import confirm

from . import server


def _call(
    tool: str,
    mode: str = "auto",
    answer: ElicitResult | None = None,
    **kwargs: Any,
) -> str:
    async def on_question(_context: object, _params: object) -> ElicitResult:
        assert answer is not None
        return answer

    async def main() -> str:
        async with Client(
            server.mcp, mode=mode, elicitation_callback=on_question if answer else None
        ) as client:
            result = await client.call_tool(tool, {}, **kwargs)
            assert not result.is_error, result.content
            return result.content[0].text

    return anyio.run(main)


@pytest.mark.parametrize(
    ("mode", "way"),
    [("auto", "answered in a second call"), ("legacy", "answered while the tool waited")],
)
@pytest.mark.parametrize("agreed", [True, False])
def test_confirm_with_a_form(mode: str, way: str, agreed: bool) -> None:
    answer = ElicitResult(
        action="accept", content={"answer": "Yes, pull this data" if agreed else "No, cancel"}
    )
    text = _call("scout_confirm", mode, answer)
    assert f"Answer: {'yes' if agreed else 'no'}." in text and way in text


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_confirm_without_a_form(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    async def ask(question: str, *, yes: str) -> bool:
        return "acme.widgets" in question

    monkeypatch.setattr(confirm, "ask_in_browser", ask)
    text = _call("scout_confirm", mode)
    assert "Answer: yes." in text and "browser page" in text and "forms: no" in text
    assert confirm.ask_in_browser is ask


def test_overlapping_calls_do_not_mix_up_how_they_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    async def ask(question: str, *, yes: str) -> bool:
        await anyio.sleep(0.05)
        return True

    monkeypatch.setattr(confirm, "ask_in_browser", ask)
    texts: list[str] = []

    async def on_question(_context: object, _params: object) -> ElicitResult:
        await anyio.sleep(0.02)
        return ElicitResult(action="decline")

    async def call(callback: Any) -> None:
        async with Client(server.mcp, mode="legacy", elicitation_callback=callback) as client:
            texts.append((await client.call_tool("scout_confirm", {})).content[0].text)

    async def main() -> None:
        async with anyio.create_task_group() as tasks:
            for callback in (on_question, None, on_question, None):
                tasks.start_soon(call, callback)

    anyio.run(main)
    assert sorted("browser page" in text for text in texts) == [False, False, True, True]
    assert all(("browser page" in text) == ("forms: no" in text) for text in texts)
    assert confirm.ask_in_browser is ask


@pytest.mark.parametrize("listening", [True, False])
def test_progress(monkeypatch: pytest.MonkeyPatch, listening: bool) -> None:
    steps: list[str | None] = []

    async def on_progress(_done: float, _total: float | None, message: str | None) -> None:
        steps.append(message)

    async def no_wait(_seconds: float) -> None:
        await anyio.lowlevel.checkpoint()

    monkeypatch.setattr(server.asyncio, "sleep", no_wait)
    extra = {"progress_callback": on_progress} if listening else {}
    text = _call("scout_progress", "legacy", **extra)
    assert f"sent: {'yes' if listening else 'no'}" in text
    assert steps == (["connecting", "probing", "sampling", "masking", "done"] if listening else [])
