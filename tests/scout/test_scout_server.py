"""det-scout starts over stdio and explains a missing extra in plain words."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENV = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
GUIDE = ROOT / "src/det/scout/prompts/scout.md"
TOOLS = [
    "scout_start",
    "scout_set",
    "scout_connect_secret",
    "scout_mark",
    "scout_undo",
    "scout_status",
    "scout_inspect",
]
TOOLS += ["scout_preview", "scout_pull", "scout_sample", "scout_reset", "scout_report"]


def _run_without(module: str, server: str) -> subprocess.CompletedProcess[str]:
    script = f"import sys; sys.modules[{module!r}] = None; from {server} import main; main()"
    return subprocess.run(
        [sys.executable, "-c", script],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        env=ENV,
        timeout=60,
    )


@pytest.mark.parametrize(
    ("server", "extra", "module"),
    [
        ("det.mcp.server", "mcp", "mcp"),
        ("det.scout.server", "scout", "mcp"),
        ("det.scout.server", "scout", "dlt"),
        ("det.scout.server", "scout", "dbt"),
    ],
)
def test_missing_extra_is_a_plain_error(server: str, extra: str, module: str) -> None:
    out = _run_without(module, server)
    assert out.returncode == 1
    assert f"pip install 'det-elt[{extra}]'" in out.stderr
    assert module in out.stderr
    assert "Traceback" not in out.stderr
    assert out.stdout == ""


def test_det_mcp_imports_without_iceberg() -> None:
    script = (
        "import sys; sys.modules['pyiceberg'] = None; sys.modules['pyarrow'] = None; "
        "from det.mcp.server import create_server; create_server()"
    )
    subprocess.run([sys.executable, "-c", script], env=ENV, timeout=60, check=True)


def test_scout_packaging() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["scripts"]["det-scout"] == "det.scout.server:main"
    scout = project["optional-dependencies"]["scout"]
    assert "det-elt[mcp,duckdb,dbt,scaffold]" in scout
    # RestApiSource cannot fetch without dlt's HTTP client.
    dlt = next(r for r in project["optional-dependencies"]["examples"] if r.startswith("dlt"))
    assert dlt in scout


def test_stdio_handshake(tmp_path: Path) -> None:
    pytest.importorskip("mcp")
    import anyio  # noqa: PLC0415
    from mcp import ClientSession, StdioServerParameters  # noqa: PLC0415
    from mcp.client.stdio import stdio_client  # noqa: PLC0415

    params = StdioServerParameters(
        command=sys.executable, args=["-m", "det.scout"], env=ENV, cwd=tmp_path
    )
    received: list[object] = []

    async def on_message(message: object) -> None:
        received.append(message)

    async def session() -> tuple[str, list[str]]:
        async with (
            stdio_client(params) as (read, write),
            ClientSession(
                read,
                write,
                read_timeout_seconds=60,
                message_handler=on_message,
            ) as client,
        ):
            info = await client.initialize()
            tools = await client.list_tools()
            return info.server_info.name, [t.name for t in tools.tools]

    assert anyio.run(session) == ("det-scout", TOOLS)
    # The client reports any non-JSON stdout line as an exception message.
    assert not [m for m in received if isinstance(m, Exception)]


def test_the_newest_protocol_works_over_stdio(tmp_path: Path) -> None:
    pytest.importorskip("mcp")
    import anyio  # noqa: PLC0415
    from mcp import Client, StdioServerParameters  # noqa: PLC0415

    params = StdioServerParameters(
        command=sys.executable, args=["-m", "det.scout"], env=ENV, cwd=tmp_path
    )

    async def session() -> tuple[str, list[str]]:
        async with Client(params, read_timeout_seconds=60) as client:
            tools = await client.list_tools()
            return client.protocol_version, [t.name for t in tools.tools]

    assert anyio.run(session) == ("2026-07-28", TOOLS)


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_the_conversation_guide_is_a_prompt(mode: str) -> None:
    pytest.importorskip("mcp")
    import anyio  # noqa: PLC0415
    from mcp import Client  # noqa: PLC0415

    from det.scout.server import create_server  # noqa: PLC0415

    async def session() -> tuple[list[str], str]:
        async with Client(create_server(), mode=mode) as client:
            listed = await client.list_prompts()
            assert listed.prompts[0].description and not listed.prompts[0].arguments
            found = await client.get_prompt("scout")
            return [p.name for p in listed.prompts], found.messages[0].content.text

    names, text = anyio.run(session)
    assert names == ["scout"]
    assert text == GUIDE.read_text(encoding="utf-8")


def test_the_guide_covers_every_step_and_tool() -> None:
    text = GUIDE.read_text(encoding="utf-8")
    steps = ["Describe", "Connect", "Explore", "Shape", "Pull", "Check", "Report", "Revise"]
    assert re.findall(r"^### (\d)\. (\w+)$", text, re.MULTILINE) == [
        (str(number), step) for number, step in enumerate(steps, 1)
    ]
    # A tool it names must exist, and a new tool must get a place in it.
    assert set(re.findall(r"scout_\w+", text)) == set(TOOLS)


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_errors_reach_the_model_in_plain_words(mode: str) -> None:
    """MCP 2 alone would say only "Error executing tool pull"."""
    pytest.importorskip("mcp")
    import anyio  # noqa: PLC0415
    from mcp import Client  # noqa: PLC0415

    from det.scout.plan import url_host  # noqa: PLC0415
    from det.scout.server import build_server  # noqa: PLC0415

    server = build_server("test", "")

    @server.tool()
    async def pull(crash: bool) -> str:
        if crash:
            raise ValueError("jane@example.com")
        return str(url_host("https://api.acme.com@evil.example"))

    async def call(crash: bool) -> str:
        async with Client(server, mode=mode) as client:
            result = await client.call_tool("pull", {"crash": crash})
            assert result.is_error
            return result.content[0].text

    assert "must be a plain web address" in anyio.run(call, False)
    assert "jane" not in anyio.run(call, True)
