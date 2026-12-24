"""det-scout starts over stdio and explains a missing extra in plain words."""

from __future__ import annotations

import os
import subprocess
import sys
import tomllib
from datetime import timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENV = {**os.environ, "PYTHONPATH": str(ROOT / "src")}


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
                read_timeout_seconds=timedelta(seconds=60),
                message_handler=on_message,
            ) as client,
        ):
            info = await client.initialize()
            tools = await client.list_tools()
            return info.serverInfo.name, [t.name for t in tools.tools]

    assert anyio.run(session) == ("det-scout", [])
    # The client reports any non-JSON stdout line as an exception message.
    assert not [m for m in received if isinstance(m, Exception)]
