"""The MCP stdio channel carries JSON-RPC only; any other stdout line kills the client."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

pytest.importorskip("mcp")

SRC = str(Path(__file__).resolve().parents[2] / "src")


def _env(root: Path) -> dict[str, str]:
    return {**os.environ, "PYTHONPATH": SRC, "DET_PROJECT_ROOT": str(root)}


def test_reserved_channel_ignores_print_structlog_and_children(tmp_path: Path) -> None:
    script = """
import os, structlog
from det.mcp.server import _reserve_stdout_for_protocol
channel = _reserve_stdout_for_protocol()
print("stray print")
structlog.get_logger().info("default structlog")
os.system("echo child process")
channel.write('{"jsonrpc": "2.0"}\\n')
channel.flush()
"""
    out = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=_env(tmp_path),
        timeout=60,
        check=True,
    )
    assert out.stdout == '{"jsonrpc": "2.0"}\n'
    for noise in ("stray print", "default structlog", "child process"):
        assert noise in out.stderr


def test_server_stdout_is_json_only(tmp_path: Path) -> None:
    proc = subprocess.Popen(
        [sys.executable, "-m", "det.mcp"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env=_env(tmp_path),
        cwd=tmp_path,
    )
    assert proc.stdin is not None and proc.stdout is not None
    messages = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"},
            },
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "list_sources", "arguments": {}},
        },
    ]
    # A hung server is killed, so readline() returns "" instead of blocking forever.
    watchdog = threading.Timer(60, proc.kill)
    watchdog.start()
    try:
        for msg in messages:
            proc.stdin.write(json.dumps(msg) + "\n")
            proc.stdin.flush()
        seen: list[dict] = []
        while not any(m.get("id") == 2 for m in seen):
            line = proc.stdout.readline()
            assert line, "server closed stdout (or hung past 60s) before answering"
            seen.append(json.loads(line))
    finally:
        watchdog.cancel()
        proc.kill()
        proc.wait(timeout=10)
    assert not next(m for m in seen if m.get("id") == 2)["result"].get("isError")
