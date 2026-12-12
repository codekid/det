from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parents[2] / ".cursor/hooks/det-block-unmasked-sample.sh"
CMD = "det " + "sample"

DENY = [
    f"{CMD} -p a.b",
    f"uv run {CMD} -p a.b",
    f"uv run --extra mcp {CMD} -p a.b",
    ".venv/bin/det --log-level INFO sample -p x",
    "python -m det.cli sample -p x",
    f"cd x && {CMD}",
    f"DET_PROJECT_ROOT=. {CMD} -p x",
    f'bash -c "{CMD} -p x"',
    f"sh -lc '{CMD} -p x'",
    f'eval "{CMD} -p x"',
    "python -c \"from det.mcp.inspect import sample_raw; sample_raw('a', redact=False)\"",
]
ALLOW = [
    "det check",
    f'git commit -m "feat: gate {CMD} behind a TTY"',
    "rg det sample.txt",
    f"rg -n '{CMD}' docs",
    f"rg -n '{CMD} -p' docs",
    f'grep -r "{CMD} -p x" .',
    "ls tests/samples",
    "det sample-foo",
    "pytest -k sample",
]


def _permission(command: str) -> str:
    out = subprocess.run(
        [str(HOOK)], input=json.dumps({"command": command}), capture_output=True, text=True
    )
    return json.loads(out.stdout)["permission"]


@pytest.mark.parametrize("command", DENY)
def test_hook_denies_unmasked_sample(command: str):
    assert _permission(command) == "deny"


@pytest.mark.parametrize("command", ALLOW)
def test_hook_allows_other_commands(command: str):
    assert _permission(command) == "allow"
