from __future__ import annotations

import json
import shutil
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


def _permission(command: str, env: dict[str, str] | None = None) -> str:
    out = subprocess.run(
        [shutil.which("bash") or "/bin/bash", str(HOOK)],
        input=json.dumps({"command": command}),
        capture_output=True,
        text=True,
        env=env,
    )
    return json.loads(out.stdout)["permission"]


def test_hook_falls_back_to_bash_without_python3(tmp_path: Path):
    (tmp_path / "cat").symlink_to(shutil.which("cat") or "/bin/cat")
    env = {"PATH": str(tmp_path)}
    for command in DENY[:4]:
        assert _permission(command, env) == "deny", command
    for command in ("det check", "det sample-foo", "pytest -k sample"):
        assert _permission(command, env) == "allow", command


@pytest.mark.parametrize("command", DENY)
def test_hook_denies_unmasked_sample(command: str):
    assert _permission(command) == "deny"


@pytest.mark.parametrize("command", ALLOW)
def test_hook_allows_other_commands(command: str):
    assert _permission(command) == "allow"
