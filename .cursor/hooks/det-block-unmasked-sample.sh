#!/usr/bin/env bash
# beforeShellExecution: deny agent runs of `det sample` / unmasked sample helpers.
# Friction, not a boundary: an agent can still read raw files directly.
set -euo pipefail

INPUT="$(cat || true)"
export INPUT

if ! command -v python3 >/dev/null 2>&1; then
  # Coarse fallback so a missing python3 does not fail closed on every "sample" command.
  if [[ "$INPUT" =~ (^|[^[:alnum:]_.-])det([[:space:]]+-[^[:space:]]+([[:space:]]+[^-[:space:]][^[:space:]]*)?)*[[:space:]]+sample([[:space:]]|\"|$) ]]; then
    echo '{"permission": "deny", "user_message": "Blocked: det sample is operator-only (unmasked data).", "agent_message": "det sample is operator-only. Use MCP sample_raw / sample_bronze or ask the user."}'
  else
    echo '{"permission": "allow"}'
  fi
  exit 0
fi

python3 - <<'PY'
import json, os, re

try:
    command = json.loads(os.environ.get("INPUT") or "{}").get("command") or ""
except json.JSONDecodeError:
    command = ""

opts = r"(\s+-\S+(\s+[^-\s]\S*)?)*"
# Where a command starts (not prose in a commit message or a search pattern): line
# start, after ; & | ( $( `, inside `sh|bash|zsh -c "…"` / `eval "…"`, after env
# assignments and `uv run` / `uvx`.
shell_c = r"\b((ba|z)?sh\s+(-\w+\s+)*-\w*c|eval)\s+[\"']?"
start = (
    r"(^|[;&|(`]|\$\(|" + shell_c + r")\s*(\w+=\S*\s+)*((uv|poetry|pipx)\s+run"
    + opts + r"\s+|uvx\s+)?"
)
patterns = [
    # det [global opts] sample …  (also .venv/bin/det)
    start + r"(\S*/)?det" + opts + r"\s+sample(\s|$)",
    # python -m det(.cli) [opts] sample …
    start + r"(\S*/)?python[\d.]*\s+-m\s+det(\.cli)?" + opts + r"\s+sample(\s|$)",
    # sample_raw(..., redact=False) / sample_bronze(..., redact=False) from Python
    r"sample_(raw|bronze)\b.*redact\s*=\s*False",
]
if any(re.search(p, command) for p in patterns):
    print(json.dumps({
        "permission": "deny",
        "user_message": "Blocked: `det sample` prints unmasked data and is operator-only. Run it yourself in a terminal if needed.",
        "agent_message": "`det sample` is operator-only (unmasked PII). Use MCP sample_raw / sample_bronze, or ask the user to run `det sample` themselves. Do not work around this.",
    }))
else:
    print(json.dumps({"permission": "allow"}))
PY
