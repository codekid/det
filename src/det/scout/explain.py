"""Explain a failed Scout run to the AI: DET's explanation, plus the step and dbt's errors.

Always the explanation without source data, whatever tier the pipeline claims: a new
source's tier hasn't been reviewed.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from det.runtime.explain import explain_error, safe_text, sql_error
from det.scaffold.onboard import OnboardStepError


def explain(
    exc: Exception, root: Path, *, schema: dict[str, Any] | None = None, dbt_log_start: int = 0
) -> dict[str, Any]:
    """``error``, ``code`` and ``details`` for *exc*, raised by a run in the project *root*."""
    found = explain_error(exc, root, schema=schema, names_reviewed=False)
    details = found["details"]
    # Lines of the source's own code help to correct it. DET's own don't.
    if where := [at for at in details.pop("where", []) if not at["file"].startswith("det/")]:
        details["where"] = where
    if isinstance(exc, OnboardStepError):
        details["step"] = exc.step
    if found["code"] == "dbt_failed":
        found["error"] = "dbt could not build the models"
        details.pop("where", None)
        details["dbt"] = _dbt_failures(root, dbt_log_start)
    return found


def dbt_log_size(root: Path) -> int:
    log = root / "dbt/logs/dbt.log"
    return log.stat().st_size if log.exists() else 0


def _dbt_failures(root: Path, log_start: int) -> list[dict[str, str]]:
    """What failed in the latest dbt build."""
    results = root / "dbt/target/run_results.json"
    if results.exists():
        return [
            {
                "name": str(item["unique_id"]).split(".")[2],
                "status": item["status"],
                "error": _dbt_error(item),
            }
            for item in json.loads(results.read_text(encoding="utf-8"))["results"]
            if item["status"] in ("error", "fail")
        ][:10]
    # It stopped before running any SQL, so its log can't quote data.
    log = root / "dbt/logs/dbt.log"
    if not log.exists():
        return []
    with log.open("rb") as fh:
        fh.seek(log_start)
        text = fh.read().decode(errors="replace")
    _, found, error = text.partition("Encountered an error:")
    lines = re.sub(r"\x1b\[[0-9;]*m", "", error).strip().splitlines()[:8]
    return (
        [{"name": "dbt project", "status": "error", "error": safe_text("\n".join(lines))}]
        if found
        else []
    )


def _dbt_error(item: dict[str, Any]) -> str:
    text = item["message"] or ""
    if item["status"] == "fail":  # a data test: it only counts rows
        return safe_text(text)
    return sql_error(text, item.get("compiled_code") or "")
