"""MCP ``onboard_dry_run``: preview the whole extract → silver chain under one approval."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from det.mcp import _helpers as h
from det.mcp.errors import safe_error
from det.mcp.generate import schema_to_yaml
from det.mcp.onboarding import onboarding_status
from det.runtime.approval import onboard_write_argv
from det.runtime.config import resolve_path
from det.runtime.explain import explain_error
from det.runtime.meta import resolve_interval
from det.scaffold.onboard import (
    PII_MODES,
    PiiMode,
    dbt_plan,
    draft_schema,
    preview_records,
    scaffold_pending_path,
    schema_is_placeholder,
)
from det.sources.base import Interval
from det.validation.jsonschema_validator import load_json_schema

_NOTE = (
    "Dry-run only. The schema below is drafted from one fetched page (like api_probe; "
    "nothing written). `det onboard` re-drafts from the full extract, so fields that "
    "only appear on later pages are added then and reported in its output. Show this "
    "plan and wait for the user to confirm; run `det onboard` in a later turn."
)


def onboard_dry_run(
    pipeline: str,
    *,
    interval_start: str,
    interval_end: str | None = None,
    pii: str = "none",
    root: Path | None = None,
) -> dict[str, Any]:
    """Plan for ``det onboard``: steps, drafted schema (no values), dbt files, approval."""
    if pii not in PII_MODES:
        raise ValueError(f"pii must be one of {list(PII_MODES)}, got {pii!r}")
    mode: PiiMode = "suggested" if pii == "suggested" else "none"
    base = h.root(root)
    status = onboarding_status(pipeline, root=base)
    config, _ = h.load_pipeline(pipeline, base)
    pipe_id = h.canonical_id(pipeline, base)
    start, end = resolve_interval(interval_start, interval_end)
    out: dict[str, Any] = {
        "dry_run": True,
        "pipeline": pipe_id,
        "interval": {"start": start, "end": end},
        "status_before": status["checklist"],
    }
    blocking = {s["id"]: s for s in status["steps"] if s["status"] in ("failing", "todo")}
    for gate in ("plugin", "secret"):
        if gate in blocking:
            step = blocking[gate]
            return {
                **out,
                "error": f"{gate}_not_ready",
                "detail": step["detail"],
                "next": step["next"],
            }

    steps: list[dict[str, Any]] = [
        {"step": "extract", "do": f"det extract -p {pipe_id} for {start[:10]}"},
    ]
    if schema_is_placeholder(config, base):
        try:
            records = preview_records(config, base, Interval(start=start, end=end))
            draft = draft_schema(config, records, pii=mode)
        except Exception as exc:  # noqa: BLE001 - report, never echo source values
            return {
                **out,
                "error": "preview_failed",
                "code": explain_error(exc, base)["code"],
                "detail": safe_error(exc, base),
            }
        schema = draft.schema
        out["schema"] = {
            "action": "write",
            "path": config.schema_path,
            "drafted_from_rows": draft.rows,
            "fields": sorted((schema.get("properties") or {}).keys()),
            "warnings": draft.warnings,
            "pii_mode": mode,
            "pii_suggested": draft.pii,
            "pii_applied": mode == "suggested",
            "yaml": schema_to_yaml(schema),
        }
        steps.append(
            {"step": "schema", "do": f"draft from the extracted rows → {config.schema_path}"}
        )
    else:
        schema = load_json_schema(resolve_path(base, config.schema_path))
        out["schema"] = {"action": "keep", "path": config.schema_path}
        steps.append({"step": "schema", "do": f"keep existing {config.schema_path}"})
    steps.append({"step": "load", "do": "validate rows against the schema → bronze"})
    plan = dbt_plan(config, schema, base)
    out["dbt"] = plan
    regenerate = out["schema"]["action"] == "write" or scaffold_pending_path(config, base).is_file()
    if regenerate and any(m["exists"] for m in plan["models"]):
        steps.append(
            {
                "step": "scaffold-dbt",
                "do": "regenerate stg/silver + YAML entries from the drafted schema "
                "(existing models were rendered from the stub)",
            }
        )
    elif all(m["exists"] for m in plan["models"]):
        steps.append({"step": "scaffold-dbt", "do": "skip (models exist)"})
    else:
        steps.append({"step": "scaffold-dbt", "do": "write stg/silver models + YAML entries"})
    steps.append({"step": "dbt", "do": f"det dbt -p {pipe_id} (build: models + tests)"})
    out["steps"] = steps
    out["approval_plan"] = h.approval_plan(
        "onboard",
        onboard_write_argv(
            pipe_id, start, end, pii=mode, **h.approval_lake_kwargs(project_root=base)
        ),
    )
    out["note"] = _NOTE
    return out
