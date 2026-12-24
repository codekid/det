"""Onboarding status: where a pipeline stands from plugin to verified silver.

Read-only. Each step is computed from what exists (files, lake, receipts, dbt
artifacts), never from what an agent remembers doing, so the checklist is the
same across turns and sessions.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from det.mcp import _helpers as h
from det.mcp.catalog import describe_dbt_model
from det.mcp.errors import sanitize_detail
from det.mcp.inspect import diff_partitions
from det.mcp.ops_tools import list_runs
from det.mcp.query_sql import query_analytics
from det.plugins import load_plugins
from det.runtime.check import check_pipeline_config
from det.runtime.config import PipelineConfig, resolve_path
from det.runtime.ids import dbt_model_slug
from det.runtime.registry import get_source
from det.runtime.secrets import secret_status, suggested_backend
from det.sources.base import merge_source_config
from det.sources.http_json import source_credential_names
from det.sources.rest import RestApiSource
from det.validation.jsonschema_validator import load_json_schema

Status = Literal["done", "todo", "failing", "skipped", "unknown"]
_MARK = {"done": "[x]", "todo": "[ ]", "failing": "[!]", "skipped": "[-]", "unknown": "[?]"}
# init-pipeline's placeholder schema; a real contract replaces it.
_STUB_SCHEMA_DESCRIPTION = "Bronze contract stub"
_PLUGIN_CODES = {"unknown_source", "plugin_load_error"}
_SCHEMA_CODES = {"missing_schema", "invalid_schema"}


@dataclass
class Step:
    id: str
    label: str
    status: Status
    detail: str
    next: str | None = None
    facts: dict[str, Any] = field(default_factory=dict)


def onboarding_status(pipeline: str, *, root: Path | None = None) -> dict[str, Any]:
    """Ordered checklist for *pipeline*: plugin → secret → raw → schema → bronze → dbt → silver."""
    h.prepare_tool()
    base = h.root(root)
    config, path = h.load_pipeline(pipeline, base)
    findings = check_pipeline_config(path, project_root=base)
    codes = {f.code: f for f in findings if f.severity == "error"}
    name = config.name

    plugin = _plugin_step(config, codes, base)
    steps = [plugin, _classification_step(config)]
    if plugin.status == "failing":
        steps.append(Step("secret", "Credential", "unknown", "needs a loadable plugin"))
    else:
        steps.append(_secret_step(config, base))
    runs = _last_runs(name, base)
    diff = _safe(lambda: diff_partitions(name, root=base))
    steps.append(_raw_step(name, runs.get("extract"), diff))
    steps.append(_schema_step(config, codes, base))
    steps.append(_bronze_step(name, runs.get("load"), diff))
    steps.extend(_dbt_steps(config, base))

    nxt = next(
        (s for s in steps if s.status in ("failing", "todo") or (s.status == "unknown" and s.next)),
        None,
    )
    done = sum(s.status in ("done", "skipped") for s in steps)
    return {
        "pipeline": name,
        "done": done,
        "total": len(steps),
        "complete": done == len(steps),
        "next_step": None if nxt is None else {"id": nxt.id, "do": nxt.next, "why": nxt.detail},
        "checklist": "\n".join(
            f"{_MARK[s.status]} {i}. {s.label}: {s.detail}" for i, s in enumerate(steps, start=1)
        ),
        "steps": [asdict(s) for s in steps],
    }


def _safe(fn: Any) -> Any:
    try:
        return fn()
    except Exception as exc:  # noqa: BLE001 - one unreadable layer must not hide the rest
        return {"error": sanitize_detail(exc)}


def _plugin_step(config: PipelineConfig, codes: dict[str, Any], base: Path) -> Step:
    bad = next((codes[c] for c in _PLUGIN_CODES if c in codes), None)
    if bad is not None:
        return Step("plugin", "Source plugin", "failing", bad.detail, "fix the plugin, then rerun")
    load_plugins()
    source = get_source(config.source.type, project_root=base)
    kind = "RestApiSource" if isinstance(source, RestApiSource) else type(source).__name__
    return Step("plugin", "Source plugin", "done", f"{config.source.type} ({kind})")


def _classification_step(config: PipelineConfig) -> Step:
    if config.classification is None:
        return Step(
            "classification",
            "Classification",
            "todo",
            "no tier, so MCP shows value shapes only",
            "set classification.tier (public | internal | confidential | restricted)",
        )
    return Step("classification", "Classification", "done", f"tier {config.classification.tier}")


def _secret_step(config: PipelineConfig, base: Path) -> Step:
    load_plugins()
    source = get_source(config.source.type, project_root=base)
    defaults = source.defaults()
    effective = merge_source_config(defaults, config.source.overrides)
    # Only sources that declare a fixture_records default read it (RestApiSource doesn't).
    if "fixture_records" in defaults and effective.get("fixture_records") is not None:
        return Step("secret", "Credential", "skipped", "fixture_records set (offline extract)")
    names = source_credential_names(effective, source_name=config.source.type)
    if not names:
        return Step("secret", "Credential", "skipped", "public API (auth_env: null)")
    statuses = [secret_status(n, project_root=base) for n in names]
    found = next((s for s in statuses if s["set"]), None)
    if found is not None:
        return Step("secret", "Credential", "done", f"{found['name']} set ({found['backend']})")
    unknown = next((s for s in statuses if s["unknown"]), None)
    if unknown is not None:
        return Step(
            "secret",
            "Credential",
            "unknown",
            f"lookup failed for {unknown['name']}; report it, do not suggest a set",
        )
    hinted = next((s for s in statuses if s["hint"]), None)
    if hinted is not None:
        return Step("secret", "Credential", "failing", hinted["hint"], "fix DET_SECRETS_BACKEND")
    backend = suggested_backend()
    return Step(
        "secret",
        "Credential",
        "todo",
        f"none of {', '.join(names)} is set",
        f"user runs `det secrets set {names[0]} --backend {backend}` in their own terminal",
    )


def _last_runs(name: str, base: Path) -> dict[str, dict[str, Any]]:
    out = _safe(lambda: list_runs(name, limit=50, root=base))
    latest: dict[str, dict[str, Any]] = {}
    for row in out.get("runs") or []:
        cmd = row.get("command")
        if cmd in ("extract", "load") and cmd not in latest:
            latest[cmd] = row
    return latest


def _run_detail(run: dict[str, Any]) -> str:
    window = str(run.get("interval_start") or "")[:10]
    return f"last {run.get('command')} {run.get('status')} for {window}"


def _unreadable(step_id: str, label: str, diff: dict[str, Any]) -> Step:
    """The raw/bronze comparison failed: never report that as zero runs."""
    detail = f"could not compare raw and bronze runs: {diff['error']}"
    return Step(step_id, label, "unknown", detail, "fix this error, then check status again")


def _raw_step(name: str, run: dict[str, Any] | None, diff: dict[str, Any]) -> Step:
    raw_runs = int(diff.get("only_raw_count") or 0) + int(diff.get("both_count") or 0)
    extract = f"det extract -p {name} -s <YYYY-MM-DD>"
    if run is not None and run.get("status") != "ok":
        code = run.get("error_code") or "error"
        return Step("raw", "Extract to raw", "failing", f"{_run_detail(run)} ({code})", extract)
    if "error" in diff:
        return _unreadable("raw", "Extract to raw", diff)
    if raw_runs == 0:
        return Step("raw", "Extract to raw", "todo", "no raw runs", extract)
    facts: dict[str, Any] = {"raw_runs": raw_runs}
    detail = f"{raw_runs} raw run(s)"
    if run is not None:
        facts.update({k: run.get(k) for k in ("artifacts", "raw_bytes", "extract_run_datetime")})
        detail += f"; {_run_detail(run)}, {run.get('artifacts')} page(s)"
    return Step("raw", "Extract to raw", "done", detail, facts=facts)


def _schema_step(config: PipelineConfig, codes: dict[str, Any], base: Path) -> Step:
    draft = f"MCP schema_from_sample_dry_run(pipeline={config.name!r}), then write it"
    bad = next((codes[c] for c in _SCHEMA_CODES if c in codes), None)
    if bad is not None and bad.code != "missing_schema":
        return Step("schema", "Bronze schema", "failing", bad.detail, draft)
    schema_path = resolve_path(base, config.schema_path)
    if not schema_path.is_file():
        return Step("schema", "Bronze schema", "todo", f"{config.schema_path} missing", draft)
    schema = load_json_schema(schema_path)
    if _STUB_SCHEMA_DESCRIPTION in str(schema.get("description") or ""):
        return Step("schema", "Bronze schema", "todo", "still the init placeholder", draft)
    pii = [c for c in codes if c.startswith("pii")]
    if pii:
        return Step("schema", "Bronze schema", "failing", codes[pii[0]].detail, draft)
    props = schema.get("properties") or {}
    return Step(
        "schema",
        "Bronze schema",
        "done",
        f"{len(props)} field(s) in {config.schema_path}",
        facts={"fields": len(props)},
    )


def _bronze_step(name: str, run: dict[str, Any] | None, diff: dict[str, Any]) -> Step:
    load = f"det load -p {name} -s <YYYY-MM-DD>"
    if run is not None and run.get("status") != "ok":
        code = run.get("error_code") or "error"
        return Step("bronze", "Load to bronze", "failing", f"{_run_detail(run)} ({code})", load)
    pending = int(diff.get("only_raw_count") or 0)
    loaded = int(diff.get("only_bronze_count") or 0) + int(diff.get("both_count") or 0)
    if "error" in diff:
        return _unreadable("bronze", "Load to bronze", diff)
    if loaded == 0:
        return Step("bronze", "Load to bronze", "todo", "no bronze runs", load)
    detail = f"{loaded} bronze run(s)"
    facts: dict[str, Any] = {"bronze_runs": loaded}
    if run is not None:
        facts["rows"] = run.get("rows")
        detail += f"; {_run_detail(run)}, {run.get('rows')} row(s)"
    if pending:
        return Step(
            "bronze",
            "Load to bronze",
            "todo",
            f"{detail}; {pending} raw run(s) not loaded",
            load,
            facts,
        )
    return Step("bronze", "Load to bronze", "done", detail, facts=facts)


def _dbt_steps(config: PipelineConfig, base: Path) -> list[Step]:
    slug = dbt_model_slug(config.name)
    models = [base / "dbt" / "models" / "silver" / f"{p}_{slug}.sql" for p in ("stg", "silver")]
    missing = [m.name for m in models if not m.is_file()]
    if missing:
        return [
            Step(
                "dbt_models",
                "dbt models",
                "todo",
                f"missing {', '.join(missing)}",
                f"MCP scaffold_dbt_dry_run, then det scaffold-dbt -p {config.name}",
            ),
            Step("dbt_build", "dbt build", "todo", "no models yet", f"det dbt -p {config.name}"),
            Step("silver", "Silver rows", "todo", "no models yet"),
        ]
    steps = [Step("dbt_models", "dbt models", "done", ", ".join(m.name for m in models))]
    build = _build_step(config.name, slug, models, base)
    steps.append(build)
    steps.append(
        _silver_step(slug, base)
        if build.status == "done"
        else Step("silver", "Silver rows", "todo", "waiting on a passing dbt build")
    )
    return steps


def _build_step(name: str, slug: str, models: list[Path], base: Path) -> Step:
    build = f"det dbt -p {name}"
    results_path = base / "dbt" / "target" / "run_results.json"
    if not results_path.is_file():
        return Step("dbt_build", "dbt build", "todo", "no dbt run_results yet", build)
    doc = json.loads(results_path.read_text(encoding="utf-8"))
    results = doc.get("results") or []
    wanted = {m.stem for m in models}
    built = [
        r
        for r in results
        if str(r.get("unique_id") or "").startswith("model.")
        and str(r["unique_id"]).rsplit(".", 1)[-1] in wanted
    ]
    missing = wanted - {str(r["unique_id"]).rsplit(".", 1)[-1] for r in built}
    if missing:
        detail = f"last dbt run did not include {', '.join(sorted(missing))}"
        return Step("dbt_build", "dbt build", "todo", detail, build)
    model_ids = {str(r["unique_id"]) for r in built}
    deps = _test_dependencies(base / "dbt" / "target" / "manifest.json")
    if deps is None:
        detail = "no dbt/target/manifest.json, so test results can't be tied to these models"
        return Step("dbt_build", "dbt build", "unknown", detail, build)
    mine = built + [
        r
        for r in results
        if str(r.get("unique_id") or "").startswith("test.")
        and deps.get(str(r["unique_id"]), set()) & model_ids
    ]
    generated = str((doc.get("metadata") or {}).get("generated_at") or "")
    built_at = _parse_ts(generated)
    if built_at is not None and any(
        datetime.fromtimestamp(m.stat().st_mtime, UTC) > built_at for m in models
    ):
        return Step("dbt_build", "dbt build", "todo", "models changed since the last build", build)
    # "skipped" means dbt did not run the node (e.g. an upstream failure).
    bad = [r for r in mine if r.get("status") not in ("success", "pass")]
    tests = [r for r in mine if str(r.get("unique_id", "")).startswith("test.")]
    nodes = len(mine) - len(tests)
    facts = {"models": nodes, "tests": len(tests), "failed": len(bad), "generated_at": generated}
    if bad:
        names = ", ".join(str(r["unique_id"]).split(".")[2] for r in bad[:5])
        more = f" (+{len(bad) - 5} more)" if len(bad) > 5 else ""
        return Step(
            "dbt_build", "dbt build", "failing", f"{len(bad)} failed: {names}{more}", build, facts
        )
    return Step(
        "dbt_build",
        "dbt build",
        "done",
        f"{nodes} model(s), {len(tests)} test(s) pass",
        facts=facts,
    )


def _test_dependencies(manifest_path: Path) -> dict[str, set[str]] | None:
    """Test unique_id → the node ids it depends on (None without a manifest)."""
    if not manifest_path.is_file():
        return None
    nodes = json.loads(manifest_path.read_text(encoding="utf-8")).get("nodes") or {}
    return {
        uid: set((node.get("depends_on") or {}).get("nodes") or [])
        for uid, node in nodes.items()
        if uid.startswith("test.")
    }


def _parse_ts(text: str) -> datetime | None:
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _silver_step(slug: str, base: Path) -> Step:
    model = f"silver_{slug}"
    described = _safe(lambda: describe_dbt_model(model, root=base))
    schema = described.get("schema")
    if not schema:
        return Step("silver", "Silver rows", "unknown", f"{model} not in the dbt catalog")
    # Identifiers come from the dbt catalog + canonical id; query_analytics also caps SELECT.
    sql = f"select count(*) as n from {schema}.{model}"  # noqa: S608
    out = _safe(lambda: query_analytics(sql, root=base))
    rows = out.get("rows") or []
    if not out.get("ok") or not rows:
        return Step("silver", "Silver rows", "unknown", f"could not count {schema}.{model}")
    count = rows[0]["data"]["n"]
    if not count:
        return Step("silver", "Silver rows", "failing", f"{schema}.{model} is empty")
    return Step(
        "silver",
        "Silver rows",
        "done",
        f"{count} row(s) in {schema}.{model}",
        facts={"rows": count, "relation": f"{schema}.{model}"},
    )
