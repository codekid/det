"""``det onboard``: the bundled first run for a new pipeline under one approval."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import typer

from det.cli.app import app
from det.cli.common import (
    _APPROVAL_HELP,
    _LAKE_PATH_BRONZE_HELP,
    _LAKE_PATH_HELP,
    _LAKE_PATH_OPS_HELP,
    _LAKE_PATH_RAW_HELP,
    _PIPELINE_HELP,
    _PROJECT_ROOT_HELP,
    _REQUIRE_APPROVAL_HELP,
    _analytics_exclude,
    _approval_lake_kwargs,
    _claimed_approval_work,
    _consume_approval,
    _gate_approval,
    _project_root,
    _resolve_interval,
    _resolve_pipeline,
    _settings,
)
from det.runtime.approval import onboard_write_argv
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.dbt_runner import DbtNotInstalledError, run_dbt
from det.runtime.lease import LeaseHeldError
from det.runtime.runner import PipelineRunner
from det.runtime.settings import DetSettings, use_settings
from det.scaffold.dbt import scaffold_dbt
from det.scaffold.onboard import (
    PII_MODES,
    PiiMode,
    draft_schema,
    mark_models_stale,
    models_predate_draft,
    records_from_run,
    schema_is_placeholder,
)

_STEPS = 5


class _StepFailed(Exception):
    pass


def _step(n: int, name: str, detail: str) -> None:
    typer.echo(f"[{n}/{_STEPS}] {name}: {detail}")


def _display(path: Path, root: Path) -> str:
    return str(path.relative_to(root)) if path.is_relative_to(root) else str(path)


def _write_drafted_schema(
    root: Path, settings: DetSettings, pipeline: Path, raw_dir: Any, pii: PiiMode
) -> str:
    try:
        from det.mcp.generate import schema_to_yaml  # noqa: PLC0415
    except ImportError as exc:
        raise _StepFailed(
            "drafting a schema needs the mcp extra: pip install 'det-elt[mcp]'"
        ) from exc
    config = load_pipeline_config(pipeline)
    with use_settings(settings):
        records = records_from_run(config, root, raw_dir)
    if not records:
        raise _StepFailed(
            "extract returned no rows, so there is nothing to draft a schema from; "
            "widen the interval or check source.overrides"
        )
    draft = draft_schema(config, records, pii=pii)
    path = resolve_path(root, config.schema_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Same rule as load_json_schema: YAML only for .yaml/.yml, JSON otherwise.
    text = (
        schema_to_yaml(draft.schema)
        if path.suffix in (".yaml", ".yml")
        else json.dumps(draft.schema, indent=2) + "\n"
    )
    path.write_text(text, encoding="utf-8")
    fields = len(draft.schema.get("properties") or {})
    lines = [f"drafted {_display(path, root)} from {draft.rows} rows ({fields} fields)"]
    lines += [f"  warning: {w}" for w in draft.warnings]
    applied = "tagged" if pii == "suggested" else "not tagged (--pii none)"
    lines += [f"  pii: {t['path']} looks like {t['category']}, {applied}" for t in draft.pii]
    return "\n".join(lines)


def _run_chain(
    root: Path,
    settings: DetSettings,
    pipeline: Path,
    start_iso: str,
    end_iso: str,
    pii: PiiMode,
    lake_path: str | None,
    at: dict[str, str],
) -> None:
    runner = PipelineRunner(settings=settings)
    at["step"] = "extract"
    extracted = runner.extract(pipeline, interval_start=start_iso, interval_end=end_iso)
    _step(1, "extract", f"{extracted.artifacts} artifact(s) → {extracted.raw_dir}")

    at["step"] = "schema"
    config = load_pipeline_config(pipeline)
    if schema_is_placeholder(config, root):
        _step(2, "schema", _write_drafted_schema(root, settings, pipeline, extracted.raw_dir, pii))
    else:
        _step(2, "schema", f"kept {config.schema_path}")

    at["step"] = "load"
    loaded = runner.load(
        pipeline,
        interval_start=start_iso,
        interval_end=end_iso,
        extract_run_datetime=extracted.extract_run_datetime,
    )
    _step(3, "load", f"{loaded.rows} row(s) → {loaded.partition_dir}")

    at["step"] = "scaffold-dbt"
    config = load_pipeline_config(pipeline)
    with use_settings(settings):
        # Still true on a retry after a failed load, until scaffold-dbt rewrites them.
        stale = models_predate_draft(config, root)
        try:
            scaffolded = scaffold_dbt(config, project_root=root, force=stale, warn=False)
        except Exception:
            if stale:
                mark_models_stale(config, root)
            raise
    written = [_display(Path(p), root) for p in scaffolded.written]
    models = [w for w in written if w.endswith(".sql") and "/models/" in f"/{w}"]
    _step(4, "scaffold-dbt", ", ".join(written) if models else "models already present")

    at["step"] = "dbt build"
    try:
        with use_settings(settings):
            result = run_dbt(
                project_root=root,
                command="build",
                exclude=_analytics_exclude(None),
                lake_path=lake_path,
                pipeline=pipeline,
            )
    except DbtNotInstalledError as exc:
        raise _StepFailed(str(exc)) from exc
    if result.returncode != 0:
        raise _StepFailed(f"exited {result.returncode} (output above)")
    _step(5, "dbt build", "ok")


def _print_status(pipeline: str, root: Path) -> None:
    try:
        from det.mcp.onboarding import onboarding_status  # noqa: PLC0415
    except ImportError:
        return
    status = onboarding_status(pipeline, root=root)
    typer.echo("")
    typer.echo(status["checklist"])
    nxt = status.get("next_step")
    if nxt:
        typer.echo(f"next: {nxt['do']}")


@app.command("onboard")
def onboard_cmd(
    ctx: typer.Context,
    pipeline: str = typer.Option(..., "--pipeline", "-p", help=_PIPELINE_HELP),
    interval_start: str = typer.Option(..., "--interval-start", "-s"),
    interval_end: str | None = typer.Option(None, "--interval-end", "-e"),
    pii: str = typer.Option(
        "none",
        "--pii",
        help="PII tags on a drafted schema: none, or suggested (keep detector tags)",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    lake_path: str | None = typer.Option(None, "--lake-path", help=_LAKE_PATH_HELP),
    lake_path_raw: str | None = typer.Option(None, "--lake-path-raw", help=_LAKE_PATH_RAW_HELP),
    lake_path_bronze: str | None = typer.Option(
        None, "--lake-path-bronze", help=_LAKE_PATH_BRONZE_HELP
    ),
    lake_path_ops: str | None = typer.Option(None, "--lake-path-ops", help=_LAKE_PATH_OPS_HELP),
    lock_ttl_sec: int | None = typer.Option(
        None,
        "--lock-ttl-sec",
        help="Lake lease TTL in seconds (default: DET_LOCK_TTL_SEC or 7200)",
    ),
    approval: str | None = typer.Option(None, "--approval", help=_APPROVAL_HELP),
    require_approval: bool = typer.Option(False, "--require-approval", help=_REQUIRE_APPROVAL_HELP),
) -> None:
    """First run for a new pipeline: extract → schema → load → scaffold-dbt → dbt build.

    A placeholder schema is replaced by one drafted from this run's rows. Stops at
    the first failing step and prints the onboarding checklist either way.
    """
    if pii not in PII_MODES:
        raise typer.BadParameter(f"--pii must be one of {', '.join(PII_MODES)}")
    mode: PiiMode = "suggested" if pii == "suggested" else "none"
    root = _project_root(project_root)
    resolved = _resolve_pipeline(pipeline, root)
    start_iso, end_iso = _resolve_interval(interval_start, interval_end)
    settings = _settings(
        root,
        lake_path=lake_path,
        lake_path_raw=lake_path_raw,
        lake_path_bronze=lake_path_bronze,
        lake_path_ops=lake_path_ops,
        lock_ttl_sec=lock_ttl_sec,
    )
    claimed = _gate_approval(
        root,
        "onboard",
        onboard_write_argv(
            resolved.canonical_id,
            start_iso,
            end_iso,
            pii=mode,
            **_approval_lake_kwargs(settings),
        ),
        approval,
        require_approval,
        ctx=ctx,
        settings=settings,
    )
    at = {"step": "extract"}
    failed: str | None = None
    try:
        with _claimed_approval_work(claimed, approval, root, settings=settings):
            _run_chain(root, settings, resolved.path, start_iso, end_iso, mode, lake_path, at)
    except (LeaseHeldError, _StepFailed) as exc:
        failed = f"{at['step']}: {exc}"
    except Exception as exc:  # noqa: BLE001 - report the step, then show the checklist
        failed = f"{at['step']}: {type(exc).__name__}: {exc}"
    if failed is None:
        _consume_approval(root, approval, settings=settings)
    else:
        typer.echo(f"FAILED {failed}", err=True)
    with use_settings(settings):
        _print_status(resolved.canonical_id, root)
    if failed is not None:
        raise typer.Exit(code=1)
