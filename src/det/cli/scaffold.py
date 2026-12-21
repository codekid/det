from __future__ import annotations

from pathlib import Path
from typing import Any

import typer

from det.cli.app import app
from det.cli.common import (
    _APPROVAL_HELP,
    _PIPELINE_HELP,
    _PROJECT_ROOT_HELP,
    _REQUIRE_APPROVAL_HELP,
    _claimed_approval_work,
    _consume_approval,
    _gate_approval,
    _project_root,
    _resolve_pipeline,
)
from det.runtime.approval import (
    init_pipeline_write_argv,
    init_source_write_argv,
    scaffold_dbt_write_argv,
    scaffold_ops_write_argv,
)
from det.runtime.config import load_pipeline_config
from det.runtime.secrets import looks_like_secret_name
from det.scaffold.dbt import scaffold_dbt
from det.scaffold.init_pipeline import init_pipeline, reject_init_lake_path
from det.scaffold.init_source import init_source, rest_overrides
from det.scaffold.ops import scaffold_ops
from det.scaffold.view_warn import collect_view_size_warnings

_TIER_HELP = (
    "classification.tier: public | internal | confidential | restricted "
    "(omit → MCP shows value shapes only)"
)


@app.command("init-source")
def init_source_cmd(
    ctx: typer.Context,
    name: str = typer.Option(
        ...,
        "--name",
        "-n",
        help="Canonical provider.source id (writes sources/<provider>/<source>.py)",
    ),
    destination_type: str = typer.Option(
        "iceberg",
        "--destination-type",
        help="iceberg (default lake) | filesystem (JSONL) | duckdb | postgres | bigquery",
    ),
    connection: str | None = typer.Option(
        None,
        "--connection",
        help=(
            "DuckDB file path, or for postgres the env var name holding the DSN "
            "(e.g. DET_POSTGRES_DSN). Required for duckdb/postgres"
        ),
    ),
    lake_path: str | None = typer.Option(None, "--lake-path"),
    skip_pipeline: bool = typer.Option(
        False,
        "--skip-pipeline",
        help="Only write the plugin file (no YAML / schema / dbt)",
    ),
    skip_dbt: bool = typer.Option(False, "--skip-dbt", help="Skip scaffold-dbt"),
    tier: str | None = typer.Option(None, "--tier", help=_TIER_HELP),
    rest: bool = typer.Option(
        False,
        "--rest",
        help="RestApiSource stub; REST knobs go in pipeline YAML source.overrides",
    ),
    base_url: str | None = typer.Option(None, "--base-url", help="--rest: API base URL"),
    path: str | None = typer.Option(None, "--path", help="--rest: endpoint path, e.g. /v1/items"),
    auth_env: str | None = typer.Option(
        None, "--auth-env", help="--rest: secret NAME holding a bearer token (never the value)"
    ),
    public: bool = typer.Option(False, "--public", help="--rest: API needs no credential"),
    record_path: str | None = typer.Option(
        None, "--record-path", help="--rest: dotted path to the record list (omit: bare array)"
    ),
    paginator: str | None = typer.Option(
        None, "--paginator", help="--rest: auto | header_link | json_link | offset | …"
    ),
    param: list[str] = typer.Option([], "--param", help="--rest: static query KEY=VALUE"),
    force: bool = typer.Option(False, "--force"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    approval: str | None = typer.Option(None, "--approval", help=_APPROVAL_HELP),
    require_approval: bool = typer.Option(False, "--require-approval", help=_REQUIRE_APPROVAL_HELP),
) -> None:
    """Scaffold a project-local source plugin (+ pipeline YAML / schema by default)."""

    if destination_type not in {"filesystem", "duckdb", "postgres", "iceberg", "bigquery"}:
        raise typer.BadParameter(
            "must be filesystem, duckdb, postgres, iceberg, or bigquery",
            param_hint="--destination-type",
        )
    root = _project_root(project_root)
    try:
        overrides = _rest_overrides_from_flags(
            rest,
            base_url=base_url,
            path=path,
            auth_env=auth_env,
            public=public,
            record_path=record_path,
            paginator=paginator,
            param=param,
        )
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc
    claimed = False
    if not dry_run:
        claimed = _gate_approval(
            root,
            "init-source",
            init_source_write_argv(
                name,
                destination_type=destination_type,
                connection=connection,
                lake_path=lake_path,
                skip_pipeline=skip_pipeline,
                skip_dbt=skip_dbt,
                force=force,
                tier=tier,
                rest=rest,
                base_url=base_url,
                path=path,
                auth_env=auth_env,
                public=public,
                record_path=record_path,
                paginator=paginator,
                param=param,
            ),
            approval,
            require_approval,
            ctx=ctx,
        )
    try:
        with _claimed_approval_work(claimed, approval, root):
            result = init_source(
                name=name,
                project_root=root,
                force=force,
                dry_run=dry_run,
                skip_pipeline=skip_pipeline,
                skip_dbt=skip_dbt,
                destination_type=destination_type,
                lake_path=lake_path,
                connection=connection,
                rest=overrides,
                tier=tier,
            )
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc
    if not dry_run:
        _consume_approval(root, approval)
    mode = "DRY-RUN" if dry_run else "OK"
    typer.echo(f"{mode} init-source name={result.name} plugin={result.plugin_path}")
    for action in result.actions:
        typer.echo(f"  {action.action}: {action.path} ({action.detail})")
    if dry_run:
        typer.echo(f"--- {result.plugin_path.name}\n{result.plugin_text}")
        if result.pipeline_text:
            typer.echo(f"--- pipeline YAML\n{result.pipeline_text}")


def _rest_overrides_from_flags(
    rest: bool,
    *,
    base_url: str | None,
    path: str | None,
    auth_env: str | None,
    public: bool,
    record_path: str | None,
    paginator: str | None,
    param: list[str],
) -> dict[str, Any] | None:
    rest_only = (base_url, path, auth_env, record_path, paginator, param or None, public or None)
    if not rest:
        if any(v is not None for v in rest_only):
            raise ValueError("--base-url/--path/--auth-env/... need --rest")
        return None
    if not base_url or not path:
        raise ValueError("--rest needs --base-url and --path")
    if bool(auth_env) == public:
        raise ValueError("--rest needs exactly one of --auth-env NAME or --public")
    if auth_env and not looks_like_secret_name(auth_env):
        raise ValueError("--auth-env takes a secret NAME (e.g. GITHUB_TOKEN), never a value")
    params: dict[str, str] = {}
    for item in param:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise ValueError(f"--param expects KEY=VALUE, got {item!r}")
        if key in params:
            # The approval argv sorts params, so a repeat would bind ambiguously.
            raise ValueError(f"--param {key} given more than once")
        params[key] = value
    return rest_overrides(
        base_url=base_url,
        path=path,
        auth_env=auth_env,
        record_path=record_path,
        paginator=paginator,
        params=params,
    )


@app.command("init-pipeline")
def init_pipeline_cmd(
    ctx: typer.Context,
    name: str = typer.Option(
        ...,
        "--name",
        "-n",
        help="Canonical provider.source id (must match --source-type)",
    ),
    source_type: str = typer.Option(
        ...,
        "--source-type",
        help="Registered source plugin, e.g. noaa.storm_events",
    ),
    destination_type: str = typer.Option(
        "iceberg",
        "--destination-type",
        help="iceberg (default lake) | filesystem (JSONL) | duckdb | postgres | bigquery",
    ),
    connection: str | None = typer.Option(
        None,
        "--connection",
        help=(
            "DuckDB file path, or for postgres the env var name holding the DSN "
            "(e.g. DET_POSTGRES_DSN). Required for duckdb/postgres"
        ),
    ),
    lake_path: str | None = typer.Option(
        None,
        "--lake-path",
        help=(
            "Rejected: init does not set the lake. Use DET_LAKE_PATH or "
            "--lake-path on extract/load/run/migrate"
        ),
    ),
    skip_dbt: bool = typer.Option(False, "--skip-dbt", help="Skip scaffold-dbt"),
    tier: str | None = typer.Option(None, "--tier", help=_TIER_HELP),
    force: bool = typer.Option(False, "--force"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    approval: str | None = typer.Option(None, "--approval", help=_APPROVAL_HELP),
    require_approval: bool = typer.Option(False, "--require-approval", help=_REQUIRE_APPROVAL_HELP),
) -> None:
    """Create pipeline YAML + minimal schema + scaffold-dbt models."""

    if destination_type not in {"filesystem", "duckdb", "postgres", "iceberg", "bigquery"}:
        raise typer.BadParameter(
            "must be filesystem, duckdb, postgres, iceberg, or bigquery",
            param_hint="--destination-type",
        )
    root = _project_root(project_root)
    try:
        reject_init_lake_path(lake_path)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc
    claimed = False
    if not dry_run:
        claimed = _gate_approval(
            root,
            "init-pipeline",
            init_pipeline_write_argv(
                name,
                source_type,
                destination_type=destination_type,
                connection=connection,
                lake_path=lake_path,
                skip_dbt=skip_dbt,
                force=force,
                tier=tier,
            ),
            approval,
            require_approval,
            ctx=ctx,
        )
    try:
        with _claimed_approval_work(claimed, approval, root):
            result = init_pipeline(
                name=name,
                source_type=source_type,
                project_root=root,
                force=force,
                dry_run=dry_run,
                skip_dbt=skip_dbt,
                destination_type=destination_type,
                lake_path=lake_path,
                connection=connection,
                tier=tier,
            )
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc

    if not dry_run:
        _consume_approval(root, approval)
    mode = "DRY-RUN" if dry_run else "OK"
    typer.echo(f"{mode} init-pipeline name={result.name}")
    for action in result.actions:
        rel = action.path
        try:
            rel = action.path.relative_to(root)
        except ValueError:
            pass
        typer.echo(f"  {action.action}: {rel}" + (f" ({action.detail})" if action.detail else ""))


@app.command("scaffold-dbt")
def scaffold_dbt_cmd(
    ctx: typer.Context,
    pipeline: str = typer.Option(..., "--pipeline", "-p", help=_PIPELINE_HELP),
    force: bool = typer.Option(
        False,
        "--force",
        help="Overwrite existing stg/silver SQL and refresh YAML entries",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Print actions without writing files",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    set_: list[str] = typer.Option([], "--set"),
    approval: str | None = typer.Option(None, "--approval", help=_APPROVAL_HELP),
    require_approval: bool = typer.Option(False, "--require-approval", help=_REQUIRE_APPROVAL_HELP),
) -> None:
    """Generate dbt source + stg + silver from a pipeline schema (gold is hand-written)."""

    root = _project_root(project_root)
    resolved = _resolve_pipeline(pipeline, root)
    config = load_pipeline_config(resolved.path, overrides=set_)
    claimed = False
    if not dry_run:
        claimed = _gate_approval(
            root,
            "scaffold-dbt",
            scaffold_dbt_write_argv(resolved.canonical_id, force=force, set_=set_),
            approval,
            require_approval,
            ctx=ctx,
        )

    with _claimed_approval_work(claimed, approval, root):
        result = scaffold_dbt(config, project_root=root, force=force, dry_run=dry_run, warn=False)
        if not dry_run:
            _consume_approval(root, approval)
    mode = "DRY-RUN" if dry_run else "OK"
    typer.echo(f"{mode} scaffold-dbt dataset={result.dataset}")
    for action in result.actions:
        rel = action.path
        try:
            rel = action.path.relative_to(root)
        except ValueError:
            pass
        typer.echo(f"  {action.action}: {rel}" + (f" ({action.detail})" if action.detail else ""))
    for w in collect_view_size_warnings(config, project_root=root):
        typer.echo(f"WARNING: {w.message}", err=True)


@app.command("scaffold-ops")
def scaffold_ops_cmd(
    ctx: typer.Context,
    force: bool = typer.Option(
        False,
        "--force",
        help="Overwrite existing ops models, tests, and macros",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Print actions without writing files",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    approval: str | None = typer.Option(None, "--approval", help=_APPROVAL_HELP),
    require_approval: bool = typer.Option(False, "--require-approval", help=_REQUIRE_APPROVAL_HELP),
) -> None:
    """Emit ops dbt models/tests/macros + SLO seed (after det runs-materialize)."""

    root = _project_root(project_root)
    claimed = False
    if not dry_run:
        claimed = _gate_approval(
            root,
            "scaffold-ops",
            scaffold_ops_write_argv(force=force),
            approval,
            require_approval,
            ctx=ctx,
        )

    with _claimed_approval_work(claimed, approval, root):
        result = scaffold_ops(project_root=root, force=force, dry_run=dry_run)
        if not dry_run:
            _consume_approval(root, approval)
    mode = "DRY-RUN" if dry_run else "OK"
    typer.echo(f"{mode} scaffold-ops dataset={result.dataset}")
    for action in result.actions:
        rel = action.path
        try:
            rel = action.path.relative_to(root)
        except ValueError:
            pass
        typer.echo(f"  {action.action}: {rel}" + (f" ({action.detail})" if action.detail else ""))
