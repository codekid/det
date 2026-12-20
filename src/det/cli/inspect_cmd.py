from __future__ import annotations

import json
import sys
from pathlib import Path

import typer

from det.cli.app import app
from det.cli.common import (
    _PROJECT_ROOT_HELP,
    _project_root,
)
from det.runtime.check import (
    findings_payload,
    format_findings,
    has_errors,
    has_warnings,
)
from det.runtime.pipelines import list_pipeline_ids, pipelines_dir
from det.runtime.registry import describe_mappers, list_sources
from det.scaffold.check_dbt import check_project_with_dbt


@app.command("check")
def check_cmd(
    pipeline: str | None = typer.Option(
        None,
        "--pipeline",
        "-p",
        help="Check a single pipeline (default: all under configs/pipelines/)",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    strict: bool = typer.Option(
        False,
        "--strict",
        help="Exit 1 on warnings as well as errors",
    ),
    as_json: bool = typer.Option(False, "--json", help="Emit JSON findings"),
) -> None:
    """Validate pipeline structure (schema file, source plugin, optional dbt models)."""

    root = _project_root(project_root)
    findings = check_project_with_dbt(root, pipeline=pipeline)
    if as_json:
        typer.echo(json.dumps(findings_payload(findings), indent=2))
    else:
        typer.echo(format_findings(findings))
    if has_errors(findings):
        raise typer.Exit(code=1)
    if strict and has_warnings(findings):
        raise typer.Exit(code=1)


@app.command("status")
def status_cmd(
    pipeline: str = typer.Option(..., "--pipeline", "-p", help="Pipeline id (provider.source)"),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
    as_json: bool = typer.Option(False, "--json", help="Emit the full status payload"),
) -> None:
    """Setup checklist: plugin → credential → raw → schema → bronze → dbt → silver rows."""
    from det.mcp.onboarding import onboarding_status  # noqa: PLC0415

    out = onboarding_status(pipeline, root=_project_root(project_root))
    if as_json:
        typer.echo(json.dumps(out, indent=2, default=str))
        return
    typer.echo(f"{out['pipeline']}: {out['done']}/{out['total']} steps done")
    typer.echo(out["checklist"])
    nxt = out["next_step"]
    if nxt is not None:
        typer.echo(f"next: {nxt['do'] or nxt['why']}")


def _interactive() -> bool:
    # stdout may be piped or redirected (| jq, > rows.json); a person must still type.
    return sys.stdin.isatty() and sys.stderr.isatty()


@app.command("sample")
def sample_cmd(
    pipeline: str = typer.Option(..., "--pipeline", "-p", help="Pipeline id (provider.source)"),
    layer: str = typer.Option("raw", "--layer", help="raw | bronze"),
    stage: str | None = typer.Option(
        None, "--stage", help="raw only: wire | rows | named | coerced (default named)"
    ),
    limit: int = typer.Option(20, "--limit", "-n"),
    run_path: str | None = typer.Option(None, "--run-path", help="Lake-relative run dir"),
    start: str | None = typer.Option(None, "--start", "-s", help="Interval start (inclusive)"),
    end: str | None = typer.Option(None, "--end", "-e", help="Interval end (exclusive)"),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
) -> None:
    """Print raw or bronze sample rows UNMASKED (operator only; MCP samples are masked).

    Needs an interactive terminal and the pipeline id typed back: friction against
    agents running it by accident, not a security boundary (see operator runbook).
    """
    from det.mcp.inspect import sample_bronze, sample_raw  # noqa: PLC0415

    if layer not in ("raw", "bronze"):
        raise typer.BadParameter("--layer must be raw or bronze")
    if layer == "bronze" and stage is not None:
        raise typer.BadParameter("--stage applies to --layer raw only")
    if not _interactive():
        typer.echo(
            "det sample prints UNMASKED data and needs an interactive terminal (operator "
            "only). Agents: use MCP sample_raw / sample_bronze, or ask the user to run it.",
            err=True,
        )
        raise typer.Exit(code=2)
    typed = typer.prompt(
        f"Prints UNMASKED rows. Type the pipeline id ({pipeline}) to continue", err=True
    )
    if typed.strip() != pipeline:
        typer.echo("pipeline id did not match; aborted", err=True)
        raise typer.Exit(code=1)

    root = _project_root(project_root)
    common = {"limit": limit, "run_path": run_path, "interval_start": start, "interval_end": end}
    if layer == "raw":
        out = sample_raw(pipeline, stage=stage or "named", root=root, redact=False, **common)  # type: ignore[arg-type]
    else:
        out = sample_bronze(pipeline, root=root, redact=False, **common)
    typer.echo(json.dumps(out, indent=2, default=str))


@app.command("list-pipelines")
def list_pipelines_cmd(
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
) -> None:
    """List canonical pipeline ids under configs/pipelines/."""

    root = _project_root(project_root)
    ids = list_pipeline_ids(root)
    if not ids:
        typer.echo(f"(none under {pipelines_dir(root)})", err=True)
        raise typer.Exit(code=1)
    for name in ids:
        typer.echo(name)


@app.command("list-sources")
def list_sources_cmd(
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
) -> None:
    root = _project_root(project_root)
    for name in list_sources(project_root=root):
        typer.echo(name)


@app.command("list-mappers")
def list_mappers_cmd() -> None:
    """Show migrate mappers and the source-row shape each one expects."""

    described = describe_mappers()
    width = max((len(name) for name, _ in described), default=0)
    for name, summary in described:
        typer.echo(f"{name.ljust(width)}  {summary}" if summary else name)
