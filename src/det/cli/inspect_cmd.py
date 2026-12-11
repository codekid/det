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


def _interactive() -> bool:
    return sys.stdin.isatty() and sys.stdout.isatty()


@app.command("sample")
def sample_cmd(
    pipeline: str = typer.Option(..., "--pipeline", "-p", help="Pipeline id (provider.source)"),
    layer: str = typer.Option("raw", "--layer", help="raw | bronze"),
    stage: str = typer.Option("named", "--stage", help="raw stage: wire | rows | named | coerced"),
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

    if not _interactive():
        typer.echo(
            "det sample prints UNMASKED data and needs an interactive terminal (operator "
            "only). Agents: use MCP sample_raw / sample_bronze, or ask the user to run it.",
            err=True,
        )
        raise typer.Exit(code=2)
    typed = typer.prompt(f"Prints UNMASKED rows. Type the pipeline id ({pipeline}) to continue")
    if typed.strip() != pipeline:
        typer.echo("pipeline id did not match; aborted", err=True)
        raise typer.Exit(code=1)

    root = _project_root(project_root)
    common = {"limit": limit, "run_path": run_path, "interval_start": start, "interval_end": end}
    if layer == "raw":
        out = sample_raw(pipeline, stage=stage, root=root, redact=False, **common)  # type: ignore[arg-type]
    elif layer == "bronze":
        out = sample_bronze(pipeline, root=root, redact=False, **common)
    else:
        raise typer.BadParameter("--layer must be raw or bronze")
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
