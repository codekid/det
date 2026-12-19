from __future__ import annotations

import getpass
import json
import sys
from pathlib import Path

import typer

from det.cli.app import app
from det.cli.common import _PROJECT_ROOT_HELP, _project_root
from det.runtime.secrets import (
    SecretError,
    resolve_secrets_backend,
    secret_status,
    store_keychain,
    write_secrets_file,
)

secrets_app = typer.Typer(
    name="secrets",
    help=(
        "Store source credentials outside config. Operator-only: values are typed at a "
        "hidden prompt, never passed as flags. Agents use MCP secret_status instead."
    ),
    no_args_is_help=True,
)
app.add_typer(secrets_app, name="secrets")

_BACKEND_HELP = "keychain | file (default: DET_SECRETS_BACKEND)"


@secrets_app.command("set")
def secrets_set(
    name: str = typer.Argument(..., help="Secret name from the pipeline (e.g. ACME_API_TOKEN)"),
    backend: str | None = typer.Option(None, "--backend", help=_BACKEND_HELP),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
) -> None:
    """Prompt for a secret value and store it in the Keychain or the secrets file."""
    if not sys.stdin.isatty():
        raise typer.BadParameter("run this in an interactive terminal (the value is prompted)")
    chosen = (backend or resolve_secrets_backend()).strip().lower()
    root = _project_root(project_root)
    try:
        if chosen == "keychain":
            store_keychain(name)
            typer.echo(f"stored {name} in the macOS Keychain (service det)")
            typer.echo(
                "When a run asks for it, click Allow — never Always Allow, which lets "
                "any process (including an agent shell) read it silently."
            )
        elif chosen == "file":
            value = getpass.getpass(f"{name}: ")
            path = write_secrets_file(name, value, project_root=root)
            typer.echo(f"stored {name} in {path} (mode 600)")
            if path.resolve().is_relative_to(root.resolve()):
                typer.echo(
                    "warning: this file is inside the project, where an agent can read it. "
                    "Prefer DET_SECRETS_FILE outside the repo or --backend keychain.",
                    err=True,
                )
        else:
            raise typer.BadParameter(
                "env backend has no store; export the variable in your shell or "
                "pass --backend keychain|file",
                param_hint="--backend",
            )
    except (SecretError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(f"runs read it when DET_SECRETS_BACKEND={chosen}")


@secrets_app.command("status")
def secrets_status(
    name: str = typer.Argument(..., help="Secret name to check"),
    project_root: Path | None = typer.Option(None, "--project-root", help=_PROJECT_ROOT_HELP),
) -> None:
    """Report which stores hold NAME (booleans only). Exit 0 set, 1 unset, 2 lookup failed."""
    try:
        payload = secret_status(name, project_root=_project_root(project_root))
    except (SecretError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(json.dumps(payload, indent=2))
    if payload["unknown"]:
        raise typer.Exit(2)
    if not payload["set"]:
        raise typer.Exit(1)
