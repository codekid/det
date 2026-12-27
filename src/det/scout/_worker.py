"""The process behind ``det.scout.run``: one pull, reported as JSON lines on stdout.

It first asks for the source's credential, and gets one JSON line back on stdin.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from collections.abc import Mapping
from importlib.resources import files
from pathlib import Path
from queue import SimpleQueue
from typing import Any

from det._mcp_stdio import reserve_stdout_for_protocol
from det.errors import DetConfigError
from det.ingestion.det_backend import iceberg_target
from det.ingestion.iceberg_catalog_factory import lake_ref_uri
from det.ingestion.iceberg_writer import load_iceberg_table
from det.logging import configure_logging, get_logger
from det.plugins import load_plugins
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.explain import clean
from det.runtime.pipelines import resolve_pipeline_ref
from det.runtime.registry import get_source
from det.runtime.settings import DetSettings
from det.scaffold.onboard import run_onboard
from det.scout.explain import dbt_log_size, explain
from det.scout.secret_names import hide_value
from det.sources.base import merge_source_config
from det.sources.http_json import source_credential_names
from det.validation.jsonschema_validator import load_json_schema

logger = get_logger(__name__)


def _listen(answers: SimpleQueue[bytes]) -> None:
    """Read the credential, then end this run when stdin closes: the server has died.

    Runs from the start, because loading a plugin can hang.
    """
    if line := sys.stdin.buffer.readline():
        answers.put(line)
        sys.stdin.buffer.read(1)
    os.killpg(os.getpgrp(), signal.SIGKILL)


def _credential_names(config: PipelineConfig, root: Path) -> tuple[str, ...]:
    load_plugins()
    source = config.source
    defaults = get_source(source.type, project_root=root).defaults()
    return source_credential_names(
        merge_source_config(defaults, source.overrides), source_name=source.type
    )


def _refuse_other_targets(config: PipelineConfig, root: Path) -> None:
    """Keep what the run writes in the sandbox and the workspace."""
    if config.destination.type not in ("filesystem", "iceberg"):  # these write to the lake
        raise DetConfigError(
            f"Scout only loads into its own sandbox, not {config.destination.type}. "
            "Set the pipeline's destination type to filesystem.",
            code="scout_target_not_sandbox",
        )
    if config.destination.type == "iceberg":
        _refuse_moved_table(config, root)
    schemas = (root / "schemas").resolve()
    if not resolve_path(root, config.schema_path).resolve().is_relative_to(schemas):
        raise DetConfigError(
            "The pipeline's schema must be in the workspace's schemas folder.",
            code="scout_schema_path",
        )


def _refuse_moved_table(config: PipelineConfig, root: Path) -> None:
    """Refuse table settings that put files elsewhere, in the pipeline or a table it made."""

    def moves_files(properties: Mapping[str, str]) -> list[str]:
        return [
            key
            for key in properties
            if key.startswith("write.") and (key.endswith("path") or "location" in key)
        ]

    if keys := moves_files(config.destination.iceberg_table_properties):
        raise DetConfigError(
            f"Remove {keys[0]} from the pipeline's table_properties. Scout only writes tables "
            "in its own sandbox.",
            code="scout_target_not_sandbox",
        )
    target = iceberg_target(config, root)
    table = load_iceberg_table(**target)
    if table is None:
        return
    home = lake_ref_uri(target["table_location"]).rstrip("/")
    if table.metadata.location.rstrip("/") != home or moves_files(table.metadata.properties):
        raise DetConfigError(
            "The sandbox's existing table keeps its files somewhere else. Reset the sandbox, "
            "then pull again.",
            code="scout_target_not_sandbox",
        )


def _schema(pipeline: str, root: Path) -> dict[str, Any] | None:
    """The pipeline's schema, if there is a usable one."""
    try:
        config = load_pipeline_config(resolve_pipeline_ref(pipeline, project_root=root).path)
        return load_json_schema(resolve_path(root, config.schema_path))
    except Exception:  # noqa: BLE001 - only helps to explain another error
        return None


def main() -> None:
    channel = reserve_stdout_for_protocol()
    configure_logging("INFO", log_format="json", stream=sys.stderr)

    def send(**event: object) -> None:
        channel.write(json.dumps(event) + "\n")

    root, job = Path.cwd(), json.loads(sys.argv[1])
    log_start = dbt_log_size(root)
    (root / "dbt/target/run_results.json").unlink(missing_ok=True)  # an earlier run's
    answers: SimpleQueue[bytes] = SimpleQueue()
    threading.Thread(target=_listen, args=(answers,), daemon=True).start()
    try:
        for name in job["secrets"]:
            hide_value(os.environ[name])
        pipeline = resolve_pipeline_ref(job["pipeline"], project_root=root).path
        config = load_pipeline_config(pipeline)
        _refuse_other_targets(config, root)
        send(credential=_credential_names(config, root))
        credential = json.loads(answers.get())
        for value in credential.values():
            hide_value(value)
        os.environ.update(credential)
        done = run_onboard(
            config,  # the one just checked, even if the file changes meanwhile
            project_root=root,
            settings=DetSettings.from_env(root),
            interval_start=job["interval_start"],
            interval_end=job["interval_end"],
            pii=job["pii"],
            # Not the project's copy, which could be edited to name another database.
            dbt_profiles_dir=Path(str(files("det.scout") / "project/dbt")),
            on_step=lambda number, total, name, detail: send(
                step=(number, total, name, clean(detail))
            ),
        )
    except Exception as exc:  # noqa: BLE001 - every failure goes back to the server
        logger.exception("scout run failed")
        send(**explain(exc, root, schema=_schema(job["pipeline"], root), dbt_log_start=log_start))
    else:
        send(
            result={
                "rows": done.load.rows,
                "schema_drafted": done.schema_drafted,
                "scaffolded": done.scaffolded,
            }
        )


if __name__ == "__main__":
    main()
