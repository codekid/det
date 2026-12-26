"""The process behind ``det.scout.run``: one pull, reported as JSON lines on stdout.

It first asks for the source's credential, and gets one JSON line back on stdin.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from pathlib import Path
from typing import Any

from det._mcp_stdio import reserve_stdout_for_protocol
from det.errors import DetConfigError
from det.logging import configure_logging, get_logger
from det.plugins import load_plugins
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.pipelines import resolve_pipeline_ref
from det.runtime.registry import get_source
from det.runtime.settings import DetSettings
from det.scaffold.onboard import run_onboard
from det.scout.explain import clean, dbt_log_size, explain
from det.scout.secret_names import hide_value
from det.sources.base import merge_source_config
from det.sources.http_json import source_credential_names
from det.validation.jsonschema_validator import load_json_schema

logger = get_logger(__name__)


def _stop_with_server() -> None:
    """The server holds our stdin open until the run ends, so it closes when the server dies."""
    os.read(0, 1)
    os.killpg(os.getpgrp(), signal.SIGKILL)


def _credential_names(config: PipelineConfig, root: Path) -> tuple[str, ...]:
    load_plugins()
    source = config.source
    defaults = get_source(source.type, project_root=root).defaults()
    return source_credential_names(
        merge_source_config(defaults, source.overrides), source_name=source.type
    )


def _refuse_other_destinations(config: PipelineConfig) -> None:
    """Only these two write to the lake, which is in the sandbox."""
    if config.destination.type not in ("filesystem", "iceberg"):
        raise DetConfigError(
            f"Scout only loads into its own sandbox, not {config.destination.type}. "
            "Set the pipeline's destination type to filesystem.",
            code="scout_destination",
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
    try:
        for name in job["secrets"]:
            hide_value(os.environ[name])
        pipeline = resolve_pipeline_ref(job["pipeline"], project_root=root).path
        config = load_pipeline_config(pipeline)
        _refuse_other_destinations(config)
        send(credential=_credential_names(config, root))
        credential = json.loads(sys.stdin.readline() or sys.exit("the server is gone"))
        threading.Thread(target=_stop_with_server, daemon=True).start()
        for value in credential.values():
            hide_value(value)
        os.environ.update(credential)
        done = run_onboard(
            pipeline,
            project_root=root,
            settings=DetSettings.from_env(root),
            interval_start=job["interval_start"],
            interval_end=job["interval_end"],
            pii=job["pii"],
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
