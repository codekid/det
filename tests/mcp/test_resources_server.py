from __future__ import annotations

import time
from pathlib import Path

import anyio
import pytest
import yaml
from mcp import Client
from mcp.shared.exceptions import MCPError

from det.mcp.resources import pipeline_yaml, readme_pointer, schema_yaml_nested
from det.mcp.server import create_server


def test_resources_read_pipeline_and_schema(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("DET_PROJECT_ROOT", str(tmp_path))
    (tmp_path / "configs" / "pipelines").mkdir(parents=True)
    (tmp_path / "schemas" / "demo").mkdir(parents=True)
    (tmp_path / "configs" / "pipelines" / "demo.yaml").write_text(
        "name: demo\n", encoding="utf-8"
    )
    (tmp_path / "schemas" / "demo" / "demo.schema.yaml").write_text(
        yaml.safe_dump({"type": "object"}),
        encoding="utf-8",
    )
    assert "name: demo" in pipeline_yaml("demo")
    assert "type: object" in schema_yaml_nested("demo", "demo.schema.yaml")
    assert "det://" in readme_pointer()


def test_create_server_registers_tools():
    server = create_server()
    # MCPServer keeps tools on _tool_manager
    names = sorted(server._tool_manager._tools)
    for expected in (
        "list_pipelines",
        "describe_pipeline",
        "prune_dry_run",
        "dbt_dry_run",
        "scaffold_dbt_dry_run",
        "scaffold_ops_dry_run",
        "init_pipeline_dry_run",
        "diff_partitions",
        "diff_bronze_silver",
        "silver_catchup_heal_dry_run",
        "silver_catchup_dry_run",
        "sample_raw",
        "validate_sample",
        "sample_bronze",
        "diagnose_pipeline",
        "schema_from_sample_dry_run",
        "mapper_from_diff_dry_run",
        "airflow_health",
        "list_airflow_dags",
        "list_airflow_dag_runs",
        "describe_airflow_det_env",
        "preview_backfill_conf",
        "migrate_dry_run",
        "list_runs",
        "summarize_runs",
        "check",
        "list_models",
        "describe_model",
        "query_analytics",
        "cube_meta",
        "cube_load",
        "list_approvals",
        "describe_approval",
        "secret_status",
        "api_probe_dry_run",
        "onboarding_status",
        "onboard_dry_run",
    ):
        assert expected in names


def test_create_server_registers_skill_prompts():
    server = create_server()
    names = server._prompt_manager._prompts
    for expected in (
        "det_ops",
        "det_new_source",
        "det_migrate",
        "det_dbt",
        "det_airflow",
    ):
        assert expected in names


def _schema_types(prop: dict) -> set[str]:
    types: set[str] = set()
    raw = prop.get("type")
    if isinstance(raw, str):
        types.add(raw)
    elif isinstance(raw, list):
        types.update(raw)
    for alt in prop.get("anyOf") or prop.get("oneOf") or []:
        alt_type = alt.get("type")
        if isinstance(alt_type, str):
            types.add(alt_type)
        elif isinstance(alt_type, list):
            types.update(alt_type)
    return types


def _param_description(prop: dict) -> str:
    desc = prop.get("description")
    if isinstance(desc, str) and desc.strip():
        return desc
    for alt in prop.get("anyOf") or prop.get("oneOf") or []:
        alt_desc = alt.get("description")
        if (
            isinstance(alt_desc, str)
            and alt_desc.strip()
            and alt.get("type") in {"string", "integer"}
        ):
            return alt_desc
    return ""


def test_tool_string_int_params_have_descriptions():
    server = create_server()
    missing: list[str] = []
    for name, tool in server._tool_manager._tools.items():
        props = (tool.parameters or {}).get("properties") or {}
        for pname, prop in props.items():
            types = _schema_types(prop)
            if not types.intersection({"string", "integer"}):
                continue
            if not _param_description(prop).strip():
                missing.append(f"{name}.{pname}")
    assert missing == []


def test_tools_run_one_at_a_time():
    """MCP 2 runs them on threads, and some reload the shared plugin modules."""
    server, running, most = create_server(), [], []

    @server.tool()
    def slow() -> str:
        running.append(1)
        most.append(len(running))
        time.sleep(0.05)
        running.pop()
        return "done"

    async def main() -> None:
        async with anyio.create_task_group() as tasks:
            for _ in range(4):
                tasks.start_soon(server.call_tool, "slow", {})

    anyio.run(main)
    assert most == [1, 1, 1, 1]


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_a_resource_that_is_not_there_says_why(tmp_path: Path, monkeypatch, mode: str):
    monkeypatch.setenv("DET_PROJECT_ROOT", str(tmp_path))
    (tmp_path / "configs" / "pipelines").mkdir(parents=True)
    (tmp_path / "configs" / "pipelines" / "demo.yaml").write_text("name: demo\n")

    async def read(uri: str) -> str:
        async with Client(create_server(), mode=mode) as client:
            with pytest.raises(MCPError) as err:
                await client.read_resource(uri)
            return str(err.value)

    assert "not found" in anyio.run(read, "det://pipelines/dmeo")
    assert "schema not found: demo.yaml" in anyio.run(read, "det://schemas/demo.yaml")
