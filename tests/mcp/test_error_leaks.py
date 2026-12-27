"""Errors must tell the agent where and why, without quoting the source's data."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import anyio
import duckdb
import pytest

from det.mcp.server import create_server
from det.runtime.receipts import normalize_receipt
from det.runtime.runner import PipelineRunner
from det.runtime.settings import DetSettings
from det.runtime.warehouse_paths import analytics_duckdb_path, ops_duckdb_path

PIPELINE = """
name: acme.widgets
source: {type: acme.widgets, overrides: {auth_env: null}}
schema: schemas/acme/widgets/widgets.schema.yaml
destination: {type: filesystem, path: .}
wire_version: 1
"""
SCHEMA = "type: object\nproperties:\n  id: {type: integer}\nadditionalProperties: false\n"
# The name is built at run time, so only an error that quotes the data can contain it.
PLUGIN = """
from pathlib import Path
from det.sources.base import SourceRow

class AcmeWidgetsSource:
    name = "acme.widgets"
    def defaults(self):
        return {}
    def extract_to_raw(self, *, data_dir, **_kwargs):
        who, bad = "eoD enaJ"[::-1], Path("bad").read_text()
        if bad == "extract":
            int(who)
        (data_dir / "a.json").write_text("{}")
        return []
    def records_from_raw(self, **_kwargs):
        who, bad = "eoD enaJ"[::-1], Path("bad").read_text()
        if bad == "load":
            int(who)
        yield SourceRow(data={"id": who if bad == "schema" else 1}, filename="a.json")
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path.resolve()
    for name in ("DET_LAKE_PATH_RAW", "DET_LAKE_PATH_BRONZE", "DET_LAKE_PATH_OPS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    monkeypatch.delenv("DET_OPS_DUCKDB", raising=False)
    monkeypatch.setenv("DET_PROJECT_ROOT", str(root))
    monkeypatch.setenv("DET_LAKE_MODE", "local")
    monkeypatch.setenv("DET_LAKE_PATH", str(root / "lake"))
    monkeypatch.setenv("DET_LOCK", "0")
    monkeypatch.chdir(root)
    for rel, text in {
        "configs/pipelines/acme/widgets.yaml": PIPELINE,
        "schemas/acme/widgets/widgets.schema.yaml": SCHEMA,
        "sources/acme/widgets.py": PLUGIN,
        "bad": "",
    }.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    return root


def _tier(root: Path, tier: str | None) -> None:
    text = PIPELINE + (f"classification: {{tier: {tier}}}\n" if tier else "")
    (root / "configs/pipelines/acme/widgets.yaml").write_text(text)


def _run(root: Path, bad: str) -> None:
    runner = PipelineRunner(settings=DetSettings.from_env(root))
    (root / "bad").write_text("" if bad != "extract" else bad)
    try:
        runner.extract("acme.widgets", interval_start="2026-01-01")
        (root / "bad").write_text(bad)
        runner.load("acme.widgets", interval_start="2026-01-01")
    except Exception:  # noqa: BLE001, S110 - the receipt is what we look at
        pass


def _call(tool: str, **args: Any) -> str:
    async def call() -> str:
        try:
            return str(await create_server().call_tool(tool, args))
        except Exception as exc:  # noqa: BLE001 - this text reaches the agent
            return str(exc)

    return anyio.run(call)


def _receipts(root: Path) -> list[Path]:
    return sorted((root / "lake").rglob("runs/**/*.json"))


def _failed(root: Path) -> dict[str, Any]:
    [body] = [b for p in _receipts(root) if (b := json.loads(p.read_text()))["status"] == "error"]
    return body


@pytest.mark.parametrize("tier", [None, "internal", "confidential", "restricted"])
@pytest.mark.parametrize(
    ("bad", "expected"),
    [
        ("extract", "ValueError at sources/acme/widgets.py:12: int(who)"),
        ("load", "ValueError at sources/acme/widgets.py:18: int(who)"),
        ("schema", "id does not fit the type in the schema (got str [shape:aaaa aaa])"),
    ],
)
def test_a_receipt_explains_without_quoting_data(
    project: Path, tier: str | None, bad: str, expected: str
) -> None:
    _tier(project, tier)
    _run(project, bad)
    body = _failed(project)
    assert body["error_message"].startswith(expected) and body["error_detail"] == "safe"
    assert not any("Jane" in p.read_text() for p in _receipts(project))
    shown = _call("list_runs", pipeline="acme.widgets")
    assert expected in shown and "Jane" not in shown


def test_a_public_pipeline_keeps_full_errors(project: Path) -> None:
    _tier(project, "public")
    _run(project, "load")
    assert "'Jane Doe'" in _failed(project)["error_message"]
    assert "Jane Doe" in _call("list_runs", pipeline="acme.widgets")


def test_a_public_pipeline_with_a_tagged_field_does_not(project: Path) -> None:
    _tier(project, "public")
    schema = project / "schemas/acme/widgets/widgets.schema.yaml"
    schema.write_text(SCHEMA.replace("integer", "integer, x-det-pii: {category: direct}"))
    _run(project, "schema")
    assert "[redacted:direct]" in _failed(project)["error_message"]


def test_a_tag_on_the_whole_record_counts(project: Path) -> None:
    _tier(project, "public")
    schema = project / "schemas/acme/widgets/widgets.schema.yaml"
    schema.write_text(SCHEMA + "x-det-pii: {category: direct}\n")
    _run(project, "load")
    assert _failed(project)["error_detail"] == "safe"


@pytest.mark.parametrize(("tier", "kept"), [("public", False), (None, True)])
def test_ops_tables_only_get_safe_messages(project: Path, tier: str | None, kept: bool) -> None:
    _tier(project, tier)
    _run(project, "load")
    row = normalize_receipt(_failed(project))
    assert row is not None and bool(row.get("error_message")) is kept
    assert "Jane" not in str(row)


def test_a_stricter_tier_hides_older_full_errors(project: Path) -> None:
    _tier(project, "public")
    _run(project, "load")
    _tier(project, "restricted")
    shown = _call("list_runs", pipeline="acme.widgets")
    assert "Jane" not in shown and "[hidden" in shown and "plugin_error" in shown


@pytest.mark.parametrize(("tier", "visible"), [("public", True), (None, False)])
def test_receipts_from_before_this_change(project: Path, tier: str | None, visible: bool) -> None:
    _tier(project, "public")
    _run(project, "load")
    for path in _receipts(project):
        body = json.loads(path.read_text())
        body.pop("error_detail", None)
        path.write_text(json.dumps(body))
    _tier(project, tier)
    assert ("Jane" in _call("list_runs", pipeline="acme.widgets")) is visible


def test_a_public_error_still_hides_contact_details(project: Path) -> None:
    _tier(project, "public")
    plugin = project / "sources/acme/widgets.py"
    plugin.write_text(PLUGIN.replace('"eoD enaJ"[::-1]', '"jane@example.com or +1 415 555 0100"'))
    _run(project, "load")
    shown = _call("list_runs", pipeline="acme.widgets")
    assert "invalid literal" in shown and "[redacted:suspected]" in shown
    assert "jane@" not in shown
    assert "415 555" not in shown and "555 0100" not in shown


@pytest.mark.parametrize("tool", ["sample_raw", "validate_sample", "diagnose_pipeline"])
def test_tools_that_run_a_plugin(project: Path, tool: str) -> None:
    _run(project, "load")
    shown = _call(tool, pipeline="acme.widgets")
    assert "ValueError at sources/acme/widgets.py:18: int(who)" in shown
    assert "Jane" not in shown


def test_a_tool_keeps_the_messages_det_wrote(project: Path) -> None:
    assert "acme.nope" in _call("sample_raw", pipeline="acme.nope")
    assert "Input should be" in _call("sample_raw", pipeline="acme.widgets", limit="many")
    assert "Unknown tool" in _call("nope")


def test_a_failed_query_shows_the_sql_not_the_value(project: Path) -> None:
    path = analytics_duckdb_path(project)
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(path)) as db:
        db.execute("create schema gold; create table gold.t as select 'Jane Doe' as who")
    shown = _call("query_analytics", sql="select cast(who as integer) from gold.t")
    assert "Conversion Error at: " in shown and "cast(who as integer)" in shown
    assert "Jane" not in shown
    shown = _call("query_analytics", sql="select nope from gold.t")
    assert "Referenced column" in shown


@pytest.mark.parametrize(
    "sql",
    [
        "select * from ops.runs",
        "select error_message as why from ops.RUNS",
        "select r from ops.runs r",
        "select to_json(r) from ops.runs r",
        "select * from ops.runs as t(a, b)",
        "select columns('error_.*') from ops.runs",
        "select * from ops.stg",
    ],
)
def test_ops_queries_never_reach_error_messages(project: Path, sql: str) -> None:
    path = ops_duckdb_path(project)
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(path)) as db:
        db.execute(
            "create schema ops; create table ops.runs as "
            "select 'plugin_error' as error_code, 'bad Jane Doe' as error_message; "
            f'create view ops.stg as select * from "{path.stem}".ops.runs'
        )
    shown = _call("query_analytics", sql=sql, warehouse="ops")
    assert "Use list_runs" in shown and "Jane" not in shown


@pytest.mark.parametrize(
    "line",
    [
        "raise OSError(5, who)",
        "__import__('det.runtime.meta', fromlist=['x']).to_interval_datetime(who)",
        "__import__('duckdb').sql(f\"select '{who}' x '\")",
        "raise KeyError(who)",
        "raise __import__('det').DetError(who, code=who, details={'who': who})",
    ],
)
def test_ways_a_plugin_can_put_data_in_an_error(project: Path, line: str) -> None:
    (project / "sources/acme/widgets.py").write_text(PLUGIN.replace("int(who)", line))
    _run(project, "load")
    shown = _failed(project)["error_message"] + _call("sample_raw", pipeline="acme.widgets")
    assert "sources/acme/widgets.py:18" in shown and "Jane" not in shown


def test_a_broken_config_says_what_is_wrong(project: Path) -> None:
    _tier(project, "secretish")
    shown = _call("sample_raw", pipeline="acme.widgets")
    assert "classification.tier" in shown and "'restricted'" in shown


def test_onboard_dry_run_hides_a_code_made_from_data(project: Path) -> None:
    line = "raise __import__('det').DetError(who, code=who)"
    (project / "sources/acme/widgets.py").write_text(PLUGIN.replace("int(who)", line))
    (project / "bad").write_text("extract")
    (project / "schemas/acme/widgets/widgets.schema.yaml").write_text(
        "description: Bronze contract stub\ntype: object\nproperties: {}\n"
    )
    shown = _call("onboard_dry_run", pipeline="acme.widgets", interval_start="2026-01-01")
    assert "preview_failed" in shown and "Jane" not in shown


def test_a_yaml_mistake_says_where_it_is(project: Path) -> None:
    text = PIPELINE.replace("auth_env: null}}", "auth_env: null")
    (project / "configs/pipelines/acme/widgets.yaml").write_text(text)
    assert "(line " in _call("sample_raw", pipeline="acme.widgets")
