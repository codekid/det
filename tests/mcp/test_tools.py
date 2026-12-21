from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from det.mcp.context import PathSandboxError
from det.mcp.dry_run.catchup import silver_catchup_dry_run as _dry
from det.mcp.dry_run.catchup import silver_catchup_heal_dry_run as _heal
from det.mcp.tools import (
    biglake_register_dry_run,
    check,
    describe_pipeline,
    diff_bronze_silver,
    init_pipeline_dry_run,
    list_approvals,
    list_bronze_partitions,
    list_pipelines,
    list_raw_partitions,
    list_runs,
    list_sources_tool,
    prune_dry_run,
    read_manifest,
    scaffold_dbt_dry_run,
    silver_catchup_dry_run,
    summarize_runs,
)
from det.runtime.approval import claim_approval, create_approval, prune_write_argv
from det.runtime.biglake_register import BigLakeRegisterPlan, BigLakeTablePlan
from det.runtime.meta import to_partition_value


def _write_pipeline(root: Path, canonical: str = "example_api.events") -> Path:
    provider, source = canonical.split(".", 1)
    pipe_dir = root / "configs" / "pipelines" / provider
    pipe_dir.mkdir(parents=True)
    schema_rel = f"schemas/{provider}/{source}/{source}.schema.yaml"
    schema_path = root / schema_rel
    schema_path.parent.mkdir(parents=True)
    schema_path.write_text(
        yaml.safe_dump(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["id"],
                "properties": {"id": {"type": "integer"}},
                "additionalProperties": False,
            }
        ),
        encoding="utf-8",
    )
    path = pipe_dir / f"{source}.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": canonical,
                "source": {"type": canonical},
                "schema": schema_rel,
                "ingestion": {"library": "det"},
                "destination": {"type": "filesystem", "path": str(root / "lake")},
                "medallion": {"bronze_prefix": "bronze", "raw_prefix": "raw"},
            }
        ),
        encoding="utf-8",
    )
    return path


def _mk_run(base: Path, *, start: str, end: str, run: str) -> Path:
    run_dir = (
        base
        / f"__interval_start_datetime={to_partition_value(start)}"
        / f"__interval_end_datetime={to_partition_value(end)}"
        / f"__extract_run_datetime={to_partition_value(run)}"
    )
    run_dir.mkdir(parents=True)
    (run_dir / "data").mkdir()
    (run_dir / "meta").mkdir()
    (run_dir / "meta" / "manifest.json").write_text(
        json.dumps({"ok": True, "run": run}),
        encoding="utf-8",
    )
    (run_dir / "data.jsonl").write_text("{}\n", encoding="utf-8")
    return run_dir


def test_list_and_describe_pipeline(tmp_path: Path):
    _write_pipeline(tmp_path)
    listed = list_pipelines(root=tmp_path)
    assert listed["pipelines"] == ["example_api.events"]
    summary = describe_pipeline("example_api.events", root=tmp_path)
    assert summary["name"] == "example_api.events"
    assert summary["source"]["type"] == "example_api.events"
    assert summary["fs_dataset"] == "example_api/events_v1"
    assert summary["destination"]["sql_schema"] == "bronze_example_api"
    assert summary["destination"]["sql_table"] == "events_v1"
    assert summary["destination"]["type"] == "filesystem"
    assert "dbt" in summary


def test_list_sources_after_plugins(tmp_path: Path):
    sources = list_sources_tool(root=tmp_path)
    assert "example_api.events" in sources["sources"]
    assert "noaa.storm_events" in sources["sources"]
    assert sources.get("errors") == []


def test_raw_bronze_partitions_and_manifest(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    raw = tmp_path / "lake" / "raw" / "example_api" / "events_v1"
    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    r1 = _mk_run(raw, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    _mk_run(raw, start=start, end=end, run="2026-08-06T11:00:00+00:00")
    _mk_run(bronze, start=start, end=end, run="2026-08-06T10:00:00+00:00")
    _mk_run(bronze, start=start, end=end, run="2026-08-06T11:00:00+00:00")
    _mk_run(bronze, start=start, end=end, run="2026-08-06T12:00:00+00:00")

    raw_listing = list_raw_partitions("example_api.events", root=tmp_path)
    assert len(raw_listing["runs"]) == 2
    bronze_listing = list_bronze_partitions("example_api.events", root=tmp_path)
    assert len(bronze_listing["runs"]) == 3

    manifest = read_manifest(str(r1.relative_to(tmp_path)), root=tmp_path)
    assert manifest["manifest"]["ok"] is True


def test_prune_dry_run_smoke(tmp_path: Path):
    _write_pipeline(tmp_path)
    start, end = "2026-08-06T00:00:00+00:00", "2026-08-07T00:00:00+00:00"
    bronze = tmp_path / "lake" / "bronze" / "example_api" / "events_v1"
    runs = [
        "2026-08-06T10:00:00+00:00",
        "2026-08-06T11:00:00+00:00",
        "2026-08-06T12:00:00+00:00",
    ]
    dirs = [_mk_run(bronze, start=start, end=end, run=r) for r in runs]
    plan = prune_dry_run(
        "example_api.events",
        interval_start="2026-08-01",
        interval_end="2026-09-01",
        keep=1,
        root=tmp_path,
    )
    assert plan["remove_count"] == 2
    assert all(d.exists() for d in dirs)
    ap = plan["approval_plan"]
    assert ap["command"] == "prune"
    assert ap["argv"][:3] == ["prune", "-p", "example_api.events"]
    assert "--apply" in ap["argv"]
    assert "--lake-layout" not in ap["argv"]
    assert "--lake-path" in ap["argv"]
    assert len(ap["plan_digest"]) == 64
    assert "det approve" in ap["note"]
    # The interval is normalized in the plan, so an operator can approve from a
    # bare date and still run the CLI with an explicit ISO datetime.
    assert "2026-08-01T00:00:00+00:00" in ap["argv"]


def test_prune_dry_run_digest_is_independent_of_pipeline_ref_form(tmp_path: Path):
    """MCP and CLI must agree regardless of how the pipeline was spelled."""
    _write_pipeline(tmp_path)
    digests = set()
    for ref in (
        "example_api.events",
        "example_api/events",
        "configs/pipelines/example_api/events.yaml",
    ):
        plan = prune_dry_run(
            ref,
            interval_start="2026-08-01",
            interval_end="2026-09-01",
            keep=1,
            root=tmp_path,
        )
        digests.add(plan["approval_plan"]["plan_digest"])
    assert len(digests) == 1


def test_scaffold_and_init_dry_run(tmp_path: Path):
    _write_pipeline(tmp_path)
    (tmp_path / "dbt" / "models" / "silver").mkdir(parents=True)
    (tmp_path / "dbt" / "dbt_project.yml").write_text("name: test\n", encoding="utf-8")

    scaffold = scaffold_dbt_dry_run("example_api.events", root=tmp_path)
    assert scaffold["dry_run"] is True
    assert scaffold["dataset"] == "example_api.events_v1"
    assert scaffold["actions"]
    assert any(a["path"].endswith("ops_slo_expected.csv") for a in scaffold["actions"])
    assert not (tmp_path / "dbt" / "models" / "silver" / "stg_example_api__events.sql").exists()
    assert scaffold["approval_plan"]["command"] == "scaffold-dbt"

    init = init_pipeline_dry_run(
        "example_api.events",
        "example_api.events",
        root=tmp_path,
        skip_dbt=True,
    )
    assert init["dry_run"] is True
    assert init["name"] == "example_api.events"
    assert init["approval_plan"]["command"] == "init-pipeline"
    assert "--skip-dbt" in init["approval_plan"]["argv"]


def test_read_manifest_rejects_escape(tmp_path: Path):
    with pytest.raises(PathSandboxError):
        read_manifest(str(tmp_path.parent / "nope"), root=tmp_path)


def _write_postgres_pipeline(tmp_path: Path, **destination) -> None:
    _write_pipeline(tmp_path)
    pipe = tmp_path / "configs" / "pipelines" / "example_api" / "events.yaml"
    doc = yaml.safe_load(pipe.read_text(encoding="utf-8"))
    doc["destination"] = {"type": "postgres", "dataset": "bronze", **destination}
    pipe.write_text(yaml.safe_dump(doc), encoding="utf-8")


def test_describe_pipeline_reports_the_secret_name(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("DET_POSTGRES_DSN", "postgresql://det:hunter2pw@db/det")
    _write_postgres_pipeline(tmp_path, connection_env="DET_POSTGRES_DSN")
    described = describe_pipeline("example_api.events", root=tmp_path)
    assert described["destination"]["connection_env"] == "DET_POSTGRES_DSN"
    assert described["destination"]["connection"] == "env:DET_POSTGRES_DSN"
    assert "hunter2pw" not in json.dumps(described)


def test_describe_pipeline_lists_provider_api_docs(tmp_path: Path):
    _write_postgres_pipeline(tmp_path, connection_env="DET_POSTGRES_DSN")
    assert describe_pipeline("example_api.events", root=tmp_path)["api_docs"] == []
    docs = tmp_path / "docs" / "sources" / "example_api"
    (docs / "spec").mkdir(parents=True)
    (docs / "README.md").write_text("https://docs.example.com\n")
    (docs / "spec" / "openapi.yaml").write_text("openapi: 3.1.0\n")
    assert describe_pipeline("example_api.events", root=tmp_path)["api_docs"] == [
        "docs/sources/example_api/README.md",
        "docs/sources/example_api/spec/openapi.yaml",
    ]


def test_describe_pipeline_never_echoes_a_literal_dsn(tmp_path: Path):
    _write_postgres_pipeline(tmp_path, connection="postgresql://det:hunter2pw@db/det")
    described = describe_pipeline("example_api.events", root=tmp_path)
    assert "hunter2pw" not in json.dumps(described)
    assert "connection_env" in described["destination"]["connection"]


def test_bronze_postgres_hint_never_echoes_a_dsn(tmp_path: Path):
    _write_postgres_pipeline(tmp_path, connection="postgresql://det:hunter2pw@db/det")
    listing = list_bronze_partitions("example_api.events", root=tmp_path)
    assert listing["destination_type"] == "postgres"
    assert "hunter2pw" not in json.dumps(listing)


def test_bronze_duckdb_hint(tmp_path: Path):
    _write_pipeline(tmp_path)
    pipe = tmp_path / "configs" / "pipelines" / "example_api" / "events.yaml"
    doc = yaml.safe_load(pipe.read_text(encoding="utf-8"))
    doc["destination"] = {
        "type": "duckdb",
        "path": str(tmp_path / "lake"),
        "connection": "./data/analytics.duckdb",
        "dataset": "bronze",
    }
    pipe.write_text(yaml.safe_dump(doc), encoding="utf-8")
    listing = list_bronze_partitions("example_api.events", root=tmp_path)
    assert listing["destination_type"] == "duckdb"
    assert listing["runs"] == []
    assert listing["schema"] == "bronze_example_api"
    assert listing["table"] == "events_v1"
    assert "note" in listing


def test_list_runs_and_summarize_never_return_connection(tmp_path: Path):
    _write_pipeline(tmp_path)
    dt = datetime.now(UTC).date().isoformat()
    receipt_dir = tmp_path / "lake" / "runs" / f"dt={dt}" / "example_api.events"
    receipt_dir.mkdir(parents=True)
    (receipt_dir / "extract__x__1.json").write_text(
        json.dumps(
            {
                "pipeline": "example_api.events",
                "command": "extract",
                "status": "ok",
                "started_at": f"{dt}T12:00:00+00:00",
                "duration_ms": 12,
                "destination": "postgres",
                "connection": "postgresql://det:hunter2pw@db/det",
                "rows": 3,
            }
        ),
        encoding="utf-8",
    )
    listed = list_runs("example_api.events", root=tmp_path)
    blob = json.dumps(listed)
    assert "hunter2pw" not in blob
    assert "connection" not in listed["runs"][0]
    assert listed["runs"][0]["destination"] == "postgres"
    assert "authority" in listed["note"]
    summary = summarize_runs("example_api.events", root=tmp_path)
    assert summary["groups"][0]["ok"] == 1
    assert "hunter2pw" not in json.dumps(summary)


def test_list_runs_rejects_escape(tmp_path: Path):
    outside = tmp_path.parent / f"det-runs-escape-{tmp_path.name}.yaml"
    outside.write_text("name: nope\n", encoding="utf-8")
    try:
        with pytest.raises(PathSandboxError):
            list_runs(str(outside), root=tmp_path)
    finally:
        outside.unlink(missing_ok=True)


def test_check_ok_on_valid_pipeline(tmp_path: Path):
    _write_pipeline(tmp_path)
    payload = check("example_api.events", root=tmp_path)
    assert payload["ok"] is True
    assert payload["error_count"] == 0
    assert all(f["severity"] != "error" for f in payload["findings"])


def test_check_missing_schema(tmp_path: Path):
    _write_pipeline(tmp_path)
    schema = tmp_path / "schemas" / "example_api" / "events" / "events.schema.yaml"
    schema.unlink()
    payload = check("example_api.events", root=tmp_path)
    assert payload["ok"] is False
    assert any(f["code"] == "missing_schema" for f in payload["findings"])


def test_list_approvals_empty_on_tmp_root(tmp_path: Path):
    listed = list_approvals(root=tmp_path)
    assert listed["approvals"] == []
    assert listed["project_root"] == str(tmp_path.resolve())
    assert listed["status"] == "unused"


def test_list_approvals_can_surface_a_claimed_record(tmp_path: Path):
    """An agent diagnosing a stuck write needs to see claimed, which is hidden by default."""

    argv = prune_write_argv("example_api.events", "2026-08-01")
    rec = create_approval(tmp_path, command="prune", argv=argv, approved_by="tester")
    claim_approval(tmp_path, "prune", argv, rec["id"], require=True)

    assert list_approvals(root=tmp_path)["approvals"] == []
    claimed = list_approvals("claimed", root=tmp_path)
    assert [r["id"] for r in claimed["approvals"]] == [rec["id"]]
    assert len(list_approvals("all", root=tmp_path)["approvals"]) == 1


def test_list_approvals_rejects_unknown_status(tmp_path: Path):
    with pytest.raises(ValueError, match="status must be one of"):
        list_approvals("bogus", root=tmp_path)


def test_catchup_tools_reject_both_pipeline_and_all_pipelines(tmp_path: Path):
    with pytest.raises(ValueError, match="exactly one of pipeline / all_pipelines"):
        diff_bronze_silver("example_api.events", all_pipelines=True, root=tmp_path)
    with pytest.raises(ValueError, match="exactly one of pipeline / all_pipelines"):
        silver_catchup_dry_run("example_api.events", all_pipelines=True, root=tmp_path)
    with pytest.raises(ValueError, match="exactly one of pipeline / all_pipelines"):
        diff_bronze_silver(root=tmp_path)
    with pytest.raises(ValueError, match="exactly one of pipeline / all_pipelines"):
        silver_catchup_dry_run(root=tmp_path)


def test_silver_catchup_heal_dry_run_mode_a(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Heal preview: apply plan only; empty holes → nothing_to_do."""

    _write_pipeline(tmp_path)
    monkeypatch.setenv("DET_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "lake"))
    (tmp_path / "lake").mkdir()
    mid = "scm_" + ("ab" * 8)
    digest = "sha256:" + ("0" * 64)
    planned = {
        "manifest_id": mid,
        "content_digest": digest,
        "manifest": {"runs": [{"extract_run": "er_1"}]},
        "manifest_relpath": f"ops/silver_catchup/{mid}.json",
        "candidate_mode": "extract_lookback",
        "extract_lookback": "48h",
        "diff": {
            "catchup_count": 1,
            "catchup_runs": [{"extract_run": "er_1", "interval_start": "2026-01-01"}],
        },
    }
    monkeypatch.setattr(
        "det.runtime.silver_catchup.plan_catchup_manifest",
        lambda **kwargs: planned,
    )
    out = _heal(pipeline="example_api.events", root=tmp_path)
    assert out["boring"] is True
    assert out["route"] == "mode_a"
    assert out["next_rung"] == "apply"
    assert out["nothing_to_do"] is False
    argv = out["approval_plan"]["argv"]
    assert "-p" in argv
    assert "--extract-lookback" in argv
    assert "apply" in argv or "--apply" in argv
    assert "-p" in out["next_steps"]
    assert "--extract-lookback" in out["next_steps"]
    assert "silver-catchup build" not in out["next_steps"]
    assert "after_apply" in out

    planned_empty = {
        **planned,
        "diff": {"catchup_count": 0, "catchup_runs": []},
        "manifest": {"runs": []},
    }
    monkeypatch.setattr(
        "det.runtime.silver_catchup.plan_catchup_manifest",
        lambda **kwargs: planned_empty,
    )
    empty = _heal(pipeline="example_api.events", root=tmp_path)
    assert empty["nothing_to_do"] is True
    assert "approval_plan" not in empty


def test_silver_catchup_dry_run_default_lookback_in_approval_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Omit lookback → routine 48h bound into approval argv (not full census)."""

    _write_pipeline(tmp_path)
    monkeypatch.setenv("DET_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "lake"))
    (tmp_path / "lake").mkdir()
    planned = {
        "manifest_id": "scm_" + ("ab" * 8),
        "content_digest": "sha256:" + ("0" * 64),
        "manifest": {"runs": []},
        "manifest_relpath": "ops/silver_catchup/scm_x.json",
        "candidate_mode": "extract_lookback",
        "extract_lookback": "48h",
    }
    monkeypatch.setattr(
        "det.runtime.silver_catchup.plan_catchup_manifest",
        lambda **kwargs: planned,
    )
    out = _dry(pipeline="example_api.events", root=tmp_path)
    argv = out["approval_plan"]["argv"]
    assert "--extract-lookback" in argv
    assert "48h" in argv
    assert "--census" not in argv

    out_census = _dry(pipeline="example_api.events", census=True, root=tmp_path)
    argv_c = out_census["approval_plan"]["argv"]
    assert "--census" in argv_c
    assert "--extract-lookback" not in argv_c


def test_biglake_register_dry_run_returns_iam_hint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The success path must build an IAM hint and an approval plan.

    A gs:// lake cannot be reached from a unit test, so the plan builder is
    stubbed; ``build_iam_hint`` stays real so a missing import in the tool
    module fails here instead of at the agent.
    """
    plan = BigLakeRegisterPlan(
        project="proj",
        location="US",
        connection="det-lake-conn",
        lake_uri="gs://b/lake",
        tables=(
            BigLakeTablePlan(
                bq_dataset="bronze_example_api",
                bq_table="events_v1",
                table_location="gs://b/lake/bronze/example_api/events_v1",
                metadata_uri=(
                    "gs://b/lake/bronze/example_api/events_v1/metadata/00001-abc.metadata.json"
                ),
                kind="bronze",
            ),
        ),
    )
    monkeypatch.setattr(
        "det.runtime.biglake_register.build_biglake_register_plan",
        lambda **kwargs: plan,
    )
    monkeypatch.setattr(
        "det.runtime.biglake_register._lookup_connection_sa",
        lambda *a, **k: None,
    )

    payload = biglake_register_dry_run(lake_path="gs://b/lake", root=tmp_path)

    assert payload["project"] == "proj"
    assert payload["lake_uri"] == "gs://b/lake"
    assert payload["tables"][0]["bq_table"] == "events_v1"
    assert payload["iam_hint"]["bucket"] == "b"
    assert payload["approval_plan"]["command"] == "biglake-register"
    assert "--apply" in payload["approval_plan"]["argv"]
    assert "--skip-ops" not in payload["approval_plan"]["argv"]
    assert "no BigLake tables created" in payload["note"]


def test_biglake_register_dry_run_pipeline_implies_skip_ops_argv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Pipeline-scoped plans never include ops; approval argv must match."""
    _write_pipeline(tmp_path)
    plan = BigLakeRegisterPlan(
        project="proj",
        location="US",
        connection="det-lake-conn",
        lake_uri="gs://b/lake",
        tables=(),
    )
    monkeypatch.setattr(
        "det.runtime.biglake_register.build_biglake_register_plan",
        lambda **kwargs: plan,
    )
    monkeypatch.setattr(
        "det.runtime.biglake_register._lookup_connection_sa",
        lambda *a, **k: None,
    )

    payload = biglake_register_dry_run(
        pipeline="example_api.events",
        lake_path="gs://b/lake",
        root=tmp_path,
    )
    argv = payload["approval_plan"]["argv"]
    assert "--pipeline" in argv
    assert "example_api.events" in argv
    assert "--skip-ops" in argv
