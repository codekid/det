"""Scaffolded dbt SQL must type-check on real BigQuery (dry-run; free on sandbox projects).

Skipped unless ``DET_BQ_DRYRUN_PROJECT`` is set (ADC auth). Creates one empty bronze
table and zero-cost stg views under ``det_dryrun_<id>_*`` datasets, dry-runs every
compiled orders model, then deletes those datasets. DML (the parent_replace transaction
from det_bq_delete_insert, pre-load DELETE) is out of scope: sandbox projects reject DML dry-runs.
"""

from __future__ import annotations

import os
import shutil
import uuid
from pathlib import Path

import pytest

from det.ingestion.bq_writer import bq_schema_from_json_schema, bq_table_for_config
from det.runtime.config import load_pipeline_config
from det.scaffold.dbt import scaffold_dbt
from det.validation.jsonschema_validator import load_json_schema

_PROJECT = (os.environ.get("DET_BQ_DRYRUN_PROJECT") or "").strip()

pytestmark = [
    pytest.mark.integration,
    pytest.mark.bigquery,
    pytest.mark.skipif(not _PROJECT, reason="DET_BQ_DRYRUN_PROJECT not set"),
]

SCHEMA_REL = "schemas/example_api/orders/orders.schema.yaml"

# Float grain (rate) and two-level relations cover the BigQuery-only dedupe/unnest paths.
PIPELINE_YAML = """
name: example_api.orders
source:
  type: example_api.orders
schema: {schema}
destination:
  type: bigquery
  bq_dataset: {bronze_ds}
dbt:
  silver:
    unique_key: [id]
    order_by: ["__extract_run_datetime desc"]
  stg:
    relations:
      discount_codes:
        materialized: view
        parent_key: id
      line_items:
        load: parent_replace
        parent_key: id
        grain: [sku]
        relations:
          tax_lines:
            load: parent_replace
            parent_key: id
            grain: [title, rate]
    null_sentinels:
      email: ["", "NA"]
    map:
      status:
        "1": open
        "2": closed
"""

SCHEMA_MACRO = """{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}{{ target.schema }}
  {%- else -%}{{ env_var('DET_DRYRUN_SCHEMA_PREFIX') }}_{{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}
"""


def test_scaffolded_orders_models_dry_run_on_bigquery(
    project_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    bigquery = pytest.importorskip("google.cloud.bigquery")
    dbt_main = pytest.importorskip("dbt.cli.main")

    prefix = f"det_dryrun_{uuid.uuid4().hex[:6]}"
    bronze_ds = f"{prefix}_bronze"
    silver_ds = f"{prefix}_silver_example_api"
    monkeypatch.setenv("DET_GCP_PROJECT", _PROJECT)
    monkeypatch.setenv("DET_BQ_DATASET", f"{prefix}_default")
    monkeypatch.setenv("DET_DRYRUN_SCHEMA_PREFIX", prefix)

    (tmp_path / SCHEMA_REL).parent.mkdir(parents=True)
    shutil.copy(project_root / SCHEMA_REL, tmp_path / SCHEMA_REL)
    pipe = tmp_path / "configs/pipelines/example_api/orders.yaml"
    pipe.parent.mkdir(parents=True)
    pipe.write_text(PIPELINE_YAML.format(schema=SCHEMA_REL, bronze_ds=bronze_ds), encoding="utf-8")
    config = load_pipeline_config(pipe)

    dbt_dir = tmp_path / "dbt"
    shutil.copytree(
        project_root / "dbt",
        dbt_dir,
        ignore=shutil.ignore_patterns("target", "logs", "dbt_packages", ".user.yml"),
    )
    (dbt_dir / "macros/generate_schema_name.sql").write_text(SCHEMA_MACRO, encoding="utf-8")
    scaffold_dbt(config, project_root=tmp_path, force=True, warn=False)
    sources = dbt_dir / "models/silver/sources.yml"
    text = sources.read_text(encoding="utf-8")
    assert text.count("schema: bronze_example_api") == 1
    sources.write_text(
        text.replace("schema: bronze_example_api", f"schema: {bronze_ds}"), encoding="utf-8"
    )

    client = bigquery.Client(project=_PROJECT)
    try:
        for ds in (bronze_ds, silver_ds):
            client.create_dataset(f"{_PROJECT}.{ds}")
        schema = load_json_schema(project_root / SCHEMA_REL)
        client.create_table(
            bigquery.Table(
                f"{_PROJECT}.{bronze_ds}.{bq_table_for_config(config)}",
                schema=bq_schema_from_json_schema(schema),
            )
        )

        res = dbt_main.dbtRunner().invoke(
            [
                "compile",
                "--project-dir", str(dbt_dir),
                "--profiles-dir", str(dbt_dir),
                "--target", "bigquery",
                "--select", "stg_example_api__orders+", "stg_example_api__orders__discount_codes+",
                "stg_example_api__orders__line_items+",
                "stg_example_api__orders__line_items__tax_lines+",
            ]
        )
        assert res.success, res.exception

        compiled = dbt_dir / "target/compiled/analytics/models/silver"
        models = sorted(
            compiled.glob("*example_api__orders*.sql"),
            key=lambda p: (not p.name.startswith("stg_"), p.name),
        )
        assert len(models) == 8, [p.name for p in models]

        dry = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
        errors: dict[str, str] = {}
        for path in models:
            sql = path.read_text(encoding="utf-8")
            try:
                client.query(sql, job_config=dry)
            except Exception as exc:  # noqa: BLE001 - collect every model's error
                errors[path.stem] = str(exc).splitlines()[0]
                continue
            if path.name.startswith("stg_"):
                view = f"`{_PROJECT}.{silver_ds}.{path.stem}`"
                client.query(f"create or replace view {view} as {sql}").result()
        assert not errors, errors
    finally:
        for ds in client.list_datasets(_PROJECT):
            if ds.dataset_id.startswith(prefix):
                client.delete_dataset(
                    f"{_PROJECT}.{ds.dataset_id}", delete_contents=True, not_found_ok=True
                )
