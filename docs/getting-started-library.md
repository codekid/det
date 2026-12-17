# Library getting started (embedders)

DET as a library: install the package under **your** project, write a source
plugin, and call `PipelineRunner`. This repo’s CLI / dbt / Airflow / MCP path
is separate — see the [operator README](../README.md).

| Doc | Use |
| --- | --- |
| This page | First hour for embedders |
| [api.md](api.md) | SemVer surface (`det.__all__`), concurrency, errors |
| [lake-layout.md](lake-layout.md) | Hive paths, `__*` meta, `lake_layout` |
| [operator-runbook.md](operator-runbook.md) | Day-2 stuck states + deploy profiles |
| [gcp-biglake.md](gcp-biglake.md) | Architecture C: `gs://` Iceberg bronze + BigLake + dbt-BQ |
| [iceberg-catalog.md](iceberg-catalog.md) | `DET_ICEBERG_CATALOG=hadoop\|rest\|glue` (multi-engine metastores) |

## 1. Install

Python 3.12–3.13. From PyPI (distribution name **`det-elt`**; import `det`):

```bash
uv pip install "det-elt[iceberg]"
# or pip:
pip install "det-elt[iceberg]"
```

From git (latest main):

```bash
uv pip install "det-elt[iceberg] @ git+https://github.com/codekid/det.git"
# or editable checkout of this repo:
uv pip install -e ".[iceberg]"
```

`iceberg` is the recommended lake bronze. Add extras as needed:

| Extra | When |
| --- | --- |
| `examples` | Import in-tree demos (`example_api`, NOAA HTTP helpers that pull `dlt`) |
| `duckdb` / `postgres` / `s3` / `gcs` | Those destinations / object lakes |
| `dbt` / `bigquery` | Operator dbt (DuckDB local; dbt-bigquery for BigLake) |
| `scaffold` | Jinja scaffolds (`det init-pipeline` templates) |

Base install already includes the runtime, CLI, and `det.testing`.

## 2. Project layout

```text
{project_root}/
  configs/pipelines/<provider>/<source>.yaml
  schemas/<provider>/<source>/<source>.schema.yaml
  sources/<provider>/<source>.py    # optional project-local plugins
```

Pass `project_root` explicitly (or set `DET_PROJECT_ROOT`). Prefer
`DetSettings.from_env(project_root=…)` then `PipelineRunner(settings=settings)`.
Relative lake paths are fine for demos; production should use an absolute path
or `s3://` / `gs://` with `DET_LAKE_MODE=cloud`.

## 3. Plugin + registration

Day-1: project-local file (no package publish):

```bash
det init-source -n myco.feed --project-root .
# writes sources/myco/feed.py + pipeline YAML + schema stub
```

Discovery order (ids must not collide):

1. In-tree demo sources (`det.sources.noaa|example_api|openlibrary`) — **off by
   default**. Set `DET_DISCOVER_EXAMPLES=1` (this monorepo’s `.envrc` / CI does)
   to list them. HTTP-heavy demos still need `det[examples]` to *import*.
2. `{project_root}/sources/<provider>/<source>.py` (`cls.name` == `provider.source`)
3. Entry points `det.sources` / `det.mappers` for installable shared plugins

Bare `det-elt` installs do not advertise NOAA / example plugins unless you opt in.
Project-local `sources/` and entry points always work.

Implement `defaults`, `extract_to_raw`, `records_from_raw` (see
`det.sources.base.SourcePlugin`). Optional migrate mapper: `@mapper("…")` in the
same module. HTTP: `det.sources.http_json` / `http` helpers are fine; **never**
`dlt.pipeline` / `pipeline.run` for landing (DET refuse-closes on `_dlt_*`).
`check_url` only blocks bad schemes and **literal** private, loopback,
link-local, and reserved IPs; treat extract **egress** (VPC allowlist / no
metadata path) as the SSRF boundary—do not rely on DET to reject hostnames
that resolve to those ranges.

## 4. Pipeline YAML + schema + secrets

Canonical id is `provider.source`. YAML holds secret **names** only:

```yaml
name: myco.feed
source:
  type: myco.feed
  overrides:
    auth_env: MYCO_API_TOKEN   # name; value from env / DetSettings.resolve_secret
schema: schemas/myco/feed/feed.schema.yaml
destination:
  type: iceberg                # or filesystem for JSONL smoke
  # path: ./data/lake          # ignored (layout 2 only); use DET_LAKE_PATH
wire_version: 1
classification:
  tier: confidential           # public | internal | confidential | restricted
  regimes: [gdpr]              # optional; needs an x-det-pii `data_subject: true` field
retention:
  raw: 14d                     # required with gdpr; Nh / Nd (expiry not enforced yet)
```

`classification` sets what MCP tools show agents (see the
[operator runbook](operator-runbook.md#pii-masked-agents-unmasked-operators)).
Omit it and agents see value shapes only.

Schema is a JSON Schema file on disk (v1). Lake location is process-wide via
`DET_LAKE_PATH` / `DetSettings.lake_path` (layout 2 default) or explicit
`lake_path_*` — not `destination.path`. Object-store credentials stay AWS_/GCP
env conventions — not on `DetSettings`.

## 5. `DetSettings` + `PipelineRunner`

```python
from det import DetSettings, PipelineRunner, list_sources, DetError, configure_logging

configure_logging()  # process edge; or BYO structlog + drop_secrets / scrub_secrets

settings = DetSettings.from_env(project_root=".").with_overrides(
    lake_path="./data/lake",  # or set DET_LAKE_PATH; derives raw/bronze/ops
)
assert "myco.feed" in list_sources(project_root=settings.project_root)

try:
    PipelineRunner(settings=settings).run("myco.feed", interval_start="2026-01-01")
except DetError:
    raise
```

```python
settings = DetSettings.from_env(project_root=".").with_overrides(
    lake_mode="cloud",
    lake_path_raw="s3://acme-ingest-prod",
    lake_path_bronze="s3://acme-curated-prod",
    lake_path_ops="s3://acme-platform-ops",
)
PipelineRunner(settings=settings).run("myco.feed", interval_start="2026-01-01")
```

Interval: start inclusive, end exclusive (default start + 1 day). Canonical
pipeline ids work on the runner (same as the CLI).

Split roots are process-wide (all pipelines). Layout **2** only:
`DET_LAKE_PATH` / `lake_path` derives `{path}/raw`, `{path}/bronze`, ops parent;
or set explicit `lake_path_raw` / `lake_path_bronze` / `lake_path_ops`. Bucket
names for explicit split are yours — DET never assigns them. See
[lake-layout.md](lake-layout.md) and [operator-runbook.md](operator-runbook.md).

Custom secrets (no process-env mutation):

```python
settings = DetSettings.from_env(
    project_root=".",
    resolve_secret=lambda name: {"MYCO_API_TOKEN": "…"}).get(name),
)
```

Each `DetSettings` instance has its own secret cache (see [concurrency](api.md#concurrency)).

## 6. `det.testing` smoke

```python
from det.testing import TestProject, run_extract_load, assert_raw_contract

def test_feed(tmp_path):
    proj = TestProject(tmp_path)
    # register plugin or write sources/… then:
    proj.write_minimal_pipeline("myco.feed", fixture_rows=[{"id": 1}])
    result = run_extract_load(proj, "myco.feed", interval_start="2026-08-06")
    assert result.rows == 1
    assert_raw_contract(result.raw_dir)
```

Optional: `pytest_plugins = ["det.testing.pytest"]` for autouse registry isolation.
More helpers: [api.md](api.md) stable submodule `det.testing`.

## 7. Day-2: migrate, check, prune, ops

Library callers are trusted — no approval files on
`PipelineRunner` / `BronzeMigrator` / `BronzePruner.apply`. Operators/agents use
`det approve` for CLI gating only.

```python
from det import BronzeMigrator, BronzePruner, check_project, has_errors

assert not has_errors(check_project(settings.project_root, pipeline="myco.feed"))

BronzeMigrator(settings=settings).migrate(
    pipeline="myco.feed",
    to_bronze="myco.feed_v2",
    schema_path="schemas/myco/feed/feed.schema.yaml",
    mapper_name="identity",
    interval_start="2026-01-01",
    dry_run=True,  # then dry_run=False when ready
)

pruner = BronzePruner(settings=settings)
plan = pruner.plan("myco.feed", interval_start="2026-01-01", keep=3)
pruner.apply("myco.feed", plan)  # bronze-only; never deletes raw
```

### Fleet ops dbt (optional)

After extract/load have written receipts under `{lake}/runs/`:

```bash
det runs-materialize                         # Iceberg ops.run_receipts
det scaffold-ops                             # models/tests/macros + SLO seed into ./dbt
# MCP preview: scaffold_ops_dry_run (never writes)
det dbt --select tag:ops --target ops        # needs det-elt[dbt]
```

Cube Core over ops metrics remains an operator/optional add-on — not scaffolded.

### Iceberg maintain (external runner)

DET does not expire/compact Iceberg tables (physical GC). Declare knobs under
`destination.iceberg` (see [iceberg-catalog.md](iceberg-catalog.md)), render
Spark SQL, and run it on **your** cluster:

```python
from pathlib import Path

from det import iter_iceberg_maintain_plans, render_iceberg_maintain_spark_sql

for plan in iter_iceberg_maintain_plans(Path(".")):
    if not plan.actionable:
        continue  # hadoop / unset catalog
    for stmt in render_iceberg_maintain_spark_sql(plan):
        spark.sql(stmt)  # your SparkSession
```

Operator reference DAG (example only — not scaffolded into embedder trees):
`dags/det_iceberg_maintain_dag.py` maps one submit per actionable plan with
`DET_ICEBERG_MAINTAIN_MAX_ACTIVE` (default 4). Hook signature:
`module:function(plan: dict)`.

- Unset submit → plan-only (no GC).
- Log SQL without executing:
  `DET_ICEBERG_MAINTAIN_SUBMIT=det.runtime.iceberg_maintain_submit:submit_log_spark_sql`

### Silver catch-up (external Airflow)

Detect bronze↔silver holes and heal with the same SemVer APIs the operator
reference DAG uses (Tier 1 — copy/adapt `dags/det_silver_catchup_dag.py`):

```python
from pathlib import Path

from det import CatchupScope, iter_silver_catchup_holes, run_silver_catchup_heal

root = Path(".")
# Mode A (default 48h) — omit scope or pass CatchupScope.lookback("48h")
for hole in iter_silver_catchup_holes(root):
    run_silver_catchup_heal(root, pipeline=hole.pipeline)

# Mode B full-lake audit (intentional — CatchupScope.census())
for hole in iter_silver_catchup_holes(root, scope=CatchupScope.census()):
    run_silver_catchup_heal(
        root, pipeline=hole.pipeline, scope=CatchupScope.census()
    )
```

Omit `scope` for Mode A lookback `48h`. Mode B requires `CatchupScope.census()`
or `.interval(...)`. CLI `det silver-catchup heal` stays Mode A–only; Advanced
plan/apply remain on CLI/MCP. Trusted ops paths should not set
`DET_REQUIRE_APPROVAL=1`.

Concurrency (leases, processes vs threads): [api.md § Concurrency](api.md#concurrency).

## 8. Out of scope for the library path

| Product piece | Where to look |
| --- | --- |
| dbt silver/gold, `det dbt` | [README](../README.md), [det-dbt skill](../.cursor/skills/det-dbt/SKILL.md) |
| MCP inspect / dry-run | [AGENTS.md](../AGENTS.md), [README MCP](../README.md#mcp-cursor) |
| Airflow Compose DAGs | [README Airflow](../README.md), [det-airflow skill](../.cursor/skills/det-airflow/SKILL.md) |
| Approvals / `det approve` | CLI/agent only — not on embedder runners |
| Cube metrics | Operator product |

PyPI distribution: **`det-elt`** (MIT). Library packaging epic
[#24](https://github.com/codekid/det/issues/24) is closed. Release notes:
[CHANGELOG.md](../CHANGELOG.md).
