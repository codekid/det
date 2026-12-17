# Lake layout compatibility

DET separates **three version concepts**. Only one of them is the hive/SQL skeleton
contract documented here.

| Field | Scope | Bumps when | Read from |
| --- | --- | --- | --- |
| **`lake_layout`** | Path keys, partition hive, SQL naming rules, sibling prefixes | Hive key renames, partition encoding changes, SQL schema/table rules change | `meta/manifest.json`, run receipt JSON |
| **`wire_version`** | Dataset era for one pipeline (`{name}_vN`) | True wire/parse breaks; rebuild raw with `det migrate` | Pipeline YAML, manifest, receipt |
| **`receipt_version`** | JSON shape under `{ops}/runs/` | Receipt schema breaking changes | Run receipt JSON only |

Package semver (`det` `0.13.0` in `pyproject.toml`) is **not** lake layout. A DET
release can ship without changing `LAKE_LAYOUT`.

Code constant: `det.runtime.layout.LAKE_LAYOUT` (currently **2**). Writers stamp
**2** on new extract manifests and run receipts. Readers treat a missing or
invalid value as **2** (`lake_layout_of`). Explicit `1` in old fixtures is still
returned so stamps can be updated deliberately; load still refuses
`manifest.lake_layout > LAKE_LAYOUT`.

**Layout 1 removed in 0.9.0.** There is no `DET_LAKE_LAYOUT=1` / `--lake-layout`.
If `DET_LAKE_LAYOUT` is set to anything other than empty/`2`, settings/resolution
raise. `destination.path` never selects the lake root (check warns if YAML still
sets it).

---

## Layout 2 (only supported layout)

Writers stamp `lake_layout: 2`.

### Lake roots

- **Derived (default):** only `DET_LAKE_PATH` / `--lake-path` / `DetSettings.lake_path`
  → raw = `{path}/raw`, bronze = `{path}/bronze`, ops = `{path}` (so `runs/`,
  `locks/`, `ops/` stay top-level siblings).
- **Explicit split:** set all three opaque URIs — `DET_LAKE_PATH_RAW`,
  `DET_LAKE_PATH_BRONZE`, `DET_LAKE_PATH_OPS` (or `DetSettings.lake_path_*` /
  `--lake-path-*`). Embedders choose arbitrary bucket names; DET never assigns
  them.
- `DET_LAKE_MODE` (`local`|`cloud`, default `local`) only guards URI shape; it
  does **not** bump `lake_layout`.
- Object storage uses the same keys under `s3://…` or `gs://…` (no
  `destination.type: s3`). Custom endpoints (`AWS_ENDPOINT_URL`, e.g. MinIO) are
  mapped into Iceberg FileIO properties (`s3.endpoint`, path-style) as well as
  s3fs.

```text
{DET_LAKE_PATH}/raw/{provider}/{source}_vN/…          # derived default
{DET_LAKE_PATH}/bronze/{provider}/{source}_vN/…
{DET_LAKE_PATH}/runs/…  locks/…  ops/…

# or explicit:
{DET_LAKE_PATH_RAW}/{provider}/{source}_vN/…
{DET_LAKE_PATH_BRONZE}/{provider}/{source}_vN/…
{DET_LAKE_PATH_OPS}/runs/…  locks/…  ops/…
```

Dataset dirs are **flattened** under each layer root (no medallion `raw/` /
`bronze/` segment inside the layer URI).

### Dataset id (filesystem + Iceberg table path)

- Pipeline canonical id: `provider.source` (e.g. `noaa.storm_events`).
- Lake dataset directory / Iceberg table leaf:
  **`{name}_v{wire_version}`** (always includes `_v1`).
- Filesystem segments: `{provider}/{source}` from the dotted name
  (e.g. `noaa/storm_events_v1`).

Changing **`wire_version`** in pipeline YAML creates a **new sibling dataset**
(`…_v2/`). That is a dataset-era cutover, **not** a layout bump.

### Raw hive (per extract run)

Three partition levels, then payload + manifest:

```text
__interval_start_datetime=<UTC ISO Z>/
  __interval_end_datetime=<UTC ISO Z>/
    __extract_run_datetime=<UTC ISO Z>/
      data/                    # source bytes (files or pages)
      meta/manifest.json       # extract metadata (+ validation after load)
```

- Partition values: extended ISO 8601 in UTC with a `Z` suffix
  (e.g. `2026-08-01T00:00:00Z`), so DuckDB (`read_json` / `read_parquet` with hive
  partitioning) types the keys as `TIMESTAMP` with no options. A non-zero sub-second
  part is kept as six fraction digits, so extract-run folders name the exact
  instant on their rows (`2026-12-17T04:33:16.127293Z`). Intervals are whole
  seconds and omit the fraction.
- The `:` in these names rules out Windows lake roots (local or SMB). Object
  stores and macOS/Linux filesystems accept it. Hadoop-path readers (Spark, Hive)
  escape `:` as `%3A` in partitions they write and may reject a literal `:` in a
  path segment; point them at Iceberg bronze or the manifest rather than the raw
  hive tree.
- `DET_HIVE_TIME_FORMAT=compact` (default `iso`) writes the basic form instead:
  `20260801T000000Z`, `20261217T043316.127293Z`. Use it for Windows lake roots.
  DuckDB then reads the keys as `VARCHAR`; parse with
  `strptime(k, ['%Y%m%dT%H%M%SZ', '%Y%m%dT%H%M%S.%fZ'])`. DET readers accept both
  forms, so switching modes does not orphan existing folders, but a re-run in the
  other mode lands under a second interval folder. Pick one per lake. Lock and
  receipt file names always use the compact form.
- JSONL bronze rows carry the same `__*` columns as the hive keys. Hand-written
  DuckDB queries should pass `hive_partitioning=false` so the typed row values,
  not the folder values, are read (scaffolded dbt sources already do).
- Raw↔bronze and bronze↔silver match extract runs on the exact instant. Latest-run
  picks order by instant, not by name (`…14.5Z` sorts before `…14Z` as text).
- Re-runs append a **sibling** `__extract_run_datetime=…` folder; they do not
  overwrite prior runs. Two runs of one interval in the same second get distinct
  folders.
- Interval is half-open `[start, end)` in manifest and receipts.

### Bronze (destination chooses format)

Same dataset id and interval hive as raw. **`destination.type`** picks the writer;
paths stay the same when switching JSONL ↔ Iceberg on the same dataset:

| `destination.type` | Landing |
| --- | --- |
| **`iceberg`** (default lake) | Hadoop-style table under the bronze root `{provider}/{source}_vN/` (Parquet + metadata) |
| **`filesystem`** | Hive JSONL: `…/__extract_run_datetime=…/data.jsonl` plus commit `meta/manifest.json` |
| **`duckdb` / `postgres`** | SQL table `{medallion}_{provider}.{source}_vN` (default medallion `bronze`) |

### SQL and dbt naming

- SQL schema: `{medallion}_{provider}` (e.g. `bronze_noaa`).
- SQL table leaf: `{source}_v{wire_version}` (e.g. `storm_events_v1`).
- dbt model stem from pipeline **name** (unversioned): `stg_{provider}__{source}`,
  `silver_{provider}__{source}`. Bronze `_vN` is wired in `sources.yml` /
  `det_bronze_from`, not in model filenames.
- Top-level pipeline `dataset:` is **rejected**; use `wire_version` for lake/SQL
  era changes.
- **BigLake / BigQuery:** register one BQ dataset per provider (`bronze_{provider}`)
  and table `{source}_vN` over the Iceberg URI under the bronze root. DET does not
  land a BQ bronze copy — see [gcp-biglake.md](gcp-biglake.md).

### DET meta columns (all bronze destinations)

Every landed row includes:

- `__row_hash`, `__filename`, `__extract_run_datetime`, `__bronze_loaded_at`
- `__interval_start_datetime`, `__interval_end_datetime`, `__data_interval_date`

### Sibling prefixes under the ops root

| Prefix | Role |
| --- | --- |
| `raw/` | Wire bytes + manifests (derived parent only; explicit split uses RAW root) |
| `bronze/` | Typed bronze (derived parent only; explicit split uses BRONZE root) |
| `locks/` | Interval leases `{pipeline}/{start}_{end}.json`; bronze-dataset RW `{ops}/locks/datasets/…/_lock.json` |
| `runs/dt=YYYY-MM-DD/{pipeline}/` | Extract/load attempt receipts (JSON) |
| `approvals/` | Single-use intent records (`apr_….json` + claim sidecars); default approval store. Opt-in Postgres via `DET_APPROVAL_BACKEND=postgres` instead. See [api.md](api.md). |
| `ops/` | Materialized receipt Iceberg table (`run_receipts`) for ops dbt |
| `ops/silver_catchup/` | Optional JSON catch-up manifest (`manifest.json`) for bronze↔silver heal; see [silver-catchup.md](silver-catchup.md) |

Additive keys in manifests or receipts, or new optional siblings documented here,
do **not** require a layout bump.

---

## What does **not** bump `lake_layout`

- Bumping **`wire_version`** → new `{name}_vN` tree; migrate from raw.
- Switching **`destination.type`** on the same pipeline (same dataset path; re-extract
  or migrate as needed).
- Iceberg catalog implementation (Hadoop on disk vs REST/Glue in prod) — table
  location under the bronze root stays layout 2. See
  [iceberg-catalog.md](iceberg-catalog.md) for `DET_ICEBERG_CATALOG`.
- Iceberg **partition spec** (`destination.partition: extract_run` \| `none`) —
  create-time table property, not hive path keys. `extract_run` means identity
  on `__interval_start_datetime`, `__interval_end_datetime`, then
  `__extract_run_datetime` (same grain as raw hive). Changing it does not rename
  raw/bronze directories. Live mismatch **hard-fails** load/migrate until
  `det migrate … --recreate-iceberg` (purges the bronze table, then rewrites
  latest raw per interval in `-s`/`-e`, or `--all-raw` for every interval) or a
  manual wipe of the table location.
- New optional manifest/receipt fields.
- Bumping **`receipt_version`** only affects `{ops}/runs/` JSON consumers.
---

## What **would** bump to layout 3

Requires a new **`LAKE_LAYOUT`**, changelog entry, and an explicit migration or
“wipe lake and re-extract” policy:

- Renaming hive keys (e.g. `__interval_start_datetime` → something else).
- Changing partition value encoding.
- Changing `{medallion}_{provider}` / dbt slug rules.
- Moving `runs/` or `locks/` path schemes.

---

## Changelog

### ISO hive values with sub-second extract runs — unreleased

- Hive values change from `20260801T000000Z` to `2026-08-01T00:00:00Z`, and
  `__extract_run_datetime` keeps microseconds (`2026-12-17T04:33:16.127293Z`).
  Layout stays **2** because no lake predates it in use; re-extract any older dev
  lake. The basic form stays available as `DET_HIVE_TIME_FORMAT=compact` (Windows)
  and is accepted as caller input (e.g. MCP arguments).

### Layout 2 only — published 2026-09-08 (package 0.9.0)

- Layout **1** write/runtime posture removed (`DET_LAKE_LAYOUT` / `--lake-layout`).
- `lake_layout_of` missing/invalid → **2**.
- `destination.path` never selects the lake root.

### Layout 2 default — published 2026-09-07 (package 0.8.0)

- Default resolution is layout **2**: `DET_LAKE_PATH` alone derives
  `{path}/raw`, `{path}/bronze`, ops=`{path}`.

### Layout 2 — published 2026-09-02

- Split lake roots: `DET_LAKE_PATH_{RAW,BRONZE,OPS}` / `DetSettings.lake_path_*`.
- Flattened dataset paths under each layer root (no `raw/` / `bronze/` segment).
- Ops siblings (`runs/`, `locks/`, `ops/`) live on the ops root only.
- Global config only (no per-pipeline lake paths in split mode).
- Load fails closed when `manifest.lake_layout > LAKE_LAYOUT`.

### Layout 1 — published 2026-08-17 (removed 0.9.0)

- First published layout contract (unified root + medallion prefixes). Removed
  as a write/runtime option in **0.9.0**.

---

## Quick reference

```text
manifest.json     lake_layout, wire_version, interval_*, pipeline, …
receipt JSON      lake_layout, receipt_version, wire_version, status, duration_ms, …
pipeline YAML     wire_version (default 1) — not lake_layout
```

See also: README [Destinations](../README.md#destinations), `det-migrate` skill
(`wire_version` vs layout), `src/det/runtime/layout.py`.
