# GDPR pipelines: raw retention, erasure, bronze→bronze migrate

**Status:** proposal (not implemented). Nothing here changes behavior until the
build steps below land.

## Problem

`x-det-pii` tags and `classification` (0.13.0) tell DET and downstream tools where
personal data is. Masking keeps it out of agent output. What DET cannot do today is
**honor an erasure request** for the layers it owns:

- `raw/…/data/` holds source bytes forever, and source files mix many people.
- `det migrate` rebuilds bronze from raw, so a person deleted in bronze or silver
  comes back on the next rebuild.
- Re-extracting from a source that still holds the person re-lands them.

Enforcement downstream (access control, warehouse masking, policy tags) belongs to
the warehouse / catalog, fed by the `det_pii` dbt meta. This doc covers only what
DET must own: raw, bronze, and keeping erased people erased.

## Decisions

| Topic | Decision |
| --- | --- |
| Raw on GDPR pipelines | Still landed (load reads it), then **expires** shortly after a successful bronze load |
| Gate | Code keys on `retention.raw`; `det check` requires it when `regimes` has `gdpr` |
| Rebuilds | Retention pipelines migrate **bronze→bronze**, new `wire_version` only; others keep raw→bronze |
| Bronze destinations | Iceberg and BigQuery |
| Iceberg engine | pyiceberg (`>=0.12`) + DET-owned file deletion; Spark stays optional (compaction) |
| Re-landing erased people | Suppression list, applied at load and migrate |
| Encryption | Out of scope for now (see [Deferred](#deferred)) |

GDPR gives one month to act on an erasure request. With `retention.raw` well
under that, raw needs no per-person handling: it ages out.

## 1. `retention.raw`

```yaml
classification: {tier: confidential, regimes: [gdpr]}
retention:
  raw: 14d   # delete raw this long after the extract run is in bronze
```

- Closed config (`extra=forbid`), duration string like `lookback`.
- `det check`:
  - `retention_required` (error): `regimes` has `gdpr` and `retention.raw` unset.
  - `retention_too_long` (warning): `retention.raw` ≥ 30d on a `gdpr` pipeline.
- Part of the approval `plan_digest` for any command whose plan depends on it.

## 2. Raw expiry

`det prune --layer raw` (approval-gated like bronze prune; `--dry-run` / `--apply`):

- Deletes `raw/…/<run>/data/` for extract runs older than `retention.raw`
  **only if** that run is present in bronze for the current wire version
  (`list_bronze_runs`). Receipts are not the gate: they are observability and can
  be disabled.
- Keeps `raw/…/<run>/meta/` (manifest, sidecars: names, counts, hashes, no
  values) and stamps `raw_expired_at` in the manifest, so lineage and ops still
  see the run.
- A run never loaded is kept and reported (`raw_expiry_blocked`), never deleted.
- Airflow: a scheduled raw-expiry task (ungated, like scheduled extract/load);
  manual apply follows the existing prune approval rules.
- Optional backstop: bucket lifecycle rule on the raw prefix, set **longer** than
  `retention.raw` (it deletes by age and cannot check bronze).

Ops changes: `diagnose_pipeline`, `diff_partitions`, silver catch-up and the
runbook treat `raw_expired_at` as expected, not as missing raw.

## 3. Suppression list

The list of erased subjects. Without it, a reload, backfill, migrate, or
re-extract re-lands people.

- Stored under `{ops}/erasure/<provider.source>/` (same lake/ops store as
  approvals), append-only.
- Entries are `HMAC-SHA256(key, normalized data_subject value)`, never the value.
  The pipeline YAML names the key env (`erasure: {hmac_key_env: …}`); the value
  stays in env like `auth_env`.
- Applied after naming/coercion, before validation, in **load** and **migrate**
  (both paths). Dropped records are counted in the run receipt
  (`suppressed_rows`), never logged.
- Subject values come from the schema's `data_subject: true` fields. A record
  matches if any of its subject values is suppressed. Subject values inside arrays
  match per element.

Open: whether subjects are scoped per pipeline or shared across pipelines that
identify the same person (e.g. a `subject_scope: customer` name).

## 4. `det erase`

```bash
det erase -p example_api.orders --subjects-file ids.txt --dry-run
det approve --plan …          # operator
det erase -p example_api.orders --subjects-file ids.txt --apply --approval apr_…
```

- Subject values come from a file, never argv: argv lands in shell history, logs,
  and approval records. The approval digest binds the **HMACs** of the values.
- Order: append to the suppression list first (so a concurrent load cannot
  re-land them), then delete from every live bronze `wire_version` of the
  pipeline, under the dataset exclusive lock that migrate already takes.
- Writes an erasure receipt: pipeline, subject HMACs, rows deleted per
  table/version, timestamps, approval id. No values.
- MCP: `erase_dry_run` (counts per table, no values) → `approval_plan`. No MCP
  apply.

### Iceberg

pyiceberg `expire_snapshots` only rewrites metadata, and there is no orphan-file
removal (checked 0.11.1 and 0.12.0). DET deletes the files itself, targeted:

1. `table.delete(<subject filter>)`. pyiceberg always does copy-on-write
   (merge-on-read falls back with a warning), so the commit rewrites affected
   files. Replaced files = data files of the last pre-delete snapshot minus those
   of the post-delete snapshot.
2. Commit an empty append. Current manifests still carry `DELETED` entries (with
   stats) for the replaced files; the next commit drops them.
3. `expire_snapshots().older_than(<empty-append snapshot ts>)`.
4. Delete exactly: the replaced data files, plus manifests and manifest lists
   referenced only by expired snapshots (never a path any remaining snapshot
   references).

No table-wide orphan scan (the risky part: in-flight commits). Works on the
`hadoop` catalog, where the Spark maintain path is not actionable. Previous
`metadata.json` files hold paths only, no values; they can stay (dangling
time-travel pointers) or go via `write.metadata.delete-after-commit.enabled`.

**Column stats leak values.** Manifests store per-column min/max per file. The
default `truncate(16)` keeps the first 16 characters of strings, which for an
email is the identity. DET sets `write.metadata.metrics.column.<col>=none` for
every tagged column at table create. Existing tables need no rewrite: step 2 plus
expiry removes the stats of replaced files.

**Validated** (pyiceberg 0.12.0, DET `LakeHadoopCatalog`, local files, Parquet and
Avro uncompressed so a byte search finds the value):

| Scenario | Erased value left on disk |
| --- | --- |
| Before cleanup (after delete + expire) | Old Parquet files and manifests (expire is metadata-only) |
| Stats on, steps 1, 3, 4 (no empty append) | 2 current manifests (`DELETED` entry stats) |
| Stats on, steps 1–4 | None |
| Stats off for the column, steps 1, 3, 4 | None |

In every scenario the table stayed readable with all other rows intact.
Not covered: REST catalogs, object storage, compressed files (only changes
detection, not behavior), concurrent writers during an erase.

### BigQuery

- `DELETE … WHERE <subject column> IN (…)` per bronze table/version. DET loads with
  load jobs, so rows are not stuck in a streaming buffer.
- Deleted rows stay recoverable through time travel (set
  `max_time_travel_hours=48`, the minimum, on GDPR datasets) plus the 7-day
  fail-safe. Physical removal ≤ ~9 days, inside the one-month window. Documented,
  not hidden.

### Silver and downstream

Incremental silver does not remove rows by itself. v1: `det erase` reports the
affected silver models; the operator runs a targeted delete (scaffolded macro
keyed on the subject column) or a full refresh, as a separate approved rung.
Gold and warehouse copies are the warehouse owner's job (the erasure receipt lists
what DET removed).

## 5. Bronze→bronze migrate

```bash
det migrate -p example_api.orders \
  --from-bronze example_api.orders_v1 --to-bronze example_api.orders_v2 \
  --schema schemas/example_api/orders/orders_v2.schema.yaml --mapper <name> -s … -e …
```

- **Gate:** allowed only when `retention.raw` is set; rejected otherwise (raw stays
  the source of truth where it exists). Retention pipelines never migrate from
  raw, even while raw still exists: bronze already has erasures applied.
- **New version only:** `--from-bronze` and `--to-bronze` must differ. No in-place
  rewrite.
- **Pipeline:** read bronze rows → strip DET meta → suppression list → mapper →
  validate → DET bronze writer. Same writers, locks (both datasets), and dry-run /
  `validate_limit` ladder as raw migrate.
- **Meta columns:** `__extract_run_datetime`, `__filename`, interval columns carried
  over; `__bronze_loaded_at` new; `__row_hash` recomputed (silver full refresh
  after, as with raw migrate). Receipt records `source: bronze:<lake id>`.
- **Mappers** declare their input (`input="wire"` default, or `"bronze"`). Bronze
  migrate refuses `wire` mappers: they expect raw strings and could silently
  mangle typed values.
- **Readers:** Iceberg reuses `scan_iceberg_rows`. BigQuery needs a new reader:
  Storage Read API (`google-cloud-bigquery-storage`, new optional extra) or
  `EXPORT DATA` to GCS. Iceberg first.
- **Old version:** still holds PII. `det erase` covers every live version until
  the old one is pruned (separate approved rung after cutover).
- **Approvals / MCP:** `--from-bronze` is in `plan_digest`; `migrate_dry_run` gets
  `source="bronze"`.

**Bronze is lossy.** Coercion (`"007"` → `7`), naming, and undeclared fields mean
a bronze rebuild can only reshape what landing kept. A field never landed needs a
re-extract. GDPR pipelines should declare every field they may need.

## 6. Rules and docs to update

The "never migrate from bronze" wording was about a raw payload column in bronze,
not typed bronze rows. It still needs an explicit exception, or agents will refuse
the feature:

- `AGENTS.md`, `.cursor/rules/dlt-boundaries.mdc`, `.cursor/skills/det-migrate`
  (bronze branch), `det-ops` (expired raw, erase ladder).
- `docs/lake-layout.md` (`raw_expired_at`), `docs/operator-runbook.md` (erasure,
  BQ time travel), `docs/contract-triangle.md`.
- Trajectory fixtures under `tests/mcp/trajectories/`: erase dry-run → stop, and a
  bad trace that puts subject values in argv.

## Build order

Each step ships alone; 1–3 are useful before the rest.

1. `retention.raw` config + `det check` rules.
2. Raw expiry (`det prune --layer raw`, bronze-presence gate, manifest stamp, ops
   changes).
3. Suppression list in load and migrate.
4. `det erase`: Iceberg (targeted file deletion, stats off for tagged columns),
   then BigQuery.
5. Bronze→bronze migrate: Iceberg reader, then BigQuery reader.
6. Rules/docs/skills/trajectory updates (alongside each step).

Prerequisite done: `pyiceberg>=0.12` (branch `chore/pyiceberg-0.12`).

## Open questions

- Subject scope: per pipeline, or shared across pipelines that identify the same
  person?
- HMAC key rotation: rotating the key invalidates the suppression list. Keep old
  keys for matching, or re-hash on rotation from a sealed source?
- Silver erasure: scaffolded targeted-delete macro vs. full refresh by default.
- Erasure receipts are themselves records about a person (HMACs + timestamps).
  Retention for those?
- Sources that send each file once (no re-extract): is "rebuild from bronze only"
  acceptable to their owners?

## Risks

- A bug in targeted file deletion deletes live data. Mitigation: delete only paths
  proven unreferenced by every remaining snapshot, under the exclusive lock, with a
  dry-run listing first.
- Raw expiry with a broken bronze-presence check loses data. Mitigation: the gate
  fails closed (unknown → keep), and `raw_expiry_blocked` alerts.
- Suppression matching depends on value normalization. A format change upstream
  (`"00123"` vs `123`) could slip a subject through. Normalize from the schema
  type, and test per type.

## Deferred

Field-level encryption, envelope-encrypted raw, tokenization vaults, and
per-subject keys (crypto-shredding) were considered. Short raw retention removes
the main reason for encrypting raw, and field encryption adds key management,
type changes, and a DuckDB decrypt path without solving erasure. Revisit if a
requirement needs plaintext access controlled per field, or erasure without
rewriting bronze.
