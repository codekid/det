# Changelog

All notable changes to **`det-elt`** (import package `det`) are documented here.

The SemVer public surface is `det.__all__` and the guarantees in
[docs/api.md](docs/api.md). This file is for embedders and operators scanning
breaks — not a full commit log.

Releases older than **0.9.0**: [GitHub Releases](https://github.com/codekid/det/releases).

## [Unreleased]

### Added

- Suggested `x-det-pii` tags also cover passwords, bank and tax numbers, usernames and logins, more
  kinds of names (`maiden_name`, `author.name`), blood group, and height, weight, hair and eyes in
  records about a person, and tokens and API keys. Names in camelCase are recognised too. Existing
  tags don't change, also those inside a group that would now get a tag of its own.

- `dbt.stg.flatten.depth: 0` keeps every nested object in one column. Needed when a nested
  field name can't be part of a column name, such as `+1`.

- `det-scout` entry point, `det.scout` package and `scout` extra: the stdio server for
  [DET Scout](docs/scout.md). Its first tools set up a source: `scout_start`,
  `scout_set`, `scout_undo` and `scout_status`. `scout_connect_secret` opens a page in the browser where
  the person enters, replaces or removes the API's key, which never reaches the AI. The page checks a
  key with the website before it saves it. `scout_inspect` and `scout_preview` look at an
  API's answer without saving it or showing its values, and ask before Scout first
  contacts a website or sends it a key. `scout_pull` asks, then gets a sample of a few pages into
  Scout's own sandbox. Samples of different days add up, even if the fields differ, and a failed
  pull leaves them alone. `scout_sample` shows pulled records as shapes, with real values only of
  fields the person agrees to, and says what differs between samples. `scout_reset` deletes a
  source's samples and what was made from them. `scout_mark` corrects which fields are treated as
  personal data, and asks before one stops being hidden. Free text, such as reviews and messages, is
  hidden too, because it can mention anyone. `scout_report` writes
  a report for the data team, after a yes: a readable page, `source-spec.yaml` (its format is
  published as `docs/source-spec.schema.json`), SQL that turns raw records into a clean table,
  checks for a finished pipeline, and a few example records with every value replaced. Personal
  values of the sample are also taken out of what someone wrote for it. If a source can't be
  finished, the report says where Scout stopped and what is known; without a sample it is only the
  page and `source-spec.yaml`. A report that is written again says in its own `CHANGELOG.md` what
  changed, and what the data team asked for. The MCP prompt `scout` guides an AI app through the conversation,
  one question at a time.

- `det extract` / `det run` / `det onboard` `--record DIR` / `--replay DIR`: save
  masked `RestApiSource` responses (credential scrubbed, PII-tagged and
  pattern-matched record values redacted, envelope structure kept for pagination with
  its PII-looking strings redacted; a recording goes live by atomic generation swap only after the raw manifest is published; unpinned `det load` skips replayed raw runs) and extract
  from them later with no network or credential. Flags only (no env var), bound
  into approvals; the raw manifest records `rest_fixtures`. New error codes
  `replay_miss`, `fixture_invalid`, `replay_unsupported`. See
  [docs/sources/README.md](docs/sources/README.md#recorded-responses-testing-without-a-credential).

- Approval records carry an audit-only `source` (`cli` default, `scout`), shown by
  `det approve` / `list-approvals` / `approval-show` and MCP `list_approvals` /
  `describe_approval`. Older records read as `cli`; the Postgres approval table
  gains a nullable `source` column automatically. The Postgres store now checks the
  catalog and skips schema/table/column/index DDL that is already in place, so a role
  with only schema `USAGE` and table DML can use an existing table, and calls no longer
  take a table lock. Upgrading an existing table needs the table owner once; other roles
  get `approval_store_upgrade_required` with the `ALTER TABLE` to run.

- `det.scaffold.onboard.run_onboard`: the `det onboard` chain as a library function
  with an `on_step` progress callback; failures raise `OnboardStepError` (`.step`,
  cause preserved). `det onboard` output is unchanged.

- Stable error codes: `DetError` and `HttpError` take optional `code` / `details`;
  `det.error_code` / `det.error_details` read them through the `__cause__` chain
  (HTTP 401/403 → `auth_rejected`, 429 → `rate_limited`). New `NamingCollisionError`,
  `PageCapError`, `EmptyResponseError` keep their old `ValueError` / `RuntimeError`
  bases. MCP `preview_failed` / `request_failed` include `code`. See
  [docs/api.md](docs/api.md#errors).

### Changed

- The `mcp` extra now needs `mcp` 2.4 or later. `det-mcp` works the same, and still runs one
  tool at a time. Reinstall the extra after upgrading.

- `RestApiSource` sends its credential only to `base_url`'s host. A next-page link to
  another host now fails with `HttpError` code `http_other_host`, as one over plain http
  already did.

- Run receipts and `det-mcp` errors no longer quote source data. Unless a pipeline is
  `classification.tier: public` with no `x-det-pii` tags, a receipt's `error_message` now
  says where and why the run failed instead of repeating the error (new optional key
  `error_detail`: `full` or `safe`). `list_runs` hides older full messages,
  `runs-materialize` leaves every full message out of the ops tables, and unhandled tool errors and failed queries are explained
  without values. See [docs/operator-runbook.md](docs/operator-runbook.md).

- `RestApiSource` setup mistakes raise `RestConfigError` (a `DetConfigError` and still a
  `ValueError`), so they are no longer wrapped in `DetPluginError`, and run receipts classify
  them as `config_invalid`. Refused URLs carry the new code `url_blocked`.

- Page-cap overruns (`PageCapError`) and naming collisions (`NamingCollisionError`)
  are now `DetError`s, so they reach callers unwrapped instead of as
  `DetPluginError`. Run receipts still classify both as `plugin_error`.

### Fixed

- `det scaffold-dbt` / `det onboard`: two providers can have a table of the same name, such as
  `github.issues` and `gitlab.issues`. Before, `--force` for one could replace the other's entry in
  `sources.yml`, so its models read the wrong files, and without `--force` the second table could be
  left out. To repair such a file, scaffold both pipelines again with `--force`, which also
  overwrites hand-edited SQL (#210).
- dbt on DuckDB: whole numbers above 2,147,483,647 became empty in stg and silver, without an
  error. `det_as_integer` and `det_json_path_integer` now cast to `bigint`; BigQuery already used
  64 bits. If you keep your own copy of the macros, update `det_bronze_cast.sql` and
  `det_json_path.sql`. Then rebuild to get missing values back from bronze. An incremental silver
  table keeps its old column until `det dbt -p <pipeline> --full-refresh`, and its build fails on a
  larger number until then (#205).
- `det scaffold-dbt` / `det onboard`: a blank value in a required text field no longer fails the
  dbt build. Staging makes a blank null, so silver gets an automatic `not_null` test only where
  the schema rules a blank out (an `enum`, or `pattern: '\S'`). Keys and `dbt.silver.not_null` are
  tested as before. An existing project keeps the test: remove it from `_silver__models.yml` by
  hand, or scaffold again with `--force`, which also overwrites hand-edited stg/silver SQL (#200).
- Lake dataset lock: two holders that took the lock at almost the same moment could leave only
  one listed, so `det migrate` could start while a load was still running. An expired lake lease
  that its holder renews at the last moment is no longer taken over (#196).
- `gs://` lakes: when two processes changed a lock or approval at the same time, one failed with
  `ObjectCasUnsupported` instead of trying again or reporting the conflict (#196).
- Lake approvals: when a change is retried after a conflict, it no longer consumes, releases or
  renews a claim that another run made in the meantime (`approval_conflict`) (#196).
- `det-mcp` without the `mcp` extra now exits with an install hint instead of a
  `ModuleNotFoundError` traceback.
- `det-mcp` starts without the `iceberg` extra; it used to fail importing `pyiceberg`.
- A missing Iceberg or Postgres driver no longer looks like empty bronze:
  MCP `diff_partitions` and `diagnose_pipeline` fail with the install hint, and
  `onboarding_status` reports raw and bronze as `unknown` (or `failing` when the last
  extract or load failed).

## [0.15.0] - 2026-12-20

### Added

- MCP `api_probe_dry_run(pipeline, path, params)`: one GET to the pipeline's
  `base_url` + path with the plugin's credential added server-side (Bearer, https
  only). The token is scrubbed from the response, auth/cookie headers are dropped,
  the body is capped at 256 KiB, records are masked like `sample_raw` and the
  envelope by `classification.tier`; non-JSON bodies are not shown. Nothing is
  written. The MCP policy flags `curl` / `wget` / `http` with a `$VAR` expansion
  as `agent_secret_access`.
- API docs convention: `docs/sources/<provider>/` (README, OpenAPI spec, saved
  pages; see `docs/sources/README.md`). MCP `describe_pipeline` lists the files as
  `api_docs`.
- `det.sources.rest.RestApiSource`: a declarative JSON REST plugin base. Knobs live
  in `source.overrides` (`base_url`, `path`, `path_params`, `params`, `headers`,
  `record_path`, `paginator`, `max_pages`, `interval_params`, `auth_env`); paging
  uses dlt `RESTClient` paginators. Bearer auth only, and never over plain http.
  Auth, cookie and proxy-auth headers in `headers` are rejected.
- `det init-source --rest --base-url … --path … (--auth-env NAME | --public)
  [--record-path] [--paginator] [--param K=V]` writes a stub plugin subclassing
  `RestApiSource` plus the pipeline YAML. `init-source` and `init-pipeline` gain
  `--tier` (writes `classification`).
- MCP `api_probe_dry_run`: `path` is optional for `RestApiSource` pipelines (replays
  the configured request), and 2xx responses include `suggested_overrides`
  (`record_path`, `paginator`, `differs_from_config`).
- MCP `onboarding_status` / `det status -p …`: an ordered setup checklist (plugin,
  classification, credential, raw, schema, bronze, dbt models, dbt build, silver
  rows) with the next step.
- MCP `onboard_dry_run` and `det onboard -p … -s … --pii none|suggested`: the first
  run for a new pipeline under one approval: extract → schema (drafted from the
  extracted rows when the schema is still the init stub) → load → scaffold-dbt →
  dbt build. Prints a line per step and the checklist, and stops at the first
  failing step. The dry-run fetches one page server-side to preview the schema
  (field names, types and PII suggestions; no values). Schema drafting needs the
  `mcp` extra.

### Changed

- **`init-source` is approval-gated** like `init-pipeline` (`--approval`,
  `--require-approval`).
- The `new_source` trajectory scenario accepts `onboarding_status` as its inspect
  step (`list_sources` is still required before any init).

### Fixed

- MCP server: log lines (for example the Iceberg catalog `info` line) went to
  stdout and broke the JSON-RPC stream, so clients dropped the connection. Logging
  now goes to stderr (`DET_LOG_LEVEL`, default WARNING), and fd 1 / `sys.stdout`
  point at stderr while the protocol keeps its own copy of the real stdout.
- `scaffold-dbt` no longer emits `not_null` tests for required columns that are
  nullable (`type: [..., "null"]`) or flattened away.
- Flattening unwraps `anyOf`/`oneOf` of `null` plus one object, so nullable nested
  objects flatten like plain ones.
- Schema drafts: a field that is only ever `null` becomes a nullable string, an
  array that is only ever empty gets string items, and `null | object` folds into
  one nullable object (each with a warning).

## [0.14.0] - 2026-12-18

### Added

- `det scaffold-dbt` writes PII policy into `_silver__models.yml`: model
  `config.meta.det_classification` (`tier`, `regimes`) from pipeline `classification`,
  and `config.meta.det_pii` (`category`, `data_subject`) on every `x-det-pii` tagged
  output column, parent and relation models. The bronze table in `sources.yml` gets
  `meta.det_classification` and per-column `det_pii`; a column holding tagged nested
  fields lists them under `det_pii.fields` (relative path → tag). Existing entries
  need `--force`.
- Pipeline YAML `retention: {raw: <Nh|Nd>}` (closed). `det check`:
  `retention_required` (error) on `regimes: [gdpr]` pipelines without it,
  `retention_too_long` (warning) at 30d or more. Declared only: raw expiry is not
  enforced yet. **Existing gdpr pipelines fail `det check` until they set it.**
- `DET_SECRETS_BACKEND=keychain` (macOS): secrets resolve from Keychain items
  (service `det`, account = secret name); env still wins. `det secrets set NAME
  --backend keychain|file` stores a value from a TTY prompt (never argv), and
  `det secrets status NAME` / MCP `secret_status` report presence as booleans only
  (`unknown` when a lookup failed). The MCP policy flags agents running
  `det secrets set` or Keychain reads/writes (`agent_secret_access`).

### Changed

- Scaffolded incremental silver models (parent and relation) set
  `on_schema_change='append_new_columns'`: a column added to the model is added to
  the silver table on the next incremental run, and a column dropped from the model
  stays in the table (NULL on new rows) instead of failing the run. Parent models
  keep its stored value on keys that re-arrive. Relation models (`parent_replace`)
  stay `delete+insert` to remove vanished children, so a re-arriving parent's
  children lose the dropped column's value. Drop it deliberately with
  `--full-refresh` or `ALTER TABLE`. Re-scaffold with `--force` to pick it up.
- `dbt.silver.incremental_strategy` defaults to `merge` (was `delete+insert`) on
  every target. `merge` updates only the model's columns, so a dropped column keeps
  its value on re-arriving keys. Existing silver tables need no `--full-refresh`;
  set `incremental_strategy: delete+insert` to keep the old behavior.
- BigQuery bronze loads reconcile with the live table like SQL and Iceberg bronze:
  missing columns are added, a type change is refused, and live columns the schema
  no longer has stay (loaded as NULL).
- Requires `dbt-core>=1.10` (was `>=1.9`): scaffolded YAML puts column meta under
  `config:`, which dbt 1.9 does not accept.
- `[iceberg]` extra requires `pyiceberg>=0.12` (was `>=0.8`). 0.12 checks concurrent
  commits during deletes. DET's `hadoop` catalog implements the new `load_view` /
  `register_view` catalog methods (views stay unsupported).
- Hive partition values are extended ISO UTC (`2026-08-01T00:00:00Z`, was
  `20260801T000000Z`), so DuckDB types `__interval_*` / `__extract_run_datetime`
  folder keys as `TIMESTAMP` without `strptime`. The `:` in folder names rules out
  Windows lake roots; set **`DET_HIVE_TIME_FORMAT=compact`** there to keep writing
  `20260801T000000Z` (also with microseconds). Readers accept both forms, so lookups
  find folders written in either mode. Lock and receipt file names always use the
  compact form.
- Raw and filesystem-bronze `__extract_run_datetime=` folders keep the run's
  microseconds (`2026-12-17T04:33:16.127293Z`), so two runs of one interval in the same
  second no longer collide and folder names match the row value. Runs are matched
  on the exact instant everywhere (raw↔bronze, bronze↔silver), so lakes written by
  earlier releases should be re-extracted. Latest-run picks (load, migrate, prune)
  order by instant instead of folder name.

### Fixed

- MCP `query_analytics` masked tagged fields under their flatten names only; a
  `dbt.stg.rename` / `coalesce` output of a tagged field (e.g. `email` →
  `contact_email`) is now masked too.
- `diff_partitions` / `diagnose_pipeline` reported every Iceberg run as both
  `raw_without_bronze` and `bronze_without_raw` (and suggested a re-load): raw
  hive keys were second-precision while Iceberg bronze keeps microseconds.
- Silver catch-up (`diff_bronze_silver`) reported runs that silver already covered
  as holes whenever the extract run had sub-second precision (every real run):
  DuckDB/Postgres bronze listings rounded run keys to whole seconds and JSONL
  listings read second-precision folder names, while silver keeps the exact
  instant. All listings now carry the exact instant.
- `approval_argv_mismatch` now prints the approved argv and the argv the command
  needs, so a hand-written `det approve --argv-json` can be corrected in one step.

## [0.13.0] - 2026-12-11

### Added

- PII tags in JSON Schema: `x-det-pii: {category, treatment?, data_subject?}` on any
  property (validation still ignores `x-*`). `data_subject: true` marks the field
  identifying the person a row is about (for GDPR access / erasure requests).
- Pipeline YAML `classification: {tier, regimes?}` (closed sets). `tier` is
  `public | internal | confidential | restricted`; `regimes` is `[gdpr]` for now
  (rejected on `public` / `internal`, which cannot hold personal data).
- MCP masking. `sample_raw` (rows/named/coerced), `sample_bronze`, `validate_sample`
  / `diagnose_pipeline` messages, and `query_analytics` mask tagged fields as
  `[redacted:<category>]` (nested objects, arrays, JSON-string columns, flattened
  `a__b` silver columns). Payloads list masked field names in `pii_redacted`. An
  accidental-exposure guard, not access control (SQL aliases are not traced).
- `schema_from_sample_dry_run` returns `pii_suggestions` and writes
  `x-det-pii: {category, suggested: true, reason}` into the draft (name hints plus
  email / phone / IPv4 / Luhn card value patterns; values are never echoed).
  Redrafts carry tags over from the existing schema file.
- `det check`: `pii_unconfirmed` (error) while any tag is still `suggested`;
  `pii_unenforced` (error) for tags masking cannot follow (`$defs` / `$ref`
  targets, map values, `patternProperties`); `pii_unclassified` (warning) without
  `classification`; `pii_tier_conflict` (error) for tags on a `public` / `internal`
  pipeline; `pii_restricted_untagged` (warning); `pii_no_data_subject` (error) for
  `gdpr` without a `data_subject` field.
- `det sample -p <pipeline> [--layer raw|bronze] [--stage …]`: operator-only CLI that
  prints sample rows **unmasked** (MCP samples stay masked; not exposed via MCP).
  Requires an interactive terminal and the pipeline id typed back; a project Cursor
  `beforeShellExecution` hook denies agent runs. Friction, not a boundary; see the
  operator runbook for separating lake credentials.

### Changed (breaking)

- MCP visibility follows `classification.tier`. Unclassified and `restricted`
  pipelines are default-deny: sample tools and `query_analytics` show value
  **shapes** (`aaaaa@aaa.aa`, `9999`) instead of values. `confidential` shows
  declared untagged values. `public` / `internal` show all values, but any matching
  an email / phone / card / IPv4 pattern is `[redacted:suspected]` (listed in
  `pii_suspected`). DET meta columns stay readable in bronze samples. MCP payloads
  include `pii_redacted` only when some field is tagged (it was `[]` before).
- MCP `sample_raw` `stage=wire` always returns `pii_wire_blocked` (raw bytes cannot
  be masked); use `rows|named|coerced`, or have the operator run the CLI.
- MCP samples show every key as the source sends it. In `confidential` pipelines,
  values at paths the schema does not declare (drift fields, free-form objects) are
  shapes, listed in `pii_undeclared`. Declared map values (`additionalProperties` /
  `patternProperties` schemas) are shown. Drift field names stay visible in samples
  and `additionalProperties` errors. A name or email used as a map key is shown;
  vetting the source for that is the operator's responsibility. `query_analytics`
  on gold / non-DET tables applies the strictest policy of any pipeline (lineage
  unknown): one unclassified or restricted pipeline shapes every gold column.
  **Upgrade:** tag personal-data fields and set `classification.tier` in each
  pipeline YAML.
- `query_analytics` fails closed with `pii_policy_unavailable` if any pipeline YAML
  or schema cannot be loaded.
- `scaffold-dbt` (CLI, init, MCP dry-run) raises `DetContractError` while a schema
  has unconfirmed `suggested` tags.
- Bundled pipelines are classified: NOAA and openlibrary `public`,
  `example_api.events` `internal`, `example_api.orders` `confidential` + `gdpr`
  (tags `email`, `customer.id` as `data_subject`, `customer.default_address`,
  `shipping_address.geo`).

### Fixed

- BigQuery: scaffolded stg/silver SQL now type-checks. JSON paths read JSON or STRING
  bronze without a JSON→STRING cast, relations unnest via ARRAY-of-STRUCT with a
  1-based index, and dedupe partitions on `to_json_string` (FLOAT64 grain keys).
- BigQuery `load: parent_replace` silver snapshots the batch into a temp table, then
  deletes and inserts inside one transaction, comparing keys as
  `to_json_string(struct(...))`. The previous delete-then-insert failed for nested
  relations (multi-column `IN` subquery) and was not atomic. Empty-array clears fold
  into the same delete.

## [0.12.0] - 2026-12-09

### Added

- `destination.type: bigquery` — native bronze writer. Project from
  `DET_GCP_PROJECT` (never YAML). Dataset defaults to `{prefix}_{provider}`
  (`bronze_noaa` for `noaa.storm_events`); override via `DET_BQ_DATASET_PREFIX`
  or `destination.bq_dataset`. Table is `{source}_v{wire_version}`. Replace-by-
  extract-run via DELETE + BQ load job. Requires `uv sync --extra bigquery`.
- `destination.partition` (`extract_run` | `none`) is DET run grain for
  **iceberg and bigquery** (default `extract_run`). BigQuery maps `extract_run`
  to a time partition on `__extract_run_datetime`.
- `destination.bigquery.partition_by` / `cluster_by` — BigQuery-native source
  layout. When `partition_by` is set it wins over the extract_run default.
- `det export-bq` — push existing filesystem or Iceberg bronze into BigQuery
  (Path B exploration). Same naming and replace-partition writer; gated by
  approvals like other write commands.
- Harden BigQuery / export-bq (post-review): apply `partition_by.data_type` to
  the load schema, idempotent `create_table(exists_ok=True)`, delete partial
  loads on chunk failure, load config before claiming approval, reject
  duplicate `--set` keys in approval digests, and fix Iceberg multi-run export
  + row-cap fail-closed behavior.

## [0.11.2] - 2026-11-09

### Fixed

- `PipelineRunner.run()` raised `ValueError: overrides cannot be applied when
  pipeline is already a PipelineConfig` when `--set` overrides were passed. `run()`
  resolves the pipeline config (with overrides applied) upfront, then forwarded the
  raw overrides sequence into `_extract()` and `_load()` as well, causing a
  double-resolve. The fix drops `overrides=` from both inner calls; the resolved
  `PipelineConfig` is already the source of truth at that point. (#116)

## [0.11.1] - 2026-11-07

### Removed

- Read-only fallback to `{project_root}/.det/approvals`. Approval load/list/claim
  use only the lake ops store (`{ops}/approvals/`) or Postgres
  (`DET_APPROVAL_BACKEND=postgres`). Old project-local approval files are ignored —
  re-run `det approve`.

## [0.11.0] - 2026-10-09

### Added

- `CatchupScope` (`.lookback()` / `.interval()` / `.census()`) on
  `iter_silver_catchup_holes` and `run_silver_catchup_heal`; omit scope still
  defaults to Mode A `48h`. Also exported: `DEFAULT_EXTRACT_LOOKBACK`.

### Changed

- BigQuery catch-up heal works with local and `s3://` ops by loading `.runs.jsonl`
  into a native `_det_catchup_runs_*` table; `gs://` keeps the external-table path.

## [0.10.5] - 2026-10-09

### Added

- Spark SQL renderer for Iceberg maintain plans (`render_iceberg_maintain_spark_sql`)
  plus a log-only DAG submit hook (`submit_log_spark_sql`).

### Changed

- Identifier validation for schema/table/z_order and safer SQL string escaping
  before DDL interpolation.
- Docs clarify GC vs prune, plan-only default, and that rest|glue actionable gating
  is DET plan API only.

## [0.10.4] - 2026-09-22

### Added

- Deep schema inference via genson for MCP `schema_from_sample_dry_run` (nested
  objects, array-of-object items).
- Mode A silver catch-up SemVer heal API and reference Airflow DAG
  (`det_silver_catchup_dag`).

### Changed

- Folds object|scalar `anyOf`/`oneOf` to string; structure-only unions stay for
  review with normalized branches.
- Iceberg inspect bounds: metadata-driven sampling, residual apply before limit,
  run_receipts partition validation.

## [0.10.2] - 2026-09-12

- Mode A boring heal route: MCP `silver_catchup_heal_dry_run` and CLI
  `det silver-catchup heal` / `heal --continue`.
- Apply `next_steps` bind the same scope flags as `approval_plan`.
- Docs/skills lead Mode A with heal; census/fleet/cleanup stay Advanced.

## [0.10.1] - 2026-09-12

- Centralize mutating approval CLI flags in `APPROVAL_BOUND_PARAMS` with
  signature lockstep tests.
- Harden silver catch-up apply/build/cleanup stop language in MCP `next_steps`
  and docs.
- Fix catch-up `dbt_dry_run` `next_steps` to preserve the approved `--command`.

## [0.10.0] - 2026-09-12

### Added

- Shared lake/postgres **approval store** with advisory claim heartbeats (never
  auto-release). Default store `{ops}/approvals/`; `DET_APPROVAL_BACKEND=postgres`
  is opt-in.

### Changed

- Approve/show/list/release take the same `--lake-path` / split roots as writers.
- `DetSettings` approval overrides beat `DET_APPROVAL_*` env; offset-less
  timestamps fail soft on inspect.

## [0.9.0] - 2026-09-11

### Removed

- Lake **layout 1** and `DET_LAKE_LAYOUT` / `--lake-layout`. Layout **2** only:
  `DET_LAKE_PATH` (or split `DET_LAKE_PATH_*` roots) is the supported lake contract.

### Changed

- Silver catch-up happy path: default **48h** lookback, `det silver-catchup` CLI
  group, tighter approval guidance for plan/apply/build.
- Approvals bind effective lake roots into digests; reject combining `--lake-path`
  with split `DET_LAKE_PATH_*` roots.
