---
name: det-new-source
description: >-
  Greenfield DET source plugin + pipeline YAML + schema + dbt scaffold using
  MCP dry-run tools and the det CLI after confirmation.
---

# DET new source

Prefer the **det** MCP server for previews. Writes use the `det` CLI (or confirmed
file edits). Install: `uv pip install -e ".[mcp]"`.

## Plugin checklist

Implement a `SourcePlugin` under `src/det/sources/<provider>/<source>.py` (see
`src/det/sources/base.py`). The file path **is** the registration:

1. Path `src/det/sources/<provider>/<source>.py` → id `provider.source`
2. `name` — must equal `{provider}.{source}` (exactly one dot)
3. `defaults()` — url, auth env **name**, filters, fixture knobs
4. `extract_to_raw(...)` — write bytes under `data_dir`, return artifact descriptors
5. `records_from_raw(...)` — yield `SourceRow` (source-native; no naming/meta)
6. Optional migrate mapper: `@mapper("…")` on a function in the **same module**
   (do not edit `plugins.py`)

See [docs/contract-triangle.md](../../docs/contract-triangle.md) for how schema
YAML, dbt `sources.yml`, and pipeline `dbt.stg` stay aligned.

Provider-local helpers belong in `_`-prefixed sibling modules (e.g.
`src/det/sources/noaa/_csv.py`); they are not discovered. Shared HTTP helpers stay
at `src/det/sources/http.py` / `http_json.py`.

Do not list in-tree plugins in `pyproject.toml` entry points (`det.sources` /
`det.mappers` are for out-of-tree packages only).

dlt may help HTTP (`RESTClient`, `@dlt.resource` as iterator). **Never**
`dlt.pipeline` / `pipeline.run` for bronze landing. After extract (and at load /
`det check`), DET refuses `_dlt_*` keys and leftover `_dlt_loads` /
`_dlt_pipeline_state` / `_dlt_version` paths under the pipeline lake prefix.

## Credentials

Config holds names, the environment holds values.

- Authenticated source: call `source_bearer_token(config, source_name=self.name)`
  from `det.sources.http_json`. It tries `auth_env`, then `DET_<PROVIDER>`, then
  `<PROVIDER>`, and raises `SecretNotSetError` when unresolved — never fetch
  unauthenticated as a fallback.
- Before the first authenticated extract, call MCP `secret_status` with the
  `auth_env` name and relay its `next_step` or `hint`. Unset: the user runs
  `det secrets set <NAME> --backend keychain` (macOS) or `--backend file`, then
  exports `DET_SECRETS_BACKEND` to match where the extract runs. Stored in another
  backend: follow `hint`. `unknown`: report the lookup error; don't suggest a set.
  Never ask for or handle the value.
- Public source: declare `"auth_env": None` in `defaults()` so the plugin says so
  out loud and no lookup happens.
- Skip the lookup entirely when `fixture_records` is set (offline demos stay
  runnable with nothing exported).
- Using `det.sources.http.http_get` / `http_get_file`? Pass `refresh_headers=`
  (a callable that calls `invalidate_secret` then re-resolves) so a rotation
  mid-backfill retries once on 401/403 instead of failing the run.
- Postgres destinations use `destination.connection_env: DET_POSTGRES_DSN`; never
  a DSN literal. `det check` fails a passwordful DSN or a credential literal in
  `source.overrides`. See the README Secrets section.

## Workflow

1. `list_sources` — ensure the id is free / match existing plugins. Read the API
   docs under `docs/sources/<provider>/` (convention: `docs/sources/README.md`;
   `describe_pipeline` lists them as `api_docs`). None there? Ask the user to drop
   the docs URL or spec in that folder rather than guessing endpoints.
2. `init_pipeline_dry_run` with `name` == `source_type` == `provider.source`,
   destination knobs (`iceberg` default lake / `filesystem` JSONL / `duckdb` / `postgres`). For postgres pass
   `connection` as the **env var name** (e.g. `DET_POSTGRES_DSN`); a DSN with a
   password is refused.
3. After user confirms, CLI: `det init-pipeline --name … --source-type …` (omit
   `--dry-run`). Or apply the dry-run actions manually.
4. Explore the live API with `api_probe_dry_run` (`pipeline`, `path`, `params`):
   one GET to the plugin's `base_url`, auth added server-side, JSON masked like
   `sample_raw` (shapes only until classified), nothing written. Use it to find
   `record_path`, pagination, and query params; the probe ignores `fixture_records`.
   `secret_not_set` → call `secret_status`. Never `curl` the API with the token.
5. Draft a real schema from fixtures/raw:
   - Extract a sample interval (CLI) or use inline `records`
   - `schema_from_sample_dry_run` → review `yaml` / `would_write` / `warnings`
     (genson-backed: deep nested objects and array-of-object item schemas;
     mechanical type widenings are warned — dates stay strings unless you
     hand-edit `format` / stg)
   - Write schema only after confirm; keep `additionalProperties: false`
   - **PII review (with the user — never decide alone):** walk `pii_suggestions`.
     For each `x-det-pii` tag the user confirms, drop `suggested: true`; delete the
     rest; ask about fields the detector cannot see (free-text notes, names in
     IDs, health/religion/union data). Then ask the user for the pipeline YAML
     `classification.tier`: `public` / `internal` (no personal data; values shown,
     pattern hits `[redacted:suspected]`), `confidential` (tagged fields masked,
     undeclared values shaped), or `restricted` (shapes only). Add `regimes: [gdpr]`
     if the user says GDPR applies, and tag the person-id field
     `data_subject: true`. Until classified, MCP samples show value *shapes* only.
     While any tag still has `suggested: true`, `det check` fails with error
     `pii_unconfirmed` and scaffold-dbt refuses to run. Never pick or lower a tier
     yourself just to see values.
   - MCP samples always show keys as sent, so check with the user whether the source
     uses personal data as map keys (names, emails, user IDs as object keys). DET
     cannot detect that; it is the user's call. To see real values, ask the
     **user** to run `det sample -p … --stage named` (unmasked, operator-only).
     Never run it yourself.
6. `scaffold_dbt_dry_run` → then `det scaffold-dbt -p …` if needed.
   Use `dbt.stg` for coalesce/sentinels/maps (see det-dbt); keep bronze wire-faithful.
7. Smoke: `det run -p … -s …` (or extract/load), then `diagnose_pipeline` /
   `validate_sample`. Lake layout: `raw|bronze/{provider}/{source}_v{N}/`
   (lake id = `{name}_v{wire_version}`).
8. Leave `wire_version: 1` (init default). Bump only on true wire breaks — lake
   paths move to `_vN` automatically (see det-migrate).

## Where may we reshape?

- Land near-wire bytes in raw. Schema validation owns the contract — unexpected
  properties should **fail load** (do not silently allowlist/strip in the source).
- Enrichment-only in `records_from_raw` is OK (e.g. inject `subject_key`). Analytics
  adapts belong in `dbt.stg`. Prefer `det.sources.http_json` for JSON page artifacts.

State interval mode on the plugin docstring: `year_files` | `query_params` |
`partition_only`.

## Hard rules

- MCP is dry-run / inspect only — no extract/load through MCP.
- Pipeline `name` / `-p` stay `provider.source`; lake / SQL ids are
  `{name}_v{wire_version}` (including `_v1`). Top-level `dataset:` is rejected.
- Do not suggest `dlt.pipeline` for landing. Prefer `ingestion.library: det`
  (or `thin` for filesystem-only); `ingestion.library: dlt` is rejected.
