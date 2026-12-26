# DET — agent contract

DET extracts wire bytes to **raw**, lands typed **bronze**, then **dbt** owns silver/gold.
**dlt never lands bronze** — HTTP helpers only; DET owns validation, meta, and writers.

Canonical pipeline id is `provider.source` (e.g. `noaa.storm_events`). Interval `-s` is
inclusive, `-e` exclusive (default start + 1 day). Lake hive/SQL contract:
[docs/lake-layout.md](docs/lake-layout.md). Always **layout 2**:
`DET_LAKE_MODE` + `DET_LAKE_PATH` (derives `{path}/raw`, `{path}/bronze`, ops parent)
or explicit `DET_LAKE_PATH_RAW` / `_BRONZE` / `_OPS`. Day-2 stuck states:
[docs/operator-runbook.md](docs/operator-runbook.md).

## Hard rules

- Prefer the **det** MCP server for inspect and dry-run. Never extract/load/run,
  `det migrate` (write), `det prune --apply`, DagRun triggers, or non-dry-run
  scaffold/init through MCP (those tools are not exposed). Agents drive the
  analytics adapter (scaffold / dbt) via MCP dry-run + CLI — not by importing
  scaffold from `det.runtime`.
- Never chain a dry-run preview into a writing CLI command in the same turn. Show
  the plan and wait for the user to confirm. After they confirm, the operator
  runs `det approve --plan` (or `--command` / `--argv-json`) with `--approved-by`.
  A later turn may run writing CLI with `--approval <id>` — never in the same
  turn as the dry-run. `DET_REQUIRE_APPROVAL=1` (or `--require-approval`) makes
  the id mandatory; default is off so local/CI extract is unchanged. Prefer
  `DET_REQUIRE_APPROVAL=1` in agent sessions. Airflow scheduled extract/load
  stay ungated; prune-**apply** on `det_extract_bronze` needs DagRun conf
  `"approval": "apr_…"` (same lake/postgres approval store as CLI — not MCP
  triggers).
  Manual `det_backfill_extract_bronze` likewise needs conf `"approval"` for the
  backfill **window** (MCP `preview_backfill_conf` → `det approve`); spawned
  daily extract runs stay ungated. Do not set `DET_REQUIRE_APPROVAL=1` on
  Compose for the scheduler.
- Approvals are **audit and intent-binding, not authorization** — the same shell
  can run `det approve`. Do not describe them as a security boundary. What they
  do guarantee: the record accurately describes the command that runs. Every
  flag that changes what or where data is written is in `plan_digest`, and an
  unrecognized flag is rejected (`approval_unbound_flag`) rather than escaping
  it. Digests bind any configured `DET_LAKE_PATH` / layer roots (not only
  CLI-typed flags); MCP dry-run `approval_plan` uses the same kwargs. So
  **re-approve when you change any flag**, including `--lake-path`, `--set`,
  `--full-refresh`, `--catchup`, `--target`, and `--ingestion`, or when those
  env lake roots change. Pipeline refs and
  intervals are canonicalized, so `noaa/storm_events` and `noaa.storm_events`,
  or `-s 2026-08-06` and `-s 2026-08-06T00:00:00+00:00`, share one digest.
  Default store is `{ops}/approvals/` on the lake; `DET_APPROVAL_BACKEND=postgres`
  is opt-in (never auto-reuse bronze DSN).
- A crashed run leaves its approval `claimed`, and a claim never expires, so it
  is hidden from the default listing. Find it with `det list-approvals --status
  claimed` (or MCP `list_approvals` `status="claimed"`). Advisory
  `heartbeat_status` on describe is triage only — never auto-release. Recovery
  is either a new approval or, once the worker is dead, the operator running
  `det approval-release <id> --force`. Releasing is not a TTL bypass and never
  automatic — never suggest releasing an approval whose run may still be alive.
- Never suggest `dlt.pipeline` / `pipeline.run` for landing.
- Pipeline YAML holds secret **names** (`auth_env`, `connection_env`); values stay in env
 or the macOS Keychain (`DET_SECRETS_BACKEND=keychain`). Check presence with MCP
 `secret_status` (booleans only). Never ask for, echo, or set a value: the user runs
 `det secrets set <NAME> --backend keychain|file` in their own terminal (follow
 `secret_status.next_step`) and exports the matching `DET_SECRETS_BACKEND` where runs
 execute. If `unknown` is true, a lookup failed: report it, don't suggest a set.
 Never run `det secrets set` or `security find-generic-password -w|-g` (including
 clustered `-gw`) / `add-generic-password`, even after an approval
 (`agent_secret_access`).
- To explore a live API, use MCP `api_probe_dry_run` (one GET to the pipeline's
 `base_url` + path; the server adds auth and masks the response like `sample_raw`;
 nothing is written). Only it and `onboard_dry_run` call a source API. Never send
 the credential yourself (`curl`/`wget`/`http` with a `$VAR` expansion is
 `agent_secret_access`).
- New pipeline setup: ask the user up front whether they want one bundled run
 (MCP `onboard_dry_run` → `det approve` → later-turn `det onboard --approval`) or
 to step through each write. After every step report what ran, what changed
 (paths, row counts), and anything surprising, then paste the MCP
 `onboarding_status` checklist and its `next_step`. `onboard_dry_run` also calls
 the source API (one page, server-side auth, field names and types only).
- Source plugins are discovered from `src/det/sources/<provider>/<source>.py`
  (`name` must match the path). Do not list them in `plugins.py`.
- `dbt.stg` is a **closed** scaffold knob set (unknown keys fail at load). Prefer
  hand-edited stg SQL for one-offs; see [docs/contract-triangle.md](docs/contract-triangle.md).

## MCP vs CLI

| Goal | Prefer |
| --- | --- |
| Lake/schema/config inspect | MCP `diagnose_pipeline`, `check`, `sample_*`, `list_runs` |
| dbt catalog (physical models) | MCP `list_models` / `describe_model` |
| Gold / fleet metrics | MCP `cube_meta` / `cube_load` (`make cube-up`) |
| Silver or ops row detail | MCP `query_analytics` (`warehouse=analytics` or `ops`) |
| Draft schema / mapper / migrate / prune / dbt / silver catch-up | MCP `*_dry_run` (`approval_plan`) then `det approve` then CLI `--approval` |
| Bronze↔silver catch-up | **One rung per turn.** Mode A boring route (default `48h`): MCP `diff_bronze_silver` → `silver_catchup_heal_dry_run` → show `approval_plan` / `next_rung=apply`, **stop** → after confirm: `det approve` → later-turn apply (`det silver-catchup apply -p <pipeline> --extract-lookback 48h --manifest-id <scm_…> --content-digest <sha256:…> --approval <id>` — same scope as `approval_plan`). **After apply succeeds:** CLI `det silver-catchup heal --continue --manifest-id <scm_…>` or MCP `dbt_dry_run(catchup=True, catchup_manifest=<scm_…>)` → show `next_rung=build`, **stop** → separate approve → later-turn build. Then verify. Advanced: `silver_catchup_dry_run` / `census=true`. BQ cleanup after verify is a separate cleanup rung. Never chain dry-run→write or apply+build in the same turn. Details: [docs/silver-catchup.md](docs/silver-catchup.md). |
| Ops dbt models for embedders | After `runs-materialize`: MCP `scaffold_ops_dry_run` → show plan, wait for confirm → `det approve`; later turn `det scaffold-ops --approval <id>` |
| Extract, load, run, apply prune, write migrate | CLI / Airflow after `det approve` (and `--approval` when required) |

This-run receipts: `list_runs`. Fleet: `cube_load` on `run_daily` or `query_analytics` `warehouse=ops`.
Do not invent SQL for certified gold/ops measures.

MCP prompts (same text as Cursor skills): `det_ops`, `det_new_source`, `det_migrate`,
`det_dbt`, `det_airflow`. Playbooks on disk:
`.cursor/skills/det-ops|det-new-source|det-migrate|det-dbt|det-airflow/SKILL.md`.

## Trajectory evals

Agent sequences (MCP + CLI argv, not live models) are scored by `det.mcp.policy`
against JSON fixtures under `tests/mcp/trajectories/`. A skill path needs a good
trace (inspect/dry-run, then stop) and a bad trace (chain write, skip inspect, or
invent gold/ops SQL). `user_approval` marks a later turn that may run writing CLI (fixtures are not live
approval files). Live writes use `--approval <id>` from `det approve`.

## DET Scout (planned)

`det-scout` is a separate MCP server for non-technical users that is still in design. It
scouts a new source and writes a stack-neutral report for the data team. It may write
**only** in its own project, `~/DET Scout`, never in another DET project. Pulling data and
writing a report need a confirmation in the client UI that is recorded as an approval.
Starting a session and changing Scout's own config (journaled, undoable) do not. It never
runs production commands or writes to the project lake. None of this changes the `det-mcp` rules above. Design:
[docs/scout.md](docs/scout.md).

## MCP setup

`uv pip install -e ".[mcp]"`. Cursor: [`.cursor/mcp.json`](.cursor/mcp.json).
If discovery fails with `No module named 'det'` on macOS, `make unhide`.
Details: [`.cursor/rules/det-mcp.mdc`](.cursor/rules/det-mcp.mdc).
