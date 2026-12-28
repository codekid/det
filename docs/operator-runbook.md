# Operator runbook

Day-2 stuck states and deploy profiles. Contracts stay fail-closed — this page
compresses where to look and what to run. Deep authority:

- [publication-contract.md](publication-contract.md) — orphan raw / lease fence
- [api.md](api.md) — approvals and `LeaseHeldError` / `LeaseFencedError`
- [silver-catchup.md](silver-catchup.md) — bronze↔silver heal
- [lake-layout.md](lake-layout.md) — layout 2 roots (derived or explicit split)

Approvals are **audit / intent-binding, not authorization**. Never treat
`det approve` as a security boundary.

---

## Day-2 stuck states

| Symptom | CLI | MCP | Fix | Do not |
| --- | --- | --- | --- | --- |
| Approval stuck `claimed` (crash between claim and consume) | `det list-approvals --status claimed` · `det approval-show <id>` (heartbeat_status); same `--lake-path` / `DET_LAKE_PATH*` as the claimed run | `list_approvals` `status="claimed"` · `describe_approval` | Prefer new `det approve`. Or `det approval-release <id> --force` only after the worker is confirmed dead (warns if heartbeat fresh; pass matching lake). Store: `{ops}/approvals/` or Postgres | Release while a run may still be alive; auto-TTL release; describe approvals as auth |
| Lease held / fence | `det lock-show -p … -s …` · receipts under `{ops}/runs/` | `diagnose_pipeline` · `list_runs` | Wait for TTL / steal, or `det lock-release … --force` after the worker is gone. Prefer one writer per pipeline+interval so the residual fence→publish window stays moot (accepted v1; [publication-contract.md](publication-contract.md)) | `--force` release while a writer may still be alive |
| Orphan raw / raw without bronze | Inspect lake paths; `det check` | `diagnose_pipeline` · `diff_partitions` · `sample_raw` | Re-extract same interval, or (after `det approve`) later-turn `det load … --approval <id>` for the committed raw extract_run | Invent dual lake roots; delete raw as first move |
| Prune apply | `det prune … --dry-run` then approve | `prune_dry_run` → show `approval_plan`, **stop** | After confirm: `det approve` → later turn `det prune … --apply --approval <id>` | Chain dry-run → `--apply` in the same turn |
| Silver hole (latest bronze missing in silver) | Mode A heal checklist in [silver-catchup.md](silver-catchup.md) (`heal` → approve/apply → `heal --continue` → approve/build → verify) | `diff_bronze_silver` · `silver_catchup_heal_dry_run` (apply rung) then later heal continue / `dbt_dry_run(catchup=…)` (build rung) | Follow Mode A happy path; separate approve per rung | Full-refresh silver as the first heal; chain dry-run → write; apply+build same turn; start with `--census` |
| Iceberg table grew / snapshots piled up; weekly `det_iceberg_maintain` “ran” but nothing expired | Check DagRun logs for `submit_configured` / `DET_ICEBERG_MAINTAIN_SUBMIT unset` | — | Set a submit hook that runs `render_iceberg_maintain_spark_sql` via Spark (`rest`/`glue` catalog). Log-only reference: `det.runtime.iceberg_maintain_submit:submit_log_spark_sql` (prints SQL; still no GC). See [iceberg-catalog.md](iceberg-catalog.md) | Assume the maintain DAG GCs by itself; confuse with `det prune` (logical extract-run retention) |
| DuckDB silver build fails with `INT64 … out of range for the destination type INT32` | The table was made before whole numbers were 64-bit (#205) | `describe_model` | After `det approve`, later turn: `det dbt -p <pipeline> --full-refresh --approval <id>`. Needs all of the source's bronze: rows whose bronze was pruned are lost | Refresh a table whose bronze was pruned |

Agent policy: MCP dry-run only; mutating CLI only after explicit user confirm, then
`det approve`, then a **later** turn with `--approval`. See [AGENTS.md](../AGENTS.md).

---

## PII: masked agents, unmasked operators

MCP samples, validation messages, and `query_analytics` mask `x-det-pii` tagged
values, and keys are shown as sent. The rest follows the pipeline YAML
`classification.tier`:

| Tier | Agents see |
| --- | --- |
| unset / `restricted` | Shapes only (`aaaaa@aaa.aa`, `9999`) |
| `confidential` | Declared untagged values; undeclared (drift) values as shapes |
| `public` / `internal` | All values, except email / phone / card / IPv4 pattern hits (`[redacted:suspected]`) |

Error messages can quote any field without saying which, so they are stricter. Only a
`public` pipeline with no `x-det-pii` tags keeps full messages in its run receipts, and
`list_runs` still redacts pattern hits in them. Every other pipeline's receipts store where and
why the run failed instead: the plugin line and the types of its variables, or the schema field
and the value's shape. The full error is only in that run's own output (terminal, Airflow log).
Receipts written before this keep their full message on the lake: `list_runs` hides it unless
the pipeline is `public` and untagged now. `det runs-materialize` never puts full messages in
the ops tables, for any tier. Rebuild ops tables that already contain them. `query_analytics` runs ops queries on a copy
with the text of `error_message` hidden. It can't recognise that text under another name, so
don't rename or aggregate `error_message` in your own ops models.

Choosing the tier is a human decision; changes to `configs/pipelines/` deserve code
review (e.g. `CODEOWNERS`). `regimes: [gdpr]` makes `det check` require a
`data_subject: true` field so a person's rows can be located later, and
`retention.raw` (`Nh` / `Nd`, warned at 30d or more): how long raw files are kept
after the extract run is in bronze. DET does not expire raw yet; the setting is
declared now so raw expiry can rely on it. Raw expiry and erasure are proposed in
[gdpr-retention-erasure.md](gdpr-retention-erasure.md) (not implemented).

`det scaffold-dbt` copies both into `_silver__models.yml` for dbt and catalog
tooling: model `config.meta.det_classification` (`tier`, `regimes`) and, on every
tagged output column (flattened, coalesced, renamed, relation children),
`config.meta.det_pii` (`category`, plus `data_subject: true` where tagged). The
bronze table in `sources.yml` gets the same: a column holding tagged nested fields
(`customer.id`) lists them under `det_pii.fields`. Existing entries only pick it up
with `--force`. MCP `query_analytics` uses the same
column mapping, so stg `rename` / `coalesce` outputs of a tagged field are masked too.

`det sample -p … [--layer bronze]` prints rows **unmasked** for a
person. It needs an interactive terminal and the pipeline id typed back, and the
project's Cursor hook (`.cursor/hooks/det-block-unmasked-sample.sh`) denies agent
runs of it. The hook only reads the command text, so a command that merely mentions
the call (a commit message with it in backticks, a heredoc that writes it) is also
denied; edit those files with the editor instead. Without `python3` the hook uses a
coarser bash match that denies any mention of the CLI command.

That is friction against **accidental** exposure, not a boundary. An agent shell
running as your OS user with your lake credentials can still read `raw/…/data/`
directly. To remove that direct path, split who can read the lake:

| Lake | Setup |
| --- | --- |
| `gs://` / `s3://` | MCP server runs with a service account that can read the lake; developer (and agent) shells have no lake credentials. Operators use their own credentials for `det sample`. |
| Local path | MCP server runs as a separate OS user (container or service) that owns the lake directory; your login user has no read access. |

Then MCP is the only data path an agent has. Masking is still an accidental-exposure
guard, not access control: `query_analytics` masks by result column name, so an
alias or expression over a tagged column (`select email as x …`) returns the value.
Treat MCP access to analytics as access to the data.

---

## Profiles

Both profiles use **lake layout 2** only.

| | Minimal | Fleet |
| --- | --- | --- |
| **Lake layout** | **2**: `DET_LAKE_PATH` derives `{path}/raw`, `{path}/bronze`, ops=`{path}` | **2**: same derive, **or** explicit `DET_LAKE_PATH_{RAW,BRONZE,OPS}` multi-bucket |
| **Bronze** | Iceberg (recommended) or JSONL (`filesystem`) | Iceberg; optional REST/Glue catalog |
| **Leases** | Lake locks on | Lake locks; Postgres lock backend optional |
| **Analytics** | Local DuckDB | DuckDB and/or BigQuery (`DET_DBT_TARGET`) |
| **Catch-up** | Unused | Mode A lookback and/or BQ heal (ops local / `s3://` / `gs://`) ([silver-catchup.md](silver-catchup.md)) |
| **Orchestration** | CLI | Airflow Compose, ops dbt (`tag:ops`), optional Cube |

### Try-it (layout 2 derived)

```bash
uv sync --extra iceberg --extra examples
export DET_DISCOVER_EXAMPLES=1
export DET_LAKE_PATH="$PWD/data/lake"   # stamps lake_layout: 2
uv run det run -p noaa.storm_events -s 2026-08-06
```
