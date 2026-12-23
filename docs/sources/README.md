# Source API docs

Put the docs for a source's API under `docs/sources/<provider>/`, where
`<provider>` is the first part of the pipeline id (`acme` for `acme.orders`). One
folder serves every dataset of that provider. MCP `describe_pipeline` lists the
files as `api_docs`, and agents read them before drafting a plugin or probing the
API with `api_probe_dry_run`.

Any of these work:

- `README.md`: the docs URL plus the facts below, in your own words.
- `openapi.yaml` / `openapi.json`: the vendor's spec.
- Saved pages exported to markdown.

Worth writing down, since agents otherwise guess:

- Base URL (and a staging URL if there is one).
- Auth scheme and the secret **name** to use (`ACME_API_TOKEN`), never a value.
  DET plugins send `Authorization: Bearer <token>`; note any other scheme.
- Endpoints per dataset, and where the records sit in the response
  (`record_path`, e.g. `data.orders`).
- Pagination (next link, cursor, page number) and page size limits.
- How to ask for a time window (query params, their format and timezone).
- Rate limits and retry headers.
- Fields that hold personal data, for the PII review.

Never put tokens, keys, cookies or real customer records in this folder: it is
committed and agents read it.

## JSON REST APIs without plugin code

When the API is JSON over https with a bearer token (or public), these facts map
straight onto `det init-source --rest`:

```bash
det init-source -n acme.orders --rest \
  --base-url https://api.acme.dev --path /v1/orders \
  --auth-env ACME_API_TOKEN --record-path data.orders --paginator header_link \
  --param per_page=100 --tier internal --dry-run
```

It writes a stub plugin subclassing `det.sources.rest.RestApiSource` and puts the
request in the pipeline YAML `source.overrides`. MCP `api_probe_dry_run` with no
`path` replays that request and returns `suggested_overrides` (`record_path`,
`paginator`) from the live response.

Then either step through (extract, schema, load, scaffold-dbt, dbt, each previewed
and approved) or preview everything at once with MCP `onboard_dry_run` and run it
under one approval with `det onboard -p acme.orders -s <date> --pii none`. Check
progress at any point with `det status -p acme.orders` (MCP `onboarding_status`).

### Recorded responses (testing without a credential)

`det extract`, `det run`, and `det onboard` take `--record DIR` or `--replay DIR`
(not both; `RestApiSource` pipelines only, anything else fails with
`replay_unsupported`).

```bash
det extract -p acme.orders -s 2026-01-01 --record fixtures   # live; saves responses
det extract -p acme.orders -s 2026-01-01 --replay fixtures   # offline; no secret needed
```

`--record` saves every response under `DIR/<pipeline>/` (`index.json` plus one
JSON body per page) while the extract runs normally. Before anything is written:

- the credential is replaced with `[redacted:secret]` in URLs, headers, and bodies;
- records at `record_path` have schema `x-det-pii` paths redacted and string values
  matching a personal-data pattern (email, phone, card, IPv4) replaced with
  `[redacted:suspected]` — numbers keep their type;
- cookies, auth headers, and transfer/encoding headers are dropped, and a non-JSON
  body is not kept (`body_dropped`).

The envelope around the records (cursors, totals, `Link`) keeps its structure so
pagination replays; only its string values matching a personal-data pattern are
redacted. Request URLs are not masked (replay matches on them), so a query
parameter carrying personal data is saved as-is. Masking uses the schema as it is
at record time, so an `onboard --record` against a placeholder schema only gets the
pattern scan; re-record once the schema is tagged. Review fixtures before
committing or sharing them.

A recording is written to `DIR/<pipeline>.recording/` and only replaces the
previous fixtures when the extract succeeds, so a failed re-record keeps the old set.

`--replay` serves the saved responses back by request (method + URL, query order
ignored) and never opens a connection. A request with no recording fails with
`replay_miss`; changing the interval, params, or paginator means re-recording.
Fixtures are treated as untrusted: an index entry with a malformed status or
headers, or a body that is not a `NNN.json` name beside `index.json`, fails with
`fixture_invalid`. Both flags are bound into approvals and stamped on the raw
manifest as `rest_fixtures` (`mode`, and `dir` as passed, e.g. `fixtures/acme.orders`).
There is deliberately no environment variable, so scheduled runs can't pick replay
up from their environment.
