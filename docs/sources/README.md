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
