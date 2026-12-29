"""Mask ``x-det-pii`` tagged values in MCP outputs.

Guards against *accidental* exposure to agents (``select *``, row samples). It is
not access control: SQL aliases or expressions over a tagged column are not traced.

What is shown follows the pipeline's ``classification.tier`` (``mask_policy``).
Tagged fields are always ``[redacted:<category>]``. Unclassified pipelines and
``restricted`` ones show every value as its shape (``aaa@aaa.aa``, ``9999``), so
agents can design a schema without seeing data. ``public`` / ``internal`` show
values, but any matching an email / phone / card / IPv4 pattern is
``[redacted:suspected]``.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from det.runtime.coerce import CoerceError
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.ids import dbt_model_slug, parse_canonical_id
from det.runtime.masking import (
    _SOFT,
    _has_tagged_below,
    _is_meta,
    _json_container,
    _tagged,
    mask,
    mask_policy,
    suspect,
    touches_pii,
)
from det.runtime.pipelines import discover_pipeline_files
from det.scaffold.pii_columns import model_pii_columns
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import (
    RESTRICTED,
    SUSPECTED,
    UNREVIEWED,
    FieldPath,
    iter_props,
    rank,
)

MAP_KEY = "\x00map"  # field_paths marker: any key under the map path is declared

# jsonschema validators whose messages name keys, never instance values. Keys are
# shown like in samples (unexpected keys are how drift is debugged).
_KEY_ONLY_VALIDATORS = frozenset(
    {
        "required",
        "dependentRequired",
        "additionalProperties",
        "unevaluatedProperties",
        "propertyNames",
    }
)


def field_paths(schema: dict[str, Any]) -> dict[FieldPath, bool]:
    """Every declared property path in *schema* → whether it is an object/array.

    Values at other paths are unreviewed. Containers may arrive as JSON text (DuckDB
    bronze), so they are decoded to check what is inside.
    """
    out: dict[FieldPath, bool] = {}
    for path, prop in [((), schema), *iter_props(schema)]:
        if path:
            out[path] = out.get(path, False) or _is_container(prop)
        # Map values (``additionalProperties`` / ``patternProperties`` schemas) are
        # declared by the schema: ``(*path, MAP_KEY)`` matches any key there.
        # shortcut: properties nested inside map values stay undeclared; walk them if needed.
        maps = [prop.get("additionalProperties"), *(prop.get("patternProperties") or {}).values()]
        for sub in maps:
            if isinstance(sub, dict):
                key = (*path, MAP_KEY)
                out[key] = out.get(key, False) or _is_container(sub)
    return out


def _is_container(prop: dict[str, Any]) -> bool:
    types = prop.get("type")
    types = {types} if isinstance(types, str) else set(types or [])
    return bool(types & {"object", "array"}) or "properties" in prop or "items" in prop


def _declared(known: dict[FieldPath, bool], path: FieldPath) -> bool | None:
    """Container flag if *path* is declared (directly or as a map value), else None."""
    if path in known:
        return known[path]
    if path and (*path[:-1], MAP_KEY) in known:
        return known[(*path[:-1], MAP_KEY)]
    return None


def redact(
    value: Any,
    paths: dict[FieldPath, str],
    *,
    known: dict[FieldPath, bool] | None = None,
    key_fn: Callable[[str], str] = str,
    path: FieldPath = (),
    meta: bool = False,
    undeclared: set[FieldPath] | None = None,
    suspected: set[FieldPath] | None = None,
) -> Any:
    """Copy of *value* with tagged paths masked. *key_fn* maps wire keys to schema names.

    Keys are shown as the source sends them: a name or email used as a map key is
    the operator's due diligence on the source. With *known* (``field_paths``),
    values at undeclared paths (drift, free-form objects) were never reviewed and
    are shown as their shape (outermost such paths are added to *undeclared*).
    *meta* (bronze rows DET wrote) keeps top-level DET meta columns readable.
    Leaf values masked by the pattern scan are added to *suspected*.
    """
    if not paths and known is None:
        return value
    cat = _tagged(paths, path, meta=meta) if path else None
    if cat and cat not in _SOFT:
        return mask(value, cat)
    declared = _declared(known, path) if known is not None and path else None
    if (
        path
        and known is not None
        and declared is None
        and cat != SUSPECTED
        and not (meta and _is_meta(path))
    ):
        if cat is None and undeclared is not None:
            undeclared.add(path)
        cat = UNREVIEWED
    kw: dict[str, Any] = {
        "known": known,
        "key_fn": key_fn,
        "meta": meta,
        "undeclared": undeclared,
        "suspected": suspected,
    }
    if isinstance(value, dict):
        return {k: redact(v, paths, **kw, path=(*path, key_fn(str(k)))) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, paths, **kw, path=path) for v in value]
    if isinstance(value, str) and path:
        sensitive = bool(cat) or _has_tagged_below(paths, path)
        if sensitive or declared:
            # JSON-encoded nested column (DuckDB / Postgres bronze).
            parsed = _json_container(value)
            if parsed is not None:
                return json.dumps(redact(parsed, paths, **kw, path=path))
            if sensitive and cat != SUSPECTED:
                return mask(value, cat or "pii")
            if cat == SUSPECTED and _has_tagged_below(paths, path):
                return mask(value, "pii")
    if not cat:
        # Tagged fields inside a group: a plain value in its place may be one of them.
        inside = path and value is not None and _has_tagged_below(paths, path)
        return mask(value, "pii") if inside else value
    masked = mask(value, cat)
    if cat == SUSPECTED and masked is not value and suspected is not None:
        suspected.add(path)
    return masked


def redact_rows(
    rows: list[dict[str, Any]], paths: dict[FieldPath, str], **kw: Any
) -> list[dict[str, Any]]:
    """Mask ``row["data"]`` for MCP sample payloads (``{"index", "data", …}``)."""
    if not paths and kw.get("known") is None:
        return rows
    return [{**r, "data": redact(r.get("data"), paths, **kw)} if "data" in r else r for r in rows]


def redact_schema_error(
    err: dict[str, Any],
    paths: dict[FieldPath, str],
    validator: str,
    *,
    known: dict[FieldPath, bool] | None = None,
    instance: Any = None,
) -> dict[str, Any]:
    """Mask a jsonschema message that could quote a tagged or unreviewed value.

    With *known*, errors at undeclared paths, and errors whose instance is an
    object/array (``anyOf`` / ``type`` messages print the whole instance, undeclared
    parts included), are masked as ``unreviewed``.
    """
    if validator in _KEY_ONLY_VALIDATORS:
        return err
    cat = touches_pii(paths, err.get("path") or [])
    if cat == SUSPECTED:
        cat = SUSPECTED if suspect(instance) else None
    elif not cat and known is not None:
        parts = tuple(str(p) for p in err.get("path") or [] if not isinstance(p, int))
        if (parts and _declared(known, parts) is None) or isinstance(instance, (dict, list)):
            cat = UNREVIEWED
    if not cat:
        return err
    return {**err, "message": f"{validator} failed (value redacted: {cat})"}


def redact_coerce_error(exc: CoerceError, paths: dict[FieldPath, str]) -> str:
    """Message for *exc*, value masked when its structured ``path`` touches a tag.

    The message's dotted field text is never parsed: identity-named fields may
    contain ``.``, ``:`` or ``[0]``. An empty path (no record context) with any
    policy is masked.
    """
    message = str(exc)
    if not paths:
        return message
    cat = touches_pii(paths, exc.path)
    if cat == SUSPECTED and not suspect(exc.value):
        return message
    if not cat:
        return message
    field = "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in exc.path).lstrip(".")
    return f"{field or '<value>'}: coerce failed (value redacted: {cat})"


def pii_meta(
    paths: dict[FieldPath, str],
    undeclared: Iterable[FieldPath] = (),
    suspected: Iterable[FieldPath] = (),
) -> dict[str, Any]:
    """What was masked (field names, never values) for MCP payloads."""
    out: dict[str, Any] = {}
    hits = sorted({".".join(p) for p in suspected})
    if hits:
        out["pii_suspected"] = hits
        out["pii_suspected_note"] = (
            "values matching personal-data patterns (email / phone / card / IPv4) in a "
            "public or internal source. Check the source; tag the field with x-det-pii "
            "and raise classification.tier if it is personal data."
        )
    shaped = sorted({".".join(p) for p in undeclared})
    if shaped:
        out["pii_undeclared"] = shaped
        out["pii_undeclared_note"] = (
            "fields the schema does not declare are shown as shapes (unreviewed); "
            "declare them in the schema (tag with x-det-pii if personal) to see values."
        )
    named = sorted(".".join(p) for p in paths if p)
    if named:
        out["pii_redacted"] = named
    if paths.get(()) == UNREVIEWED:
        out["pii_review"] = (
            "pipeline not classified (no classification.tier in its YAML): values shown "
            "as shapes only. Tag personal-data fields with x-det-pii, then set "
            "classification.tier (public | internal | confidential | restricted)."
        )
    elif paths.get(()) == RESTRICTED:
        out["pii_review"] = (
            "restricted pipeline: values shown as shapes only. Ask the user to run "
            "the operator sample CLI for values."
        )
    return out


def analytics_pii_columns(root: Path) -> dict[str, dict[str, str]]:
    """``silver_<provider>.stg_/silver_<slug>`` → tagged column names, for every pipeline.

    Keyed by schema too: a gold table named like a DET model is not that model.

    Raises if any pipeline or schema fails to load: an unreadable policy must not unmask.
    """
    out: dict[str, dict[str, str]] = {}
    for pipe_path in discover_pipeline_files(root):
        config = load_pipeline_config(pipe_path)
        schema = load_json_schema(resolve_path(root, config.schema_path))
        paths = mask_policy(schema, config.classification)
        slug = dbt_model_slug(config.name)
        schema_name = f"silver_{parse_canonical_id(config.name)[0]}"
        for name_parts, cols in model_pii_columns(paths, config.dbt.stg).items():
            model_slug = "__".join((slug, *name_parts))
            for prefix in ("stg_", "silver_"):
                out[f"{schema_name}.{prefix}{model_slug}".lower()] = cols
    return out


def query_pii_columns(tables: set[str], policy: dict[str, dict[str, str]]) -> dict[str, str]:
    """Tagged columns for a query's tables; any non-DET table (gold, hand-written) gets
    every tagged column, since its lineage is unknown."""
    if not tables or any(t not in policy for t in tables):
        tables = set(policy)
    cols: dict[str, str] = {}
    for t in sorted(tables):
        for name, cat in policy[t].items():
            if rank(cat) > rank(cols.get(name)):
                cols[name] = cat
    return cols
