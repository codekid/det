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
import re
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from det.runtime.coerce import CoerceError
from det.runtime.config import ClassificationConfig, load_pipeline_config, resolve_path
from det.runtime.ids import dbt_model_slug, parse_canonical_id
from det.runtime.pipelines import discover_pipeline_files
from det.scaffold.flatten import iter_relation_paths, path_parts_to_column
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import FieldPath, iter_props, pii_paths, value_pattern

UNREVIEWED = "unreviewed"
RESTRICTED = "restricted"
SUSPECTED = "suspected"
SHAPE_ONLY = frozenset({UNREVIEWED, RESTRICTED})
# Table-wide categories that still look at each value (vs a field tag: mask outright).
_SOFT = SHAPE_ONLY | {SUSPECTED}
ALL_COLUMNS = "*"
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
META_COLUMNS = frozenset(
    {
        "__row_hash",
        "__filename",
        "__extract_run_datetime",
        "__bronze_loaded_at",
        "__interval_start_datetime",
        "__interval_end_datetime",
        "__data_interval_date",
    }
)
# DET-written analytics columns (bronze meta + scaffolded silver audit columns);
# any other ``__*`` column (e.g. hand-written gold) follows the table policy.
TRUSTED_COLUMNS = META_COLUMNS | {"__silver_updated_at", "__silver_processed_at"}
_SHAPE_MAX = 32


def mask_policy(
    schema: dict[str, Any], classification: ClassificationConfig | None
) -> dict[FieldPath, str]:
    """Tagged paths, plus a ``()`` (whole record) category from the pipeline tier.

    ``confidential`` adds none: declared untagged values are shown, undeclared ones
    shaped (via ``field_paths``).
    """
    paths = pii_paths(schema)
    tier = classification.tier if classification else None
    if tier == "confidential":
        return paths
    if tier in ("public", "internal"):
        return {(): SUSPECTED, **paths}
    return {(): RESTRICTED if tier == "restricted" else UNREVIEWED, **paths}


def _rank(cat: str | None) -> int:
    """Strictness when policies merge: field tag > shapes > pattern scan > none."""
    if cat is None:
        return 0
    if cat == SUSPECTED:
        return 1
    return 2 if cat in SHAPE_ONLY else 3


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


def _is_meta(path: FieldPath) -> bool:
    return len(path) == 1 and path[0] in META_COLUMNS


def _tagged(paths: dict[FieldPath, str], path: FieldPath, *, meta: bool = False) -> str | None:
    """Category if *path* is tagged or sits under a tagged path.

    DET meta stays visible only when *meta* (DET-written bronze rows): raw source rows
    may carry their own ``__filename`` etc.
    """
    for i in range(len(path), 0, -1):
        cat = paths.get(path[:i])
        if cat:
            return cat
    if meta and path and _is_meta(path[:1]):
        return None
    return paths.get(())


def _has_tagged_below(paths: dict[FieldPath, str], path: FieldPath) -> bool:
    n = len(path)
    return any(len(p) > n and p[:n] == path for p in paths)


def _pattern(text: str) -> str:
    pattern = re.sub(r"\d", "9", re.sub(r"[^\W\d_]", "a", text))
    if len(pattern) > _SHAPE_MAX:
        pattern = pattern[:_SHAPE_MAX] + f"…(len={len(text)})"
    return pattern


def shape(value: Any) -> str:
    if isinstance(value, bool):
        return "[shape:bool]"
    return f"[shape:{_pattern(str(value))}]"


def suspect(value: Any) -> bool:
    """Whether *value* (or anything inside it, incl. JSON text) matches a PII pattern."""
    if isinstance(value, dict):
        return any(suspect(v) for v in value.values())
    if isinstance(value, list):
        return any(suspect(v) for v in value)
    if isinstance(value, str) and (parsed := _json_container(value)) is not None:
        return suspect(parsed)
    return value_pattern(value) is not None


def mask(value: Any, category: str) -> Any:
    if value is None:
        return None
    if category == SUSPECTED:
        return f"[redacted:{SUSPECTED}]" if suspect(value) else value
    return shape(value) if category in SHAPE_ONLY else f"[redacted:{category}]"


def _json_container(value: str) -> Any:
    try:
        parsed = json.loads(value)
    except ValueError:
        return None
    return parsed if isinstance(parsed, (dict, list)) else None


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
        return value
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


def touches_pii(paths: dict[FieldPath, str], path: Iterable[Any]) -> str | None:
    """Category if an error at *path* could quote a tagged value (at, under, or above it)."""
    parts = tuple(str(p) for p in path if not isinstance(p, int))
    cat = _tagged(paths, parts) if parts else paths.get(())
    if cat and cat not in _SOFT:
        return cat
    # A tagged child beats a table-wide category (the pattern scan would miss names).
    return "pii" if _has_tagged_below(paths, parts) else cat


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


def relation_columns(
    paths: dict[FieldPath, str],
    chain: FieldPath,
    name_parts: FieldPath | None = None,
) -> dict[str, str]:
    """Tagged dbt column names for the model at relation *chain* (``()`` = parent).

    *name_parts* are the relation YAML names (spine columns use them, not schema paths).
    """
    names = name_parts if name_parts is not None else chain
    cols: dict[str, str] = {}

    def set_all(cat: str) -> None:
        if _rank(cat) > _rank(cols.get(ALL_COLUMNS)):
            cols[ALL_COLUMNS] = cat

    for p, cat in paths.items():
        if not p:
            set_all(cat)
            continue
        if chain and chain[: len(p)] == p:  # tag on this relation or an ancestor array
            set_all(cat)
        # Ancestor grain copies: ``{relation names}__{field}``.
        for i in range(len(chain)):
            level = chain[: i + 1]
            if len(p) > len(level) and p[: len(level)] == level:
                cols.setdefault(path_parts_to_column((*names[: i + 1], *p[len(level) :])), cat)
        # Ancestor grain / flattened leaf, every container column embedding it, and
        # (``name__*``) every column flattened out from under it.
        for i in range(1, len(p) + 1):
            cols.setdefault(path_parts_to_column(p[:i]), cat)
        cols.setdefault(path_parts_to_column(p) + "__*", cat)
        if chain and p[: len(chain)] == chain:
            rel = p[len(chain) :]
            for i in range(1, len(rel) + 1):
                cols.setdefault(path_parts_to_column(rel[:i]), cat)
            if rel:
                cols.setdefault(path_parts_to_column(rel) + "__*", cat)
    return cols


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
        models: list[tuple[str, FieldPath]] = [(slug, ())]
        names_by_slug: dict[str, FieldPath] = {}
        for name_parts, chain, _rel in iter_relation_paths(config.dbt.stg.relations):
            rel_slug = f"{slug}__{'__'.join(name_parts)}"
            models.append((rel_slug, tuple(chain)))
            names_by_slug[rel_slug] = tuple(name_parts)
        for model_slug, chain in models:
            cols = relation_columns(paths, chain, names_by_slug.get(model_slug))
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
            if _rank(cat) > _rank(cols.get(name)):
                cols[name] = cat
    return cols


def column_category(
    col: str, cols: dict[str, str], *, trust_meta: bool = True
) -> str | None:
    """Category for result column *col* (its original, un-deduplicated name).

    *trust_meta*: the query reads only DET models, so DET meta names hold DET values.
    """
    if col in cols:
        return cols[col]
    if trust_meta and col in TRUSTED_COLUMNS:
        return None
    for key, cat in cols.items():
        if key.endswith("__*") and col.startswith(key[:-1]):
            return cat
    return cols.get(ALL_COLUMNS)
