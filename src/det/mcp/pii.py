"""Mask ``x-det-pii`` tagged values in MCP outputs.

Guards against *accidental* exposure to agents (``select *``, row samples). It is
not access control: SQL aliases or expressions over a tagged column are not traced.

Schemas without ``x-det-pii-reviewed`` are default-deny: every business value is
shown as its shape (``aaa@aaa.aa``, ``9999``) so agents can design a schema without
seeing data. Tagged fields are always ``[redacted:<category>]``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.ids import dbt_model_slug
from det.runtime.pipelines import discover_pipeline_files
from det.scaffold.flatten import iter_relation_paths, path_parts_to_column
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import FieldPath, is_reviewed, pii_paths

UNREVIEWED = "unreviewed"
ALL_COLUMNS = "*"

# jsonschema validators whose messages name keys, never instance values.
_KEY_ONLY_VALIDATORS = frozenset({"required", "additionalProperties", "dependentRequired"})
_INDEX = re.compile(r"\[\d+\]")
# Field-name-like keys stay visible; anything else (emails, IDs, dates as map keys) is data.
_FIELD_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_ -]{0,63}$")
_COERCE_FIELD = re.compile(r"^(?P<field>.*?): (?:cannot coerce|empty value|boolean is not)")
_SHAPE_MAX = 32


def mask_policy(schema: dict[str, Any]) -> dict[FieldPath, str]:
    """Tagged paths, plus ``() → unreviewed`` (everything) until the schema is reviewed."""
    paths = pii_paths(schema)
    return paths if is_reviewed(schema) else {(): UNREVIEWED, **paths}


def _tagged(paths: dict[FieldPath, str], path: FieldPath) -> str | None:
    """Category if *path* is tagged or sits under a tagged path. ``__*`` meta stays visible."""
    for i in range(len(path), 0, -1):
        cat = paths.get(path[:i])
        if cat:
            return cat
    if path and path[0].startswith("__"):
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


def mask(value: Any, category: str) -> Any:
    if value is None:
        return None
    return shape(value) if category == UNREVIEWED else f"[redacted:{category}]"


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
    key_fn: Callable[[str], str] = str,
    path: FieldPath = (),
) -> Any:
    """Copy of *value* with tagged paths masked. *key_fn* maps wire keys to schema names."""
    if not paths:
        return value
    cat = _tagged(paths, path) if path else None
    if cat and cat != UNREVIEWED:
        return mask(value, cat)
    if isinstance(value, dict):
        out: dict[Any, Any] = {}
        for i, (k, v) in enumerate(value.items()):
            key = str(k)
            shown = key if _FIELD_KEY.match(key) else f"[key#{i}:{_pattern(key)}]"
            out[shown] = redact(v, paths, key_fn=key_fn, path=(*path, key_fn(key)))
        return out
    if isinstance(value, list):
        return [redact(v, paths, key_fn=key_fn, path=path) for v in value]
    if isinstance(value, str) and path and (cat or _has_tagged_below(paths, path)):
        # JSON-encoded nested column (DuckDB / Postgres bronze).
        parsed = _json_container(value)
        if parsed is not None:
            return json.dumps(redact(parsed, paths, key_fn=key_fn, path=path))
        return mask(value, cat or "pii")
    return mask(value, cat) if cat else value


def redact_rows(
    rows: list[dict[str, Any]], paths: dict[FieldPath, str], **kw: Any
) -> list[dict[str, Any]]:
    """Mask ``row["data"]`` for MCP sample payloads (``{"index", "data", …}``)."""
    if not paths:
        return rows
    return [{**r, "data": redact(r.get("data"), paths, **kw)} if "data" in r else r for r in rows]


def touches_pii(paths: dict[FieldPath, str], path: Iterable[Any]) -> str | None:
    """Category if an error at *path* could quote a tagged value (at, under, or above it)."""
    parts = tuple(str(p) for p in path if not isinstance(p, int))
    cat = _tagged(paths, parts) if parts else paths.get(())
    if cat:
        return cat
    return "pii" if _has_tagged_below(paths, parts) else None


def redact_schema_error(
    err: dict[str, Any], paths: dict[FieldPath, str], validator: str
) -> dict[str, Any]:
    if validator in _KEY_ONLY_VALIDATORS:
        return err
    cat = touches_pii(paths, err.get("path") or [])
    if not cat:
        return err
    return {**err, "message": f"{validator} failed (value redacted: {cat})"}


def redact_coerce_message(message: str, paths: dict[FieldPath, str]) -> str:
    """Coerce errors read ``field.path[0].leaf: cannot coerce 'v' …``.

    Field names may contain ``.`` or ``:`` (identity naming), so tagged paths are
    compared as dotted text in both directions; an unparseable message is masked.
    """
    if not paths:
        return message
    m = _COERCE_FIELD.match(message)
    if not m:
        return "coerce failed (value redacted: pii)"
    field = m.group("field")
    text = _INDEX.sub("", field)
    cat: str | None = None
    for p, c in paths.items():
        if not p:
            if not text.startswith("__"):
                cat = cat or c
            continue
        joined = ".".join(p)
        if text == joined or text.startswith(joined + ".") or joined.startswith(text + "."):
            cat = c if cat in (None, UNREVIEWED) else cat
    return f"{field}: coerce failed (value redacted: {cat})" if cat else message


def pii_meta(paths: dict[FieldPath, str]) -> dict[str, Any]:
    """What was masked (field names, never values) for MCP payloads."""
    if not paths:
        return {}
    out: dict[str, Any] = {"pii_redacted": sorted(".".join(p) for p in paths if p)}
    if () in paths:
        out["pii_review"] = (
            "schema not PII-reviewed (no x-det-pii-reviewed): values shown as shapes only. "
            "Tag personal-data fields with x-det-pii, then set x-det-pii-reviewed: true."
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
        if cols.get(ALL_COLUMNS) in (None, UNREVIEWED):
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
    """``stg_/silver_<slug>`` model name → tagged column names, for every pipeline.

    Raises if any pipeline or schema fails to load: an unreadable policy must not unmask.
    """
    out: dict[str, dict[str, str]] = {}
    for pipe_path in discover_pipeline_files(root):
        config = load_pipeline_config(pipe_path)
        paths = mask_policy(load_json_schema(resolve_path(root, config.schema_path)))
        slug = dbt_model_slug(config.name)
        models: list[tuple[str, FieldPath]] = [(slug, ())]
        names_by_slug: dict[str, FieldPath] = {}
        for name_parts, chain, _rel in iter_relation_paths(config.dbt.stg.relations):
            rel_slug = f"{slug}__{'__'.join(name_parts)}"
            models.append((rel_slug, tuple(chain)))
            names_by_slug[rel_slug] = tuple(name_parts)
        for model_slug, chain in models:
            cols = relation_columns(paths, chain, names_by_slug.get(model_slug))
            for prefix in ("stg_", "silver_"):
                out[f"{prefix}{model_slug}"] = cols
    return out


def query_pii_columns(tables: set[str], policy: dict[str, dict[str, str]]) -> dict[str, str]:
    """Tagged columns for a query's tables; any non-DET table (gold, hand-written) gets
    every tagged column, since its lineage is unknown."""
    if not tables or any(t not in policy for t in tables):
        tables = set(policy)
    cols: dict[str, str] = {}
    for t in tables:
        for name, cat in policy[t].items():
            cols.setdefault(name, cat)
    return cols


_DUP_SUFFIX = re.compile(r"^(?P<base>.+)_\d+$")


def column_category(
    col: str, cols: dict[str, str], output_cols: Iterable[str] = ()
) -> str | None:
    """Category for result column *col*. DuckDB renames duplicate ``select *`` outputs
    (``email``, ``email_1``), so a suffixed copy of another output column inherits it."""
    m = _DUP_SUFFIX.match(col)
    if m and m.group("base") in set(output_cols):
        base = column_category(m.group("base"), cols)
        if base:
            return base
    if col in cols:
        return cols[col]
    if col.startswith("__"):
        return None
    for key, cat in cols.items():
        if key.endswith("__*") and col.startswith(key[:-1]):
            return cat
    return cols.get(ALL_COLUMNS)
