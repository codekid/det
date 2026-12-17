"""``x-det-pii`` tagged schema paths → scaffolded dbt column names, per model.

Shared by MCP analytics masking and the scaffolded dbt ``meta``.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from det.runtime.config.dbt import DbtStgConfig
from det.scaffold.adapt_scope import FlatAdapt, compile_relation_adapt, flat_adapt_from_root_stg
from det.scaffold.dbt_sql import _parent_flat_adapt
from det.scaffold.flatten import iter_relation_paths, path_parts_to_column
from det.validation.pii import FieldPath, data_subject_fields, pii_paths, rank

ALL_COLUMNS = "*"
# Exact maps only: the column is known untagged (beats ``*`` / ``name__*`` patterns).
UNTAGGED = ""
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


def relation_columns(
    paths: dict[FieldPath, str],
    chain: FieldPath,
    name_parts: FieldPath | None = None,
    *,
    exact: bool = False,
) -> dict[str, str]:
    """Tagged dbt column names for the model at relation *chain* (``()`` = parent).

    *name_parts* are the relation YAML names (spine columns use them, not schema paths).
    Names are default flatten names; :func:`adapt_columns` applies stg renames.
    Without *exact*, a relation also gets root field names (a same-named item field is
    masked too); with it, only fields the relation actually selects.
    """
    names = name_parts if name_parts is not None else chain
    cols: dict[str, str] = {}

    def set_all(cat: str) -> None:
        if rank(cat) > rank(cols.get(ALL_COLUMNS)):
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
        if not (exact and chain):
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


def column_category(col: str, cols: dict[str, str], *, trust_meta: bool = True) -> str | None:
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


def adapt_columns(cols: dict[str, str], adapt: FlatAdapt, *, exact: bool = False) -> dict[str, str]:
    """*cols* plus the output names stg ``coalesce`` / ``rename`` give tagged columns.

    Without *exact*, renamed-away names keep their tag (conservative masking); with it,
    an output name carries only its own source's tag.
    """
    coalesced = dict(cols)
    for target, sources in adapt.coalesce.items():
        cat = max((column_category(s, cols) for s in sources), key=rank, default=None)
        if cat and rank(cat) > rank(coalesced.get(target)):
            coalesced[target] = cat
    out = dict(coalesced)
    if exact:
        for src in adapt.rename:
            out.pop(src, None)
    # SQL renames each column once (no chains): read every source from one snapshot.
    for src, dst in adapt.rename.items():
        cat = column_category(src, coalesced)
        if exact:
            out[dst] = cat or UNTAGGED
        elif cat and rank(cat) > rank(out.get(dst)):
            out[dst] = cat
    return out


def pii_column_meta(
    names: Iterable[str], tags: dict[str, str], subjects: dict[str, str]
) -> dict[str, dict[str, Any]]:
    """dbt ``det_pii`` meta for each tagged column in *names* (*subjects*: data-subject ids)."""
    out: dict[str, dict[str, Any]] = {}
    for name in names:
        cat = column_category(name, tags)
        if cat:
            out[name] = {"category": cat}
            if column_category(name, subjects):
                out[name]["data_subject"] = True
    return out


def bronze_pii_meta(schema: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """dbt ``det_pii`` meta per bronze column (top-level field).

    A column holding tagged nested fields lists them under ``fields`` (relative dotted
    path → tag), since only part of its value is personal data.
    """
    subjects = data_subject_fields(schema)
    out: dict[str, dict[str, Any]] = {}
    for path, cat in pii_paths(schema).items():
        tag: dict[str, Any] = {"category": cat}
        if any(s[: len(path)] == path for s in subjects):
            tag["data_subject"] = True
        if len(path) == 1:
            out[path[0]] = tag
        else:
            out.setdefault(path[0], {}).setdefault("fields", {})[".".join(path[1:])] = tag
    return out


def model_pii_columns(
    paths: dict[FieldPath, str],
    stg: DbtStgConfig,
    *,
    parent_keys: dict[FieldPath, str] | None = None,
) -> dict[FieldPath, dict[str, str]]:
    """Relation name parts (``()`` = parent model) → tagged output column names.

    Conservative name matching (analytics masking) by default. With *parent_keys*
    (relation name parts → parent key column), exact output lineage for dbt meta.
    """
    exact = parent_keys is not None
    parent = adapt_columns(relation_columns(paths, ()), _parent_flat_adapt(stg), exact=exact)
    out: dict[FieldPath, dict[str, str]] = {(): parent}
    root_adapt = flat_adapt_from_root_stg(
        coalesce=stg.coalesce,
        null_sentinels=stg.null_sentinels,
        map=stg.map,
        rename=stg.rename,
        exclude=stg.exclude,
    )
    for name_parts, chain, rel in iter_relation_paths(stg.relations):
        parts = tuple(name_parts)
        cols = relation_columns(paths, tuple(chain), parts, exact=exact)
        cols = adapt_columns(cols, compile_relation_adapt(rel), exact=exact)
        if parent_keys is not None and parts in parent_keys:
            # The parent key is the one root field a relation selects (root rename applies).
            key = parent_keys[parts]
            cols[root_adapt.rename.get(key, key)] = paths.get((key,), UNTAGGED)
        out[parts] = cols
    return out
