"""Shared pieces of the bundled onboarding run (``onboard_dry_run`` / ``det onboard``).

The chain is extract → schema → load → scaffold-dbt → dbt build. Schema drafting
uses the same genson inference as ``schema_from_sample_dry_run``; the PII mode is
decided once, up front, by the person approving the bundle.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from det.plugins import load_plugins
from det.runtime.config import PipelineConfig, resolve_path
from det.runtime.ids import dbt_model_slug
from det.runtime.manifest import LakePath, read_manifest
from det.runtime.naming import apply_naming
from det.runtime.registry import get_source
from det.scaffold.flatten import flattened_roots, plan_flatten
from det.sources.base import Interval, merge_source_config
from det.sources.http_json import stop_at_page_cap
from det.sources.rest import RestApiSource
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import PII_KEY, iter_props, suggest_pii

PiiMode = Literal["none", "suggested"]
PII_MODES: tuple[PiiMode, ...] = ("none", "suggested")
# init-pipeline's placeholder schema; a drafted contract replaces it.
STUB_SCHEMA_DESCRIPTION = "Bronze contract stub"
DRAFTED_SCHEMA_MARK = "(drafted by det onboard)"


@dataclass(frozen=True)
class SchemaDraft:
    schema: dict[str, Any]
    warnings: list[str]
    # Detector suggestions (path, category, reason; never values), applied or not.
    pii: list[dict[str, Any]]
    rows: int


def schema_is_placeholder(config: PipelineConfig, root: Path) -> bool:
    """True when the pipeline's schema is missing or still the init stub."""
    path = resolve_path(root, config.schema_path)
    if not path.is_file():
        return True
    return STUB_SCHEMA_DESCRIPTION in str(load_json_schema(path).get("description") or "")


def models_predate_draft(config: PipelineConfig, root: Path) -> bool:
    """True when an onboard-drafted schema is newer than an existing stg/silver model.

    Those models were rendered from the stub, so scaffold-dbt must overwrite them.
    """
    path = resolve_path(root, config.schema_path)
    if not path.is_file():
        return False
    if DRAFTED_SCHEMA_MARK not in str(load_json_schema(path).get("description") or ""):
        return False
    drafted_at = path.stat().st_mtime
    return any(m.is_file() and m.stat().st_mtime < drafted_at for m in _model_paths(config, root))


def mark_models_stale(config: PipelineConfig, root: Path) -> None:
    """Backdate stg/silver models below the schema so ``models_predate_draft`` stays true.

    For a scaffold-dbt that failed after writing the SQL but before its YAML entries.
    """
    drafted_at = resolve_path(root, config.schema_path).stat().st_mtime - 1
    for model in _model_paths(config, root):
        if model.is_file():
            os.utime(model, (drafted_at, drafted_at))


def _model_paths(config: PipelineConfig, root: Path) -> list[Path]:
    slug = dbt_model_slug(config.name)
    return [root / "dbt" / "models" / "silver" / f"{p}_{slug}.sql" for p in ("stg", "silver")]


def preview_records(
    config: PipelineConfig, root: Path, interval: Interval, *, max_pages: int = 1
) -> list[dict[str, Any]]:
    """Run the plugin's extract into a temp dir and parse it back.

    REST plugins fetch one page without following the paginator. Plugins that page
    through ``paginate_capped`` stop at ``max_pages`` instead of raising; others see
    ``max_pages`` only if they read it. Nothing lands in the lake; the temp dir is
    removed before returning.
    """
    load_plugins()
    source = get_source(config.source.type, project_root=root)
    effective = merge_source_config(
        source.defaults(), {**config.source.overrides, "max_pages": max_pages}
    )
    if isinstance(source, RestApiSource):
        effective["paginator"] = "single_page"
    with tempfile.TemporaryDirectory(prefix="det-onboard-") as tmp, stop_at_page_cap():
        part = Path(tmp)
        arts = source.extract_to_raw(config=effective, interval=interval, data_dir=part / "data")
        rows = source.records_from_raw(
            config=effective, raw_dir=part, manifest={"artifacts": arts}
        )
        return [dict(r.data) for r in rows]


def records_from_run(
    config: PipelineConfig, root: Path, raw_dir: LakePath
) -> list[dict[str, Any]]:
    """Parse every row of one landed raw run (the same rows load will coerce)."""
    load_plugins()
    source = get_source(config.source.type, project_root=root)
    effective = merge_source_config(source.defaults(), config.source.overrides)
    rows = source.records_from_raw(
        config=effective, raw_dir=raw_dir, manifest=dict(read_manifest(raw_dir))
    )
    return [dict(r.data) for r in rows]


def draft_schema(
    config: PipelineConfig, records: Iterable[dict[str, Any]], *, pii: PiiMode
) -> SchemaDraft:
    """Infer the bronze schema from source rows (named like bronze) and apply *pii*.

    ``none`` drops every tag; ``suggested`` keeps the detector's tags as confirmed.
    """
    from det.mcp.generate import infer_schema_from_records  # noqa: PLC0415

    named = [apply_naming(r, config.bronze.naming) for r in records]
    if not named:
        raise ValueError("no records to draft a schema from")
    inferred = infer_schema_from_records(named, title=config.canonical_id.replace(".", "_"))
    schema = inferred.schema
    tags = suggest_pii(schema, named)
    for _path, node in list(iter_props(schema)):
        tag = node.get(PII_KEY)
        if not isinstance(tag, dict):
            continue
        if pii == "none":
            del node[PII_KEY]
        else:
            node[PII_KEY] = {"category": tag["category"]}
    schema["description"] = f"{config.name} bronze contract {DRAFTED_SCHEMA_MARK}."
    return SchemaDraft(
        schema=schema,
        warnings=list(inferred.warnings),
        pii=tags,
        rows=len(named),
    )


def dbt_plan(config: PipelineConfig, schema: dict[str, Any], root: Path) -> dict[str, Any]:
    """Files scaffold-dbt would add and how nested objects flatten (no SQL rendered)."""
    slug = dbt_model_slug(config.name)
    models = root / "dbt" / "models" / "silver"
    files = [f"stg_{slug}.sql", f"silver_{slug}.sql"]
    leaves = plan_flatten(schema, config.dbt.stg.flatten)
    props = schema.get("properties") or {}
    return {
        "models": [
            {"path": f"dbt/models/silver/{f}", "exists": (models / f).is_file()} for f in files
        ],
        "yaml": ["dbt/models/silver/sources.yml", "dbt/models/silver/_silver__models.yml"],
        "top_level_fields": len(props),
        "flattened_objects": sorted(flattened_roots(leaves)),
        "flattened_columns": len(leaves),
    }
