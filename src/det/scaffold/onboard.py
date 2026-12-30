"""Shared pieces of the bundled onboarding run (``onboard_dry_run`` / ``det onboard``).

The chain is extract → schema → load → scaffold-dbt → dbt build. Schema drafting
uses the same genson inference as ``schema_from_sample_dry_run``; the PII mode is
decided once, up front, by the person approving the bundle.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path
from typing import Any, Literal

from det.errors import DetError, error_code, error_details
from det.logging import get_logger
from det.plugins import load_plugins
from det.runtime.config import PipelineConfig, load_pipeline, resolve_path
from det.runtime.dbt_runner import DbtNotInstalledError, analytics_exclude, run_dbt
from det.runtime.ids import dbt_model_slug
from det.runtime.lease import LeaseHeldError
from det.runtime.manifest import LakePath, read_manifest
from det.runtime.naming import apply_naming
from det.runtime.registry import get_source
from det.runtime.runner import ExtractResult, PipelineRunner, RunResult
from det.runtime.settings import DetSettings, use_settings
from det.scaffold.dbt import scaffold_dbt
from det.scaffold.flatten import flattened_roots, plan_flatten
from det.sources.base import Interval, merge_source_config
from det.sources.http_json import stop_at_page_cap
from det.sources.rest import RestApiSource
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import PII_KEY, apply_marks, iter_props, pii_paths, suggest_pii

logger = get_logger(__name__)

PiiMode = Literal["none", "suggested"]
PII_MODES: tuple[PiiMode, ...] = ("none", "suggested")


class EmptyResponseError(DetError, ValueError):
    """The source returned no records for the requested window."""

    code = "empty_response"


# init-pipeline's placeholder schema; a drafted contract replaces it.
STUB_SCHEMA_DESCRIPTION = "Bronze contract stub"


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


def scaffold_pending_path(config: PipelineConfig, root: Path) -> Path:
    """Marker: dbt models/YAML still reflect the stub, not the drafted schema.

    Written before the drafted schema, removed only after scaffold-dbt succeeds, so a
    crash or kill anywhere in between still forces regeneration on the next run.
    """
    return root / ".det" / "onboard" / f"{config.name}.scaffold-pending"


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
        rows = source.records_from_raw(config=effective, raw_dir=part, manifest={"artifacts": arts})
        return [dict(r.data) for r in rows]


def records_from_run(config: PipelineConfig, root: Path, raw_dir: LakePath) -> list[dict[str, Any]]:
    """Parse every row of one landed raw run (the same rows load will coerce)."""
    return [record for page in pages_from_run(config, root, raw_dir) for record in page]


def pages_from_run(
    config: PipelineConfig, root: Path, raw_dir: LakePath
) -> list[list[dict[str, Any]]]:
    """``records_from_run``, by the raw file they are in. Files without any are left out."""
    load_plugins()
    source = get_source(config.source.type, project_root=root)
    effective = merge_source_config(source.defaults(), config.source.overrides)
    rows = source.records_from_raw(
        config=effective, raw_dir=raw_dir, manifest=dict(read_manifest(raw_dir))
    )
    return [[dict(r.data) for r in page] for _, page in groupby(rows, key=lambda r: r.filename)]


def draft_schema(
    config: PipelineConfig,
    records: Iterable[dict[str, Any]],
    *,
    pii: PiiMode,
    marks: Mapping[tuple[str, ...], bool] | None = None,
    free_text: bool = False,
) -> SchemaDraft:
    """Infer the bronze schema from source rows (named like bronze) and apply *pii*.

    ``none`` drops every tag; ``suggested`` keeps the detector's tags as confirmed.
    *marks* are a person's corrections to those (``apply_marks``). *free_text* tags writing too.
    """
    from det.mcp.generate import infer_schema_from_records  # noqa: PLC0415

    named = [apply_naming(r, config.bronze.naming) for r in records]
    if not named:
        raise EmptyResponseError(
            "no records to draft a schema from", details={"pipeline": config.name}
        )
    inferred = infer_schema_from_records(named, title=config.canonical_id.replace(".", "_"))
    schema = inferred.schema
    tags = suggest_pii(schema, named, free_text=free_text)
    for _path, node in list(iter_props(schema)):
        tag = node.get(PII_KEY)
        if not isinstance(tag, dict):
            continue
        if pii == "none":
            del node[PII_KEY]
        else:
            node[PII_KEY] = {"category": tag["category"]}
    if marks:
        apply_marks(schema, marks)
        reasons = {tag["path"]: tag["reason"] for tag in tags}
        tags = [
            {"path": name, "category": category, "reason": reasons.get(name, "marked")}
            for name, category in ((".".join(p), c) for p, c in pii_paths(schema).items())
        ]
    schema["description"] = f"{config.name} bronze contract (drafted by det onboard)."
    return SchemaDraft(
        schema=schema,
        warnings=list(inferred.warnings),
        pii=tags,
        rows=len(named),
    )


ONBOARD_STEPS: tuple[str, ...] = ("extract", "schema", "load", "scaffold-dbt", "dbt build")

# on_step(number, total, name, detail) after each step succeeds.
OnStep = Callable[[int, int, str, str], None]


class OnboardStepError(DetError):
    """An onboarding step failed; ``step`` names it.

    ``code`` is set only for failures this module detects itself, so
    ``error_code`` otherwise reports the cause's code (e.g. ``naming_collision``).
    """

    def __init__(
        self,
        step: str,
        message: str,
        *,
        code: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, details=details)
        self.step = step

    def __reduce__(self) -> tuple[Any, ...]:
        # __cause__ is not pickled; keep the code/details it supplied.
        state = {**self.__dict__, "code": error_code(self), "details": error_details(self)}
        return (type(self), (self.step, *self.args), state)


@dataclass(frozen=True)
class OnboardResult:
    extract: ExtractResult
    load: RunResult
    schema_drafted: bool
    scaffolded: list[str]
    # Of the new run and any ``earlier`` ones.
    total_rows: int = 0


def _display(path: Path, root: Path) -> str:
    return str(path.relative_to(root)) if path.is_relative_to(root) else str(path)


def _write_drafted_schema(
    config: PipelineConfig,
    root: Path,
    settings: DetSettings,
    raw_dir: LakePath,
    pii: PiiMode,
    earlier: Iterable[LakePath] = (),
    marks: Mapping[tuple[str, ...], bool] | None = None,
    free_text: bool = False,
) -> str:
    try:
        from det.mcp.generate import schema_to_yaml  # noqa: PLC0415
    except ImportError as exc:
        raise OnboardStepError(
            "schema",
            "drafting a schema needs the mcp extra: pip install 'det-elt[mcp]'",
            code="missing_extra",
            details={"extra": "mcp"},
        ) from exc
    with use_settings(settings):
        records = records_from_run(config, root, raw_dir)
    if not records:
        raise OnboardStepError(
            "schema",
            "extract returned no rows, so there is nothing to draft a schema from; "
            "widen the interval or check source.overrides",
            code="empty_response",
        )
    with use_settings(settings):
        before = [r for run in earlier for r in records_from_run(config, root, run)]
    draft = draft_schema(config, [*before, *records], pii=pii, marks=marks, free_text=free_text)
    pending = scaffold_pending_path(config, root)
    pending.parent.mkdir(parents=True, exist_ok=True)
    pending.touch()
    path = resolve_path(root, config.schema_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Same rule as load_json_schema: YAML only for .yaml/.yml, JSON otherwise.
    text = (
        schema_to_yaml(draft.schema)
        if path.suffix in (".yaml", ".yml")
        else json.dumps(draft.schema, indent=2) + "\n"
    )
    path.write_text(text, encoding="utf-8")
    fields = len(draft.schema.get("properties") or {})
    lines = [f"drafted {_display(path, root)} from {draft.rows} rows ({fields} fields)"]
    lines += [f"  warning: {w}" for w in draft.warnings]
    applied = "tagged" if pii == "suggested" else "not tagged (--pii none)"
    lines += [f"  pii: {t['path']} looks like {t['category']}, {applied}" for t in draft.pii]
    return "\n".join(lines)


def run_onboard(
    pipeline: Path | PipelineConfig,
    *,
    project_root: Path,
    settings: DetSettings,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    on_step: OnStep | None = None,
    dbt_profiles_dir: Path | None = None,
    earlier: Sequence[tuple[str, str, str]] | None = None,
    marks: Mapping[tuple[str, ...], bool] | None = None,
    free_text: bool = False,
) -> OnboardResult:
    """Run extract → schema → load → scaffold-dbt → dbt build for one pipeline.

    *pipeline* may be relative to *project_root*. Pass a loaded config to use exactly that
    one throughout: a path is read again by each step. Every step, dbt included, uses
    the lake roots in *settings* (put CLI lake flags there). Writes also go to
    *project_root* (schema, dbt models). The dbt target and analytics database still come from the
    process environment (``DET_DBT_TARGET``, ``DET_ANALYTICS_DUCKDB``, …), and the dbt
    profile from the project unless *dbt_profiles_dir* is given.
    *earlier* names raw runs to use too, as (interval start, interval end, extract run). The
    schema and dbt models are then made again from all of them, even if there are some, and each
    run is loaded. The new run must have records of its own.
    *marks* correct the PII tags of a drafted schema, and *free_text* tags writing in it too
    (``draft_schema``).
    Callers own approval gating: ``det onboard`` claims and consumes its approval
    around this call. Raises ``OnboardStepError`` at the first failing step, with
    the original exception as ``__cause__``. ``on_step`` errors are logged and
    never fail the run.
    """
    root = project_root
    if not isinstance(pipeline, PipelineConfig):
        pipeline = resolve_path(root, str(pipeline))
    total = len(ONBOARD_STEPS)
    step = ONBOARD_STEPS[0]

    def done(detail: str) -> None:
        if on_step is None:
            return
        try:
            on_step(ONBOARD_STEPS.index(step) + 1, total, step, detail)
        except Exception as exc:  # noqa: BLE001 - progress must never fail a landed step
            logger.warning("onboard progress callback failed", step=step, error=repr(exc))

    try:
        runner = PipelineRunner(settings=settings)
        extracted = runner.extract(
            pipeline, interval_start=interval_start, interval_end=interval_end
        )
        done(f"{extracted.artifacts} artifact(s) → {extracted.raw_dir}")

        step = "schema"
        config = load_pipeline(pipeline, project_root=root)
        drafted = earlier is not None or schema_is_placeholder(config, root)
        if drafted:
            old = [runner.raw_dir(config, *run) for run in earlier or ()]
            raw_dir = extracted.raw_dir
            done(_write_drafted_schema(config, root, settings, raw_dir, pii, old, marks, free_text))
        else:
            done(f"kept {config.schema_path}")

        step = "load"
        total_rows = 0
        for start, end, run in earlier or ():
            total_rows += runner.load(
                pipeline, interval_start=start, interval_end=end, extract_run_datetime=run
            ).rows
        loaded = runner.load(
            pipeline,
            interval_start=interval_start,
            interval_end=interval_end,
            extract_run_datetime=extracted.extract_run_datetime,
        )
        done(f"{loaded.rows} row(s) → {loaded.partition_dir}")

        step = "scaffold-dbt"
        config = load_pipeline(pipeline, project_root=root)
        with use_settings(settings):
            pending = scaffold_pending_path(config, root)
            scaffolded = scaffold_dbt(
                config, project_root=root, force=pending.is_file(), warn=False
            )
            pending.unlink(missing_ok=True)
        written = [_display(Path(p), root) for p in scaffolded.written]
        models = [w for w in written if w.endswith(".sql") and "/models/" in f"/{w}"]
        done(", ".join(written) if models else "models already present")

        step = "dbt build"
        try:
            with use_settings(settings):
                result = run_dbt(
                    project_root=root,
                    profiles_dir=dbt_profiles_dir,
                    command="build",
                    exclude=analytics_exclude(None),
                    pipeline=pipeline,
                )
        except DbtNotInstalledError as exc:
            raise OnboardStepError(step, str(exc), code="dbt_not_installed") from exc
        if result.returncode != 0:
            raise OnboardStepError(
                step,
                f"exited {result.returncode} (output above)",
                code="dbt_failed",
                details={"returncode": result.returncode},
            )
        done("ok")
    except OnboardStepError:
        raise
    except LeaseHeldError as exc:
        raise OnboardStepError(step, str(exc)) from exc
    except Exception as exc:
        raise OnboardStepError(step, f"{type(exc).__name__}: {exc}") from exc
    return OnboardResult(
        extract=extracted,
        load=loaded,
        schema_drafted=drafted,
        scaffolded=written,
        total_rows=total_rows + loaded.rows,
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
