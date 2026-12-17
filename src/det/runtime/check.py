"""Deterministic pipeline structure checks (CLI / CI / Cursor hooks).

See docs/contract-triangle.md for how schema YAML, dbt sources, and pipeline
dbt.stg knobs stay aligned (``det check --strict`` catches scaffold drift).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from det.destinations.models import bronze_dataset_dir, raw_dataset_dir
from det.plugins import load_plugins
from det.runtime.approval import require_approvals_enabled
from det.runtime.config import (
    ClassificationConfig,
    PipelineConfig,
    load_pipeline,
    load_pipeline_config,
    resolve_path,
)
from det.runtime.discovery import PluginLoadError
from det.runtime.dlt_hygiene import dlt_hygiene_message, lake_dlt_path_hits
from det.runtime.full_validate import ENV_ALLOW_FULL_VALIDATE, full_validate_allowed
from det.runtime.ids import dbt_model_slug
from det.runtime.lake import (
    ENV_LAKE_PATH_BRONZE,
    ENV_LAKE_PATH_OPS,
    ENV_LAKE_PATH_RAW,
    is_object_lake_spec,
    is_split_lake_configured,
    lake_mode_from_env,
    open_lake,
    resolve_lake_root_specs,
    split_lake_specs_from_settings,
    validate_lake_mode,
)
from det.runtime.pipelines import (
    canonical_id_from_path,
    discover_pipeline_files,
    resolve_pipeline_ref,
    resolve_project_root,
)
from det.runtime.registry import get_source, list_sources
from det.runtime.secrets import looks_like_passwordful_uri, uri_has_userinfo
from det.runtime.settings import DetSettings
from det.runtime.slo import SLO_SEED_RELPATH, slo_seed_is_stale
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import data_subject_paths, pii_paths, suggested_paths, unenforced_pii

Severity = Literal["error", "warning"]

# Keys whose value in YAML is a credential, not a name (auth_env stays legal).
# GDPR erasure deadline is one month.
_GDPR_RAW_RETENTION_MAX_HOURS = 30 * 24
_CREDENTIAL_KEY_NAMES = frozenset(
    {"token", "password", "secret", "api_key", "apikey", "client_secret", "dsn"}
)


@dataclass(frozen=True)
class Finding:
    severity: Severity
    code: str
    pipeline: str
    detail: str
    path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _rel(path: Path, root: Path) -> str:
    try:
        return str(path.resolve().relative_to(root.resolve()))
    except ValueError:
        return str(path.resolve())


def check_pipeline_config(
    config_path: Path,
    *,
    project_root: Path,
) -> list[Finding]:
    """Check one pipeline YAML path. Always returns findings (possibly empty)."""
    root = project_root.resolve()
    findings: list[Finding] = []
    try:
        pipeline_id = canonical_id_from_path(config_path, root)
    except Exception:
        pipeline_id = config_path.stem

    try:
        config = load_pipeline_config(config_path)
    except Exception as exc:
        findings.append(
            Finding(
                severity="error",
                code="invalid_pipeline",
                pipeline=pipeline_id,
                path=_rel(config_path, root),
                detail=f"failed to load pipeline YAML: {exc}",
            )
        )
        return findings

    pipeline_id = config.name
    findings.extend(_retention_findings(config, pipeline_id, _rel(config_path, root)))
    schema_path = resolve_path(root, config.schema_path)
    if not schema_path.is_file():
        findings.append(
            Finding(
                severity="error",
                code="missing_schema",
                pipeline=pipeline_id,
                path=config.schema_path,
                detail=f"schema file not found: {config.schema_path}",
            )
        )
    else:
        try:
            schema = load_json_schema(schema_path)
        except Exception as exc:
            findings.append(
                Finding(
                    severity="error",
                    code="invalid_schema",
                    pipeline=pipeline_id,
                    path=_rel(schema_path, root),
                    detail=f"schema failed to load: {exc}",
                )
            )
            schema = None
        if schema is not None:
            if schema.get("type") != "object":
                findings.append(
                    Finding(
                        severity="error",
                        code="invalid_schema",
                        pipeline=pipeline_id,
                        path=_rel(schema_path, root),
                        detail="schema type must be 'object'",
                    )
                )
            props = schema.get("properties")
            if props is not None and not isinstance(props, dict):
                findings.append(
                    Finding(
                        severity="error",
                        code="invalid_schema",
                        pipeline=pipeline_id,
                        path=_rel(schema_path, root),
                        detail="schema properties must be a mapping when present",
                    )
                )
            findings.extend(
                _pii_findings(
                    schema, config.classification, pipeline_id, _rel(schema_path, root)
                )
            )

    load_plugins()
    sources = set(list_sources(project_root=root))
    if config.source.type not in sources:
        findings.append(
            Finding(
                severity="error",
                code="unknown_source",
                pipeline=pipeline_id,
                path=_rel(config_path, root),
                detail=(
                    f"source.type {config.source.type!r} is not registered; "
                    f"known: {', '.join(sorted(sources)) or '(none)'}"
                ),
            )
        )
    else:
        try:
            get_source(config.source.type, project_root=root)
        except PluginLoadError as exc:
            findings.append(
                Finding(
                    severity="error",
                    code="plugin_load_error",
                    pipeline=pipeline_id,
                    path=_rel(config_path, root),
                    detail=str(exc),
                )
            )

    findings.extend(
        _secret_findings(
            config,
            pipeline_id=pipeline_id,
            config_rel=_rel(config_path, root),
        )
    )
    findings.extend(_dlt_lake_findings(config, project_root=root, pipeline_id=pipeline_id))

    dbt_root = root / "dbt"
    if dbt_root.is_dir():
        slug = dbt_model_slug(config.name)
        silver_dir = dbt_root / "models" / "silver"
        missing: list[str] = []
        for name in (f"stg_{slug}.sql", f"silver_{slug}.sql"):
            if not (silver_dir / name).is_file():
                missing.append(str(Path("dbt/models/silver") / name))
        if missing:
            findings.append(
                Finding(
                    severity="warning",
                    code="missing_dbt_models",
                    pipeline=pipeline_id,
                    path=_rel(silver_dir, root),
                    detail=(
                        "dbt silver models missing (scaffold with "
                        f"`det scaffold-dbt -p {pipeline_id}`): {', '.join(missing)}"
                    ),
                )
            )

    return findings


def _retention_findings(config: PipelineConfig, pipeline_id: str, rel: str) -> list[Finding]:
    """gdpr pipelines keep raw only until it is loaded (erasure can then skip raw)."""
    if config.classification is None or "gdpr" not in config.classification.regimes:
        return []
    if config.retention is None:
        return [
            Finding(
                severity="error",
                code="retention_required",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    "gdpr pipeline needs retention.raw (e.g. retention: {raw: 14d}) so raw "
                    "files expire after loading instead of holding personal data indefinitely"
                ),
            )
        ]
    if _duration_hours(config.retention.raw) >= _GDPR_RAW_RETENTION_MAX_HOURS:
        return [
            Finding(
                severity="warning",
                code="retention_too_long",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    f"retention.raw {config.retention.raw} is at least the one-month GDPR "
                    "erasure deadline; keep it well under 30d"
                ),
            )
        ]
    return []


def _duration_hours(text: str) -> int:
    n, unit = int(text[:-1]), text[-1].lower()
    return n * 24 if unit == "d" else n


def _pii_findings(
    schema: dict[str, Any],
    classification: ClassificationConfig | None,
    pipeline_id: str,
    rel: str,
) -> list[Finding]:
    unenforced = unenforced_pii(schema)
    if unenforced:
        return [
            Finding(
                severity="error",
                code="pii_unenforced",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    "x-det-pii tags in places masking does not follow ($defs/$ref, map "
                    "values, patternProperties); move them onto inline properties: "
                    + ", ".join(unenforced)
                ),
            )
        ]
    unconfirmed = suggested_paths(schema)
    if unconfirmed:
        return [
            Finding(
                severity="error",
                code="pii_unconfirmed",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    "x-det-pii tags still marked suggested (confirm by removing `suggested`, "
                    f"or delete the tag): {', '.join(unconfirmed)}"
                ),
            )
        ]
    if classification is None:
        legacy = " (x-det-pii-reviewed is no longer read)" if "x-det-pii-reviewed" in schema else ""
        return [
            Finding(
                severity="warning",
                code="pii_unclassified",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    "pipeline has no classification.tier: tag personal-data fields with "
                    "x-det-pii, then set classification.tier in the pipeline YAML (MCP shows "
                    f"value shapes only until then){legacy}"
                ),
            )
        ]
    tagged = sorted(".".join(p) for p in pii_paths(schema))
    findings: list[Finding] = []
    if tagged and classification.tier in ("public", "internal"):
        findings.append(
            Finding(
                severity="error",
                code="pii_tier_conflict",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    f"classification.tier {classification.tier} but the schema tags personal "
                    f"data: {', '.join(tagged)}. Use confidential or restricted."
                ),
            )
        )
    if not tagged and classification.tier == "restricted":
        findings.append(
            Finding(
                severity="warning",
                code="pii_restricted_untagged",
                pipeline=pipeline_id,
                path=rel,
                detail="restricted pipeline with no x-det-pii tags; tag its personal-data fields",
            )
        )
    if "gdpr" in classification.regimes and not data_subject_paths(schema):
        findings.append(
            Finding(
                severity="error",
                code="pii_no_data_subject",
                pipeline=pipeline_id,
                path=rel,
                detail=(
                    "gdpr pipeline needs the field identifying the person each row is about "
                    "tagged x-det-pii: {category: direct, data_subject: true}"
                ),
            )
        )
    return findings


def _credential_literals(value: Any, *, prefix: str = "") -> list[str]:
    """Dotted paths of credential-named keys holding a literal string value."""
    hits: list[str] = []
    if isinstance(value, dict):
        for key, val in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            lowered = str(key).lower()
            is_credential = lowered in _CREDENTIAL_KEY_NAMES or lowered.endswith(
                ("_token", "_password", "_secret", "_api_key")
            )
            if is_credential and isinstance(val, str) and val.strip():
                hits.append(path)
                continue
            hits.extend(_credential_literals(val, prefix=path))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            hits.extend(_credential_literals(item, prefix=f"{prefix}[{index}]"))
    return hits


def _dlt_lake_findings(
    config: Any,
    *,
    project_root: Path,
    pipeline_id: str,
) -> list[Finding]:
    """Flag leftover dlt state tables / paths under this pipeline's lake prefixes."""

    findings: list[Finding] = []
    try:
        raw_ds = raw_dataset_dir(config, project_root)
        bronze_ds = bronze_dataset_dir(config, project_root)
    except Exception:
        return findings

    # Object lakes need credentials; check must stay offline for URI shape only.
    if is_object_lake_spec(str(raw_ds)) or is_object_lake_spec(str(bronze_ds)):
        return findings

    try:
        hits = lake_dlt_path_hits(raw_ds, bronze_ds)
    except Exception:
        return findings
    for path_str in hits:
        findings.append(
            Finding(
                severity="error",
                code="dlt_state_on_lake",
                pipeline=pipeline_id,
                path=path_str,
                detail=dlt_hygiene_message(f"found path {path_str}", surface="Lake"),
            )
        )
    return findings


def _secret_findings(
    config: Any,
    *,
    pipeline_id: str,
    config_rel: str,
) -> list[Finding]:
    """Credentials must be names in YAML, never values. Details never echo a value."""
    findings: list[Finding] = []
    dest = config.destination
    connection = (dest.connection or "").strip()

    if dest.type == "postgres" and connection:
        if looks_like_passwordful_uri(connection):
            findings.append(
                Finding(
                    severity="error",
                    code="secret_in_config",
                    pipeline=pipeline_id,
                    path=config_rel,
                    detail=(
                        "destination.connection embeds a password. Export the DSN "
                        "and set destination.connection_env: DET_POSTGRES_DSN"
                    ),
                )
            )
        else:
            findings.append(
                Finding(
                    severity="warning",
                    code="secret_in_config",
                    pipeline=pipeline_id,
                    path=config_rel,
                    detail=(
                        "destination.connection holds a DSN in git. Prefer "
                        "destination.connection_env: DET_POSTGRES_DSN"
                    ),
                )
            )

    if uri_has_userinfo(dest.path):
        findings.append(
            Finding(
                severity="error",
                code="secret_in_config",
                pipeline=pipeline_id,
                path=config_rel,
                detail=(
                    "destination.path embeds object-store credentials. Use the "
                    "provider credential chain (env / IAM role) instead"
                ),
            )
        )

    for dotted in _credential_literals(config.source.overrides):
        findings.append(
            Finding(
                severity="error",
                code="secret_in_config",
                pipeline=pipeline_id,
                path=config_rel,
                detail=(
                    f"source.overrides.{dotted} looks like a credential value. "
                    "Declare a name instead (auth_env) and export the secret"
                ),
            )
        )
    return findings


def check_project(
    project_root: Path | str | None = None,
    *,
    pipeline: str | None = None,
) -> list[Finding]:
    """
    Check all pipelines (or one) under the project.

    Errors: load / schema / discovered source; ``slo_seed_stale`` when the ops SLO
    seed does not match pipeline YAML (full-project check only);
    ``lake_mode_mismatch`` when ``DET_LAKE_MODE`` disagrees with the lake URI.
    Warnings: missing dbt stg/silver when ``dbt/`` exists;
    ``lake_cloud_experimental`` when ``DET_LAKE_MODE=cloud``;
    ``approval_recommended_cloud_lake`` when cloud mode and
    ``DET_REQUIRE_APPROVAL`` is unset;
    ``full_validate_gated`` when ``DET_ALLOW_FULL_VALIDATE`` is unset;
    ``iceberg_rest_uri_missing`` / ``iceberg_glue_requires_s3`` when catalog env
    is inconsistent.

    Scaffold SQL drift (``scaffold_sql_stale``) is checked by
    ``det.scaffold.check_dbt.check_project_with_dbt`` (CLI / MCP), not here.
    """
    root = resolve_project_root(project_root)
    load_plugins()
    findings: list[Finding] = []

    if pipeline is not None:
        resolved = resolve_pipeline_ref(pipeline, project_root=root)
        return check_pipeline_config(resolved.path, project_root=root)

    findings.extend(_lake_mode_findings(root))

    paths = discover_pipeline_files(root)
    if not paths:
        findings.append(
            Finding(
                severity="error",
                code="no_pipelines",
                pipeline="*",
                path="configs/pipelines",
                detail="no pipeline YAML files under configs/pipelines/",
            )
        )
        return findings

    for path in paths:
        findings.extend(check_pipeline_config(path, project_root=root))
    findings.extend(_slo_seed_findings(root))
    return findings


def _lake_mode_findings(project_root: Path) -> list[Finding]:
    """Validate DET_LAKE_MODE / Iceberg catalog env against the resolved lake URI."""

    # Optional iceberg extra (factory → catalog → pyiceberg) — keep off ``import det``.
    from det.ingestion.iceberg_catalog_factory import (  # noqa: PLC0415
        ENV_CATALOG,
        ENV_REST_URI,
        catalog_kind_from_env,
    )

    findings: list[Finding] = []
    try:
        mode = lake_mode_from_env()
    except ValueError as exc:
        findings.append(
            Finding(
                severity="error",
                code="lake_mode_invalid",
                pipeline="*",
                path=None,
                detail=str(exc),
            )
        )
        return findings

    settings = DetSettings.from_env(project_root=project_root)
    if is_split_lake_configured(settings):
        raw, bronze, ops = split_lake_specs_from_settings(settings)
        missing = [
            name
            for name, layer in (
                (ENV_LAKE_PATH_RAW, raw),
                (ENV_LAKE_PATH_BRONZE, bronze),
                (ENV_LAKE_PATH_OPS, ops),
            )
            if layer is None
        ]
        if missing:
            findings.append(
                Finding(
                    severity="error",
                    code="lake_split_incomplete",
                    pipeline="*",
                    path=None,
                    detail=(
                        "split lake mode requires all three layer roots "
                        f"(raw, bronze, ops); missing {', '.join(missing)}"
                    ),
                )
            )
            return findings
    try:
        specs = resolve_lake_root_specs(settings, project_root=project_root)
    except ValueError as exc:
        detail = str(exc)
        code = "lake_mode_mismatch" if "DET_LAKE_MODE" in detail else "lake_roots_invalid"
        findings.append(
            Finding(
                severity="error",
                code=code,
                pipeline="*",
                path=None,
                detail=detail,
            )
        )
        return findings

    layer_specs: tuple[str, ...]
    spec = specs.bronze
    layer_specs = (specs.raw, specs.bronze, specs.ops)
    for path in discover_pipeline_files(project_root):
        try:
            cfg = load_pipeline(path, project_root=project_root)
        except Exception:  # noqa: S112 — other check paths report invalid YAML
            continue
        if (cfg.destination.path or "").strip():
            findings.append(
                Finding(
                    severity="warning",
                    code="lake_split_destination_path_ignored",
                    pipeline=cfg.name,
                    path=str(path),
                    detail=(
                        "destination.path is ignored (layout 2 only); use "
                        "DET_LAKE_PATH / derived roots or explicit "
                        "DET_LAKE_PATH_RAW / _BRONZE / _OPS"
                    ),
                )
            )

    for layer in layer_specs:
        try:
            validate_lake_mode(layer, mode)
        except ValueError as exc:
            findings.append(
                Finding(
                    severity="error",
                    code="lake_mode_mismatch",
                    pipeline="*",
                    path=layer,
                    detail=str(exc),
                )
            )
            return findings

    try:
        kind = catalog_kind_from_env()
    except ValueError as exc:
        findings.append(
            Finding(
                severity="error",
                code="iceberg_catalog_invalid",
                pipeline="*",
                path=ENV_CATALOG,
                detail=str(exc),
            )
        )
        return findings

    if kind == "rest":
        uri = (os.environ.get(ENV_REST_URI) or "").strip()
        if not uri:
            findings.append(
                Finding(
                    severity="error",
                    code="iceberg_rest_uri_missing",
                    pipeline="*",
                    path=ENV_REST_URI,
                    detail=(
                        f"{ENV_CATALOG}=rest requires {ENV_REST_URI} "
                        "(Iceberg REST catalog endpoint)"
                    ),
                )
            )
    elif kind == "glue":
        findings.extend(_iceberg_glue_lake_findings(project_root))

    if mode == "cloud":
        if kind == "hadoop":
            detail = (
                "DET_LAKE_MODE=cloud with DET_ICEBERG_CATALOG=hadoop (default): "
                "CI covers MinIO/GCS extract→Iceberg→iceberg_scan. Shared "
                "multi-writer lakes still need care; set DET_ICEBERG_CATALOG="
                "rest|glue for a managed metastore (see docs/iceberg-catalog.md)."
            )
        else:
            detail = (
                f"DET_LAKE_MODE=cloud with DET_ICEBERG_CATALOG={kind}: "
                "bronze commits go through a managed Iceberg catalog. "
                "Multi-writer safety is whatever that catalog provides; "
                "DuckDB path iceberg_scan still works when table files stay "
                "under the bronze lake root (see docs/iceberg-catalog.md)."
            )
        findings.append(
            Finding(
                severity="warning",
                code="lake_cloud_experimental",
                pipeline="*",
                path=spec,
                detail=detail,
            )
        )
        if not require_approvals_enabled():
            findings.append(
                Finding(
                    severity="warning",
                    code="approval_recommended_cloud_lake",
                    pipeline="*",
                    path="DET_REQUIRE_APPROVAL",
                    detail=(
                        "DET_LAKE_MODE=cloud without DET_REQUIRE_APPROVAL=1: "
                        "CLI/agent sessions can write without an approved plan. "
                        "Set DET_REQUIRE_APPROVAL=1 for Path B (intent-binding, "
                        "not authorization). Leave unset on the Airflow scheduler."
                    ),
                )
            )
    if not full_validate_allowed(env=os.environ):
        findings.append(
            Finding(
                severity="warning",
                code="full_validate_gated",
                pipeline="*",
                path=ENV_ALLOW_FULL_VALIDATE,
                detail=(
                    "MCP full-partition migrate dry-run (validate_limit=0) is "
                    "disabled until DET_ALLOW_FULL_VALIDATE=1. Use validate_sample "
                    "and migrate_dry_run with validate_limit=1000 first."
                ),
            )
        )
    return findings


def _iceberg_glue_lake_findings(project_root: Path) -> list[Finding]:
    """Glue catalog needs s3:// for each lake URI registration would use."""

    # iceberg_register imports iceberg_catalog (pyiceberg) — keep off ``import det``.
    from det.runtime.iceberg_register import (  # noqa: PLC0415
        _lake_uri_str,
        _require_register_catalog,
    )

    root = project_root.resolve()
    environ = dict(os.environ)
    findings: list[Finding] = []
    checked: set[str] = set()

    def _check(pipeline_id: str, lake_spec: str) -> None:
        key = lake_spec.strip()
        if not key or key in checked:
            return
        checked.add(key)
        if is_object_lake_spec(key) or key.startswith("memory://"):
            lake_uri = key.rstrip("/")
        else:
            try:
                lake = open_lake(lake_spec, root, env=environ)
                lake_uri = _lake_uri_str(lake)
            except ValueError:
                # Mode mismatch etc. — still validate the effective bronze spec.
                lake_uri = key
        try:
            _require_register_catalog(environ, lake_uri)
        except ValueError as exc:
            msg = str(exc)
            if "s3://" not in msg and "glue" not in msg.lower():
                return
            findings.append(
                Finding(
                    severity="error",
                    code="iceberg_glue_requires_s3",
                    pipeline=pipeline_id,
                    path=lake_spec,
                    detail=msg,
                )
            )

    settings = DetSettings.from_env(project_root=root)
    try:
        specs = resolve_lake_root_specs(settings, project_root=root, env=environ)
    except ValueError:
        return findings
    _check("*", specs.bronze)
    return findings


def _slo_seed_findings(root: Path) -> list[Finding]:
    if not slo_seed_is_stale(root):
        return []
    return [
        Finding(
            severity="error",
            code="slo_seed_stale",
            pipeline="*",
            path=str(SLO_SEED_RELPATH),
            detail=(
                "dbt/seeds/ops_slo_expected.csv does not match pipeline YAML slo: "
                "rows. Regenerate with `det scaffold-dbt` (any pipeline; seed is "
                "always rewritten from all pipelines)."
            ),
        )
    ]


def has_errors(findings: Sequence[Finding]) -> bool:
    return any(f.severity == "error" for f in findings)


def has_warnings(findings: Sequence[Finding]) -> bool:
    return any(f.severity == "warning" for f in findings)


def findings_payload(findings: Sequence[Finding]) -> dict[str, Any]:
    """JSON shape for ``det check --json`` and the MCP ``check`` tool."""
    return {
        "ok": not has_errors(findings),
        "error_count": sum(1 for f in findings if f.severity == "error"),
        "warning_count": sum(1 for f in findings if f.severity == "warning"),
        "findings": [f.to_dict() for f in findings],
    }


def format_findings(findings: Sequence[Finding]) -> str:
    if not findings:
        return "OK: no structure findings"
    lines: list[str] = []
    for f in findings:
        loc = f" path={f.path}" if f.path else ""
        lines.append(f"{f.severity.upper()} [{f.code}] {f.pipeline}{loc}: {f.detail}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """``python -m det.runtime.check`` entry (used by Cursor hook)."""

    parser = argparse.ArgumentParser(description="DET pipeline structure check")
    parser.add_argument("--project-root", type=Path, default=None)
    parser.add_argument("--pipeline", default=None)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    findings = check_project(args.project_root, pipeline=args.pipeline)
    if args.json:
        print(json.dumps(findings_payload(findings), indent=2))
    else:
        print(format_findings(findings))

    if has_errors(findings):
        return 1
    if args.strict and has_warnings(findings):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
