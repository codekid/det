"""DET — Data Extract Tool.

Public names are listed in ``__all__`` and follow SemVer. See ``docs/api.md``.
"""

from __future__ import annotations

from det.errors import (
    DetConfigError,
    DetConflictError,
    DetContractError,
    DetError,
    DetNotFoundError,
    DetPluginError,
    error_code,
    error_details,
)
from det.logging import (
    configure_logging,
    drop_secrets,
    get_logger,
    scrub_rendered,
    scrub_secrets,
)
from det.runtime.check import (
    Finding,
    check_pipeline_config,
    check_project,
    findings_payload,
    has_errors,
    has_warnings,
)
from det.runtime.config import PipelineConfig, load_pipeline, load_pipeline_config
from det.runtime.iceberg_maintain import (
    IcebergMaintainPlan,
    iter_iceberg_maintain_plans,
    render_iceberg_maintain_spark_sql,
)
from det.runtime.lake import LakeRef, LakeRoots, open_lake, resolve_lake_roots
from det.runtime.layout import LAKE_LAYOUT
from det.runtime.lease import (
    Lease,
    LeaseFencedError,
    LeaseHeldError,
    inspect_lease,
    release_lock,
)
from det.runtime.mappers import identity_mapper
from det.runtime.migrate import (
    BronzeMigrator,
    MigratePlan,
    MigrateResult,
    PartitionPlan,
)
from det.runtime.object_store import configure_duckdb_s3
from det.runtime.prune import BronzePruner, BronzeRunRef, PrunePlan
from det.runtime.receipts import list_receipts, summarize_receipts
from det.runtime.registry import describe_mappers, list_mappers, list_sources
from det.runtime.runner import ExtractResult, PipelineRunner, RunResult
from det.runtime.settings import DetSettings
from det.runtime.silver_catchup_ops import (
    DEFAULT_EXTRACT_LOOKBACK,
    CatchupScope,
    SilverCatchupHole,
    iter_silver_catchup_holes,
    run_silver_catchup_heal,
)
from det.sources.base import (
    Interval,
    SourcePlugin,
    SourceRow,
    mapper,
    merge_source_config,
)

__version__ = "0.15.0"

__all__ = [
    "DEFAULT_EXTRACT_LOOKBACK",
    "LAKE_LAYOUT",
    "BronzeMigrator",
    "BronzePruner",
    "BronzeRunRef",
    "CatchupScope",
    "DetConfigError",
    "DetConflictError",
    "DetContractError",
    "DetError",
    "DetNotFoundError",
    "DetPluginError",
    "DetSettings",
    "ExtractResult",
    "Finding",
    "IcebergMaintainPlan",
    "Interval",
    "LakeRef",
    "LakeRoots",
    "Lease",
    "LeaseFencedError",
    "LeaseHeldError",
    "MigratePlan",
    "MigrateResult",
    "PartitionPlan",
    "PipelineConfig",
    "PipelineRunner",
    "PrunePlan",
    "RunResult",
    "SilverCatchupHole",
    "SourcePlugin",
    "SourceRow",
    "__version__",
    "check_pipeline_config",
    "check_project",
    "configure_duckdb_s3",
    "configure_logging",
    "describe_mappers",
    "drop_secrets",
    "error_code",
    "error_details",
    "findings_payload",
    "get_logger",
    "has_errors",
    "has_warnings",
    "identity_mapper",
    "inspect_lease",
    "iter_iceberg_maintain_plans",
    "iter_silver_catchup_holes",
    "render_iceberg_maintain_spark_sql",
    "list_mappers",
    "list_receipts",
    "list_sources",
    "load_pipeline",
    "load_pipeline_config",
    "mapper",
    "merge_source_config",
    "open_lake",
    "release_lock",
    "resolve_lake_roots",
    "run_silver_catchup_heal",
    "scrub_rendered",
    "scrub_secrets",
    "summarize_receipts",
]
