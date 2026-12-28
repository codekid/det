from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from det.destinations.models import (
    hive_partition_dir,
    lake_roots_for,
    raw_dataset_dir,
)
from det.errors import (
    DetConflictError,
    DetContractError,
    DetError,
    DetNotFoundError,
    reraise_as_plugin,
)
from det.logging import bound_run_context, get_logger, sanitize_lake_uri, update_run_context
from det.plugins import load_plugins
from det.runtime.bronze_land import BronzeLandParams, land_bronze_partition
from det.runtime.config import PipelineConfig, load_pipeline, resolve_path
from det.runtime.dlt_hygiene import check_raw_hygiene
from det.runtime.lake import LakeRef
from det.runtime.layout import LAKE_LAYOUT, lake_layout_of
from det.runtime.lease import (
    LeaseFencedError,
    assert_lease_held,
    pipeline_lease,
    refresh_bronze_locks,
    refresh_lease,
    resolve_lease_options,
)
from det.runtime.lease.dataset_lock import dataset_shared_lock
from det.runtime.manifest import (
    LakePath,
    committed_extract_run_dirs,
    is_committed_raw_dir,
    read_manifest,
    write_manifest,
)
from det.runtime.manifest_types import ManifestPayload
from det.runtime.meta import (
    format_extract_run_datetime,
    partition_sort_key,
    partition_value_variants,
    resolve_interval,
)
from det.runtime.receipts import error_text, record_attempt, sum_artifact_bytes
from det.runtime.registry import get_ingestion, get_source
from det.runtime.settings import DetSettings, use_settings
from det.sources.base import Interval, merge_source_config
from det.sources.replay import (
    RestFixtures,
    commit_recording,
    discard_recording,
    record_masker,
    recording,
    rest_fixtures,
)
from det.sources.rest import RestApiSource
from det.validation.jsonschema_validator import load_json_schema

logger = get_logger(__name__)


def assert_manifest_lake_layout(manifest: ManifestPayload) -> None:
    """Refuse loads when manifest.lake_layout is newer than this DET install."""
    layout = lake_layout_of(manifest)
    if layout > LAKE_LAYOUT:
        raise DetContractError(
            f"manifest lake_layout={layout} newer than this DET install "
            f"(supports up to {LAKE_LAYOUT}); upgrade DET or use a matching lake"
        )


def _raw_run_variants(
    dataset: LakePath, interval_start: str, interval_end: str, extract_run_datetime: str
) -> list[LakePath]:
    """Every hive path one logical raw run can have, configured time format first."""
    return [
        dataset
        / f"__interval_start_datetime={start_k}"
        / f"__interval_end_datetime={end_k}"
        / f"__extract_run_datetime={run_k}"
        for start_k, end_k in zip(
            partition_value_variants(interval_start),
            partition_value_variants(interval_end),
            strict=True,
        )
        for run_k in partition_value_variants(extract_run_datetime)
    ]


@dataclass
class ExtractResult:
    pipeline: str
    raw_dir: LakePath
    extract_run_datetime: str
    artifacts: int
    interval_start: str
    interval_end: str


@dataclass
class RunResult:
    pipeline: str
    partition_dir: Path | LakeRef
    rows: int
    raw_dir: LakePath | None = None
    extract_run_datetime: str | None = None


class PipelineRunner:
    def __init__(
        self,
        project_root: Path | None = None,
        *,
        settings: DetSettings | None = None,
    ) -> None:
        if settings is not None and project_root is not None:
            raise ValueError("pass settings= or project_root=, not both")
        if settings is None:
            settings = DetSettings.from_env(project_root=project_root)
        self.settings = settings
        self.project_root = settings.project_root
        load_plugins()

    def _lake_roots(self, destination=None):
        del destination  # unused; lake roots ignore destination.path
        return lake_roots_for(self.project_root, settings=self.settings)

    def _lake(self, destination):
        """Ops root (receipts/locks). Prefer ``_lake_roots`` when layers may differ."""
        return self._lake_roots(destination).ops

    def _lease_kwargs(
        self, lock_ttl_sec: int | None = None, config: PipelineConfig | None = None
    ) -> dict:
        options = resolve_lease_options(
            settings=self.settings,
            pipeline=config,
            ttl_sec=self.settings.effective_lock_ttl(lock_ttl_sec),
            owner=self.settings.lock_owner,
            enabled=self.settings.locks_enabled,
        )
        return {
            "ttl_sec": self.settings.effective_lock_ttl(lock_ttl_sec),
            "owner": self.settings.lock_owner,
            "enabled": self.settings.locks_enabled,
            "options": options,
            "resolve_secret": self.settings.resolve_secret,
        }

    def extract(
        self,
        pipeline: PipelineConfig | Path | str,
        *,
        interval_start: str,
        interval_end: str | None = None,
        overrides: Sequence[str] | None = None,
        extract_run_datetime: str | None = None,
        lock_ttl_sec: int | None = None,
    ) -> ExtractResult:
        with use_settings(self.settings):
            return self._extract(
                pipeline,
                interval_start=interval_start,
                interval_end=interval_end,
                overrides=overrides,
                extract_run_datetime=extract_run_datetime,
                lock_ttl_sec=lock_ttl_sec,
            )

    def _rest_fixtures(self, config: PipelineConfig, source: object) -> RestFixtures | None:
        record, replay = self.settings.rest_record_dir, self.settings.rest_replay_dir
        base = record or replay
        if base is None:
            return None
        if not isinstance(source, RestApiSource):
            # Fail closed: other sources would ignore the flag and hit the network.
            raise DetError(
                f"--record/--replay need a RestApiSource pipeline; {config.source.type} is not one",
                code="replay_unsupported",
                details={"source": config.source.type},
            )
        root = (base if base.is_absolute() else self.project_root / base) / config.name
        if replay is not None:
            return RestFixtures("replay", root)
        schema_file = resolve_path(self.project_root, config.schema_path)
        schema = load_json_schema(schema_file) if schema_file.is_file() else {}
        snake = config.bronze.naming.style == "snake_case"
        return recording(root, record_masker(schema, snake=snake))

    def _extract(
        self,
        pipeline: PipelineConfig | Path | str,
        *,
        interval_start: str,
        interval_end: str | None = None,
        overrides: Sequence[str] | None = None,
        extract_run_datetime: str | None = None,
        lock_ttl_sec: int | None = None,
    ) -> ExtractResult:
        extract_ts = extract_run_datetime or format_extract_run_datetime()
        config = self._load_config(pipeline, overrides)
        source = get_source(config.source.type, project_root=self.project_root)
        effective = merge_source_config(source.defaults(), config.source.overrides)
        fixtures = self._rest_fixtures(config, source)
        start_iso, end_iso = resolve_interval(interval_start, interval_end)
        interval = Interval(start=start_iso, end=end_iso)
        roots = self._lake_roots(config.destination)
        lake = roots.ops

        raw_dir = hive_partition_dir(
            raw_dataset_dir(config, self.project_root, settings=self.settings),
            interval_start_datetime=start_iso,
            interval_end_datetime=end_iso,
            extract_run_datetime=extract_ts,
        )
        with record_attempt(
            lake,
            pipeline=config.name,
            command="extract",
            interval_start=start_iso,
            interval_end=end_iso,
            extract_run_datetime=extract_ts,
            wire_version=config.wire_version,
            destination=config.destination.type,
            lake_layout=roots.layout,
            explain=error_text(config, self.project_root),
        ) as receipt:
            committed = next(
                (
                    p
                    for p in _raw_run_variants(
                        raw_dataset_dir(config, self.project_root, settings=self.settings),
                        start_iso,
                        end_iso,
                        extract_ts,
                    )
                    if is_committed_raw_dir(p)
                ),
                None,
            )
            if committed is not None:
                raise DetConflictError(
                    f"Committed raw extract already exists at {committed}; "
                    "re-extract with a new __extract_run_datetime "
                    "(do not copy data to publish)"
                )
            if raw_dir.exists():
                # Incomplete prefix (crash before manifest). Delete junk in place —
                # not a publish copy. On object storage this is list+delete of the
                # failed prefix only.
                raw_dir.rmtree()

            data_dir = raw_dir / "data"
            data_dir.mkdir(parents=True, exist_ok=True)

            with pipeline_lease(
                lake,
                pipeline=config.name,
                interval_start=start_iso,
                interval_end=end_iso,
                command="extract",
                **self._lease_kwargs(lock_ttl_sec, config),
            ) as lease:
                with bound_run_context(
                    command="extract",
                    pipeline=config.name,
                    interval_start=start_iso,
                    interval_end=end_iso,
                    extract_run_datetime=extract_ts,
                    destination=config.destination.type,
                    lake=sanitize_lake_uri(str(lake)),
                ):
                    logger.info(
                        "extract starting",
                        source=source.name,
                        raw_dir=str(raw_dir),
                    )
                    try:
                        try:
                            with rest_fixtures(fixtures):
                                artifacts = source.extract_to_raw(
                                    config=effective, interval=interval, data_dir=data_dir
                                )
                        except Exception as exc:
                            reraise_as_plugin(exc, plugin=source.name, action="extract_to_raw")
                        check_raw_hygiene(raw_dir, artifacts)
                        refresh_lease(lease, store=None if lease is None else lease.store)
                        logger.info(
                            "writing raw manifest",
                            artifacts=len(artifacts),
                            raw_dir=str(raw_dir),
                        )
                        manifest_payload = cast(
                            ManifestPayload,
                            {
                                "source": source.name,
                                "interval_start": start_iso,
                                "interval_end": end_iso,
                                "extract_run_datetime": extract_ts,
                                "wire_version": config.wire_version,
                                "lake_layout": roots.layout,
                                "artifacts": artifacts,
                            },
                        )
                        if fixtures is not None:
                            base = self.settings.rest_record_dir or self.settings.rest_replay_dir
                            manifest_payload["rest_fixtures"] = {
                                "mode": fixtures.mode,
                                "dir": Path(str(base), config.name).as_posix(),
                            }
                        assert_lease_held(lease, store=None if lease is None else lease.store)
                        write_manifest(raw_dir, manifest_payload)
                    except LeaseFencedError:
                        # Bytes may still be useful for ops; do not scrub the
                        # prefix when publish was refused by the lease fence.
                        discard_recording(fixtures)
                        raise
                    except Exception:
                        discard_recording(fixtures)
                        if not is_committed_raw_dir(raw_dir):
                            raw_dir.rmtree(ignore_errors=True)
                        raise
                    # Fixtures go live only once the raw run they came from is published.
                    commit_recording(fixtures)
                    receipt.artifacts = len(artifacts)
                    receipt.raw_bytes = sum_artifact_bytes(artifacts)
                    logger.info(
                        "extract complete",
                        artifacts=len(artifacts),
                        raw_dir=str(raw_dir),
                    )
        return ExtractResult(
            pipeline=config.name,
            raw_dir=raw_dir,
            extract_run_datetime=extract_ts,
            artifacts=len(artifacts),
            interval_start=start_iso,
            interval_end=end_iso,
        )

    def load(
        self,
        pipeline: PipelineConfig | Path | str,
        *,
        interval_start: str,
        interval_end: str | None = None,
        overrides: Sequence[str] | None = None,
        extract_run_datetime: str | None = None,
        lock_ttl_sec: int | None = None,
    ) -> RunResult:
        with use_settings(self.settings):
            return self._load(
                pipeline,
                interval_start=interval_start,
                interval_end=interval_end,
                overrides=overrides,
                extract_run_datetime=extract_run_datetime,
                lock_ttl_sec=lock_ttl_sec,
            )

    def _load(
        self,
        pipeline: PipelineConfig | Path | str,
        *,
        interval_start: str,
        interval_end: str | None = None,
        overrides: Sequence[str] | None = None,
        extract_run_datetime: str | None = None,
        lock_ttl_sec: int | None = None,
    ) -> RunResult:
        config = self._load_config(pipeline, overrides)
        schema = load_json_schema(resolve_path(self.project_root, config.schema_path))
        source = get_source(config.source.type, project_root=self.project_root)
        effective = merge_source_config(source.defaults(), config.source.overrides)
        start_iso, end_iso = resolve_interval(interval_start, interval_end)
        roots = self._lake_roots(config.destination)
        lake = roots.ops

        with record_attempt(
            lake,
            pipeline=config.name,
            command="load",
            interval_start=start_iso,
            interval_end=end_iso,
            extract_run_datetime=extract_run_datetime,
            wire_version=config.wire_version,
            destination=config.destination.type,
            lake_layout=roots.layout,
            explain=error_text(config, self.project_root),
        ) as receipt:
            with pipeline_lease(
                lake,
                pipeline=config.name,
                interval_start=start_iso,
                interval_end=end_iso,
                command="load",
                **self._lease_kwargs(lock_ttl_sec, config),
            ) as lease:
                with bound_run_context(
                    command="load",
                    pipeline=config.name,
                    interval_start=start_iso,
                    interval_end=end_iso,
                    extract_run_datetime=extract_run_datetime,
                    destination=config.destination.type,
                    lake=sanitize_lake_uri(str(lake)),
                ):
                    logger.info("load starting")
                    raw_dir = self._resolve_raw_dir(
                        config,
                        interval_start=start_iso,
                        interval_end=end_iso,
                        extract_run_datetime=extract_run_datetime,
                    )
                    logger.info("resolved raw partition", raw_dir=str(raw_dir))
                    manifest = read_manifest(raw_dir)
                    assert_manifest_lake_layout(manifest)
                    check_raw_hygiene(raw_dir, manifest.get("artifacts"))
                    extract_ts = str(manifest.get("extract_run_datetime") or extract_run_datetime)
                    receipt.extract_run_datetime = extract_ts
                    update_run_context(extract_run_datetime=extract_ts)
                    refresh_lease(lease, store=None if lease is None else lease.store)

                    schema_resolved = resolve_path(self.project_root, config.schema_path)
                    backend = get_ingestion(config.ingestion.library)
                    with dataset_shared_lock(
                        lake,
                        config.canonical_id,
                        command="load",
                        **self._lease_kwargs(lock_ttl_sec, config),
                    ) as dataset_lock:
                        lease_store = None if lease is None else lease.store

                        def refresh_locks() -> None:
                            refresh_bronze_locks(
                                pipeline_lease=lease,
                                dataset_lock=dataset_lock,
                                lease_store=lease_store,
                            )

                        landed = land_bronze_partition(
                            source=source,
                            backend=backend,
                            project_root=self.project_root,
                            params=BronzeLandParams(
                                raw_dir=raw_dir,
                                manifest=manifest,
                                effective_config=effective,
                                bronze_config=config,
                                schema=schema,
                                schema_path=config.schema_path,
                                schema_resolved=schema_resolved,
                                extract_ts=extract_ts,
                                start_iso=start_iso,
                                end_iso=end_iso,
                                plugin_name=source.name,
                                command="load",
                            ),
                            pipeline_lease=lease,
                            dataset_lock=dataset_lock,
                            lease_store=lease_store,
                            on_progress=refresh_locks,
                            on_chunk=refresh_locks,
                        )
                    receipt.rows = landed.rows
                    receipt.schema_sha256 = landed.schema_sha256
                    logger.info(
                        "load complete",
                        rows=landed.rows,
                        partition=str(landed.partition_dir),
                    )
        return RunResult(
            pipeline=config.name,
            partition_dir=landed.partition_dir,
            rows=landed.rows,
            raw_dir=raw_dir,
            extract_run_datetime=extract_ts,
        )

    def run(
        self,
        pipeline: PipelineConfig | Path | str,
        *,
        interval_start: str,
        interval_end: str | None = None,
        overrides: Sequence[str] | None = None,
        lock_ttl_sec: int | None = None,
    ) -> RunResult:
        with use_settings(self.settings):
            extract_ts = format_extract_run_datetime()
            config = self._load_config(pipeline, overrides)
            start_iso, end_iso = resolve_interval(interval_start, interval_end)
            lake = self._lake(config.destination)
            with pipeline_lease(
                lake,
                pipeline=config.name,
                interval_start=start_iso,
                interval_end=end_iso,
                command="run",
                **self._lease_kwargs(lock_ttl_sec, config),
            ):
                # Config already has --set applied; do not re-pass overrides
                # (load_pipeline rejects overrides on an already resolved PipelineConfig).
                extracted = self._extract(
                    config,
                    interval_start=interval_start,
                    interval_end=interval_end,
                    extract_run_datetime=extract_ts,
                    lock_ttl_sec=lock_ttl_sec,
                )
                return self._load(
                    config,
                    interval_start=extracted.interval_start,
                    interval_end=extracted.interval_end,
                    extract_run_datetime=extracted.extract_run_datetime,
                    lock_ttl_sec=lock_ttl_sec,
                )

    def _load_config(
        self,
        pipeline: PipelineConfig | Path | str,
        overrides: Sequence[str] | None,
    ) -> PipelineConfig:
        return load_pipeline(pipeline, project_root=self.project_root, overrides=overrides)

    def raw_dir(
        self, config: PipelineConfig, interval_start: str, interval_end: str, extract_run: str
    ) -> LakePath:
        """The folder of one committed extract run."""
        start_iso, end_iso = resolve_interval(interval_start, interval_end)
        with use_settings(self.settings):
            return self._resolve_raw_dir(
                config,
                interval_start=start_iso,
                interval_end=end_iso,
                extract_run_datetime=extract_run,
            )

    def _resolve_raw_dir(
        self,
        config: PipelineConfig,
        *,
        interval_start: str,
        interval_end: str,
        extract_run_datetime: str | None,
    ) -> LakePath:
        dataset = raw_dataset_dir(config, self.project_root)
        bases = [
            dataset / f"__interval_start_datetime={start_k}" / f"__interval_end_datetime={end_k}"
            for start_k, end_k in zip(
                partition_value_variants(interval_start),
                partition_value_variants(interval_end),
                strict=True,
            )
        ]
        if extract_run_datetime:
            targets = _raw_run_variants(dataset, interval_start, interval_end, extract_run_datetime)
            for target in targets:
                if is_committed_raw_dir(target):
                    return target
            raise DetNotFoundError(
                f"No committed raw extract at {targets[0]} "
                "(incomplete extract has no meta/manifest.json)"
            )
        existing = [base for base in bases if base.exists()]
        if not existing:
            raise DetNotFoundError(f"No raw partitions under {bases[0]}")

        runs = sorted(
            (run for base in existing for run in committed_extract_run_dirs(base)),
            key=lambda p: partition_sort_key(p.name),
        )
        if not runs:
            raise DetNotFoundError(f"No committed extract runs under {existing[0]}")
        # Replayed runs are test data; only a pinned load (run/onboard pin) picks them up.
        for run in reversed(runs):
            if read_manifest(run).get("rest_fixtures", {}).get("mode") != "replay":
                return run
        raise DetNotFoundError(
            f"Only replayed extract runs under {existing[0]}; "
            "pass --extract-run-datetime to load one"
        )
