from __future__ import annotations

from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, TypedDict

import det.ingestion.iceberg_writer as iceberg_writer
from det.destinations.models import duckdb_connection_path, lake_roots_for, postgres_dsn
from det.ingestion.bq_writer import write_to_bigquery
from det.ingestion.duckdb_writer import write_duckdb_table
from det.ingestion.jsonl import write_jsonl_partition
from det.ingestion.postgres_writer import write_postgres_table
from det.logging import get_logger
from det.runtime.config import DestinationConfig, PipelineConfig, resolve_path
from det.runtime.ids import fs_dataset_parts, sql_names_for_config
from det.runtime.lake import LakeRef
from det.runtime.manifest import publish_filesystem_bronze_commit
from det.runtime.settings import get_active_settings
from det.validation.jsonschema_validator import load_json_schema

logger = get_logger(__name__)


class IcebergTarget(TypedDict):
    lake: LakeRef
    table_location: LakeRef
    namespace: str
    table: str


def iceberg_target(config: PipelineConfig, project_root: Path) -> IcebergTarget:
    """Where a load writes this pipeline's bronze Iceberg table."""
    schema, table = sql_names_for_config(config)
    roots = lake_roots_for(project_root)
    # From the active lake roots, not config.destination.
    location = roots.bronze
    if roots.layout < 2:
        location = location / config.medallion.bronze_prefix
    for part in fs_dataset_parts(config.canonical_id):
        location = location / part
    return {"lake": roots.bronze, "table_location": location, "namespace": schema, "table": table}


class DetBackend:
    """
    Default DET ingestion backend (filesystem / DuckDB / Postgres / Iceberg /
    BigQuery bronze writers).

    dlt is extraction-only on the source side (RESTClient, retries, resources as
    iterators). This backend never hands rows to ``dlt.pipeline``: no dlt state
    files, no dlt-managed load ids, and no normalizer unnesting or meta-column
    renaming.
    """

    name = "det"

    def write(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        project_root: Path,
        partition_dir: Path | LakeRef,
        destination: DestinationConfig,
        chunk_rows: int | None = None,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> Path | LakeRef:
        size = config.ingestion.chunk_rows if chunk_rows is None else chunk_rows
        if destination.type == "filesystem":
            return self._write_filesystem(
                records,
                config=config,
                partition_dir=partition_dir,
                chunk_rows=size,
                run_identity=run_identity,
                on_chunk=on_chunk,
            )
        if destination.type == "duckdb":
            return self._write_duckdb(
                records,
                config=config,
                project_root=project_root,
                destination=destination,
                chunk_rows=size,
                run_identity=run_identity,
                on_chunk=on_chunk,
            )
        if destination.type == "postgres":
            return self._write_postgres(
                records,
                config=config,
                project_root=project_root,
                destination=destination,
                chunk_rows=size,
                run_identity=run_identity,
                on_chunk=on_chunk,
            )
        if destination.type == "iceberg":
            return self._write_iceberg(
                records,
                config=config,
                project_root=project_root,
                destination=destination,
                chunk_rows=size,
                run_identity=run_identity,
                on_chunk=on_chunk,
            )
        if destination.type == "bigquery":
            return self._write_bigquery(
                records,
                config=config,
                project_root=project_root,
                destination=destination,
                chunk_rows=size,
                run_identity=run_identity,
                on_chunk=on_chunk,
            )
        raise ValueError(f"Unsupported destination type: {destination.type}")

    def _write_filesystem(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        partition_dir: Path | LakeRef,
        chunk_rows: int,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> Path | LakeRef:
        write_jsonl_partition(records, partition_dir, chunk_rows=chunk_rows, on_chunk=on_chunk)
        publish_filesystem_bronze_commit(partition_dir, run_identity=run_identity)
        logger.info(
            "filesystem load finished",
            partition=str(partition_dir),
            pipeline=config.name,
        )
        return partition_dir

    def _write_duckdb(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        project_root: Path,
        destination: DestinationConfig,
        chunk_rows: int,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> Path:
        db_path = duckdb_connection_path(destination, project_root)
        schema, table = sql_names_for_config(config)
        json_schema = load_json_schema(resolve_path(project_root, config.schema_path))
        return write_duckdb_table(
            records,
            connection_path=db_path,
            schema=schema,
            table=table,
            json_schema=json_schema,
            chunk_rows=chunk_rows,
            run_identity=run_identity,
            on_chunk=on_chunk,
        )

    def _write_postgres(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        project_root: Path,
        destination: DestinationConfig,
        chunk_rows: int,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> Path:
        dsn = postgres_dsn(destination)
        schema, table = sql_names_for_config(config)
        json_schema = load_json_schema(resolve_path(project_root, config.schema_path))
        write_postgres_table(
            records,
            dsn=dsn,
            schema=schema,
            table=table,
            json_schema=json_schema,
            chunk_rows=chunk_rows,
            pipeline=config.name,
            run_identity=run_identity,
            on_chunk=on_chunk,
        )
        # Logical identity only — Path() would mangle DSN schemes (:// → :/).
        return Path("postgres") / schema / table

    def _write_iceberg(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        project_root: Path,
        destination: DestinationConfig,
        chunk_rows: int,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> LakeRef:
        json_schema = load_json_schema(resolve_path(project_root, config.schema_path))
        target = iceberg_target(config, project_root)
        schema, table = target["namespace"], target["table"]
        written = iceberg_writer.write_iceberg_table(
            records,
            **target,
            json_schema=json_schema,
            chunk_rows=chunk_rows,
            partition=destination.iceberg_partition,
            table_properties=destination.iceberg_table_properties,
            run_identity=run_identity,
            on_chunk=on_chunk,
        )
        logger.info(
            "iceberg load finished",
            table=f"{schema}.{table}",
            location=str(written),
            pipeline=config.name,
        )
        return written

    def _write_bigquery(
        self,
        records: Iterable[dict[str, Any]],
        *,
        config: PipelineConfig,
        project_root: Path,
        destination: DestinationConfig,
        chunk_rows: int,
        run_identity: tuple[str, str, str] | None = None,
        on_chunk: Callable[[], None] | None = None,
    ) -> Path:
        json_schema = load_json_schema(resolve_path(project_root, config.schema_path))
        written = write_to_bigquery(
            records,
            config=config,
            json_schema=json_schema,
            settings=get_active_settings(),
            bq_dataset_override=destination.bq_dataset,
            chunk_rows=chunk_rows,
            run_identity=run_identity,
            on_chunk=on_chunk,
        )
        logger.info(
            "bigquery load finished",
            partition=str(written),
            pipeline=config.name,
        )
        return written


# Deprecated alias — prefer DetBackend / library: det
DltBackend = DetBackend
