from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from det.runtime.config import (
    BigQueryPartitionConfig,
    BigQuerySilverConfig,
    DbtSilverConfig,
    DestinationConfig,
    IngestionConfig,
    PipelineConfig,
    RelationConfig,
    apply_overrides,
    load_pipeline_config,
)
from det.runtime.config.load import assert_no_yaml_collection_aliases
from det.sources.base import merge_source_config
from det.sources.noaa.fatalities import NoaaFatalitiesSource
from det.sources.noaa.locations import NoaaLocationsSource
from det.sources.noaa.storm_events import NoaaStormEventsSource


def test_merge_overrides_win(tmp_path):
    defaults = NoaaStormEventsSource().defaults()
    merged = merge_source_config(defaults, {"filename_substr": "locations-ftp"})
    assert merged["filename_substr"] == "locations-ftp"
    assert merged["url"] == defaults["url"]


def test_fatalities_defaults_use_fatalities_substr():
    defaults = NoaaFatalitiesSource().defaults()
    assert defaults["filename_substr"] == "fatalities-ftp"
    assert defaults["url"] == NoaaStormEventsSource().defaults()["url"]


def test_locations_defaults_use_locations_substr():
    defaults = NoaaLocationsSource().defaults()
    assert defaults["filename_substr"] == "locations-ftp"
    assert defaults["url"] == NoaaStormEventsSource().defaults()["url"]


def test_load_pipeline_config(project_root):
    cfg = load_pipeline_config(project_root / "configs/pipelines/noaa/storm_events.yaml")
    assert cfg.name == "noaa.storm_events"
    assert cfg.source.type == "noaa.storm_events"
    assert cfg.ingestion.library == "det"
    assert cfg.ingestion.chunk_rows == 10_000
    assert cfg.destination.type == "iceberg"
    assert cfg.destination.partition == "extract_run"
    assert cfg.destination.iceberg_partition == "extract_run"
    assert cfg.dbt.silver.materialized == "incremental"
    assert cfg.slo is not None
    assert cfg.slo.cadence == "daily"


def test_pipeline_config_rejects_unknown_top_level_keys():
    with pytest.raises(ValidationError, match="typo_key"):
        PipelineConfig.model_validate(
            {
                "name": "example_api.events",
                "source": {"type": "example_api.events"},
                "schema": "schemas/example_api/events/events.schema.yaml",
                "typo_key": True,
            }
        )


def test_iceberg_partition_defaults_to_extract_run():
    dest = DestinationConfig(type="iceberg")
    assert dest.partition == "extract_run"
    assert dest.iceberg_partition == "extract_run"


def test_iceberg_partition_none_allowed():
    dest = DestinationConfig(type="iceberg", partition="none")
    assert dest.partition == "none"


def test_partition_rejected_on_non_run_grain_destinations():
    with pytest.raises(ValidationError, match="partition"):
        DestinationConfig(type="filesystem", partition="none")
    with pytest.raises(ValidationError, match="partition"):
        DestinationConfig(type="duckdb", connection="./x.duckdb", partition="extract_run")


def test_partition_allowed_on_bigquery():
    dest = DestinationConfig(type="bigquery", partition="extract_run")
    assert dest.partition == "extract_run"
    assert dest.run_grain_partition == "extract_run"
    none = DestinationConfig(type="bigquery", partition="none")
    assert none.partition == "none"
    defaulted = DestinationConfig(type="bigquery")
    assert defaulted.partition == "extract_run"


def test_small_pipeline_yamls_use_partition_none(project_root):
    for rel in (
        "configs/pipelines/noaa/locations.yaml",
        "configs/pipelines/noaa/fatalities.yaml",
        "configs/pipelines/example_api/events.yaml",
        "configs/pipelines/example_api/orders.yaml",
    ):
        cfg = load_pipeline_config(project_root / rel)
        assert cfg.destination.type == "iceberg"
        assert cfg.destination.partition == "none"


def test_ingestion_chunk_rows_rejects_zero():
    with pytest.raises(ValidationError):
        IngestionConfig(chunk_rows=0)


def test_cli_set_ingestion_chunk_rows(project_root):
    cfg = load_pipeline_config(
        project_root / "configs/pipelines/noaa/storm_events.yaml",
        overrides=["ingestion.chunk_rows=2"],
    )
    assert cfg.ingestion.chunk_rows == 2


def test_cli_set_overrides_apply_to_loaded_config(project_root):
    cfg = load_pipeline_config(
        project_root / "configs/pipelines/noaa/storm_events.yaml",
        overrides=[
            "ingestion.library=thin",
            "source.overrides.local_csv_dir=fixtures/storm_events",
        ],
    )
    assert cfg.ingestion.library == "thin"
    assert cfg.source.overrides["local_csv_dir"] == "fixtures/storm_events"
    assert cfg.source.type == "noaa.storm_events"


def test_override_values_are_parsed_as_yaml():
    raw = apply_overrides({}, ["a.b=3", "a.c=true", "a.d=null"])
    assert raw["a"] == {"b": 3, "c": True, "d": None}


def test_override_requires_assignment_form():
    with pytest.raises(ValueError):
        apply_overrides({}, ["ingestion.library"])


def test_override_rejects_dotted_prefix_overlaps():
    with pytest.raises(ValueError, match="overlaps"):
        apply_overrides(
            {},
            [
                "destination={type: bigquery}",
                "destination.bq_dataset=explore",
            ],
        )
    with pytest.raises(ValueError, match="duplicate"):
        apply_overrides({}, ["a.b=1", "a.b=2"])


def test_override_rejects_empty_path_segments():
    """Empty segments must not collapse to the same path as a clean key."""
    for bad in (
        "medallion..bronze_prefix=two",
        ".medallion.bronze_prefix=two",
        "medallion.bronze_prefix.=two",
    ):
        with pytest.raises(ValueError, match="empty path segment"):
            apply_overrides({}, [bad])
    # Both orders with a clean sibling: reject the empty-segment key.
    with pytest.raises(ValueError, match="empty path segment"):
        apply_overrides(
            {},
            ["medallion.bronze_prefix=one", "medallion..bronze_prefix=two"],
        )
    with pytest.raises(ValueError, match="empty path segment"):
        apply_overrides(
            {},
            ["medallion..bronze_prefix=two", "medallion.bronze_prefix=one"],
        )


def test_pipeline_yaml_rejects_collection_aliases(tmp_path: Path) -> None:
    """Anchors that reuse a mapping make distinct --set paths order-dependent."""
    shared = {"bronze_prefix": "one"}
    aliased = {"medallion": shared, "other": {"layout": shared}}
    with pytest.raises(ValueError, match="anchors/aliases"):
        assert_no_yaml_collection_aliases(aliased)

    path = tmp_path / "aliased.yaml"
    path.write_text(
        "\n".join(
            [
                "name: example_api.events",
                "medallion: &layout",
                "  bronze_prefix: one",
                "source:",
                "  type: example_api.events",
                "  params:",
                "    layout: *layout",
                "schema: schemas/example_api/events/events.schema.yaml",
                "",
            ]
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="anchors/aliases"):
        load_pipeline_config(
            path,
            overrides=[
                "medallion.bronze_prefix=alpha",
                "source.params.layout.bronze_prefix=beta",
            ],
        )


def test_in_tree_storm_events_silver_is_incremental(project_root):
    silver = (project_root / "dbt/models/silver/silver_noaa__storm_events.sql").read_text(
        encoding="utf-8"
    )
    assert 'materialized="incremental"' in silver
    assert "det_silver_incremental_filter" in silver
    assert "det_silver_catchup_guard" in silver
    assert 'tags=["det_catchup"]' in silver
    assert 'unique_key=["__row_hash"]' in silver
    assert "incremental_strategy='merge'," in silver
    assert "delete+insert" not in silver
    assert "on_schema_change='append_new_columns'" in silver
    macro = (project_root / "dbt/macros/det_silver_incremental_filter.sql").read_text(
        encoding="utf-8"
    )
    assert "is_incremental()" in macro
    assert "DET_CATCHUP_MANIFEST_PATH" in macro
    assert "det_catchup_coverage_predicate" in macro
    assert "DET_CATCHUP_BQ_RELATION" in macro


def test_silver_strategy_defaults_to_merge_and_delete_insert_stays_opt_in(project_root):
    from det.scaffold.dbt_sql import expected_silver_sql  # noqa: PLC0415

    assert DbtSilverConfig().incremental_strategy == "merge"
    path = project_root / "configs/pipelines/noaa/storm_events.yaml"
    rendered = expected_silver_sql(load_pipeline_config(path), project_root=project_root)
    for rel, sql in rendered.items():
        assert (project_root / rel).read_text(encoding="utf-8") == sql
    opted = load_pipeline_config(path, overrides=["dbt.silver.incremental_strategy=delete+insert"])
    (sql,) = expected_silver_sql(opted, project_root=project_root).values()
    assert "'merge' if target.name == 'bigquery' else 'delete+insert'" in sql


def test_bigquery_silver_config_defaults_granularity_day():
    part = BigQueryPartitionConfig(field="__extract_run_datetime")
    assert part.data_type == "timestamp"
    assert part.granularity == "day"
    assert part.to_dbt_dict() == {
        "field": "__extract_run_datetime",
        "data_type": "timestamp",
        "granularity": "day",
    }
    bq = BigQuerySilverConfig(
        partition_by=part,
        cluster_by=["id"],
    )
    assert bq.has_layout()
    assert BigQuerySilverConfig().has_layout() is False


def test_bigquery_silver_config_int64_rejects_granularity():
    with pytest.raises(ValidationError, match="granularity"):
        BigQueryPartitionConfig(
            field="partition_id",
            data_type="int64",
            granularity="day",
        )
    part = BigQueryPartitionConfig(field="partition_id", data_type="int64")
    assert part.granularity is None
    assert part.to_dbt_dict() == {"field": "partition_id", "data_type": "int64"}


def test_bigquery_silver_config_rejects_cluster_by_over_four():
    with pytest.raises(ValidationError, match="at most 4"):
        BigQuerySilverConfig(cluster_by=["a", "b", "c", "d", "e"])


def test_bigquery_silver_config_require_filter_needs_partition():
    with pytest.raises(ValidationError, match="require_partition_filter"):
        BigQuerySilverConfig(require_partition_filter=True)


def test_bigquery_layout_rejected_on_view_materialized():
    with pytest.raises(ValidationError, match="not view"):
        DbtSilverConfig(
            materialized="view",
            unique_key=["id"],
            bigquery={"partition_by": {"field": "__extract_run_datetime"}},
        )
    with pytest.raises(ValidationError, match="not view"):
        RelationConfig(
            path="abilities",
            materialized="view",
            bigquery={"cluster_by": ["id"]},
        )


def test_silver_knobs_reject_unsafe_identifiers():
    with pytest.raises(ValidationError, match="unique_key"):
        DbtSilverConfig(unique_key=["id; drop table"])
    with pytest.raises(ValidationError, match="order_by"):
        DbtSilverConfig(order_by=["id; drop"])
    with pytest.raises(ValidationError, match="watermark"):
        DbtSilverConfig(watermark="1 = 1")
    with pytest.raises(ValidationError, match="lookback"):
        DbtSilverConfig(lookback="7 days; select 1")
    with pytest.raises(ValidationError, match="lookback"):
        DbtSilverConfig(lookback="yesterday")
    ok = DbtSilverConfig(
        unique_key=["__row_hash", "event_id"],
        order_by=["event_id asc", "__extract_run_datetime desc"],
        watermark="__bronze_loaded_at",
        lookback="7 days",
    )
    assert ok.lookback == "7 days"
    assert ok.watermark == "__bronze_loaded_at"
