"""Composition root: wires concrete implementations into the pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from dqx_smart_meter.data.generator import (
    GeneratorConfig,
    ParquetReadingSource,
    SyntheticReadingSource,
    TableReadingSource,
)
from dqx_smart_meter.domain.ports import ReadingSource, TableSink
from dqx_smart_meter.engine.dqx_engine import (
    DqxQualityGateEngine,
    databricks_workspace_client,
    local_workspace_client,
)
from dqx_smart_meter.metrics.summary import SparkSummaryAggregator
from dqx_smart_meter.pipeline import QualityGatePipeline
from dqx_smart_meter.rules.loader import YamlRuleRepository
from dqx_smart_meter.storage.sinks import ParquetTableSink, SparkTableSink


@dataclass(frozen=True)
class PipelineSettings:
    """Settings that decide which implementations are wired together."""

    rules_path: Path
    sink_kind: str = "parquet"  # "parquet" locally, "table" on Databricks
    output_dir: Path = Path("output")
    target_namespace: str = "workspace.dqx_smart_meter_poc"
    input_parquet: Path | None = None
    input_table: str | None = None
    meters: int = 10
    intervals_per_meter: int = 48
    seed: int = 42
    on_databricks: bool = False


def build_source(settings: PipelineSettings) -> ReadingSource:
    """Choose the bronze reading source."""
    if settings.input_table:
        return TableReadingSource(settings.input_table)
    if settings.input_parquet:
        return ParquetReadingSource(settings.input_parquet)
    return SyntheticReadingSource(
        GeneratorConfig(
            meters=settings.meters,
            intervals_per_meter=settings.intervals_per_meter,
            seed=settings.seed,
        )
    )


def build_sink(spark: SparkSession, settings: PipelineSettings) -> TableSink:
    """Choose the output sink."""
    if settings.sink_kind == "parquet":
        return ParquetTableSink(settings.output_dir)
    if settings.sink_kind == "table":
        table_format = "delta" if settings.on_databricks else None
        return SparkTableSink(spark, settings.target_namespace, table_format=table_format)
    raise ValueError(f"Unknown sink kind: {settings.sink_kind}")


def build_pipeline(spark: SparkSession, settings: PipelineSettings) -> QualityGatePipeline:
    """Create a fully wired pipeline."""
    client_factory = databricks_workspace_client if settings.on_databricks else local_workspace_client
    return QualityGatePipeline(
        spark=spark,
        source=build_source(settings),
        rules=YamlRuleRepository(settings.rules_path),
        engine=DqxQualityGateEngine(spark, workspace_client_factory=client_factory),
        aggregator=SparkSummaryAggregator(),
        sink=build_sink(spark, settings),
    )
