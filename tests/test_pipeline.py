"""End-to-end tests for the pipeline, sinks and interface contracts."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from dqx_smart_meter.container import PipelineSettings, build_pipeline
from dqx_smart_meter.domain.ports import QualityGateEngine, ReadingSource, RuleRepository, TableSink
from dqx_smart_meter.engine.dqx_engine import DqxQualityGateEngine
from dqx_smart_meter.pipeline import (
    BRONZE_TABLE,
    GOLD_BY_RULE_TABLE,
    GOLD_BY_ZONE_TABLE,
    GOLD_SUMMARY_TABLE,
    QUARANTINE_TABLE,
    SILVER_TABLE,
)
from dqx_smart_meter.reporting import format_report
from dqx_smart_meter.rules.loader import YamlRuleRepository
from dqx_smart_meter.storage.sinks import ParquetTableSink, SparkTableSink


def test_end_to_end_writes_all_outputs(spark: SparkSession, rules_path: Path, tmp_path: Path) -> None:
    settings = PipelineSettings(rules_path=rules_path, output_dir=tmp_path)
    outcome = build_pipeline(spark, settings).run()
    expected = {
        BRONZE_TABLE,
        SILVER_TABLE,
        QUARANTINE_TABLE,
        GOLD_SUMMARY_TABLE,
        GOLD_BY_RULE_TABLE,
        GOLD_BY_ZONE_TABLE,
    }
    assert set(outcome.outputs) == expected
    for table in expected:
        assert (tmp_path / table).is_dir()

    summary = outcome.summary
    assert summary.is_balanced()
    assert outcome.rule_count == 12
    assert (summary.input_rows, summary.valid_rows, summary.quarantined_rows) == (488, 427, 61)
    assert summary.warning_rows == 35
    assert (summary.silver_warning_rows, summary.quarantined_warning_rows) == (22, 13)
    gold = spark.read.parquet(str(tmp_path / GOLD_SUMMARY_TABLE)).collect()[0]
    assert gold["input_rows"] == summary.input_rows
    bronze = spark.read.parquet(str(tmp_path / BRONZE_TABLE))
    silver = spark.read.parquet(str(tmp_path / SILVER_TABLE))
    assert silver.count() == summary.valid_rows
    quarantine = spark.read.parquet(str(tmp_path / QUARANTINE_TABLE))
    assert quarantine.count() == summary.quarantined_rows
    assert "failure_reasons" in quarantine.columns
    # Check the original fields and their multiplicity. Matching counts alone can hide a swap.
    routed = silver.select(*bronze.columns).unionByName(quarantine.select(*bronze.columns))
    assert routed.exceptAll(bronze).isEmpty()
    assert bronze.exceptAll(routed).isEmpty()
    duplicates = quarantine.where("array_contains(failed_rules, 'reading_is_not_duplicate')")
    pairs = duplicates.groupBy("meter_id", "reading_ts").count().select("count").collect()
    assert len(pairs) == 8 and all(row["count"] == 2 for row in pairs)
    assert silver.where("size(warning_rules) > 0").count() == summary.silver_warning_rows
    assert quarantine.where("size(_warnings) > 0").count() == summary.quarantined_warning_rows
    assert "22 Silver / 13 quarantine" in format_report(outcome)
    assert "Pass rate" in format_report(outcome)


def test_pipeline_is_deterministic(spark: SparkSession, rules_path: Path, tmp_path: Path) -> None:
    first = build_pipeline(spark, PipelineSettings(rules_path=rules_path, output_dir=tmp_path / "a")).run()
    second = build_pipeline(spark, PipelineSettings(rules_path=rules_path, output_dir=tmp_path / "b")).run()
    assert first.summary == second.summary


def test_spark_table_sink_writes_managed_tables(spark: SparkSession, tmp_path: Path) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS sink_test")
    sink = SparkTableSink(spark, "sink_test")
    frame = spark.createDataFrame([(1,), (2,)], "id int")
    assert sink.write(frame, "numbers") == "sink_test.numbers"
    assert spark.table("sink_test.numbers").count() == 2
    spark.sql("DROP DATABASE sink_test CASCADE")


def test_implementations_follow_contracts(spark: SparkSession, rules_path: Path, tmp_path: Path) -> None:
    assert isinstance(ParquetTableSink(tmp_path), TableSink)
    assert isinstance(SparkTableSink(spark, "x"), TableSink)
    assert isinstance(YamlRuleRepository(rules_path), RuleRepository)
    assert isinstance(DqxQualityGateEngine(spark), QualityGateEngine)
    from dqx_smart_meter.data.generator import SyntheticReadingSource

    assert isinstance(SyntheticReadingSource(), ReadingSource)
