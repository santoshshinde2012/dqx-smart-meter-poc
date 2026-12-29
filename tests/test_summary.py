"""Tests for gold summary math."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession

from dqx_smart_meter.domain.models import Criticality, QualityGateSummary, ZoneQualityMetric
from dqx_smart_meter.metrics.summary import SparkSummaryAggregator


@dataclass(frozen=True)
class FakeGateResult:
    checked: DataFrame
    valid: DataFrame
    quarantined: DataFrame


def _checked(spark: SparkSession) -> DataFrame:
    error = "array<struct<name:string,message:string>>"
    rows = [
        ("a", "north", None, None),
        ("b", "north", [("r1", "bad")], None),
        ("c", "south", None, [("w1", "warn")]),
        ("d", "south", [("r1", "bad"), ("r2", "bad")], [("w1", "warn")]),
    ]
    return spark.createDataFrame(rows, f"id string, zone string, _errors {error}, _warnings {error}")


def test_summary_counts_and_rates(spark: SparkSession) -> None:
    checked = _checked(spark)
    summary = SparkSummaryAggregator().summarize(FakeGateResult(checked, checked, checked))
    assert summary.input_rows == 4
    assert summary.valid_rows == 2
    assert summary.quarantined_rows == 2
    assert summary.warning_rows == 2
    assert summary.pass_rate == 0.5
    assert summary.quarantine_rate == 0.5
    assert summary.is_balanced()


def test_failures_by_rule(spark: SparkSession) -> None:
    checked = _checked(spark)
    summary = SparkSummaryAggregator().summarize(FakeGateResult(checked, checked, checked))
    failures = {(f.rule_name, f.criticality): f.failed_rows for f in summary.rule_failures}
    assert failures[("r1", Criticality.ERROR)] == 2
    assert failures[("r2", Criticality.ERROR)] == 1
    assert failures[("w1", Criticality.WARN)] == 2


def test_quality_by_zone(spark: SparkSession) -> None:
    checked = _checked(spark)
    summary = SparkSummaryAggregator().summarize(FakeGateResult(checked, checked, checked))
    zones = {z.zone: z for z in summary.zone_metrics}
    assert zones["north"].quarantined_rows == 1
    assert zones["south"].warning_rows == 2
    assert zones["south"].pass_rate == 0.5


def test_empty_rates_are_zero() -> None:
    assert QualityGateSummary(0, 0, 0, 0).pass_rate == 0.0
    assert ZoneQualityMetric("x", 0, 0, 0, 0).pass_rate == 0.0


def test_summary_frames(spark: SparkSession) -> None:
    checked = _checked(spark)
    aggregator = SparkSummaryAggregator()
    summary = aggregator.summarize(FakeGateResult(checked, checked, checked))
    assert aggregator.overall_frame(spark, summary).count() == 1
    assert aggregator.by_rule_frame(spark, summary).count() == len(summary.rule_failures)
    assert aggregator.by_zone_frame(spark, summary).count() == 2


def test_multiple_warnings_count_once_per_reading(spark: SparkSession) -> None:
    issue = "array<struct<name:string,message:string>>"
    warnings = [("w1", "high"), ("w2", "low")]
    rows = [("north", None, warnings), ("south", [("r1", "invalid")], warnings)]
    checked = spark.createDataFrame(rows, f"zone string, _errors {issue}, _warnings {issue}")
    summary = SparkSummaryAggregator().summarize(FakeGateResult(checked, checked, checked))
    assert summary.warning_rows == 2
    assert summary.silver_warning_rows == summary.quarantined_warning_rows == 1
