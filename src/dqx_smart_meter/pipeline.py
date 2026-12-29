"""Pipeline orchestrator for the smart meter quality gate.

The orchestrator depends only on the interfaces in ``domain.ports``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pyspark.sql import SparkSession

from dqx_smart_meter.domain.models import QualityGateSummary
from dqx_smart_meter.domain.ports import (
    QualityGateEngine,
    ReadingSource,
    RuleRepository,
    SummaryAggregator,
    TableSink,
)

BRONZE_TABLE = "bronze_meter_readings"
SILVER_TABLE = "silver_valid_readings"
QUARANTINE_TABLE = "quarantine_readings"
GOLD_SUMMARY_TABLE = "gold_quality_summary"
GOLD_BY_RULE_TABLE = "gold_quality_by_rule"
GOLD_BY_ZONE_TABLE = "gold_quality_by_zone"


@dataclass(frozen=True)
class PipelineOutcome:
    """Summary and output locations of one pipeline run."""

    summary: QualityGateSummary
    outputs: Mapping[str, str]
    rule_count: int


class QualityGatePipeline:
    """Runs bronze -> DQX gate -> silver, quarantine and gold outputs."""

    def __init__(
        self,
        spark: SparkSession,
        source: ReadingSource,
        rules: RuleRepository,
        engine: QualityGateEngine,
        aggregator: SummaryAggregator,
        sink: TableSink,
    ) -> None:
        self._spark = spark
        self._source = source
        self._rules = rules
        self._engine = engine
        self._aggregator = aggregator
        self._sink = sink

    def run(self) -> PipelineOutcome:
        """Execute the full quality gate and write all output tables."""
        bronze = self._source.read(self._spark)
        rules = self._rules.load()
        result = self._engine.apply(bronze, rules)
        summary = self._aggregator.summarize(result)
        if not summary.is_balanced():
            raise RuntimeError("Valid and quarantined rows do not add up to the input rows")

        outputs = {
            BRONZE_TABLE: self._sink.write(bronze, BRONZE_TABLE),
            SILVER_TABLE: self._sink.write(result.valid, SILVER_TABLE),
            QUARANTINE_TABLE: self._sink.write(result.quarantined, QUARANTINE_TABLE),
            GOLD_SUMMARY_TABLE: self._sink.write(
                self._aggregator.overall_frame(self._spark, summary), GOLD_SUMMARY_TABLE
            ),
            GOLD_BY_RULE_TABLE: self._sink.write(
                self._aggregator.by_rule_frame(self._spark, summary), GOLD_BY_RULE_TABLE
            ),
            GOLD_BY_ZONE_TABLE: self._sink.write(
                self._aggregator.by_zone_frame(self._spark, summary), GOLD_BY_ZONE_TABLE
            ),
        }
        return PipelineOutcome(summary=summary, outputs=outputs, rule_count=len(rules))
