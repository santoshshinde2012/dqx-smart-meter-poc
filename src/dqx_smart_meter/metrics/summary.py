"""Build gold quality summary tables from a quality gate result."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dqx_smart_meter.domain.models import (
    Criticality,
    QualityGateSummary,
    RuleFailureCount,
    ZoneQualityMetric,
)
from dqx_smart_meter.domain.ports import GateResult
from dqx_smart_meter.engine.dqx_engine import ERRORS_COLUMN, WARNINGS_COLUMN

UNKNOWN_ZONE_LABEL = "(missing)"


class SparkSummaryAggregator:
    """A ``SummaryAggregator`` that computes gold metrics with Spark.

    Produces three gold outputs that can feed a dashboard:
    overall counts and rates, failed rows per rule, and quality per zone.
    """

    def summarize(self, result: GateResult) -> QualityGateSummary:
        """Return the overall summary with rule and zone breakdowns."""
        checked = result.checked
        has_warning = F.col(WARNINGS_COLUMN).isNotNull()
        totals = checked.agg(
            F.count(F.lit(1)).alias("input_rows"),
            F.sum(F.when(F.col(ERRORS_COLUMN).isNull(), 1).otherwise(0)).alias("valid_rows"),
            F.sum(F.when(F.col(ERRORS_COLUMN).isNotNull(), 1).otherwise(0)).alias("quarantined_rows"),
            F.sum(F.when(has_warning, 1).otherwise(0)).alias("warning_rows"),
            F.sum(F.when(has_warning & F.col(ERRORS_COLUMN).isNotNull(), 1).otherwise(0)).alias(
                "quarantined_warning_rows"
            ),
        ).collect()[0]
        return QualityGateSummary(
            input_rows=int(totals["input_rows"]),
            valid_rows=int(totals["valid_rows"] or 0),
            quarantined_rows=int(totals["quarantined_rows"] or 0),
            warning_rows=int(totals["warning_rows"] or 0),
            quarantined_warning_rows=int(totals["quarantined_warning_rows"] or 0),
            rule_failures=self._rule_failures(checked),
            zone_metrics=self._zone_metrics(checked),
        )

    @staticmethod
    def _rule_failures(checked: DataFrame) -> tuple[RuleFailureCount, ...]:
        def exploded(column: str, criticality: Criticality) -> DataFrame:
            return (
                checked.select(F.explode_outer(F.col(column)).alias("result"))
                .where(F.col("result").isNotNull())
                .select(
                    F.col("result.name").alias("rule_name"),
                    F.lit(criticality.value).alias("criticality"),
                )
            )

        rows = (
            exploded(ERRORS_COLUMN, Criticality.ERROR)
            .unionByName(exploded(WARNINGS_COLUMN, Criticality.WARN))
            .groupBy("rule_name", "criticality")
            .agg(F.count(F.lit(1)).alias("failed_rows"))
            .orderBy(F.desc("failed_rows"), "rule_name")
            .collect()
        )
        return tuple(
            RuleFailureCount(r["rule_name"], Criticality(r["criticality"]), int(r["failed_rows"]))
            for r in rows
        )

    @staticmethod
    def _zone_metrics(checked: DataFrame) -> tuple[ZoneQualityMetric, ...]:
        rows = (
            checked.groupBy(F.coalesce(F.col("zone"), F.lit(UNKNOWN_ZONE_LABEL)).alias("zone"))
            .agg(
                F.count(F.lit(1)).alias("input_rows"),
                F.sum(F.when(F.col(ERRORS_COLUMN).isNull(), 1).otherwise(0)).alias("valid_rows"),
                F.sum(F.when(F.col(ERRORS_COLUMN).isNotNull(), 1).otherwise(0)).alias("quarantined_rows"),
                F.sum(F.when(F.col(WARNINGS_COLUMN).isNotNull(), 1).otherwise(0)).alias("warning_rows"),
            )
            .orderBy("zone")
            .collect()
        )
        return tuple(
            ZoneQualityMetric(
                zone=r["zone"],
                input_rows=int(r["input_rows"]),
                valid_rows=int(r["valid_rows"] or 0),
                quarantined_rows=int(r["quarantined_rows"] or 0),
                warning_rows=int(r["warning_rows"] or 0),
            )
            for r in rows
        )

    def overall_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return the one-row overall summary as a DataFrame."""
        schema = T.StructType(
            [
                T.StructField("input_rows", T.LongType(), False),
                T.StructField("valid_rows", T.LongType(), False),
                T.StructField("quarantined_rows", T.LongType(), False),
                T.StructField("warning_rows", T.LongType(), False),
                T.StructField("pass_rate", T.DoubleType(), False),
                T.StructField("quarantine_rate", T.DoubleType(), False),
            ]
        )
        row = (
            summary.input_rows,
            summary.valid_rows,
            summary.quarantined_rows,
            summary.warning_rows,
            summary.pass_rate,
            summary.quarantine_rate,
        )
        return spark.createDataFrame([row], schema=schema)

    def by_rule_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return failures per rule as a DataFrame."""
        schema = T.StructType(
            [
                T.StructField("rule_name", T.StringType(), False),
                T.StructField("criticality", T.StringType(), False),
                T.StructField("failed_rows", T.LongType(), False),
            ]
        )
        rows = [(r.rule_name, r.criticality.value, r.failed_rows) for r in summary.rule_failures]
        return spark.createDataFrame(rows, schema=schema)

    def by_zone_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return quality numbers per zone as a DataFrame."""
        schema = T.StructType(
            [
                T.StructField("zone", T.StringType(), False),
                T.StructField("input_rows", T.LongType(), False),
                T.StructField("valid_rows", T.LongType(), False),
                T.StructField("quarantined_rows", T.LongType(), False),
                T.StructField("warning_rows", T.LongType(), False),
                T.StructField("pass_rate", T.DoubleType(), False),
            ]
        )
        rows = [
            (z.zone, z.input_rows, z.valid_rows, z.quarantined_rows, z.warning_rows, z.pass_rate)
            for z in summary.zone_metrics
        ]
        return spark.createDataFrame(rows, schema=schema)
