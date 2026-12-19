"""Small, focused interfaces (Protocols) used by the pipeline.

Each interface has one job, so callers only depend on the methods they use
(Interface Segregation). The pipeline depends on these abstractions rather
than concrete classes (Dependency Inversion).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from dqx_smart_meter.domain.models import QualityGateSummary, QualityRuleSpec

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@runtime_checkable
class ReadingSource(Protocol):
    """Provides bronze smart meter readings."""

    def read(self, spark: SparkSession) -> DataFrame:
        """Return the bronze readings as a Spark DataFrame."""
        ...


@runtime_checkable
class RuleRepository(Protocol):
    """Loads and validates declarative quality rules."""

    def load(self) -> tuple[QualityRuleSpec, ...]:
        """Return the validated rules."""
        ...


@runtime_checkable
class GateResult(Protocol):
    """Result of splitting checked rows into valid and quarantined sets."""

    @property
    def checked(self) -> DataFrame:
        """All input rows with DQX ``_errors`` and ``_warnings`` columns."""
        ...

    @property
    def valid(self) -> DataFrame:
        """Rows without any error-level failure (warnings allowed)."""
        ...

    @property
    def quarantined(self) -> DataFrame:
        """Rows with at least one error-level failure, with reasons."""
        ...


@runtime_checkable
class QualityGateEngine(Protocol):
    """Applies quality rules and splits rows."""

    def apply(self, readings: DataFrame, rules: Sequence[QualityRuleSpec]) -> GateResult:
        """Check ``readings`` against ``rules`` and split the result."""
        ...


@runtime_checkable
class SummaryAggregator(Protocol):
    """Builds gold quality summary tables from a gate result."""

    def summarize(self, result: GateResult) -> QualityGateSummary:
        """Return the overall summary with rule and zone breakdowns."""
        ...

    def overall_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return the one-row overall summary as a DataFrame."""
        ...

    def by_rule_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return failures per rule as a DataFrame."""
        ...

    def by_zone_frame(self, spark: SparkSession, summary: QualityGateSummary) -> DataFrame:
        """Return quality numbers per zone as a DataFrame."""
        ...


@runtime_checkable
class TableSink(Protocol):
    """Writes a DataFrame to a named output table."""

    def write(self, frame: DataFrame, table_name: str) -> str:
        """Write ``frame`` as ``table_name`` and return where it was written."""
        ...
