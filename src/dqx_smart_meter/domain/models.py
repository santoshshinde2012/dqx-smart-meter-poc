"""Immutable domain models for the smart meter quality gate."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any


class Criticality(StrEnum):
    """How a failed rule is treated.

    ``ERROR`` rows are moved to quarantine. ``WARN`` rows stay in the valid
    silver table and are only flagged.
    """

    ERROR = "error"
    WARN = "warn"


@dataclass(frozen=True)
class MeterReading:
    """One 15-minute smart meter reading (bronze layer)."""

    reading_id: str
    meter_id: str | None
    reading_ts: datetime | None
    kwh_used: float | None
    voltage: float | None
    tariff_plan: str | None
    zone: str | None

    def as_tuple(self) -> tuple[Any, ...]:
        """Return the reading as a tuple in schema column order."""
        return (
            self.reading_id,
            self.meter_id,
            self.reading_ts,
            self.kwh_used,
            self.voltage,
            self.tariff_plan,
            self.zone,
        )


@dataclass(frozen=True)
class QualityRuleSpec:
    """A declarative DQX rule as loaded from the YAML rules file."""

    name: str
    criticality: Criticality
    function: str
    arguments: dict[str, Any] = field(default_factory=dict)
    description: str = ""

    def to_dqx_metadata(self) -> dict[str, Any]:
        """Convert the rule to the metadata dict format DQX expects."""
        return {
            "name": self.name,
            "criticality": self.criticality.value,
            "check": {"function": self.function, "arguments": dict(self.arguments)},
        }


@dataclass(frozen=True)
class RuleFailureCount:
    """How many rows failed one rule, split by criticality."""

    rule_name: str
    criticality: Criticality
    failed_rows: int


@dataclass(frozen=True)
class ZoneQualityMetric:
    """Quality numbers for one zone."""

    zone: str
    input_rows: int
    valid_rows: int
    quarantined_rows: int
    warning_rows: int

    @property
    def pass_rate(self) -> float:
        """Share of input rows that reached the silver table."""
        return round(self.valid_rows / self.input_rows, 4) if self.input_rows else 0.0


@dataclass(frozen=True)
class QualityGateSummary:
    """Overall result of one quality gate run."""

    input_rows: int
    valid_rows: int
    quarantined_rows: int
    warning_rows: int
    rule_failures: tuple[RuleFailureCount, ...] = ()
    zone_metrics: tuple[ZoneQualityMetric, ...] = ()
    quarantined_warning_rows: int = 0

    @property
    def silver_warning_rows(self) -> int:
        """Count warning-only readings, excluding those that also failed an error rule."""
        return self.warning_rows - self.quarantined_warning_rows

    @property
    def pass_rate(self) -> float:
        """Share of input rows that reached the silver table."""
        return round(self.valid_rows / self.input_rows, 4) if self.input_rows else 0.0

    @property
    def quarantine_rate(self) -> float:
        """Share of input rows that were quarantined."""
        return round(self.quarantined_rows / self.input_rows, 4) if self.input_rows else 0.0

    def is_balanced(self) -> bool:
        """Return True when valid and quarantined rows add up to the input."""
        return self.valid_rows + self.quarantined_rows == self.input_rows
