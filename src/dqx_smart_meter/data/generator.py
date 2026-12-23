"""Deterministic synthetic smart meter readings with realistic defects.

The generator builds clean 15-minute readings for a set of household meters
and then changes a fixed, seeded selection of rows to contain one defect
each. The same seed always produces the same dataset.
"""

from __future__ import annotations

import random
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from dqx_smart_meter.domain.models import MeterReading


class Defect(StrEnum):
    """Defect types that can be injected into the synthetic data."""

    MISSING_METER_ID = "missing_meter_id"
    MISSING_TIMESTAMP = "missing_timestamp"
    NEGATIVE_KWH = "negative_kwh"
    KWH_SPIKE = "kwh_spike"
    INVALID_VOLTAGE = "invalid_voltage"
    UNKNOWN_TARIFF = "unknown_tariff"
    UNKNOWN_ZONE = "unknown_zone"
    FUTURE_TIMESTAMP = "future_timestamp"
    VOLTAGE_DRIFT = "voltage_drift"
    HIGH_USAGE = "high_usage"
    DUPLICATE = "duplicate"


#: Default share of clean rows that receive each defect.
DEFAULT_DEFECT_RATIOS: Mapping[Defect, float] = {
    Defect.MISSING_METER_ID: 0.012,
    Defect.MISSING_TIMESTAMP: 0.010,
    Defect.NEGATIVE_KWH: 0.012,
    Defect.KWH_SPIKE: 0.010,
    Defect.INVALID_VOLTAGE: 0.016,
    Defect.UNKNOWN_TARIFF: 0.012,
    Defect.UNKNOWN_ZONE: 0.010,
    Defect.FUTURE_TIMESTAMP: 0.008,
    Defect.HIGH_USAGE: 0.030,
    Defect.VOLTAGE_DRIFT: 0.016,
    Defect.DUPLICATE: 0.016,
}

ZONES: tuple[str, ...] = ("north", "south", "east", "west")
TARIFF_PLANS: tuple[str, ...] = ("standard", "time_of_use", "prepaid")

READING_SCHEMA = T.StructType(
    [
        T.StructField("reading_id", T.StringType(), False),
        T.StructField("meter_id", T.StringType(), True),
        T.StructField("reading_ts", T.TimestampNTZType(), True),
        T.StructField("kwh_used", T.DoubleType(), True),
        T.StructField("voltage", T.DoubleType(), True),
        T.StructField("tariff_plan", T.StringType(), True),
        T.StructField("zone", T.StringType(), True),
    ]
)

_INTERVAL = timedelta(minutes=15)
# Fixed window start keeps the dataset deterministic and independent of the run date.
_WINDOW_START = datetime(2000, 1, 3, 0, 0)


@dataclass(frozen=True)
class GeneratorConfig:
    """Settings for the synthetic dataset."""

    meters: int = 10
    intervals_per_meter: int = 48
    seed: int = 42
    defect_ratios: Mapping[Defect, float] | None = None

    @property
    def clean_rows(self) -> int:
        """Number of clean rows before duplicates are appended."""
        return self.meters * self.intervals_per_meter


class SyntheticMeterReadings:
    """Builds the synthetic readings as plain Python objects."""

    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self._config = config or GeneratorConfig()
        self._ratios = dict(self._config.defect_ratios or DEFAULT_DEFECT_RATIOS)

    def generate(self) -> list[MeterReading]:
        """Return clean readings with injected defects and appended duplicates."""
        rng = random.Random(self._config.seed)
        readings = self._clean_readings(rng)
        defects = [d for d in Defect if d is not Defect.DUPLICATE]
        positions = list(range(len(readings)))
        rng.shuffle(positions)
        cursor = 0
        for defect in defects:
            count = self._count(defect, len(readings))
            for index in positions[cursor : cursor + count]:
                readings[index] = self._apply(defect, readings[index], rng)
            cursor += count
        duplicates = self._duplicates(readings, positions[cursor:], rng)
        return readings + duplicates

    def _clean_readings(self, rng: random.Random) -> list[MeterReading]:
        readings: list[MeterReading] = []
        for meter_index in range(self._config.meters):
            meter_id = f"MTR-{meter_index + 1:03d}"
            zone = ZONES[meter_index % len(ZONES)]
            tariff = TARIFF_PLANS[meter_index % len(TARIFF_PLANS)]
            for step in range(self._config.intervals_per_meter):
                ts = _WINDOW_START + step * _INTERVAL
                readings.append(
                    MeterReading(
                        reading_id=f"R-{len(readings) + 1:05d}",
                        meter_id=meter_id,
                        reading_ts=ts,
                        kwh_used=round(self._daily_pattern(step) * rng.uniform(0.8, 1.2), 3),
                        voltage=round(rng.gauss(230.0, 3.0), 1),
                        tariff_plan=tariff,
                        zone=zone,
                    )
                )
        return readings

    @staticmethod
    def _daily_pattern(step: int) -> float:
        """Typical household use per 15 minutes: low at night, peaks morning and evening."""
        hour = (step % 96) / 4
        if hour < 6:
            return 0.08
        if hour < 9:
            return 0.45
        if hour < 17:
            return 0.22
        if hour < 22:
            return 0.55
        return 0.15

    def _count(self, defect: Defect, total: int) -> int:
        ratio = self._ratios.get(defect, 0.0)
        if ratio < 0:
            raise ValueError(f"Defect ratio for {defect} must not be negative")
        return round(total * ratio)

    @staticmethod
    def _apply(defect: Defect, reading: MeterReading, rng: random.Random) -> MeterReading:
        if defect is Defect.MISSING_METER_ID:
            return replace(reading, meter_id=None)
        if defect is Defect.MISSING_TIMESTAMP:
            return replace(reading, reading_ts=None)
        if defect is Defect.NEGATIVE_KWH:
            return replace(reading, kwh_used=-round(rng.uniform(0.05, 1.5), 3))
        if defect is Defect.KWH_SPIKE:
            return replace(reading, kwh_used=round(rng.uniform(55.0, 400.0), 3))
        if defect is Defect.INVALID_VOLTAGE:
            voltage = rng.choice([rng.uniform(150.0, 195.0), rng.uniform(265.0, 300.0)])
            return replace(reading, voltage=round(voltage, 1))
        if defect is Defect.UNKNOWN_TARIFF:
            return replace(reading, tariff_plan=rng.choice(["legacy", "flat_rate_old"]))
        if defect is Defect.UNKNOWN_ZONE:
            return replace(reading, zone=rng.choice(["central", "unknown"]))
        if defect is Defect.FUTURE_TIMESTAMP:
            return replace(reading, reading_ts=datetime(2999, 1, 1) + rng.randrange(96) * _INTERVAL)
        if defect is Defect.VOLTAGE_DRIFT:
            voltage = rng.choice([rng.uniform(204.0, 214.0), rng.uniform(246.0, 256.0)])
            return replace(reading, voltage=round(voltage, 1))
        if defect is Defect.HIGH_USAGE:
            return replace(reading, kwh_used=round(rng.uniform(5.5, 12.0), 3))
        raise ValueError(f"Unsupported defect: {defect}")

    def _duplicates(
        self, readings: list[MeterReading], remaining: list[int], rng: random.Random
    ) -> list[MeterReading]:
        count = self._count(Defect.DUPLICATE, len(readings))
        chosen = [i for i in remaining if readings[i].meter_id and readings[i].reading_ts][:count]
        duplicates: list[MeterReading] = []
        for offset, index in enumerate(chosen):
            source = readings[index]
            duplicates.append(replace(source, reading_id=f"R-D{offset + 1:04d}"))
        rng.shuffle(duplicates)
        return duplicates


class SyntheticReadingSource:
    """A ``ReadingSource`` that serves the synthetic dataset as a DataFrame."""

    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self._generator = SyntheticMeterReadings(config)

    def readings(self) -> list[MeterReading]:
        """Return the generated readings."""
        return self._generator.generate()

    def read(self, spark: SparkSession) -> DataFrame:
        """Return the generated readings as a Spark DataFrame."""
        rows = [reading.as_tuple() for reading in self.readings()]
        return spark.createDataFrame(rows, schema=READING_SCHEMA)


class ParquetReadingSource:
    """A ``ReadingSource`` that reads bronze readings from a Parquet path."""

    def __init__(self, path: str | Path) -> None:
        self._path = str(path)

    def read(self, spark: SparkSession) -> DataFrame:
        """Read the Parquet readings."""
        return spark.read.parquet(self._path)


class TableReadingSource:
    """A ``ReadingSource`` that reads bronze readings from a catalog table."""

    def __init__(self, table_name: str) -> None:
        self._table_name = table_name

    def read(self, spark: SparkSession) -> DataFrame:
        """Read the catalog table."""
        return spark.table(self._table_name)
