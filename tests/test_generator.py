"""Tests for the deterministic synthetic dataset and defect injection."""

from __future__ import annotations

from collections import Counter

from pyspark.sql import SparkSession

from dqx_smart_meter.data.generator import (
    Defect,
    GeneratorConfig,
    SyntheticMeterReadings,
    SyntheticReadingSource,
)


def test_generation_is_deterministic() -> None:
    first = SyntheticMeterReadings().generate()
    second = SyntheticMeterReadings().generate()
    assert first == second


def test_default_size_is_in_requested_range() -> None:
    readings = SyntheticMeterReadings().generate()
    assert 200 <= len(readings) <= 500
    assert len({r.meter_id for r in readings if r.meter_id}) == 10


def test_all_defect_types_are_injected() -> None:
    readings = SyntheticMeterReadings().generate()
    assert any(r.meter_id is None for r in readings)
    assert any(r.reading_ts is None for r in readings)
    assert any(r.kwh_used is not None and r.kwh_used < 0 for r in readings)
    assert any(r.kwh_used is not None and r.kwh_used > 50 for r in readings)
    assert any(r.voltage is not None and not 200 <= r.voltage <= 260 for r in readings)
    assert any(r.tariff_plan not in {"standard", "time_of_use", "prepaid"} for r in readings)
    assert any(r.zone not in {"north", "south", "east", "west"} for r in readings)
    assert any(r.reading_ts is not None and r.reading_ts.year == 2999 for r in readings)
    keys = Counter((r.meter_id, r.reading_ts) for r in readings if r.meter_id and r.reading_ts)
    assert any(count > 1 for count in keys.values())


def test_zero_ratios_produce_clean_data() -> None:
    config = GeneratorConfig(defect_ratios={defect: 0.0 for defect in Defect})
    readings = SyntheticMeterReadings(config).generate()
    assert len(readings) == config.clean_rows
    assert all(r.meter_id and r.reading_ts for r in readings)
    assert all(r.kwh_used is not None and 0 <= r.kwh_used <= 5 for r in readings)


def test_defect_ratio_controls_count() -> None:
    ratios = {defect: 0.0 for defect in Defect}
    ratios[Defect.NEGATIVE_KWH] = 0.05
    readings = SyntheticMeterReadings(GeneratorConfig(defect_ratios=ratios)).generate()
    negatives = [r for r in readings if r.kwh_used is not None and r.kwh_used < 0]
    assert len(negatives) == round(480 * 0.05)


def test_negative_ratio_rejected() -> None:
    ratios = {Defect.NEGATIVE_KWH: -0.1}
    try:
        SyntheticMeterReadings(GeneratorConfig(defect_ratios=ratios)).generate()
    except ValueError as exc:
        assert "negative" in str(exc)
    else:
        raise AssertionError("negative ratio should fail")


def test_source_returns_dataframe(spark: SparkSession) -> None:
    frame = SyntheticReadingSource().read(spark)
    assert frame.columns == [
        "reading_id",
        "meter_id",
        "reading_ts",
        "kwh_used",
        "voltage",
        "tariff_plan",
        "zone",
    ]
    assert frame.count() == len(SyntheticMeterReadings().generate())
