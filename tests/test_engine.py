"""Tests for the DQX split, quarantine reasons and warning handling."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dqx_smart_meter.data.generator import SyntheticReadingSource
from dqx_smart_meter.engine.dqx_engine import DqxQualityGateEngine
from dqx_smart_meter.rules.loader import YamlRuleRepository


@pytest.fixture(scope="module")
def gate(spark: SparkSession, rules_path: Path):
    bronze = SyntheticReadingSource().read(spark)
    rules = YamlRuleRepository(rules_path).load()
    return bronze, DqxQualityGateEngine(spark).apply(bronze, rules)


def _rules_of(frame: DataFrame) -> set[str]:
    rows = frame.select(F.explode("failed_rules").alias("rule")).distinct().collect()
    return {row["rule"] for row in rows}


def test_split_covers_every_input_row(gate) -> None:
    bronze, result = gate
    assert result.valid.count() + result.quarantined.count() == bronze.count()


def test_quarantine_has_reasons_and_valid_has_no_errors(gate) -> None:
    _, result = gate
    assert result.quarantined.where(F.col("_errors").isNull()).count() == 0
    assert "_errors" not in result.valid.columns
    assert result.quarantined.where(F.size("failure_reasons") < 1).count() == 0


def test_each_defect_type_is_quarantined_with_its_rule(gate) -> None:
    _, result = gate
    assert {
        "meter_id_is_present",
        "reading_ts_is_present",
        "kwh_used_is_not_negative",
        "kwh_used_has_no_spike",
        "voltage_is_in_range",
        "tariff_plan_is_known",
        "zone_is_known",
        "reading_ts_is_not_in_future",
        "reading_is_not_duplicate",
    } <= _rules_of(result.quarantined)


def test_duplicates_quarantine_both_copies(gate) -> None:
    _, result = gate
    duplicates = result.quarantined.where(F.array_contains("failed_rules", "reading_is_not_duplicate"))
    copies = duplicates.where(F.col("reading_id").startswith("R-D")).count()
    assert copies > 0
    assert duplicates.count() == 2 * copies


def test_warning_only_rows_stay_in_silver_and_are_flagged(gate) -> None:
    _, result = gate
    warned = result.valid.where(F.size("warning_rules") > 0)
    assert warned.count() > 0
    assert result.valid.where(F.array_contains("warning_rules", "kwh_used_is_typical_for_home")).count() > 0
    assert result.valid.where(F.array_contains("warning_rules", "voltage_is_near_nominal")).count() > 0


def test_silver_rows_satisfy_error_rules(gate) -> None:
    _, result = gate
    silver = result.valid
    assert silver.where("meter_id IS NULL OR reading_ts IS NULL").count() == 0
    assert silver.where("kwh_used < 0 OR kwh_used > 50").count() == 0
    assert silver.where("voltage < 200 OR voltage > 260").count() == 0
    assert silver.groupBy("meter_id", "reading_ts").count().where("count > 1").count() == 0
