"""Deep scale benchmarks, DQProfiler auto-rule discovery, and edge-case stress tests.

Follows SOLID principles:
- Single Responsibility: each experiment class tests one production dimension.
- Dependency Inversion: depends on SparkSession, RuleRepository, and DQX engine adapters.
"""

from __future__ import annotations

import json
import shutil
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.profiler.profiler import DQProfiler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dqx_smart_meter.domain.models import Criticality, QualityRuleSpec
from dqx_smart_meter.engine.dqx_engine import (
    DqxQualityGateEngine,
    local_workspace_client,
)
from dqx_smart_meter.rules.loader import YamlRuleRepository


@dataclass(frozen=True)
class DqxOverheadTierResult:
    """Measured wall-clock & throughput overhead of DQX quarantine split vs plain PySpark."""

    total_rows: int
    rule_count: int
    plain_ingest_ms: float
    dqx_gate_ms: float
    overhead_ms: float
    overhead_pct: float
    plain_rows_per_sec: float
    dqx_rows_per_sec: float
    valid_rows: int
    quarantined_rows: int
    warning_rows: int


@dataclass(frozen=True)
class ProfilerDiscoveryResult:
    """Outcome of running DQProfiler + DQGenerator on baseline readings and testing on drifted data."""

    profiled_rows: int
    candidate_rule_count: int
    candidate_rule_names: list[str]
    eval_rows: int
    valid_rows_with_generated_rules: int
    quarantined_rows_with_generated_rules: int
    quarantined_pct_unreviewed: float


@dataclass(frozen=True)
class EdgeCaseStressResult:
    """Results for custom cross-column business rule, null-spike, and schema-drift stress tests."""

    null_spike_input_rows: int
    null_spike_quarantined_rows: int
    cross_column_injected_violations: int
    cross_column_quarantined_rows: int
    schema_drift_extra_column_preserved: bool
    all_passed: bool


@dataclass(frozen=True)
class DqxDeepExperimentReport:
    """Machine-readable report combining all three DQX deep experiments."""

    scale_tiers: list[DqxOverheadTierResult]
    profiler_discovery: ProfilerDiscoveryResult
    edge_case_stress: EdgeCaseStressResult

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2) + "\n"


def build_scaled_meter_dataframe(spark: SparkSession, total_rows: int) -> DataFrame:
    """Deterministically generate total_rows smart-meter readings in PySpark.

    Injects realistic fault rates (~10% error faults + ~4% warn-only readings) so
    both valid and quarantine paths do real work at every scale tier.
    """
    base = spark.range(1, total_rows + 1)
    base_ts = F.timestamp_seconds(F.lit(0))
    return base.select(
        F.when((F.col("id") % 50) == 0, F.lit(None).cast("string"))
        .otherwise(F.concat(F.lit("MTR-"), F.lpad((F.col("id") % 500).cast("string"), 4, "0")))
        .alias("meter_id"),
        (base_ts + F.expr("INTERVAL 1 SECOND") * (F.col("id") * 15)).alias("reading_ts"),
        F.when((F.col("id") % 50) == 1, F.lit(-1.5))
        .when((F.col("id") % 50) == 2, F.lit(75.0))
        .when((F.col("id") % 25) == 3, F.lit(6.2))
        .otherwise(F.round(F.lit(0.5) + ((F.col("id") % 40) * F.lit(0.08)), 3))
        .alias("kwh_used"),
        F.when((F.col("id") % 50) == 4, F.lit(175.0))
        .otherwise(F.round(F.lit(225.0) + ((F.col("id") % 14) - 7) * F.lit(1.2), 2))
        .alias("voltage"),
        F.when((F.col("id") % 50) == 5, F.lit("unknown_plan"))
        .when((F.col("id") % 3) == 0, F.lit("standard"))
        .when((F.col("id") % 3) == 1, F.lit("time_of_use"))
        .otherwise(F.lit("prepaid"))
        .alias("tariff_plan"),
        F.when((F.col("id") % 4) == 0, F.lit("north"))
        .when((F.col("id") % 4) == 1, F.lit("south"))
        .when((F.col("id") % 4) == 2, F.lit("east"))
        .otherwise(F.lit("west"))
        .alias("zone"),
    )


def custom_cross_column_rule() -> QualityRuleSpec:
    """Custom cross-column business rule: prepaid meters cannot exceed 4.5 kWh at low voltage (<215V)."""
    return QualityRuleSpec(
        name="prepaid_low_voltage_load_guard",
        criticality=Criticality.ERROR,
        function="sql_expression",
        arguments={
            "expression": "NOT (tariff_plan = 'prepaid' AND voltage < 215 AND kwh_used > 4.5)",
            "msg": "prepaid meter reported >4.5 kWh during low-voltage brownout (<215V)",
            "columns": ["tariff_plan", "voltage", "kwh_used"],
        },
        description="Cross-column electrical sanity rule combining tariff, voltage, and kWh.",
    )


class DqxScaleOverheadBenchmark:
    """Compares plain PySpark Parquet ingest vs DQX quarantine split across scale tiers."""

    def __init__(
        self,
        spark: SparkSession,
        rules_path: Path,
        work_dir: Path,
        scale_tiers: Sequence[int] = (5_000, 25_000, 50_000),
    ) -> None:
        self._spark = spark
        self._rules = tuple(YamlRuleRepository(rules_path).load()) + (custom_cross_column_rule(),)
        self._work_dir = work_dir
        self._scale_tiers = tuple(scale_tiers)
        self._engine = DqxQualityGateEngine(spark=spark, workspace_client_factory=local_workspace_client)

    def run(self) -> list[DqxOverheadTierResult]:
        if self._work_dir.exists():
            shutil.rmtree(self._work_dir)
        self._work_dir.mkdir(parents=True, exist_ok=True)
        warm_df = build_scaled_meter_dataframe(self._spark, 100)
        warm_res = self._engine.apply(warm_df, self._rules)
        warm_res.valid.count()
        return [self._run_tier(n) for n in self._scale_tiers]

    def _run_tier(self, total_rows: int) -> DqxOverheadTierResult:
        tier_dir = self._work_dir / f"tier_{total_rows}"
        bronze_path = tier_dir / "bronze.parquet"
        plain_out = tier_dir / "plain_silver.parquet"
        dqx_valid_out = tier_dir / "dqx_silver.parquet"
        dqx_quar_out = tier_dir / "dqx_quarantine.parquet"

        build_scaled_meter_dataframe(self._spark, total_rows).write.mode("overwrite").parquet(
            str(bronze_path)
        )

        t0 = time.perf_counter()
        plain_df = self._spark.read.parquet(str(bronze_path))
        plain_df.write.mode("overwrite").parquet(str(plain_out))
        plain_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        t1 = time.perf_counter()
        dqx_in = self._spark.read.parquet(str(bronze_path))
        gate = self._engine.apply(dqx_in, self._rules)
        gate.valid.write.mode("overwrite").parquet(str(dqx_valid_out))
        gate.quarantined.write.mode("overwrite").parquet(str(dqx_quar_out))
        dqx_ms = round((time.perf_counter() - t1) * 1000.0, 2)

        valid_rows = self._spark.read.parquet(str(dqx_valid_out)).count()
        quarantined_rows = self._spark.read.parquet(str(dqx_quar_out)).count()
        warning_rows = (
            self._spark.read.parquet(str(dqx_valid_out)).filter(F.size(F.col("warning_rules")) > 0).count()
        )

        overhead_ms = round(dqx_ms - plain_ms, 2)
        overhead_pct = round((overhead_ms / plain_ms) * 100.0, 1) if plain_ms > 0 else 0.0
        plain_rps = round(total_rows / (plain_ms / 1000.0), 1) if plain_ms > 0 else 0.0
        dqx_rps = round(total_rows / (dqx_ms / 1000.0), 1) if dqx_ms > 0 else 0.0

        return DqxOverheadTierResult(
            total_rows=total_rows,
            rule_count=len(self._rules),
            plain_ingest_ms=plain_ms,
            dqx_gate_ms=dqx_ms,
            overhead_ms=overhead_ms,
            overhead_pct=overhead_pct,
            plain_rows_per_sec=plain_rps,
            dqx_rows_per_sec=dqx_rps,
            valid_rows=valid_rows,
            quarantined_rows=quarantined_rows,
            warning_rows=warning_rows,
        )


class DqxProfilerDiscoveryExperiment:
    """Runs DQProfiler + DQGenerator on a clean baseline and evaluates unreviewed rules on live data."""

    def __init__(self, spark: SparkSession, baseline_rows: int = 1_000, eval_rows: int = 1_000) -> None:
        self._spark = spark
        self._baseline_rows = baseline_rows
        self._eval_rows = eval_rows

    def run(self) -> ProfilerDiscoveryResult:
        ws = local_workspace_client()
        base_ts = F.timestamp_seconds(F.lit(0))
        clean_df = self._spark.range(1, self._baseline_rows + 1).select(
            F.concat(F.lit("MTR-"), F.lpad((F.col("id") % 100).cast("string"), 4, "0")).alias("meter_id"),
            (base_ts + F.expr("INTERVAL 1 MINUTE") * F.col("id")).alias("reading_ts"),
            F.round(F.lit(0.8) + (F.col("id") % 12) * F.lit(0.1), 2).alias("kwh_used"),
            F.round(F.lit(228.0) + (F.col("id") % 5) * F.lit(1.0), 1).alias("voltage"),
            F.when((F.col("id") % 2) == 0, F.lit("standard"))
            .otherwise(F.lit("time_of_use"))
            .alias("tariff_plan"),
            F.when((F.col("id") % 2) == 0, F.lit("north")).otherwise(F.lit("south")).alias("zone"),
        )

        profiler = DQProfiler(ws)
        _, profiles = profiler.profile(clean_df)
        generator = DQGenerator(ws)
        candidate_checks = generator.generate_dq_rules(profiles, criticality="error")

        eval_df = build_scaled_meter_dataframe(self._spark, self._eval_rows)
        dq_engine = DQEngine(ws)
        valid_df, quar_df = dq_engine.apply_checks_by_metadata_and_split(eval_df, candidate_checks)
        valid_cnt = valid_df.count()
        quar_cnt = quar_df.count()
        quar_pct = round((quar_cnt / self._eval_rows) * 100.0, 1) if self._eval_rows > 0 else 0.0

        names = [
            (
                f"{c.get('check', {}).get('function', 'unknown')}"
                f"({c.get('check', {}).get('arguments', {}).get('column', '')})"
            )
            for c in candidate_checks
        ]
        return ProfilerDiscoveryResult(
            profiled_rows=self._baseline_rows,
            candidate_rule_count=len(candidate_checks),
            candidate_rule_names=names,
            eval_rows=self._eval_rows,
            valid_rows_with_generated_rules=valid_cnt,
            quarantined_rows_with_generated_rules=quar_cnt,
            quarantined_pct_unreviewed=quar_pct,
        )


class DqxEdgeCaseStressExperiment:
    """Tests null-spike resilience, custom cross-column rules, and bronze schema drift."""

    def __init__(self, spark: SparkSession, rules_path: Path) -> None:
        self._spark = spark
        self._rules = tuple(YamlRuleRepository(rules_path).load()) + (custom_cross_column_rule(),)
        self._engine = DqxQualityGateEngine(spark=spark, workspace_client_factory=local_workspace_client)

    def run(self) -> EdgeCaseStressResult:
        base_ts = F.timestamp_seconds(F.lit(0))

        null_df = self._spark.range(1, 201).select(
            F.when(F.col("id") <= 50, F.lit(None).cast("string"))
            .otherwise(F.concat(F.lit("MTR-"), F.col("id").cast("string")))
            .alias("meter_id"),
            (base_ts + F.expr("INTERVAL 1 MINUTE") * F.col("id")).alias("reading_ts"),
            F.when((F.col("id") > 50) & (F.col("id") <= 100), F.lit(None).cast("double"))
            .otherwise(F.lit(1.5))
            .alias("kwh_used"),
            F.lit(230.0).alias("voltage"),
            F.lit("standard").alias("tariff_plan"),
            F.lit("north").alias("zone"),
        )
        null_res = self._engine.apply(null_df, self._rules)
        null_quar = null_res.quarantined.count()

        cc_df = self._spark.range(1, 101).select(
            F.concat(F.lit("MTR-CC-"), F.col("id").cast("string")).alias("meter_id"),
            (base_ts + F.expr("INTERVAL 1 MINUTE") * F.col("id")).alias("reading_ts"),
            F.when(F.col("id") <= 20, F.lit(8.0)).otherwise(F.lit(1.8)).alias("kwh_used"),
            F.when(F.col("id") <= 20, F.lit(210.0)).otherwise(F.lit(230.0)).alias("voltage"),
            F.lit("prepaid").alias("tariff_plan"),
            F.lit("west").alias("zone"),
            F.lit("fw-2.4.1").alias("firmware_version"),
        )
        cc_res = self._engine.apply(cc_df, self._rules)
        cc_quar = cc_res.quarantined.count()
        drift_preserved = "firmware_version" in cc_res.valid.columns

        return EdgeCaseStressResult(
            null_spike_input_rows=200,
            null_spike_quarantined_rows=null_quar,
            cross_column_injected_violations=20,
            cross_column_quarantined_rows=cc_quar,
            schema_drift_extra_column_preserved=drift_preserved,
            all_passed=(null_quar == 100 and cc_quar == 20 and drift_preserved),
        )


class DqxDeepExperimentSuite:
    """Orchestrates all three DQX deep experiments and writes a JSON report."""

    def __init__(
        self,
        spark: SparkSession,
        rules_path: Path,
        work_dir: Path,
        scale_tiers: Sequence[int] = (5_000, 25_000, 50_000),
    ) -> None:
        self._scale = DqxScaleOverheadBenchmark(
            spark=spark,
            rules_path=rules_path,
            work_dir=work_dir / "scale_overhead",
            scale_tiers=scale_tiers,
        )
        self._profiler = DqxProfilerDiscoveryExperiment(spark=spark)
        self._edge = DqxEdgeCaseStressExperiment(spark=spark, rules_path=rules_path)

    def run_all(self, json_out: Path | None = None) -> DqxDeepExperimentReport:
        report = DqxDeepExperimentReport(
            scale_tiers=self._scale.run(),
            profiler_discovery=self._profiler.run(),
            edge_case_stress=self._edge.run(),
        )
        if json_out is not None:
            json_out.parent.mkdir(parents=True, exist_ok=True)
            json_out.write_text(report.to_json(), encoding="utf-8")
        return report
