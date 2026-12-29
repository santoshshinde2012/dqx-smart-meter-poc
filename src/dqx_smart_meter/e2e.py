"""Zero-friction end-to-end orchestrator for the Smart Meter DQX Quality Gate POC."""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from dqx_smart_meter.benchmarks.scale_experiments import DqxDeepExperimentSuite
from dqx_smart_meter.container import PipelineSettings, build_pipeline


@dataclass(frozen=True)
class DqxEndToEndSummary:
    """Consolidated end-to-end verification summary for DQX smart meter POC."""

    pipeline_input_rows: int
    pipeline_valid_rows: int
    pipeline_quarantined_rows: int
    pipeline_warning_rows: int
    pipeline_rule_count: int
    silver_warning_rows: int
    quarantined_warning_rows: int
    scale_tiers_completed: int
    profiler_candidate_rules: int
    profiler_unreviewed_quarantine_pct: float
    stress_null_spike_quarantined: int
    stress_cross_column_quarantined: int
    stress_schema_drift_preserved: bool
    all_passed: bool
    elapsed_seconds: float
    deep_experiments_path: str

    def format_report(self) -> str:
        """Render a concise human-readable end-to-end summary."""
        status = "PASS" if self.all_passed else "FAIL"
        lines = [
            "================================================================",
            f"Databricks Labs DQX Smart Meter Gate — End-to-End Summary [{status}]",
            "================================================================",
            f"  Core YAML gate       : {self.pipeline_rule_count} rules, {self.pipeline_input_rows} in -> "
            f"{self.pipeline_valid_rows} valid / {self.pipeline_quarantined_rows} quarantined "
            f"({self.pipeline_warning_rows} rows with warnings)",
            f"  Warnings by output   : {self.silver_warning_rows} Silver / "
            f"{self.quarantined_warning_rows} quarantine",
            f"  Scale overhead tiers : {self.scale_tiers_completed} tiers benchmarked",
            f"  DQProfiler demo      : {self.profiler_candidate_rules} generated rules -> "
            f"{self.profiler_unreviewed_quarantine_pct:.1f}% unreviewed quarantine",
            f"  Null-spike stress    : {self.stress_null_spike_quarantined}/100 quarantined",
            f"  Cross-column stress  : {self.stress_cross_column_quarantined}/20 quarantined",
            f"  Schema drift guard   : {'PASS' if self.stress_schema_drift_preserved else 'FAIL'}",
            f"  Elapsed time         : {self.elapsed_seconds:.2f}s",
            f"  Deep experiments JSON: {self.deep_experiments_path}",
            "================================================================",
        ]
        return "\n".join(lines)


class DqxEndToEndOrchestrator:
    """Runs core DQX pipeline, scale benchmarks, profiler demo, and stress tests."""

    def __init__(
        self,
        spark: SparkSession,
        rules_path: Path,
        output_dir: Path,
        scale_tiers: Sequence[int] = (5_000, 25_000, 50_000),
    ) -> None:
        self._spark = spark
        self._rules_path = rules_path
        self._output_dir = output_dir
        self._scale_tiers = tuple(scale_tiers)

    def run(self, summary_out: Path | None = None) -> DqxEndToEndSummary:
        """Execute all stages in one SparkSession and return a typed summary."""
        started = time.perf_counter()
        self._output_dir.mkdir(parents=True, exist_ok=True)

        # Stage 1: Core synthetic generation + Bronze/Silver/Quarantine YAML checks
        settings = PipelineSettings(
            rules_path=self._rules_path,
            sink_kind="parquet",
            output_dir=self._output_dir / "pipeline",
        )
        outcome = build_pipeline(self._spark, settings).run()

        # Stage 2-4: 5k/25k/50k overhead benchmark + DQProfiler demo + stress suite
        deep_json = self._output_dir / "deep_experiments.json"
        deep_report = DqxDeepExperimentSuite(
            spark=self._spark,
            rules_path=self._rules_path,
            work_dir=self._output_dir / "benchmarks",
            scale_tiers=self._scale_tiers,
        ).run_all(json_out=deep_json)

        pipeline_ok = (
            outcome.summary.input_rows > 0
            and outcome.summary.is_balanced()
            and outcome.summary.quarantined_rows > 0
        )
        tiers_ok = len(deep_report.scale_tiers) == len(self._scale_tiers) and all(
            t.valid_rows + t.quarantined_rows == t.total_rows for t in deep_report.scale_tiers
        )
        profiler_ok = deep_report.profiler_discovery.candidate_rule_count > 0
        stress_ok = deep_report.edge_case_stress.all_passed

        all_passed = pipeline_ok and tiers_ok and profiler_ok and stress_ok
        summary = DqxEndToEndSummary(
            pipeline_input_rows=outcome.summary.input_rows,
            pipeline_valid_rows=outcome.summary.valid_rows,
            pipeline_quarantined_rows=outcome.summary.quarantined_rows,
            pipeline_warning_rows=outcome.summary.warning_rows,
            pipeline_rule_count=outcome.rule_count,
            silver_warning_rows=outcome.summary.silver_warning_rows,
            quarantined_warning_rows=outcome.summary.quarantined_warning_rows,
            scale_tiers_completed=len(deep_report.scale_tiers),
            profiler_candidate_rules=deep_report.profiler_discovery.candidate_rule_count,
            profiler_unreviewed_quarantine_pct=(deep_report.profiler_discovery.quarantined_pct_unreviewed),
            stress_null_spike_quarantined=(deep_report.edge_case_stress.null_spike_quarantined_rows),
            stress_cross_column_quarantined=(deep_report.edge_case_stress.cross_column_quarantined_rows),
            stress_schema_drift_preserved=(deep_report.edge_case_stress.schema_drift_extra_column_preserved),
            all_passed=all_passed,
            elapsed_seconds=round(time.perf_counter() - started, 2),
            deep_experiments_path=str(deep_json),
        )

        if summary_out is not None:
            summary_out.parent.mkdir(parents=True, exist_ok=True)
            summary_out.write_text(json.dumps(asdict(summary), indent=2) + "\n", encoding="utf-8")
        return summary
