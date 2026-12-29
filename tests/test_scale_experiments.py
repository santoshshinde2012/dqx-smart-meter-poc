from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from dqx_smart_meter.benchmarks.scale_experiments import (
    DqxDeepExperimentSuite,
    DqxEdgeCaseStressExperiment,
    DqxProfilerDiscoveryExperiment,
)

RULES_PATH = Path("config/smart_meter_checks.yml")


def test_profiler_discovery_generates_and_evaluates_rules(spark: SparkSession) -> None:
    res = DqxProfilerDiscoveryExperiment(spark=spark, baseline_rows=200, eval_rows=200).run()
    assert res.candidate_rule_count > 0
    assert res.valid_rows_with_generated_rules + res.quarantined_rows_with_generated_rules == 200
    assert res.quarantined_rows_with_generated_rules > 0


def test_edge_case_null_spike_cross_column_and_schema_drift(spark: SparkSession) -> None:
    res = DqxEdgeCaseStressExperiment(spark=spark, rules_path=RULES_PATH).run()
    assert res.null_spike_quarantined_rows == 100
    assert res.cross_column_quarantined_rows == 20
    assert res.schema_drift_extra_column_preserved is True
    assert res.all_passed is True


def test_scale_overhead_benchmark_suite(spark: SparkSession, tmp_path: Path) -> None:
    json_out = tmp_path / "dqx_deep.json"
    report = DqxDeepExperimentSuite(
        spark=spark,
        rules_path=RULES_PATH,
        work_dir=tmp_path / "bench",
        scale_tiers=(500, 1000),
    ).run_all(json_out=json_out)
    assert json_out.exists()
    assert len(report.scale_tiers) == 2
    for tier in report.scale_tiers:
        assert tier.valid_rows + tier.quarantined_rows == tier.total_rows
        assert tier.rule_count == 13
        assert tier.quarantined_rows > 0
        assert tier.plain_rows_per_sec > 0
        assert tier.dqx_rows_per_sec > 0
    assert report.edge_case_stress.all_passed is True


def test_end_to_end_orchestrator_runs_all_stages(spark, tmp_path: Path) -> None:
    from dqx_smart_meter.e2e import DqxEndToEndOrchestrator

    summary_out = tmp_path / "e2e_summary.json"
    summary = DqxEndToEndOrchestrator(
        spark=spark,
        rules_path=RULES_PATH,
        output_dir=tmp_path / "out",
        scale_tiers=(200, 400),
    ).run(summary_out=summary_out)

    assert summary.all_passed is True
    assert summary.pipeline_rule_count == 12
    assert "12 rules, 488 in" in summary.format_report()
    assert "22 Silver / 13 quarantine" in summary.format_report()
    assert summary.scale_tiers_completed == 2
    assert summary.profiler_candidate_rules > 0
    assert summary.stress_null_spike_quarantined == 100
    assert summary.stress_cross_column_quarantined == 20
    assert summary.stress_schema_drift_preserved is True
    assert summary_out.exists()
