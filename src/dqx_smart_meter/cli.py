"""Command line entrypoint for local runs."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from dqx_smart_meter.container import PipelineSettings, build_pipeline
from dqx_smart_meter.reporting import format_report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(description="Run the smart meter DQX quality gate.")
    parser.add_argument("--rules", type=Path, default=Path("config/smart_meter_checks.yml"))
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--sink", choices=["parquet", "table"], default="parquet")
    parser.add_argument("--namespace", default="workspace.dqx_smart_meter_poc")
    parser.add_argument("--input-parquet", type=Path, default=None)
    parser.add_argument("--meters", type=int, default=10)
    parser.add_argument("--intervals", type=int, default=48)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the pipeline and print the report."""
    args = parse_args(argv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("dqx-smart-meter-quality-gate")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    settings = PipelineSettings(
        rules_path=args.rules,
        sink_kind=args.sink,
        output_dir=args.output,
        target_namespace=args.namespace,
        input_parquet=args.input_parquet,
        meters=args.meters,
        intervals_per_meter=args.intervals,
        seed=args.seed,
    )
    outcome = build_pipeline(spark, settings).run()
    print(format_report(outcome))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
