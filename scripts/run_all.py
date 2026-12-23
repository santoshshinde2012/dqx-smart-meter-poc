#!/usr/bin/env python3
"""Single-command end-to-end runner for the Smart Meter DQX Quality Gate POC."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from dqx_smart_meter.e2e import DqxEndToEndOrchestrator


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the complete Smart Meter DQX pipeline, benchmarks, and stress suite."
    )
    parser.add_argument("--rules", type=Path, default=Path("config/smart_meter_checks.yml"))
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--tiers", type=str, default="5000,25000,50000")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    tiers = tuple(int(x.strip()) for x in str(args.tiers).split(",") if x.strip())
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("dqx-smart-meter-e2e")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        orchestrator = DqxEndToEndOrchestrator(
            spark=spark,
            rules_path=args.rules,
            output_dir=args.output,
            scale_tiers=tiers,
        )
        summary = orchestrator.run(summary_out=args.output / "e2e_summary.json")
        print(summary.format_report())
        return 0 if summary.all_passed else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
