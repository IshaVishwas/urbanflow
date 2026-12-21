"""Run the full PySpark Silver -> Gold pipeline in a single SparkSession."""

from __future__ import annotations

import argparse
import sys
import time
from typing import Any

from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import load_spark_config
from urbanflow.spark.gold_job import SparkGoldJob
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import SparkSilverJob


def run_all(output_format: str | None = None) -> dict[str, Any]:
    """Execute SparkSilverJob then SparkGoldJob sharing one SparkSession."""
    spark_cfg = load_spark_config(output_format=output_format)
    configure_logging(spark_cfg.base.log_level)

    spark = get_spark("urbanflow-spark-pipeline", delta=(spark_cfg.output_format == "delta"))
    try:
        t0 = time.perf_counter()
        silver_report = SparkSilverJob(spark_cfg, spark=spark).run()
        silver_sec = time.perf_counter() - t0

        t1 = time.perf_counter()
        gold_report = SparkGoldJob(spark_cfg, spark=spark).run()
        gold_sec = time.perf_counter() - t1
    finally:
        spark.stop()

    sc = silver_report["counts"]
    gc = gold_report["counts"]
    print(
        f"Format: {spark_cfg.output_format} | Output root: {spark_cfg.output_root.as_posix()}"
    )
    print(
        f"Silver ({silver_sec:.2f}s): "
        f"input={sc['input_rows']} accepted={sc['accepted_rows']} "
        f"quarantined={sc['quarantined_rows']} suspicious={sc['suspicious_accepted_rows']}"
    )
    print(
        f"Gold   ({gold_sec:.2f}s): "
        f"baselines={gc['segment_baselines_rows']} observations={gc['observation_congestion_rows']} "
        f"hourly={gc['hourly_segment_metrics_rows']} borough={gc['borough_period_metrics_rows']}"
    )
    print(f"Total  ({silver_sec + gold_sec:.2f}s)")
    return {"silver": silver_report, "gold": gold_report}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark Silver and Gold pipeline.")
    parser.add_argument(
        "--format",
        choices=["delta", "parquet"],
        default=None,
        help="Output format override (default from configs/spark.yaml).",
    )
    args = parser.parse_args(argv)
    try:
        run_all(output_format=args.format)
    except Exception as exc:
        print(f"Spark pipeline failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
