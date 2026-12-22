"""Run the full or incremental PySpark Silver -> Gold pipeline in a single SparkSession."""

from __future__ import annotations

import argparse
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA, atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.gold_job import SparkGoldJob
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import SparkSilverJob, _arrow_schema_to_spark

PROCESSED_BATCHES_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("bronze_rows", LongType(), nullable=False),
        StructField("processed_at_utc", TimestampType(), nullable=False),
        StructField("silver_version", LongType(), nullable=True),
        StructField("gold_mode", StringType(), nullable=False),
    ]
)


def _discover_new_batches(
    spark: SparkSession,
    spark_cfg: SparkConfig,
    max_batches: int | None = None,
) -> list[tuple[str, int]]:
    """Return (batch_id, bronze_rows) for Bronze batches not yet in processed_batches, oldest first."""
    bronze_source_dir = spark_cfg.base.bronze_dir / spark_cfg.base.source.name
    bronze_schema = _arrow_schema_to_spark(BRONZE_ARROW_SCHEMA)
    bronze_df = (
        spark.read.schema(bronze_schema)
        .option("recursiveFileLookup", "true")
        .parquet(str(bronze_source_dir))
    )
    batch_stats = bronze_df.groupBy("batch_id").agg(
        F.min("ingested_at_utc").alias("min_ingested"),
        F.count("*").cast("long").alias("bronze_rows"),
    )

    meta_dir = spark_cfg.output_root / "_meta" / "processed_batches"
    if DeltaTable.isDeltaTable(spark, str(meta_dir)):
        processed_df = spark.read.format("delta").load(str(meta_dir)).select("batch_id")
        pending = batch_stats.join(processed_df, on="batch_id", how="left_anti")
    else:
        pending = batch_stats

    ordered = pending.orderBy(F.col("min_ingested").asc(), F.col("batch_id").asc())
    if max_batches is not None:
        ordered = ordered.limit(max_batches)
    return [(str(r["batch_id"]), int(r["bronze_rows"])) for r in ordered.collect()]


def _record_processed_batches(
    spark: SparkSession,
    spark_cfg: SparkConfig,
    batches: list[tuple[str, int]],
    silver_version: int,
    gold_mode: str,
) -> None:
    """Append processed batch metadata to <delta_root>/_meta/processed_batches."""
    meta_dir = spark_cfg.output_root / "_meta" / "processed_batches"
    meta_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    rows = [(bid, rows_cnt, now, silver_version, gold_mode) for bid, rows_cnt in batches]
    df = spark.createDataFrame(rows, schema=PROCESSED_BATCHES_SCHEMA)
    df.write.format("delta").mode("append").save(str(meta_dir))


def run_all(
    output_format: str | None = None,
    mode: str = "full",
    delta_root: Path | None = None,
    max_batches: int | None = None,
    spark_cfg_override: SparkConfig | None = None,
    spark: SparkSession | None = None,
    status_file: Path | None = None,
) -> dict[str, Any]:
    """Execute SparkSilverJob then SparkGoldJob sharing one SparkSession."""
    spark_cfg = spark_cfg_override or load_spark_config(output_format=output_format)
    if delta_root is not None:
        resolved_root = delta_root if delta_root.is_absolute() else (Path.cwd().resolve() / delta_root)
        spark_cfg = replace(spark_cfg, output_root=resolved_root)

    if mode == "incremental" and spark_cfg.output_format != "delta":
        raise ValueError("Incremental mode requires --format delta")

    configure_logging(spark_cfg.base.log_level)

    own_spark = spark is None
    active_spark = spark or get_spark(
        "urbanflow-spark-pipeline", delta=(spark_cfg.output_format == "delta")
    )
    try:
        if mode == "incremental":
            new_batches = _discover_new_batches(active_spark, spark_cfg, max_batches=max_batches)
            if not new_batches:
                print("No new Bronze batches")
                if status_file is not None:
                    atomic_write_json(
                        status_file,
                        {
                            "mode": "incremental",
                            "new_batches": [],
                            "new_bronze_rows": 0,
                            "affected_links": [],
                            "silver_version": None,
                            "gold_versions": {},
                            "status": "no_new_batches",
                        },
                    )
                return {"status": "no_new_batches", "batches_processed": []}

            batch_ids = [b[0] for b in new_batches]
            t0 = time.perf_counter()
            silver_report = SparkSilverJob(spark_cfg, spark=active_spark).run_incremental(batch_ids)
            silver_sec = time.perf_counter() - t0

            affected_links = silver_report["affected_links"]
            t1 = time.perf_counter()
            gold_report = SparkGoldJob(spark_cfg, spark=active_spark).run_incremental(affected_links)
            gold_sec = time.perf_counter() - t1

            _record_processed_batches(
                spark=active_spark,
                spark_cfg=spark_cfg,
                batches=new_batches,
                silver_version=silver_report["delta_versions"]["traffic_speeds"],
                gold_mode="incremental",
            )

            sc = silver_report["counts"]
            gc = gold_report["counts"]
            print(
                f"Incremental | Batches: {batch_ids} | Affected links: {len(affected_links)} "
                f"| Root: {spark_cfg.output_root.as_posix()}"
            )
            print(
                f"Silver ({silver_sec:.2f}s): "
                f"input={sc['input_rows']} accepted={sc['accepted_rows']} "
                f"quarantined={sc['quarantined_rows']}"
            )
            print(
                f"Gold   ({gold_sec:.2f}s): "
                f"baselines={gc['segment_baselines_rows']} observations={gc['observation_congestion_rows']} "
                f"hourly={gc['hourly_segment_metrics_rows']} borough={gc['borough_period_metrics_rows']}"
            )
            print(f"Total  ({silver_sec + gold_sec:.2f}s)")
            if status_file is not None:
                atomic_write_json(
                    status_file,
                    {
                        "mode": "incremental",
                        "new_batches": batch_ids,
                        "new_bronze_rows": sum(b[1] for b in new_batches),
                        "affected_links": affected_links,
                        "silver_version": silver_report.get("delta_versions", {}).get("traffic_speeds"),
                        "gold_versions": gold_report.get("delta_versions", {}),
                        "status": "completed",
                    },
                )
            return {"silver": silver_report, "gold": gold_report}

        t0 = time.perf_counter()
        silver_report = SparkSilverJob(spark_cfg, spark=active_spark).run()
        silver_sec = time.perf_counter() - t0

        t1 = time.perf_counter()
        gold_report = SparkGoldJob(spark_cfg, spark=active_spark).run()
        gold_sec = time.perf_counter() - t1
    finally:
        if own_spark:
            active_spark.stop()

    sc = silver_report["counts"]
    gc = gold_report["counts"]
    print(f"Format: {spark_cfg.output_format} | Output root: {spark_cfg.output_root.as_posix()}")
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
    if status_file is not None:
        atomic_write_json(
            status_file,
            {
                "mode": "full",
                "new_batches": [],
                "new_bronze_rows": int(sc.get("input_rows", 0)),
                "affected_links": [],
                "silver_version": silver_report.get("delta_versions", {}).get("traffic_speeds"),
                "gold_versions": gold_report.get("delta_versions", {}),
                "status": "completed",
            },
        )
    return {"silver": silver_report, "gold": gold_report}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark Silver and Gold pipeline.")
    parser.add_argument(
        "--format",
        choices=["delta", "parquet"],
        default=None,
        help="Output format override (default from configs/spark.yaml).",
    )
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="Execution mode: full refresh or incremental Delta batches (default: full).",
    )
    parser.add_argument(
        "--delta-root",
        default=None,
        help="Override Delta output root (default: data/delta).",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Maximum number of oldest new batches to process in incremental mode.",
    )
    parser.add_argument(
        "--status-file",
        default=None,
        help="Optional JSON status output path.",
    )
    args = parser.parse_args(argv)
    try:
        run_all(
            output_format=args.format,
            mode=args.mode,
            delta_root=Path(args.delta_root) if args.delta_root else None,
            max_batches=args.max_batches,
            status_file=Path(args.status_file) if args.status_file else None,
        )
    except Exception as exc:
        print(f"Spark pipeline failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
