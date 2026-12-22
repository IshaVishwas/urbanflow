"""Near-real-time Spark job: incremental Silver + causal Gold scoring (no non-causal Gold)."""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA, atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.causal_scoring_job import CausalScoringJob, load_causal_config
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.crash_silver_job import CrashSilverJob
from urbanflow.spark.run_all import PROCESSED_BATCHES_SCHEMA
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import SparkSilverJob, _arrow_schema_to_spark

LOGGER = logging.getLogger("urbanflow.spark.live_job")


def _discover_live_batches(
    spark: SparkSession,
    spark_cfg: SparkConfig,
) -> list[tuple[str, int]]:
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
    live_meta_dir = spark_cfg.output_root / "_meta" / "live_processed_batches"
    if DeltaTable.isDeltaTable(spark, str(live_meta_dir)):
        done_df = spark.read.format("delta").load(str(live_meta_dir)).select("batch_id")
        pending = batch_stats.join(done_df, on="batch_id", how="left_anti")
    else:
        pending = batch_stats
    ordered = pending.orderBy(F.col("min_ingested").asc(), F.col("batch_id").asc())
    return [(str(r["batch_id"]), int(r["bronze_rows"])) for r in ordered.collect()]


def run_live_job(
    spark_cfg: SparkConfig | None = None,
    project_root: Path | None = None,
    spark: SparkSession | None = None,
    status_file: Path | None = None,
) -> dict[str, Any]:
    """Run incremental Silver + causal scoring for batches not yet in live_processed_batches."""
    root = (project_root or Path.cwd()).resolve()
    cfg = spark_cfg or load_spark_config(project_root=root, output_format="delta")
    configure_logging(cfg.base.log_level)
    causal_cfg = load_causal_config(root / "configs" / "analytics_causal.yaml")

    own_spark = spark is None
    active_spark = spark or get_spark("urbanflow-live-job", delta=True)
    t0 = time.perf_counter()

    try:
        new_batches = _discover_live_batches(active_spark, cfg)
        if not new_batches:
            print("No new Bronze batches for live job")
            out = {"status": "no_new_batches", "batches": [], "silver_accepted": 0, "silver_quarantined": 0, "causal_scored": 0}
            if status_file:
                atomic_write_json(status_file, out)
            return out

        batch_ids = [b[0] for b in new_batches]
        silver_report = SparkSilverJob(cfg, spark=active_spark, project_root=root).run_incremental(batch_ids)
        causal_res = CausalScoringJob(cfg, causal_cfg, spark=active_spark, project_root=root).run(
            full=False, batch_ids=batch_ids, validate=False
        )

        crash_cdc_summary = None
        crashes_bronze_dir = cfg.base.bronze_dir / "nyc_crashes"
        if crashes_bronze_dir.exists() and any(crashes_bronze_dir.rglob("*.parquet")):
            crash_res = CrashSilverJob(
                cfg, spark=active_spark, project_root=root, cdc_mode=True
            ).run()
            crash_cdc_summary = crash_res.get("cdc_summary")

        # Record only in live_processed_batches (never in _meta/processed_batches)
        live_meta_dir = cfg.output_root / "_meta" / "live_processed_batches"
        live_meta_dir.mkdir(parents=True, exist_ok=True)
        now = datetime.now(timezone.utc)
        silver_ver = silver_report.get("delta_versions", {}).get("traffic_speeds")
        rows = [(bid, cnt, now, silver_ver, "causal") for bid, cnt in new_batches]
        active_spark.createDataFrame(rows, schema=PROCESSED_BATCHES_SCHEMA).write.format("delta").mode("append").save(
            str(live_meta_dir)
        )

        elapsed = round(time.perf_counter() - t0, 2)
        sc = silver_report["counts"]
        out = {
            "status": "completed",
            "batches": batch_ids,
            "silver_input": int(sc["input_rows"]),
            "silver_accepted": int(sc["accepted_rows"]),
            "silver_quarantined": int(sc["quarantined_rows"]),
            "causal_scored": int(causal_res["scored_rows"]),
            "crash_cdc": crash_cdc_summary,
            "elapsed_seconds": elapsed,
        }
        if status_file:
            atomic_write_json(status_file, out)

        print(
            f"live_job ({elapsed}s): batches={len(batch_ids)} | "
            f"silver accepted={sc['accepted_rows']} quarantined={sc['quarantined_rows']} | "
            f"causal_scored={causal_res['scored_rows']}"
        )
        return out
    finally:
        if own_spark:
            active_spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow live Silver + causal Gold job.")
    parser.add_argument("--status-file", default=None)
    args = parser.parse_args(argv)
    run_live_job(status_file=Path(args.status_file) if args.status_file else None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
