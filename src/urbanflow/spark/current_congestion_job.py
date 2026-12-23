"""Live Gold serving tables: current_congestion, congestion_snapshots, recent_crashes, source_freshness."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.monitoring.freshness import (
    FreshnessThresholds,
    classify_freshness,
    evaluate_freshness_alert,
    load_live_config,
)
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.crash_match_job import (
    load_incidents_config,
    load_street_aliases,
    match_crashes_to_links,
)
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.current_congestion_job")
NY_TZ = ZoneInfo("America/New_York")

SOURCE_FRESHNESS_SCHEMA = StructType(
    [
        StructField("checked_at_utc", TimestampType(), False),
        StructField("source", StringType(), False),
        StructField("max_event_time", TimestampType(), True),
        StructField("max_source_updated_at", TimestampType(), True),
        StructField("watermark", StringType(), True),
        StructField("lag_hours", DoubleType(), True),
        StructField("status", StringType(), False),
        StructField("new_rows_last_run", LongType(), False),
    ]
)


def _read_watermark(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


class CurrentCongestionJob:
    """Build live Gold serving tables and evaluate source freshness alerts."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        thresholds: FreshnessThresholds | None = None,
        recent_crashes_window_hours: int = 48,
        spark: SparkSession | None = None,
        project_root: Path | None = None,
        now_utc: datetime | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.project_root = (project_root or Path.cwd()).resolve()
        if thresholds is None:
            loaded_t, loaded_w = load_live_config(self.project_root / "configs" / "live.yaml")
            self.thresholds = loaded_t
            self.recent_crashes_window_hours = loaded_w
        else:
            self.thresholds = thresholds
            self.recent_crashes_window_hours = recent_crashes_window_hours
        self._external_spark = spark
        self._now_utc = now_utc

        self.causal_scores_dir = spark_cfg.gold_dir / "live" / "observation_scores_causal"
        self.dim_links_dir = spark_cfg.gold_dir / "dim_links"
        self.crashes_silver_dir = spark_cfg.silver_dir / "crashes"
        self.current_dir = spark_cfg.gold_dir / "live" / "current_congestion"
        self.snapshots_dir = spark_cfg.gold_dir / "live" / "congestion_snapshots"
        self.recent_crashes_dir = spark_cfg.gold_dir / "live" / "recent_crashes"
        self.freshness_dir = spark_cfg.gold_dir / "live" / "source_freshness"
        self.reports_dir = spark_cfg.gold_dir / "live" / "_reports"

    def run(self) -> dict[str, Any]:
        now_utc = self._now_utc or datetime.now(timezone.utc)
        now_ny_naive = now_utc.astimezone(NY_TZ).replace(tzinfo=None)
        snapshot_date = now_ny_naive.strftime("%Y-%m-%d")
        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-current-congestion", delta=True)

        try:
            causal_df = spark.read.format("delta").load(str(self.causal_scores_dir))
            links_df = spark.read.format("delta").load(str(self.dim_links_dir))

            latest_win = Window.partitionBy("link_id").orderBy(
                F.col("data_as_of_local").desc(), F.col("socrata_row_id").desc()
            )
            latest_df = (
                causal_df.withColumn("_rn", F.row_number().over(latest_win))
                .filter(F.col("_rn") == 1)
                .drop("_rn")
            )

            age_min_col = F.round(
                (F.unix_timestamp(F.lit(now_ny_naive)) - F.unix_timestamp(F.col("data_as_of_local")))
                / F.lit(60.0),
                2,
            )
            fresh_max = self.thresholds.fresh_max_minutes
            delayed_max_min = self.thresholds.delayed_max_hours * 60.0
            freshness_col = (
                F.when(age_min_col.isNull(), F.lit("stale"))
                .when(age_min_col <= F.lit(fresh_max), F.lit("fresh"))
                .when(age_min_col <= F.lit(delayed_max_min), F.lit("delayed"))
                .otherwise(F.lit("stale"))
            )

            current_df = (
                latest_df.join(
                    links_df.select("link_id", "centroid_lat", "centroid_lon"),
                    on="link_id",
                    how="left",
                )
                .withColumn("age_minutes", age_min_col)
                .withColumn("freshness_status", freshness_col)
                .select(
                    "link_id",
                    "link_name",
                    "borough",
                    "data_as_of_local",
                    "speed_mph",
                    "baseline_speed_mph",
                    "speed_reduction_pct",
                    "congestion_intensity",
                    "traffic_condition",
                    "baseline_tier",
                    "age_minutes",
                    "freshness_status",
                    "centroid_lat",
                    "centroid_lon",
                )
                .cache()
            )

            current_count = current_df.count()
            self.current_dir.mkdir(parents=True, exist_ok=True)
            (
                current_df.coalesce(1)
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(self.current_dir))
            )

            snapshots_df = (
                current_df.withColumn("snapshot_at_utc", F.lit(now_utc).cast("timestamp"))
                .withColumn("snapshot_date", F.lit(snapshot_date))
            )
            self.snapshots_dir.mkdir(parents=True, exist_ok=True)
            (
                snapshots_df.coalesce(1)
                .write.format("delta")
                .mode("append")
                .partitionBy("snapshot_date")
                .save(str(self.snapshots_dir))
            )

            freshness_counts = {
                str(r["freshness_status"]): int(r["count"])
                for r in current_df.groupBy("freshness_status").count().collect()
            }
            condition_counts = {
                str(r["traffic_condition"]): int(r["count"])
                for r in current_df.groupBy("traffic_condition").count().collect()
            }

            # 3. recent_crashes (last 48h relative to crash source's max crash time)
            crashes_df = spark.read.format("delta").load(str(self.crashes_silver_dir))
            max_crash_row = crashes_df.agg(F.max("crash_datetime_local").alias("max_dt")).first()
            max_crash_dt = max_crash_row["max_dt"] if max_crash_row else None
            recent_matches_count = 0
            if max_crash_dt is not None:
                cutoff_dt = max_crash_dt - timedelta(hours=self.recent_crashes_window_hours)
                recent_crashes_df = crashes_df.filter(F.col("crash_datetime_local") >= F.lit(cutoff_dt))
                inc_cfg = load_incidents_config(self.project_root / "configs" / "incidents.yaml")
                aliases = load_street_aliases(self.project_root / "configs" / "street_aliases.yaml")
                usable_links = links_df.filter(F.col("point_count") >= 2)
                matched_recent = match_crashes_to_links(
                    spark, recent_crashes_df, usable_links, inc_cfg, aliases
                ).cache()
                recent_matches_count = matched_recent.count()
                self.recent_crashes_dir.mkdir(parents=True, exist_ok=True)
                (
                    matched_recent.coalesce(1)
                    .write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .save(str(self.recent_crashes_dir))
                )
                matched_recent.unpersist()

            # 4. source_freshness (append) + change-only alert evaluation
            prev_statuses: dict[str, str] = {}
            if DeltaTable.isDeltaTable(spark, str(self.freshness_dir)):
                prev_win = Window.partitionBy("source").orderBy(F.col("checked_at_utc").desc())
                prev_rows = (
                    spark.read.format("delta")
                    .load(str(self.freshness_dir))
                    .withColumn("_rn", F.row_number().over(prev_win))
                    .filter(F.col("_rn") == 1)
                    .select("source", "status")
                    .collect()
                )
                prev_statuses = {str(r["source"]): str(r["status"]) for r in prev_rows}

            t_max_row = causal_df.agg(F.max("data_as_of_local").alias("max_ev")).first()
            t_max_local = t_max_row["max_ev"] if t_max_row else None
            t_max_utc = t_max_local.replace(tzinfo=NY_TZ).astimezone(timezone.utc) if t_max_local else None
            c_max_utc = max_crash_dt.replace(tzinfo=NY_TZ).astimezone(timezone.utc) if max_crash_dt else None

            c_upd_row = crashes_df.agg(F.max("source_updated_at").alias("max_upd")).first()
            c_max_upd = c_upd_row["max_upd"] if c_upd_row else None

            wm_dir = self.spark_cfg.base.bronze_dir / "_watermarks"
            t_wm = _read_watermark(wm_dir / "traffic.json")
            c_wm = _read_watermark(wm_dir / "crashes.json")

            def _lag_hours(ev_utc: datetime | None) -> float | None:
                if ev_utc is None:
                    return None
                return round((now_utc - ev_utc).total_seconds() / 3600.0, 2)

            t_lag_h = _lag_hours(t_max_utc)
            c_lag_h = _lag_hours(c_max_utc)
            t_status = classify_freshness(t_lag_h * 60.0 if t_lag_h is not None else None, self.thresholds)
            c_status = classify_freshness(c_lag_h * 60.0 if c_lag_h is not None else None, self.thresholds)

            t_upd_dt = (
                datetime.fromisoformat(str(t_wm["value"]).replace("Z", "+00:00"))
                if t_wm.get("value")
                else None
            )

            fresh_rows = [
                (
                    now_utc,
                    "traffic",
                    t_max_utc,
                    t_upd_dt,
                    str(t_wm["value"]) if t_wm.get("value") else None,
                    t_lag_h,
                    t_status,
                    int(t_wm.get("rows_last_run", 0)),
                ),
                (
                    now_utc,
                    "crashes",
                    c_max_utc,
                    c_max_upd,
                    str(c_wm["value"]) if c_wm.get("value") else None,
                    c_lag_h,
                    c_status,
                    int(c_wm.get("rows_last_run", 0)),
                ),
            ]
            self.freshness_dir.mkdir(parents=True, exist_ok=True)
            (
                spark.createDataFrame(fresh_rows, schema=SOURCE_FRESHNESS_SCHEMA)
                .coalesce(1)
                .write.format("delta")
                .mode("append")
                .save(str(self.freshness_dir))
            )

            checked_iso = now_utc.isoformat()
            alerts = [
                a
                for a in (
                    evaluate_freshness_alert("traffic", t_status, prev_statuses.get("traffic"), t_lag_h, checked_iso),
                    evaluate_freshness_alert("crashes", c_status, prev_statuses.get("crashes"), c_lag_h, checked_iso),
                )
                if a is not None
            ]

            report = {
                "checked_at_utc": checked_iso,
                "current_congestion_rows": current_count,
                "freshness_counts": freshness_counts,
                "condition_counts": condition_counts,
                "recent_crashes_matches": recent_matches_count,
                "source_freshness": [
                    {
                        "source": "traffic",
                        "max_event_time_utc": t_max_utc.isoformat() if t_max_utc else None,
                        "watermark": str(t_wm["value"]) if t_wm.get("value") else None,
                        "lag_hours": t_lag_h,
                        "status": t_status,
                        "new_rows_last_run": int(t_wm.get("rows_last_run", 0)),
                    },
                    {
                        "source": "crashes",
                        "max_event_time_utc": c_max_utc.isoformat() if c_max_utc else None,
                        "watermark": str(c_wm["value"]) if c_wm.get("value") else None,
                        "lag_hours": c_lag_h,
                        "status": c_status,
                        "new_rows_last_run": int(c_wm.get("rows_last_run", 0)),
                    },
                ],
                "freshness_alerts": alerts,
            }
            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / "current_congestion_report.json", report)
            current_df.unpersist()

            LOGGER.info(
                "Current congestion updated: links=%d | freshness=%s | recent_crashes=%d | alerts=%d",
                current_count,
                freshness_counts,
                recent_matches_count,
                len(alerts),
            )
            return report
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build live Gold serving tables and freshness report.")
    parser.parse_args(argv)
    spark_cfg = load_spark_config(output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    res = CurrentCongestionJob(spark_cfg).run()
    print(
        f"current_congestion: rows={res['current_congestion_rows']} | "
        f"freshness={res['freshness_counts']} | conditions={res['condition_counts']} | "
        f"recent_crashes={res['recent_crashes_matches']} | alerts={len(res['freshness_alerts'])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
