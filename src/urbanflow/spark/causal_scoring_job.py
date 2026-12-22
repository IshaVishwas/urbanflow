"""Causal backward-looking Gold scoring job -> data/delta/gold/live/observation_scores_causal."""

from __future__ import annotations

import argparse
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from urbanflow.config import CongestionThresholdsConfig, GoldConfig, SeverityWeightsConfig
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.gold_job import _enrich_time_columns, _filter_baseline_pool
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.causal_scoring_job")

CAUSAL_SCORED_BATCHES_SCHEMA = StructType(
    [
        StructField("bronze_batch_id", StringType(), nullable=False),
        StructField("scored_rows", LongType(), nullable=False),
        StructField("scored_at_utc", TimestampType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class CausalConfig:
    dow_hour_lookback_days: int
    min_samples_dow_hour: int
    hour_lookback_days: int
    min_samples_hour_of_day: int
    overall_lookback_days: int
    min_samples_link_overall: int
    min_baseline_speed_mph: float
    exclude_zero_speed_from_baseline: bool
    thresholds: CongestionThresholdsConfig
    weights: SeverityWeightsConfig

    def to_gold_cfg(self) -> GoldConfig:
        return GoldConfig(
            min_samples_dow_hour=self.min_samples_dow_hour,
            min_samples_hour_of_day=self.min_samples_hour_of_day,
            min_samples_link_overall=self.min_samples_link_overall,
            min_baseline_speed_mph=self.min_baseline_speed_mph,
            exclude_zero_speed_from_baseline=self.exclude_zero_speed_from_baseline,
            exclude_same_episode_when_multi_date=True,
            congestion_thresholds=self.thresholds,
            severity_weights=self.weights,
        )


def load_causal_config(path: Path) -> CausalConfig:
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    c = raw.get("causal", raw)
    th = c.get("congestion_thresholds", {})
    wt = c.get("severity_weights", {})
    return CausalConfig(
        dow_hour_lookback_days=int(c.get("dow_hour_lookback_days", 56)),
        min_samples_dow_hour=int(c.get("min_samples_dow_hour", 6)),
        hour_lookback_days=int(c.get("hour_lookback_days", 14)),
        min_samples_hour_of_day=int(c.get("min_samples_hour_of_day", 10)),
        overall_lookback_days=int(c.get("overall_lookback_days", 28)),
        min_samples_link_overall=int(c.get("min_samples_link_overall", 20)),
        min_baseline_speed_mph=float(c.get("min_baseline_speed_mph", 1.0)),
        exclude_zero_speed_from_baseline=bool(c.get("exclude_zero_speed_from_baseline", True)),
        thresholds=CongestionThresholdsConfig(
            moderate_reduction_pct=float(th.get("moderate_reduction_pct", 20.0)),
            heavy_reduction_pct=float(th.get("heavy_reduction_pct", 40.0)),
            severe_reduction_pct=float(th.get("severe_reduction_pct", 60.0)),
        ),
        weights=SeverityWeightsConfig(
            reduction_pct_weight=float(wt.get("reduction_pct_weight", 0.70)),
            iqr_z_weight=float(wt.get("iqr_z_weight", 0.30)),
            iqr_z_cap=float(wt.get("iqr_z_cap", 4.0)),
            iqr_floor_mph=float(wt.get("iqr_floor_mph", 2.0)),
        ),
    )


def _compute_causal_tier_stats(
    episodes_df: DataFrame,
    pool_df: DataFrame,
    key_cols: list[str],
    lookback_days: int,
    min_samples: int,
    min_median_mph: float,
    tier_name: str,
) -> DataFrame:
    ep = episodes_df.select(*key_cols, "local_date", "local_date_dt").distinct().alias("e")
    pl = pool_df.alias("p")

    join_cond = [F.col(f"e.{c}") == F.col(f"p.{c}") for c in key_cols] + [
        F.col("p.local_date_dt") < F.col("e.local_date_dt"),
        F.col("p.local_date_dt") >= F.date_sub(F.col("e.local_date_dt"), lookback_days),
    ]
    group_cols = [F.col(f"e.{c}").alias(c) for c in key_cols] + [
        F.col("e.local_date").alias("local_date"),
        F.col("e.local_date_dt").alias("local_date_dt"),
    ]

    return (
        ep.join(pl, on=join_cond, how="inner")
        .groupBy(*group_cols)
        .agg(
            F.count(F.col("p.speed_mph")).cast("long").alias("baseline_sample_count"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.5)).alias("baseline_speed_mph"),
            F.mean(F.col("p.speed_mph")).alias("baseline_mean_mph"),
            F.coalesce(F.stddev_samp(F.col("p.speed_mph")), F.lit(0.0)).alias("baseline_std_mph"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.25)).alias("baseline_p25_mph"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.75)).alias("baseline_p75_mph"),
        )
        .withColumn("baseline_iqr_mph", F.col("baseline_p75_mph") - F.col("baseline_p25_mph"))
        .filter(
            (F.col("baseline_sample_count") >= F.lit(min_samples))
            & (F.col("baseline_speed_mph") >= F.lit(min_median_mph))
        )
        .withColumn("baseline_tier", F.lit(tier_name))
        .withColumn("baseline_window_start", F.date_format(F.date_sub(F.col("local_date_dt"), lookback_days), "yyyy-MM-dd"))
        .withColumn("baseline_window_end", F.date_format(F.date_sub(F.col("local_date_dt"), 1), "yyyy-MM-dd"))
    )


class CausalScoringJob:
    """Score Silver traffic_speeds with strictly backward-looking causal baselines."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        causal_cfg: CausalConfig,
        spark: SparkSession | None = None,
        project_root: Path | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.causal_cfg = causal_cfg
        self._external_spark = spark
        self.project_root = (project_root or Path.cwd()).resolve()

        self.silver_dir = spark_cfg.silver_dir / "traffic_speeds"
        self.output_dir = spark_cfg.gold_dir / "live" / "observation_scores_causal"
        self.reports_dir = spark_cfg.gold_dir / "live" / "_reports"
        self.meta_dir = spark_cfg.output_root / "_meta" / "causal_scored_batches"
        self.non_causal_dir = spark_cfg.gold_dir / "observation_congestion"

    def run(
        self,
        full: bool = False,
        batch_ids: list[str] | None = None,
        validate: bool = False,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-causal-scoring", delta=True)
        c_cfg = self.causal_cfg

        try:
            silver_df = spark.read.format("delta").load(str(self.silver_dir))
            valid_obs = (
                _enrich_time_columns(
                    silver_df.filter((F.col("status_code") == 0) & F.col("speed_mph").isNotNull())
                )
                .withColumn("local_date_dt", F.to_date(F.col("local_date")))
                .withColumn("local_month", F.date_format(F.col("data_as_of_local"), "yyyy-MM"))
                .cache()
            )

            if full:
                target_batches = [
                    str(r["bronze_batch_id"])
                    for r in valid_obs.select("bronze_batch_id").distinct().collect()
                    if r["bronze_batch_id"] is not None
                ]
                target_obs = valid_obs
            else:
                if batch_ids is not None:
                    if DeltaTable.isDeltaTable(spark, str(self.meta_dir)):
                        done = {
                            str(r["bronze_batch_id"])
                            for r in spark.read.format("delta").load(str(self.meta_dir)).select("bronze_batch_id").collect()
                        }
                        target_batches = [b for b in batch_ids if b not in done]
                    else:
                        target_batches = list(batch_ids)
                else:
                    all_batches = valid_obs.select("bronze_batch_id").distinct()
                    if DeltaTable.isDeltaTable(spark, str(self.meta_dir)):
                        done_df = spark.read.format("delta").load(str(self.meta_dir)).select("bronze_batch_id")
                        pending_df = all_batches.join(done_df, on="bronze_batch_id", how="left_anti")
                    else:
                        pending_df = all_batches
                    target_batches = [
                        str(r["bronze_batch_id"])
                        for r in pending_df.collect()
                        if r["bronze_batch_id"] is not None
                    ]

                if not target_batches:
                    print("No new batches for causal scoring")
                    return {"status": "no_new_batches", "scored_rows": 0, "batches": []}
                target_obs = valid_obs.filter(F.col("bronze_batch_id").isin(target_batches))

            pool_df = _filter_baseline_pool(valid_obs, c_cfg.to_gold_cfg()).select(
                "link_id", "local_date_dt", "day_of_week", "hour_of_day", "speed_mph"
            ).cache()

            ep_all = target_obs.select(
                "link_id", "local_date", "local_date_dt", "day_of_week", "hour_of_day"
            ).distinct().cache()

            # Cascade: link_dow_hour -> link_hour -> link_overall
            t1_df = _compute_causal_tier_stats(
                ep_all, pool_df,
                ["link_id", "day_of_week", "hour_of_day"],
                c_cfg.dow_hour_lookback_days, c_cfg.min_samples_dow_hour,
                c_cfg.min_baseline_speed_mph, "link_dow_hour",
            ).cache()

            ep_rem1 = ep_all.join(
                t1_df.select("link_id", "local_date", "hour_of_day"),
                on=["link_id", "local_date", "hour_of_day"],
                how="left_anti",
            )
            t2_df = _compute_causal_tier_stats(
                ep_rem1, pool_df,
                ["link_id", "hour_of_day"],
                c_cfg.hour_lookback_days, c_cfg.min_samples_hour_of_day,
                c_cfg.min_baseline_speed_mph, "link_hour",
            ).cache()

            ep_rem2 = ep_rem1.join(
                t2_df.select("link_id", "local_date"),
                on=["link_id", "local_date"],
                how="left_anti",
            )
            t3_df = _compute_causal_tier_stats(
                ep_rem2, pool_df,
                ["link_id"],
                c_cfg.overall_lookback_days, c_cfg.min_samples_link_overall,
                c_cfg.min_baseline_speed_mph, "link_overall",
            ).cache()

            ep_t1 = t1_df.select(
                "link_id", "local_date", "hour_of_day",
                "baseline_tier", "baseline_sample_count", "baseline_speed_mph",
                "baseline_mean_mph", "baseline_std_mph", "baseline_iqr_mph",
                "baseline_window_start", "baseline_window_end",
            )
            ep_t2 = ep_rem1.join(
                t2_df, on=["link_id", "local_date", "hour_of_day"], how="inner"
            ).select(
                "link_id", "local_date", "hour_of_day",
                "baseline_tier", "baseline_sample_count", "baseline_speed_mph",
                "baseline_mean_mph", "baseline_std_mph", "baseline_iqr_mph",
                "baseline_window_start", "baseline_window_end",
            )
            ep_t3 = ep_rem2.join(
                t3_df, on=["link_id", "local_date"], how="inner"
            ).select(
                "link_id", "local_date", "hour_of_day",
                "baseline_tier", "baseline_sample_count", "baseline_speed_mph",
                "baseline_mean_mph", "baseline_std_mph", "baseline_iqr_mph",
                "baseline_window_start", "baseline_window_end",
            )

            ep_resolved = ep_t1.unionByName(ep_t2).unionByName(ep_t3)
            run_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
            executed_at = datetime.now(timezone.utc)

            joined = target_obs.join(ep_resolved, on=["link_id", "local_date", "hour_of_day"], how="left")
            has_b = F.col("baseline_tier").isNotNull()

            delta_raw = F.col("speed_mph") - F.col("baseline_speed_mph")
            red_mph_raw = F.greatest(F.lit(0.0), F.col("baseline_speed_mph") - F.col("speed_mph"))
            red_pct_raw = (red_mph_raw / F.col("baseline_speed_mph")) * F.lit(100.0)
            scale_expr = F.greatest(
                F.coalesce(F.col("baseline_iqr_mph"), F.lit(0.0)) / F.lit(1.349),
                F.lit(c_cfg.weights.iqr_floor_mph),
            )
            z_raw = red_mph_raw / scale_expr
            intensity_raw = (
                F.lit(c_cfg.weights.reduction_pct_weight) * F.least(red_pct_raw, F.lit(100.0))
                + F.lit(c_cfg.weights.iqr_z_weight) * F.least(z_raw / F.lit(c_cfg.weights.iqr_z_cap), F.lit(1.0)) * F.lit(100.0)
            )
            cond_expr = (
                F.when(~has_b, F.lit("unknown"))
                .when(red_pct_raw >= F.lit(c_cfg.thresholds.severe_reduction_pct), F.lit("severe"))
                .when(red_pct_raw >= F.lit(c_cfg.thresholds.heavy_reduction_pct), F.lit("heavy"))
                .when(red_pct_raw >= F.lit(c_cfg.thresholds.moderate_reduction_pct), F.lit("moderate"))
                .otherwise(F.lit("normal"))
            )

            scored_df = (
                joined.select(
                    F.col("socrata_row_id"),
                    F.col("link_id"),
                    F.col("link_name"),
                    F.col("borough"),
                    F.col("data_as_of_local"),
                    F.col("data_as_of_utc"),
                    F.col("local_date"),
                    F.col("local_month"),
                    F.col("day_of_week"),
                    F.col("hour_of_day"),
                    F.col("time_period"),
                    F.col("speed_mph").cast("double"),
                    F.col("travel_time_seconds").cast("double"),
                    F.col("is_dst_ambiguous"),
                    F.when(has_b, F.col("baseline_tier")).otherwise(F.lit("insufficient_history")).alias("baseline_tier"),
                    F.when(has_b, F.col("baseline_sample_count")).otherwise(F.lit(0)).cast("long").alias("baseline_sample_count"),
                    F.when(has_b, F.bround(F.col("baseline_speed_mph"), 4)).cast("double").alias("baseline_speed_mph"),
                    F.when(has_b, F.bround(F.col("baseline_mean_mph"), 4)).cast("double").alias("baseline_mean_mph"),
                    F.when(has_b, F.bround(F.col("baseline_std_mph"), 4)).cast("double").alias("baseline_std_mph"),
                    F.when(has_b, F.bround(F.col("baseline_iqr_mph"), 4)).cast("double").alias("baseline_iqr_mph"),
                    F.when(has_b, F.bround(delta_raw, 4)).cast("double").alias("speed_delta_mph"),
                    F.when(has_b, F.bround(red_mph_raw, 4)).cast("double").alias("speed_reduction_mph"),
                    F.when(has_b, F.bround(red_pct_raw, 4)).cast("double").alias("speed_reduction_pct"),
                    F.when(has_b, F.bround(z_raw, 4)).cast("double").alias("iqr_z_drop"),
                    F.when(has_b, F.bround(intensity_raw, 2)).cast("double").alias("congestion_intensity"),
                    cond_expr.alias("traffic_condition"),
                    F.when(has_b, F.col("baseline_window_start")).cast("string").alias("baseline_window_start"),
                    F.when(has_b, F.col("baseline_window_end")).cast("string").alias("baseline_window_end"),
                    F.lit(run_id).alias("gold_run_id"),
                    F.lit(executed_at).cast("timestamp").alias("gold_processed_at_utc"),
                    F.col("bronze_batch_id"),
                )
                .cache()
            )

            scored_count = scored_df.count()
            self.output_dir.mkdir(parents=True, exist_ok=True)
            if full or not DeltaTable.isDeltaTable(spark, str(self.output_dir)):
                (
                    scored_df.repartition("link_id", "local_month")
                    .write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .partitionBy("link_id", "local_month")
                    .save(str(self.output_dir))
                )
            else:
                dt = DeltaTable.forPath(spark, str(self.output_dir))
                (
                    dt.alias("t")
                    .merge(scored_df.alias("s"), "t.socrata_row_id = s.socrata_row_id")
                    .whenNotMatchedInsertAll()
                    .execute()
                )

            batch_counts = [
                (str(r["bronze_batch_id"]), int(r["cnt"]), executed_at)
                for r in scored_df.groupBy("bronze_batch_id").count().withColumnRenamed("count", "cnt").collect()
            ]
            self.meta_dir.mkdir(parents=True, exist_ok=True)
            meta_df = spark.createDataFrame(batch_counts, schema=CAUSAL_SCORED_BATCHES_SCHEMA)
            meta_df.write.format("delta").mode("overwrite" if full else "append").save(str(self.meta_dir))

            elapsed = round(time.perf_counter() - t0, 2)
            result: dict[str, Any] = {
                "status": "completed",
                "mode": "full" if full else "incremental",
                "scored_rows": scored_count,
                "batches": target_batches,
                "elapsed_seconds": elapsed,
            }
            if validate:
                result["validation"] = self.run_validation(spark)

            LOGGER.info(
                "Causal scoring (%s) complete in %.2fs: scored_rows=%d",
                result["mode"],
                elapsed,
                scored_count,
            )
            return result
        finally:
            if own_spark:
                spark.stop()

    def run_validation(self, spark: SparkSession) -> dict[str, Any]:
        """Compare 2026-11 causal vs non-causal scores and compute cold-start insufficient_history by week."""
        causal_df = spark.read.format("delta").load(str(self.output_dir))
        non_causal_df = spark.read.format("delta").load(str(self.non_causal_dir))

        c_nov = causal_df.filter(F.col("local_month") == "2026-11").select(
            "socrata_row_id",
            F.col("traffic_condition").alias("causal_condition"),
            F.col("baseline_speed_mph").alias("causal_baseline"),
        )
        nc_nov = non_causal_df.select(
            "socrata_row_id",
            F.col("traffic_condition").alias("non_causal_condition"),
            F.col("baseline_speed_mph").alias("non_causal_baseline"),
        )
        joined = c_nov.join(nc_nov, on="socrata_row_id", how="inner").cache()
        nov_total = joined.count()
        agree_cnt = joined.filter(F.col("causal_condition") == F.col("non_causal_condition")).count()
        agree_pct = round((agree_cnt / nov_total) * 100.0, 2) if nov_total else 0.0

        med_abs_diff_row = joined.filter(
            F.col("causal_baseline").isNotNull() & F.col("non_causal_baseline").isNotNull()
        ).agg(
            F.percentile(F.abs(F.col("causal_baseline") - F.col("non_causal_baseline")), F.lit(0.5)).alias("med_diff")
        ).first()
        med_abs_diff = round(float(med_abs_diff_row["med_diff"]), 4) if med_abs_diff_row and med_abs_diff_row["med_diff"] is not None else None

        cm_rows = (
            joined.groupBy("non_causal_condition", "causal_condition")
            .count()
            .orderBy("non_causal_condition", "causal_condition")
            .collect()
        )
        confusion = [
            {
                "non_causal": str(r["non_causal_condition"]),
                "causal": str(r["causal_condition"]),
                "count": int(r["count"]),
            }
            for r in cm_rows
        ]

        weekly_rows = (
            causal_df.filter(F.col("local_month").isin("2026-09", "2026-10", "2026-11"))
            .withColumn("week_start", F.date_format(F.date_trunc("week", F.col("data_as_of_local")), "yyyy-MM-dd"))
            .groupBy("week_start")
            .agg(
                F.count("*").cast("long").alias("total_rows"),
                F.sum(F.when(F.col("baseline_tier") == "insufficient_history", 1).otherwise(0)).cast("long").alias("insufficient_rows"),
            )
            .orderBy("week_start")
            .collect()
        )
        cold_start_weekly = [
            {
                "week_start": str(r["week_start"]),
                "total_rows": int(r["total_rows"]),
                "insufficient_rows": int(r["insufficient_rows"]),
                "insufficient_share_pct": round((int(r["insufficient_rows"]) / int(r["total_rows"])) * 100.0, 2) if r["total_rows"] else 0.0,
            }
            for r in weekly_rows
        ]

        val_report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "nov_2026_compared_rows": int(nov_total),
            "nov_2026_agreement_pct": agree_pct,
            "nov_2026_median_abs_baseline_diff_mph": med_abs_diff,
            "confusion_matrix": confusion,
            "cold_start_weekly": cold_start_weekly,
        }
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(self.reports_dir / "causal_validation_report.json", val_report)
        self._write_validation_doc(val_report)
        return val_report

    def _write_validation_doc(self, val: dict[str, Any]) -> None:
        lines = [
            "# Causal Baselines Validation (Phase 8)",
            "",
            f"_Generated: {val['generated_at_utc']}_",
            "",
            "## 2026-11 Causal vs Non-Causal Comparison",
            "",
            f"- **Compared observations (`2026-11`):** {val['nov_2026_compared_rows']:,}",
            f"- **Condition agreement:** **{val['nov_2026_agreement_pct']}%**",
            f"- **Median absolute baseline difference:** **{val['nov_2026_median_abs_baseline_diff_mph']} mph**",
            "",
            "### Confusion Matrix (`2026-11`)",
            "",
            "| Non-Causal | Causal | Count |",
            "|---|---|---:|",
        ]
        for row in val["confusion_matrix"]:
            lines.append(f"| {row['non_causal']} | {row['causal']} | {row['count']:,} |")
        lines.extend(
            [
                "",
                "## Cold-Start `insufficient_history` Share by Week (Sep–Nov 2026)",
                "",
                "| Week Starting | Total Rows | Insufficient History | Share (%) |",
                "|---|---:|---:|---:|",
            ]
        )
        for w in val["cold_start_weekly"]:
            lines.append(
                f"| {w['week_start']} | {w['total_rows']:,} | {w['insufficient_rows']:,} | {w['insufficient_share_pct']}% |"
            )
        lines.append("")
        out_path = self.project_root / "docs" / "causal_baselines.md"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("\n".join(lines), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow causal baseline Gold scoring.")
    parser.add_argument("--full", action="store_true", help="Rebuild all causal scores from scratch.")
    parser.add_argument("--validate", action="store_true", help="Run causal vs non-causal validation.")
    parser.add_argument("--config", default="configs/analytics_causal.yaml")
    args = parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    spark_cfg = load_spark_config(project_root=project_root, output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    causal_cfg = load_causal_config(project_root / args.config)

    job = CausalScoringJob(spark_cfg=spark_cfg, causal_cfg=causal_cfg, project_root=project_root)
    res = job.run(full=args.full, validate=args.validate or args.full)
    print(f"Causal scoring ({res['mode']}): status={res['status']} scored_rows={res['scored_rows']} ({res.get('elapsed_seconds', 0)}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
