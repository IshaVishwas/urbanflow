"""PySpark incident impact & placebo comparison job -> Delta tables + findings report."""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
)

from urbanflow.incidents.impact import ImpactParams, analyze_window
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.incident_impact_job")

WINDOW_RESULT_FIELDS = [
    StructField("status", StringType(), nullable=False),
    StructField("pre_obs_count", IntegerType(), nullable=False),
    StructField("post_obs_count", IntegerType(), nullable=False),
    StructField("pre_median_ratio", DoubleType(), nullable=True),
    StructField("post_min_ratio", DoubleType(), nullable=True),
    StructField("peak_drop_pct", DoubleType(), nullable=True),
    StructField("minutes_to_peak", DoubleType(), nullable=True),
    StructField("impact_detected", BooleanType(), nullable=False),
    StructField("impact_onset_min", DoubleType(), nullable=True),
    StructField("recovered", BooleanType(), nullable=False),
    StructField("recovery_min", DoubleType(), nullable=True),
    StructField("avg_extra_travel_seconds", DoubleType(), nullable=True),
]

CRASH_RESULT_SCHEMA = StructType(
    [
        StructField("collision_id", StringType(), nullable=False),
        StructField("link_id", StringType(), nullable=False),
    ]
    + WINDOW_RESULT_FIELDS
)

PLACEBO_RESULT_SCHEMA = StructType(
    [
        StructField("collision_id", StringType(), nullable=False),
        StructField("link_id", StringType(), nullable=False),
        StructField("placebo_time", TimestampNTZType(), nullable=False),
    ]
    + WINDOW_RESULT_FIELDS
)


def load_impact_settings(path: Path) -> tuple[ImpactParams, int, int, tuple[str, ...]]:
    """Load impact and placebo parameters from configs/incidents.yaml."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    inc = raw.get("incidents", raw)
    params = ImpactParams(
        pre_window_min=int(inc.get("pre_window_min", 60)),
        post_window_min=int(inc.get("post_window_min", 120)),
        min_pre_obs=int(inc.get("min_pre_obs", 6)),
        min_post_obs=int(inc.get("min_post_obs", 12)),
        impact_ratio_threshold=float(inc.get("impact_ratio_threshold", 0.80)),
        impact_drop_vs_pre=float(inc.get("impact_drop_vs_pre", 0.15)),
        impact_consecutive_obs=int(inc.get("impact_consecutive_obs", 2)),
        recovery_ratio_threshold=float(inc.get("recovery_ratio_threshold", 0.90)),
        recovery_consecutive_obs=int(inc.get("recovery_consecutive_obs", 3)),
        pre_congested_ratio=float(inc.get("pre_congested_ratio", 0.60)),
    )
    placebo_weeks = int(inc.get("placebo_weeks", 8))
    placebo_exclusion_hours = int(inc.get("placebo_exclusion_hours", 3))
    confidences = tuple(str(c) for c in inc.get("confidences_used", ["high", "medium"]))
    return params, placebo_weeks, placebo_exclusion_hours, confidences


def _time_period_expr(hour_col: Any) -> Any:
    return (
        F.when((hour_col >= 0) & (hour_col <= 5), F.lit("overnight"))
        .when((hour_col >= 6) & (hour_col <= 9), F.lit("am_peak"))
        .when((hour_col >= 10) & (hour_col <= 15), F.lit("midday"))
        .when((hour_col >= 16) & (hour_col <= 19), F.lit("pm_peak"))
        .otherwise(F.lit("evening"))
    )


def _format_window_row(res: dict[str, Any], prefix_vals: dict[str, Any]) -> pd.DataFrame:
    row = {**prefix_vals, **res}
    return pd.DataFrame([row])


class IncidentImpactJob:
    """Measure crash speed impacts and placebo baselines in PySpark."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        params: ImpactParams,
        placebo_weeks: int = 8,
        placebo_exclusion_hours: int = 3,
        confidences_used: tuple[str, ...] = ("high", "medium"),
        spark: SparkSession | None = None,
        project_root: Path | None = None,
        matches_dir: Path | None = None,
        obs_dir: Path | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.params = params
        self.placebo_weeks = placebo_weeks
        self.placebo_exclusion_hours = placebo_exclusion_hours
        self.confidences_used = confidences_used
        self._external_spark = spark
        self.project_root = (project_root or Path.cwd()).resolve()

        self.matches_dir = matches_dir or (spark_cfg.gold_dir / "crash_link_matches")
        self.obs_dir = obs_dir or (spark_cfg.gold_dir / "observation_congestion")
        self.impacts_dir = spark_cfg.gold_dir / "incident_impacts"
        self.link_summary_dir = spark_cfg.gold_dir / "incident_link_summary"
        self.direction_pairs_dir = spark_cfg.gold_dir / "direction_pairs"
        self.reports_dir = spark_cfg.gold_dir / "_reports"

    def run(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-incident-impact", delta=True)
        params = self.params

        try:
            matches_df = spark.read.format("delta").load(str(self.matches_dir)).cache()
            obs_df = (
                spark.read.format("delta")
                .load(str(self.obs_dir))
                .select(
                    "link_id",
                    "data_as_of_local",
                    "speed_mph",
                    "baseline_speed_mph",
                    "travel_time_seconds",
                )
                .filter(
                    F.col("speed_mph").isNotNull()
                    & F.col("baseline_speed_mph").isNotNull()
                    & (F.col("baseline_speed_mph") > 0)
                )
                .cache()
            )

            total_matched_pairs = matches_df.count()
            in_scope_df = matches_df.filter(
                F.col("match_confidence").isin(list(self.confidences_used))
                & F.col("in_traffic_coverage")
            ).cache()
            in_scope_pairs = in_scope_df.count()
            dst_excluded = in_scope_df.filter(F.col("is_dst_ambiguous")).count()

            eligible_df = in_scope_df.filter(~F.col("is_dst_ambiguous")).cache()
            eligible_pairs = eligible_df.count()

            pre_sec = params.pre_window_min * 60
            post_sec = params.post_window_min * 60

            # 1. Analyze crash windows via groupBy(...).applyInPandas
            crash_windows_df = (
                eligible_df.select("collision_id", "link_id", "crash_datetime_local")
                .join(obs_df, on="link_id", how="inner")
                .filter(
                    (
                        F.unix_timestamp(F.col("data_as_of_local"))
                        >= F.unix_timestamp(F.col("crash_datetime_local")) - F.lit(pre_sec)
                    )
                    & (
                        F.unix_timestamp(F.col("data_as_of_local"))
                        <= F.unix_timestamp(F.col("crash_datetime_local")) + F.lit(post_sec)
                    )
                )
            )

            def _analyze_crash_group(key: tuple[Any, ...], pdf: pd.DataFrame) -> pd.DataFrame:
                cid, lid = key
                crash_ts = pdf["crash_datetime_local"].iloc[0]
                res = analyze_window(pdf, crash_ts, params)
                return _format_window_row(res, {"collision_id": str(cid), "link_id": str(lid)})

            crash_results = crash_windows_df.groupBy("collision_id", "link_id").applyInPandas(
                _analyze_crash_group, schema=CRASH_RESULT_SCHEMA
            )

            # Reconcile eligible pairs that had 0 matching observations
            all_eligible_scored = (
                eligible_df.join(crash_results, on=["collision_id", "link_id"], how="left")
                .withColumn("status", F.coalesce(F.col("status"), F.lit("insufficient_data")))
                .withColumn("pre_obs_count", F.coalesce(F.col("pre_obs_count"), F.lit(0)))
                .withColumn("post_obs_count", F.coalesce(F.col("post_obs_count"), F.lit(0)))
                .withColumn("impact_detected", F.coalesce(F.col("impact_detected"), F.lit(False)))
                .withColumn("recovered", F.coalesce(F.col("recovered"), F.lit(False)))
                .cache()
            )

            insufficient_data_count = all_eligible_scored.filter(
                F.col("status") == "insufficient_data"
            ).count()
            analysed_df = all_eligible_scored.filter(F.col("status") != "insufficient_data").cache()
            analysed_count = analysed_df.count()
            pre_congested_count = analysed_df.filter(F.col("status") == "pre_congested").count()

            # 2. Placebo windows: same link, weekday, clock time across up to placebo_weeks other weeks
            obs_bounds = obs_df.agg(
                F.min("data_as_of_local").alias("min_ts"),
                F.max("data_as_of_local").alias("max_ts"),
            ).first()
            min_ts, max_ts = obs_bounds["min_ts"], obs_bounds["max_ts"]

            week_offsets = [k for k in range(-self.placebo_weeks, self.placebo_weeks + 1) if k != 0]
            all_link_crashes = matches_df.select(
                "link_id", F.col("crash_datetime_local").alias("other_crash_ts")
            )
            excl_sec = self.placebo_exclusion_hours * 3600

            placebo_cands = (
                analysed_df.select("collision_id", "link_id", "crash_datetime_local")
                .withColumn("week_offset", F.explode(F.array(*[F.lit(k) for k in week_offsets])))
                .withColumn(
                    "placebo_time",
                    F.expr("crash_datetime_local + make_interval(0, 0, week_offset, 0, 0, 0, 0)"),
                )
                .filter(
                    (F.unix_timestamp(F.col("placebo_time")) >= F.unix_timestamp(F.lit(min_ts)) + F.lit(pre_sec))
                    & (F.unix_timestamp(F.col("placebo_time")) <= F.unix_timestamp(F.lit(max_ts)) - F.lit(post_sec))
                )
            )

            # Exclude placebo windows within +/- placebo_exclusion_hours of ANY matched crash on that link
            placebo_clean = placebo_cands.join(
                all_link_crashes,
                on=(
                    (placebo_cands.link_id == all_link_crashes.link_id)
                    & (
                        F.abs(
                            F.unix_timestamp(placebo_cands.placebo_time)
                            - F.unix_timestamp(all_link_crashes.other_crash_ts)
                        )
                        <= F.lit(excl_sec)
                    )
                ),
                how="left_anti",
            )

            # Keep up to placebo_weeks per (collision_id, link_id)
            p_win = Window.partitionBy("collision_id", "link_id").orderBy(
                F.abs(F.col("week_offset")).asc(), F.col("week_offset").asc()
            )
            placebo_selected = (
                placebo_clean.withColumn("_rn", F.row_number().over(p_win))
                .filter(F.col("_rn") <= F.lit(self.placebo_weeks))
                .select("collision_id", "link_id", "placebo_time")
            )

            placebo_windows_df = placebo_selected.join(obs_df, on="link_id", how="inner").filter(
                (
                    F.unix_timestamp(F.col("data_as_of_local"))
                    >= F.unix_timestamp(F.col("placebo_time")) - F.lit(pre_sec)
                )
                & (
                    F.unix_timestamp(F.col("data_as_of_local"))
                    <= F.unix_timestamp(F.col("placebo_time")) + F.lit(post_sec)
                )
            )

            def _analyze_placebo_group(key: tuple[Any, ...], pdf: pd.DataFrame) -> pd.DataFrame:
                cid, lid, p_ts = key
                res = analyze_window(pdf, p_ts, params)
                return _format_window_row(
                    res,
                    {"collision_id": str(cid), "link_id": str(lid), "placebo_time": p_ts},
                )

            placebo_results = (
                placebo_windows_df.groupBy("collision_id", "link_id", "placebo_time")
                .applyInPandas(_analyze_placebo_group, schema=PLACEBO_RESULT_SCHEMA)
                .filter(F.col("status") != "insufficient_data")
                .cache()
            )

            placebo_agg = placebo_results.groupBy("collision_id", "link_id").agg(
                F.count("*").cast("long").alias("placebo_windows_count"),
                F.bround(
                    F.avg(F.when(F.col("impact_detected"), 1.0).otherwise(0.0)), 4
                ).alias("placebo_impact_rate"),
                F.bround(F.percentile(F.col("peak_drop_pct"), F.lit(0.5)), 2).alias(
                    "placebo_median_peak_drop_pct"
                ),
            )

            # 3. Build incident_impacts Delta table
            dow_col = ((F.dayofweek(F.col("crash_datetime_local")) + F.lit(5)) % F.lit(7)).cast("int")
            impacts_df = (
                analysed_df.join(placebo_agg, on=["collision_id", "link_id"], how="left")
                .withColumn("placebo_windows_count", F.coalesce(F.col("placebo_windows_count"), F.lit(0)))
                .withColumn(
                    "excess_peak_drop_pct",
                    F.when(
                        F.col("placebo_median_peak_drop_pct").isNotNull(),
                        F.bround(F.col("peak_drop_pct") - F.col("placebo_median_peak_drop_pct"), 2),
                    ),
                )
                .withColumn("day_of_week", dow_col)
                .withColumn("time_period", _time_period_expr(F.col("crash_hour")))
                .select(
                    "collision_id",
                    "link_id",
                    "link_name",
                    "link_borough",
                    "match_confidence",
                    "distance_m",
                    "distance_rank",
                    "is_nearest",
                    "crash_datetime_local",
                    "crash_date_local",
                    "crash_hour",
                    "day_of_week",
                    "time_period",
                    "borough",
                    "on_street_name",
                    "cross_street_name",
                    "persons_injured",
                    "persons_killed",
                    "is_injury",
                    "is_fatal",
                    "status",
                    "pre_obs_count",
                    "post_obs_count",
                    "pre_median_ratio",
                    "post_min_ratio",
                    "peak_drop_pct",
                    "minutes_to_peak",
                    "impact_detected",
                    "impact_onset_min",
                    "recovered",
                    "recovery_min",
                    "avg_extra_travel_seconds",
                    "placebo_windows_count",
                    "placebo_impact_rate",
                    "placebo_median_peak_drop_pct",
                    "excess_peak_drop_pct",
                )
                .cache()
            )

            self.impacts_dir.mkdir(parents=True, exist_ok=True)
            (
                impacts_df.repartition("link_id")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("link_id")
                .save(str(self.impacts_dir))
            )

            # 4. Build incident_link_summary
            link_summary_df = (
                impacts_df.groupBy("link_id", "link_name", "link_borough")
                .agg(
                    F.count("*").cast("long").alias("crashes_analysed"),
                    F.sum(F.when(F.col("impact_detected"), 1).otherwise(0))
                    .cast("long")
                    .alias("impacted_crashes"),
                    F.bround(
                        F.avg(F.when(F.col("impact_detected"), 1.0).otherwise(0.0)), 4
                    ).alias("impact_rate"),
                    F.bround(F.percentile(F.col("peak_drop_pct"), F.lit(0.5)), 2).alias(
                        "median_peak_drop_pct"
                    ),
                    F.bround(
                        F.percentile(
                            F.when(F.col("impact_detected") & F.col("recovered"), F.col("recovery_min")),
                            F.lit(0.5),
                        ),
                        2,
                    ).alias("median_recovery_min"),
                    F.bround(F.percentile(F.col("avg_extra_travel_seconds"), F.lit(0.5)), 2).alias(
                        "median_avg_extra_travel_seconds"
                    ),
                    F.bround(F.avg(F.col("placebo_impact_rate")), 4).alias("placebo_impact_rate"),
                )
                .orderBy(F.col("crashes_analysed").desc(), F.col("link_id").asc())
                .cache()
            )
            self.link_summary_dir.mkdir(parents=True, exist_ok=True)
            (
                link_summary_df.coalesce(1)
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(self.link_summary_dir))
            )

            # 5. Build direction_pairs for crashes matched & analysed on 2+ links
            direction_pairs_df = (
                impacts_df.groupBy("collision_id")
                .agg(
                    F.first("crash_datetime_local").alias("crash_datetime_local"),
                    F.first("borough").alias("borough"),
                    F.first("on_street_name").alias("on_street_name"),
                    F.count("*").cast("long").alias("matched_links_analysed"),
                    F.sum(F.when(F.col("impact_detected"), 1).otherwise(0))
                    .cast("long")
                    .alias("impacted_links_count"),
                )
                .filter(F.col("matched_links_analysed") >= 2)
                .withColumn(
                    "pair_outcome",
                    F.when(F.col("impacted_links_count") == 0, F.lit("none"))
                    .when(F.col("impacted_links_count") == 1, F.lit("one_link"))
                    .otherwise(F.lit("multiple_links")),
                )
                .cache()
            )
            self.direction_pairs_dir.mkdir(parents=True, exist_ok=True)
            (
                direction_pairs_df.coalesce(1)
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(self.direction_pairs_dir))
            )

            # 6. Collect small aggregate summaries for report & findings doc
            overall_row = impacts_df.agg(
                F.count("*").alias("analysed"),
                F.sum(F.when(F.col("impact_detected"), 1).otherwise(0)).alias("impacted"),
                F.avg(F.when(F.col("impact_detected"), 1.0).otherwise(0.0)).alias("crash_rate"),
                F.avg(F.col("placebo_impact_rate")).alias("placebo_rate"),
                F.sum(F.col("placebo_windows_count")).alias("placebo_windows_total"),
            ).first()

            placebo_overall = placebo_results.agg(
                F.count("*").alias("p_windows"),
                F.avg(F.when(F.col("impact_detected"), 1.0).otherwise(0.0)).alias("p_rate"),
            ).first()

            impacted_only = impacts_df.filter(F.col("impact_detected"))
            imp_stats = impacted_only.agg(
                F.percentile("peak_drop_pct", F.lit(0.5)).alias("drop_p50"),
                F.percentile("peak_drop_pct", F.lit(0.9)).alias("drop_p90"),
                F.percentile(
                    F.when(F.col("recovered"), F.col("recovery_min")), F.lit(0.5)
                ).alias("rec_p50"),
                F.percentile(
                    F.when(F.col("recovered"), F.col("recovery_min")), F.lit(0.9)
                ).alias("rec_p90"),
                F.percentile("avg_extra_travel_seconds", F.lit(0.5)).alias("ext_p50"),
                F.percentile("avg_extra_travel_seconds", F.lit(0.9)).alias("ext_p90"),
                F.sum(F.when(F.col("recovered"), 1).otherwise(0)).alias("recovered_cnt"),
                F.count("*").alias("impacted_cnt"),
            ).first()

            def _breakdown(col_expr: Any, alias: str) -> list[dict[str, Any]]:
                rows = (
                    impacts_df.withColumn("_grp", col_expr)
                    .groupBy("_grp")
                    .agg(
                        F.count("*").cast("long").alias("analysed"),
                        F.sum(F.when(F.col("impact_detected"), 1).otherwise(0))
                        .cast("long")
                        .alias("impacted"),
                        F.bround(
                            F.avg(F.when(F.col("impact_detected"), 1.0).otherwise(0.0)) * 100.0, 2
                        ).alias("impact_rate_pct"),
                        F.bround(
                            F.avg(F.col("placebo_impact_rate")) * 100.0, 2
                        ).alias("placebo_rate_pct"),
                        F.bround(
                            F.percentile(
                                F.when(F.col("impact_detected"), F.col("peak_drop_pct")), F.lit(0.5)
                            ),
                            2,
                        ).alias("median_peak_drop_pct_impacted"),
                    )
                    .orderBy(F.col("analysed").desc())
                    .collect()
                )
                return [{alias: r["_grp"], **r.asDict()} for r in rows]

            by_period = _breakdown(F.col("time_period"), "time_period")
            by_injury = _breakdown(
                F.when(F.col("is_injury"), F.lit("injury")).otherwise(F.lit("non_injury")),
                "severity",
            )
            by_conf = _breakdown(F.col("match_confidence"), "match_confidence")
            by_borough = _breakdown(F.coalesce(F.col("borough"), F.lit("Unknown")), "borough")

            pair_rows = direction_pairs_df.groupBy("pair_outcome").count().collect()
            pair_counts = {str(r["pair_outcome"]): int(r["count"]) for r in pair_rows}

            top10_rows = (
                impacted_only.orderBy(F.col("peak_drop_pct").desc(), F.col("avg_extra_travel_seconds").desc())
                .limit(10)
                .select(
                    "collision_id",
                    "crash_datetime_local",
                    "on_street_name",
                    "cross_street_name",
                    "link_id",
                    "link_name",
                    "peak_drop_pct",
                    "recovery_min",
                    "avg_extra_travel_seconds",
                )
                .collect()
            )
            top10 = [
                {
                    "collision_id": str(r["collision_id"]),
                    "crash_datetime_local": r["crash_datetime_local"].isoformat(),
                    "streets": " & ".join(
                        s for s in (r["on_street_name"], r["cross_street_name"]) if s
                    )
                    or "N/A",
                    "link_id": str(r["link_id"]),
                    "link_name": r["link_name"],
                    "peak_drop_pct": float(r["peak_drop_pct"]),
                    "recovery_min": float(r["recovery_min"]) if r["recovery_min"] is not None else None,
                    "avg_extra_travel_seconds": float(r["avg_extra_travel_seconds"]),
                }
                for r in top10_rows
            ]

            elapsed = time.perf_counter() - t0
            crash_rate_pct = round(float(overall_row["crash_rate"] or 0.0) * 100.0, 2)
            placebo_rate_pct = round(float(placebo_overall["p_rate"] or 0.0) * 100.0, 2)

            report = {
                "engine": "spark",
                "format": "delta",
                "executed_at_utc": datetime.now(timezone.utc).isoformat(),
                "elapsed_seconds": round(elapsed, 2),
                "funnel": {
                    "matched_pairs_total": int(total_matched_pairs),
                    "in_scope_pairs": int(in_scope_pairs),
                    "excluded_dst_ambiguous": int(dst_excluded),
                    "eligible_pairs": int(eligible_pairs),
                    "excluded_insufficient_data": int(insufficient_data_count),
                    "analysed_pairs": int(analysed_count),
                    "pre_congested_analysed": int(pre_congested_count),
                },
                "headline": {
                    "impacted_crashes": int(overall_row["impacted"] or 0),
                    "crash_impact_rate_pct": crash_rate_pct,
                    "placebo_windows_analysed": int(placebo_overall["p_windows"] or 0),
                    "placebo_impact_rate_pct": placebo_rate_pct,
                    "rate_difference_pp": round(crash_rate_pct - placebo_rate_pct, 2),
                },
                "impacted_distribution": {
                    "recovered_count": int(imp_stats["recovered_cnt"] or 0),
                    "impacted_count": int(imp_stats["impacted_cnt"] or 0),
                    "peak_drop_pct_p50": round(float(imp_stats["drop_p50"]), 2) if imp_stats["drop_p50"] is not None else None,
                    "peak_drop_pct_p90": round(float(imp_stats["drop_p90"]), 2) if imp_stats["drop_p90"] is not None else None,
                    "recovery_min_p50": round(float(imp_stats["rec_p50"]), 2) if imp_stats["rec_p50"] is not None else None,
                    "recovery_min_p90": round(float(imp_stats["rec_p90"]), 2) if imp_stats["rec_p90"] is not None else None,
                    "avg_extra_travel_seconds_p50": round(float(imp_stats["ext_p50"]), 2) if imp_stats["ext_p50"] is not None else None,
                    "avg_extra_travel_seconds_p90": round(float(imp_stats["ext_p90"]), 2) if imp_stats["ext_p90"] is not None else None,
                },
                "breakdowns": {
                    "by_time_period": by_period,
                    "by_injury": by_injury,
                    "by_confidence": by_conf,
                    "by_borough": by_borough,
                },
                "direction_pairs": {
                    "total_multi_link_crashes": sum(pair_counts.values()),
                    "one_link": pair_counts.get("one_link", 0),
                    "multiple_links": pair_counts.get("multiple_links", 0),
                    "none": pair_counts.get("none", 0),
                },
                "top_10_disruptive_crashes": top10,
            }

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / "incident_impact_report.json", report)
            self._write_findings_md(report)

            LOGGER.info(
                "Incident impact complete in %.2fs: analysed=%d | crash_rate=%.2f%% | placebo_rate=%.2f%%",
                elapsed,
                analysed_count,
                crash_rate_pct,
                placebo_rate_pct,
            )
            return report
        finally:
            if own_spark:
                spark.stop()

    def _write_findings_md(self, report: dict[str, Any]) -> None:
        f = report["funnel"]
        h = report["headline"]
        d = report["impacted_distribution"]
        dp = report["direction_pairs"]

        lines = [
            "# Phase 6: NYC Crash Incident Impact Findings (Sep–Nov 2026)",
            "",
            f"_Generated: {report['executed_at_utc']} | Runtime: {report['elapsed_seconds']}s_",
            "",
            "## 1. Key Result: Crash vs. Placebo Impact Rate",
            "",
            (
                f"Across **{f['analysed_pairs']:,}** analysed crash-segment pairs, "
                f"**{h['impacted_crashes']:,}** (**{h['crash_impact_rate_pct']:.2f}%**) showed a sustained speed drop, "
                f"compared with **{h['placebo_impact_rate_pct']:.2f}%** across **{h['placebo_windows_analysed']:,}** "
                f"same-link, same-weekday, same-clock-time placebo windows "
                f"(a **+{h['rate_difference_pp']:.2f} percentage point** lift over baseline traffic variability)."
            ),
            "",
            "## 2. Analysis Funnel",
            "",
            "| Stage | Pairs |",
            "|---|---:|",
            f"| Matched pairs (`crash_link_matches`) | {f['matched_pairs_total']:,} |",
            f"| In scope (`high`/`medium` confidence & in traffic coverage) | {f['in_scope_pairs']:,} |",
            f"| Excluded: DST-ambiguous crash timestamp | {f['excluded_dst_ambiguous']:,} |",
            f"| Excluded: insufficient pre/post observations | {f['excluded_insufficient_data']:,} |",
            f"| **Analysed pairs** | **{f['analysed_pairs']:,}** |",
            f"| Pre-congested (flagged, still measured) | {f['pre_congested_analysed']:,} |",
            "",
            "## 3. Severity & Recovery (Impacted Crashes Only)",
            "",
            f"Of the **{d['impacted_count']:,}** impacted crash-segment pairs, **{d['recovered_count']:,}** recovered within the 120-minute post-window.",
            "",
            "| Metric | Median (p50) | p90 |",
            "|---|---:|---:|",
            f"| Peak speed drop (%) | {d['peak_drop_pct_p50']} | {d['peak_drop_pct_p90']} |",
            f"| Recovery time (min, among recovered) | {d['recovery_min_p50']} | {d['recovery_min_p90']} |",
            f"| Avg extra travel time per trip (s) | {d['avg_extra_travel_seconds_p50']} | {d['avg_extra_travel_seconds_p90']} |",
            "",
            "## 4. Breakdowns",
            "",
        ]

        def _add_breakdown_table(title: str, key: str, rows: list[dict[str, Any]]) -> None:
            lines.extend(
                [
                    f"### {title}",
                    "",
                    f"| {key} | Analysed | Impacted | Crash Rate (%) | Placebo Rate (%) | Median Peak Drop (%, Impacted) |",
                    "|---|---:|---:|---:|---:|---:|",
                ]
            )
            for r in rows:
                lines.append(
                    f"| {r[key]} | {r['analysed']:,} | {r['impacted']:,} | {r['impact_rate_pct']} | {r['placebo_rate_pct']} | {r['median_peak_drop_pct_impacted']} |"
                )
            lines.append("")

        _add_breakdown_table("By Time Period", "time_period", report["breakdowns"]["by_time_period"])
        _add_breakdown_table("By Injury vs. Non-Injury", "severity", report["breakdowns"]["by_injury"])
        _add_breakdown_table("By Match Confidence", "match_confidence", report["breakdowns"]["by_confidence"])
        _add_breakdown_table("By Borough", "borough", report["breakdowns"]["by_borough"])

        total_dp = dp["total_multi_link_crashes"]
        one_pct = round((dp["one_link"] / total_dp) * 100.0, 1) if total_dp else 0.0
        lines.extend(
            [
                "## 5. Direction-Pair Analysis (Crashes Matched to 2+ Links)",
                "",
                (
                    f"Among **{total_dp:,}** crashes analysed on 2 or more links (typically opposite directions of an expressway), "
                    f"**{dp['one_link']:,}** (**{one_pct}%**) showed an impact on **only one** link, "
                    f"**{dp['multiple_links']:,}** on **multiple** links, and **{dp['none']:,}** on **neither**."
                ),
                "",
                "## 6. Top 10 Most Disruptive Crashes",
                "",
                "| Crash Time (Local) | Streets | Segment | Peak Drop (%) | Recovery (min) | Extra Travel (s) |",
                "|---|---|---|---:|---:|---:|",
            ]
        )
        for item in report["top_10_disruptive_crashes"]:
            rec_str = f"{item['recovery_min']}" if item["recovery_min"] is not None else "Not recovered"
            lines.append(
                f"| {item['crash_datetime_local']} | {item['streets']} | {item['link_name']} | {item['peak_drop_pct']} | {rec_str} | {item['avg_extra_travel_seconds']} |"
            )

        lines.extend(
            [
                "",
                "## 7. Limitations",
                "",
                "- **Approximate crash timestamps**: NYPD collision timestamps are recorded to the minute and frequently rounded (e.g., to `:00` or `:30`), introducing slight uncertainty around exact onset.",
                "- **Unknown travel direction**: NYPD crash records do not specify direction of travel, so a crash near a divided highway matches both directions; the direction-pair analysis helps separate single-direction impacts from rubbernecking or shared-corridor congestion.",
                "- **Confounding congestion**: Weather, construction, and downstream bottlenecks can also trigger speed drops; the placebo comparison controls for recurring time-of-week congestion, not one-off non-crash events.",
                "- **Non-causal historical baselines**: Phase 4 baselines use all other dates in the 3-month window (including later dates), which is appropriate for retrospective evaluation rather than real-time scoring.",
                "- **October 12, 2026 feed outage**: NYC DOT traffic speeds had a complete 1-day outage on `2026-10-12` (and partial drops on `10-11` and `10-13`), causing crashes in that window to fall into `insufficient_data`.",
                "",
            ]
        )

        out_path = self.project_root / "docs" / "incident_impact_findings.md"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("\n".join(lines), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark incident impact analysis.")
    parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    spark_cfg = load_spark_config(project_root=project_root, output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    params, p_weeks, p_excl, confs = load_impact_settings(
        project_root / "configs" / "incidents.yaml"
    )
    job = IncidentImpactJob(
        spark_cfg=spark_cfg,
        params=params,
        placebo_weeks=p_weeks,
        placebo_exclusion_hours=p_excl,
        confidences_used=confs,
        project_root=project_root,
    )
    report = job.run()
    h = report["headline"]
    f = report["funnel"]
    print(
        f"Incident impact ({report['elapsed_seconds']}s): "
        f"analysed={f['analysed_pairs']} | crash_rate={h['crash_impact_rate_pct']}% "
        f"| placebo_rate={h['placebo_impact_rate_pct']}% (+{h['rate_difference_pp']}pp)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
