"""PySpark Gold layer analytics job: Silver Parquet -> Gold baselines & congestion."""

from __future__ import annotations

import argparse
import logging
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from urbanflow.config import GoldConfig
from urbanflow.gold.analytics import CONDITION_ORDER
from urbanflow.gold.schemas import (
    GOLD_BOROUGH_PERIOD_METRICS_SCHEMA,
    GOLD_HOURLY_SEGMENT_METRICS_SCHEMA,
    GOLD_OBSERVATION_CONGESTION_SCHEMA,
    GOLD_SEGMENT_BASELINES_SCHEMA,
)
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import (
    _project_to_arrow_schema,
    _swap_dataset_dir,
    _to_posix_path,
)

LOGGER = logging.getLogger("urbanflow.spark.gold_job")


def _enrich_time_columns(df: DataFrame) -> DataFrame:
    """Add local_date, pandas-convention day_of_week (Mon=0..Sun=6), hour_of_day, time_period, episode."""
    hour_col = F.hour(F.col("data_as_of_local")).cast("int")
    local_date_col = F.date_format(F.col("data_as_of_local"), "yyyy-MM-dd")
    # Spark dayofweek: Sun=1..Sat=7 -> pandas: Mon=0..Sun=6
    dow_col = ((F.dayofweek(F.col("data_as_of_local")) + F.lit(5)) % F.lit(7)).cast("int")
    time_period_col = (
        F.when((hour_col >= 0) & (hour_col <= 5), F.lit("overnight"))
        .when((hour_col >= 6) & (hour_col <= 9), F.lit("am_peak"))
        .when((hour_col >= 10) & (hour_col <= 15), F.lit("midday"))
        .when((hour_col >= 16) & (hour_col <= 19), F.lit("pm_peak"))
        .otherwise(F.lit("evening"))
    )
    return (
        df.withColumn("local_date", local_date_col)
        .withColumn("day_of_week", dow_col)
        .withColumn("hour_of_day", hour_col)
        .withColumn("time_period", time_period_col)
        .withColumn("episode", F.concat_ws("|", local_date_col, hour_col.cast("string")))
    )


def _filter_baseline_pool(obs_df: DataFrame, gold_cfg: GoldConfig) -> DataFrame:
    """Filter valid observations eligible for reference baseline pools."""
    pool = obs_df.filter((F.col("status_code") == 0) & F.col("speed_mph").isNotNull() & (F.col("speed_mph") >= 0.0))
    if gold_cfg.exclude_zero_speed_from_baseline:
        if "is_zero_speed" in pool.columns:
            pool = pool.filter(~F.coalesce(F.col("is_zero_speed"), F.lit(False)))
        else:
            pool = pool.filter(F.col("speed_mph") > 0.0)
    return pool


def _compute_tier_episode_stats(
    episodes_df: DataFrame,
    pool_df: DataFrame,
    key_cols: list[str],
    exclusion_cond: Column,
    min_samples: int,
    prefix: str,
) -> DataFrame:
    """Join distinct observation episodes to the baseline pool and compute exact percentiles."""
    ep_distinct = episodes_df.select(*key_cols, "local_date", "episode").distinct().alias("e")
    p_alias = pool_df.alias("p")

    join_cond = [F.col(f"e.{c}") == F.col(f"p.{c}") for c in key_cols] + [exclusion_cond]
    group_cols = [F.col(f"e.{c}").alias(c) for c in key_cols] + [F.col("e.episode").alias("episode")]

    return (
        ep_distinct.join(p_alias, on=join_cond, how="inner")
        .groupBy(*group_cols)
        .agg(
            F.count(F.col("p.speed_mph")).cast("long").alias(f"{prefix}_cnt"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.5)).alias(f"{prefix}_med"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.25)).alias(f"{prefix}_p25"),
            F.percentile(F.col("p.speed_mph"), F.lit(0.75)).alias(f"{prefix}_p75"),
        )
        .withColumn(f"{prefix}_iqr", F.col(f"{prefix}_p75") - F.col(f"{prefix}_p25"))
        .filter(F.col(f"{prefix}_cnt") >= F.lit(min_samples))
    )


def _compute_segment_baselines(
    pool_df: DataFrame,
    gold_cfg: GoldConfig,
    run_id: str,
    executed_at: datetime,
) -> DataFrame:
    """Reproduce compute_reference_baselines across dow_hour, hour_of_day, and link_overall."""
    latest_win = Window.partitionBy("link_id").orderBy(
        F.col("data_as_of_local").desc(), F.col("socrata_row_id").desc()
    )
    meta_df = (
        pool_df.withColumn("_rn", F.row_number().over(latest_win))
        .filter(F.col("_rn") == 1)
        .select("link_id", F.col("borough").alias("_meta_borough"), F.col("link_name").alias("_meta_link_name"))
    )

    specs: list[tuple[str, list[str], int]] = [
        ("dow_hour", ["link_id", "day_of_week", "hour_of_day"], gold_cfg.min_samples_dow_hour),
        ("hour_of_day", ["link_id", "hour_of_day"], gold_cfg.min_samples_hour_of_day),
        ("link_overall", ["link_id"], gold_cfg.min_samples_link_overall),
    ]

    parts: list[DataFrame] = []
    for granularity, group_cols, min_samples in specs:
        agg_df = (
            pool_df.groupBy(*group_cols)
            .agg(
                F.count("speed_mph").cast("long").alias("sample_count"),
                F.countDistinct("local_date").cast("long").alias("distinct_dates_count"),
                F.bround(F.percentile("speed_mph", F.lit(0.5)), 4).alias("baseline_median_mph"),
                F.bround(F.mean("speed_mph"), 4).alias("baseline_mean_mph"),
                F.bround(F.coalesce(F.stddev_samp("speed_mph"), F.lit(0.0)), 4).alias("baseline_std_mph"),
                F.bround(F.percentile("speed_mph", F.lit(0.25)), 4).alias("baseline_p25_mph"),
                F.bround(F.percentile("speed_mph", F.lit(0.75)), 4).alias("baseline_p75_mph"),
                F.bround(
                    F.percentile("speed_mph", F.lit(0.75)) - F.percentile("speed_mph", F.lit(0.25)),
                    4,
                ).alias("baseline_iqr_mph"),
                F.bround(F.min("speed_mph"), 4).alias("min_speed_mph"),
                F.bround(F.max("speed_mph"), 4).alias("max_speed_mph"),
            )
            .withColumn("baseline_granularity", F.lit(granularity))
            .withColumn("meets_min_sample_threshold", F.col("sample_count") >= F.lit(min_samples))
        )
        if "day_of_week" not in group_cols:
            agg_df = agg_df.withColumn("day_of_week", F.lit(None).cast("int"))
        if "hour_of_day" not in group_cols:
            agg_df = agg_df.withColumn("hour_of_day", F.lit(None).cast("int"))

        enriched = (
            agg_df.join(meta_df, on="link_id", how="left")
            .withColumnRenamed("_meta_borough", "borough")
            .withColumnRenamed("_meta_link_name", "link_name")
            .withColumn("speed_unit", F.lit("mph"))
            .withColumn("gold_run_id", F.lit(run_id))
            .withColumn("computed_at_utc", F.lit(executed_at))
        )
        parts.append(_project_to_arrow_schema(enriched, GOLD_SEGMENT_BASELINES_SCHEMA))

    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def _evaluate_observations(
    obs_df: DataFrame,
    pool_df: DataFrame,
    gold_cfg: GoldConfig,
    run_id: str,
    executed_at: datetime,
) -> DataFrame:
    """Evaluate observations against episode-level leakage-free fallback baselines."""
    if not gold_cfg.exclude_same_episode_when_multi_date:
        raise NotImplementedError(
            "exclude_same_episode_when_multi_date=False (leave-one-out) is not ported in Phase 4 SparkGoldJob."
        )

    min_med = gold_cfg.min_baseline_speed_mph

    # Cascade baseline tiers: compute link_dow_hour for all episodes, then link_hour
    # only for episodes not resolved by link_dow_hour, and link_overall only for
    # episodes still unresolved after link_hour.
    distinct_episodes = obs_df.select(
        "link_id", "local_date", "day_of_week", "hour_of_day", "episode"
    ).distinct().cache()

    dow_stats = (
        _compute_tier_episode_stats(
            distinct_episodes,
            pool_df,
            ["link_id", "day_of_week", "hour_of_day"],
            F.col("e.episode") != F.col("p.episode"),
            gold_cfg.min_samples_dow_hour,
            "b",
        )
        .filter(F.col("b_med") >= F.lit(min_med))
        .withColumn("baseline_tier", F.lit("link_dow_hour"))
        .cache()
    )

    after_dow = distinct_episodes.join(
        dow_stats, on=["link_id", "day_of_week", "hour_of_day", "episode"], how="left_anti"
    ).cache()

    hour_stats = (
        _compute_tier_episode_stats(
            after_dow,
            pool_df,
            ["link_id", "hour_of_day"],
            F.col("e.episode") != F.col("p.episode"),
            gold_cfg.min_samples_hour_of_day,
            "b",
        )
        .filter(F.col("b_med") >= F.lit(min_med))
        .withColumn("baseline_tier", F.lit("link_hour"))
        .cache()
    )

    after_hour = after_dow.join(
        hour_stats, on=["link_id", "hour_of_day", "episode"], how="left_anti"
    ).cache()

    overall_date = _compute_tier_episode_stats(
        after_hour,
        pool_df,
        ["link_id"],
        F.col("e.local_date") != F.col("p.local_date"),
        gold_cfg.min_samples_link_overall,
        "ov_d",
    )
    overall_ep = _compute_tier_episode_stats(
        after_hour,
        pool_df,
        ["link_id"],
        F.col("e.episode") != F.col("p.episode"),
        gold_cfg.min_samples_link_overall,
        "ov_e",
    )

    overall_stats = (
        after_hour.select("link_id", "episode")
        .distinct()
        .join(overall_date, on=["link_id", "episode"], how="left")
        .join(overall_ep, on=["link_id", "episode"], how="left")
        .withColumn("b_cnt", F.coalesce(F.col("ov_d_cnt"), F.col("ov_e_cnt")))
        .withColumn(
            "b_med",
            F.when(F.col("ov_d_cnt").isNotNull(), F.col("ov_d_med")).otherwise(F.col("ov_e_med")),
        )
        .withColumn(
            "b_p25",
            F.when(F.col("ov_d_cnt").isNotNull(), F.col("ov_d_p25")).otherwise(F.col("ov_e_p25")),
        )
        .withColumn(
            "b_p75",
            F.when(F.col("ov_d_cnt").isNotNull(), F.col("ov_d_p75")).otherwise(F.col("ov_e_p75")),
        )
        .withColumn(
            "b_iqr",
            F.when(F.col("ov_d_cnt").isNotNull(), F.col("ov_d_iqr")).otherwise(F.col("ov_e_iqr")),
        )
        .filter(F.col("b_cnt").isNotNull() & (F.col("b_med") >= F.lit(min_med)))
        .withColumn("baseline_tier", F.lit("link_overall"))
    )

    ep_cols = ["link_id", "episode", "baseline_tier", "b_cnt", "b_med", "b_p25", "b_p75", "b_iqr"]
    episode_baselines = (
        dow_stats.select(*ep_cols)
        .unionByName(hour_stats.select(*ep_cols))
        .unionByName(overall_stats.select(*ep_cols))
        .cache()
    )
    episode_baselines.count()

    distinct_episodes.unpersist()
    dow_stats.unpersist()
    after_dow.unpersist()
    hour_stats.unpersist()
    after_hour.unpersist()

    joined = obs_df.join(episode_baselines, on=["link_id", "episode"], how="left")

    tier_col = F.coalesce(F.col("baseline_tier"), F.lit("insufficient_history"))
    med_raw = F.col("b_med")
    p25_raw = F.col("b_p25")
    p75_raw = F.col("b_p75")
    iqr_raw = F.col("b_iqr")
    cnt_col = F.coalesce(F.col("b_cnt"), F.lit(0)).cast("long")

    has_base = tier_col != F.lit("insufficient_history")
    speed = F.col("speed_mph")

    delta_raw = speed - med_raw
    red_mph_raw = F.greatest(F.lit(0.0), med_raw - speed)
    red_pct_raw = (red_mph_raw / med_raw) * F.lit(100.0)

    weights = gold_cfg.severity_weights
    thresholds = gold_cfg.congestion_thresholds

    robust_scale = F.greatest(iqr_raw / F.lit(1.349), F.lit(weights.iqr_floor_mph))
    iqr_z_raw = F.greatest(F.lit(0.0), red_mph_raw / robust_scale)
    pct_comp = F.least(red_pct_raw, F.lit(100.0))
    z_comp = F.least(iqr_z_raw / F.lit(weights.iqr_z_cap), F.lit(1.0)) * F.lit(100.0)
    intensity_raw = F.lit(weights.reduction_pct_weight) * pct_comp + F.lit(weights.iqr_z_weight) * z_comp

    condition_col = (
        F.when(~has_base, F.lit("unknown"))
        .when(red_pct_raw >= F.lit(thresholds.severe_reduction_pct), F.lit("severe"))
        .when(red_pct_raw >= F.lit(thresholds.heavy_reduction_pct), F.lit("heavy"))
        .when(red_pct_raw >= F.lit(thresholds.moderate_reduction_pct), F.lit("moderate"))
        .otherwise(F.lit("normal"))
    )

    scored = (
        joined.withColumn("baseline_tier", tier_col)
        .withColumn("baseline_sample_count", cnt_col)
        .withColumn("baseline_speed_mph", F.when(has_base, F.bround(med_raw, 4)))
        .withColumn("baseline_p25_mph", F.when(has_base, F.bround(p25_raw, 4)))
        .withColumn("baseline_p75_mph", F.when(has_base, F.bround(p75_raw, 4)))
        .withColumn("baseline_iqr_mph", F.when(has_base, F.bround(iqr_raw, 4)))
        .withColumn("speed_delta_mph", F.when(has_base, F.bround(delta_raw, 4)))
        .withColumn("speed_reduction_mph", F.when(has_base, F.bround(red_mph_raw, 4)))
        .withColumn("speed_reduction_pct", F.when(has_base, F.bround(red_pct_raw, 4)))
        .withColumn("iqr_z_drop", F.when(has_base, F.bround(iqr_z_raw, 4)))
        .withColumn("congestion_intensity", F.when(has_base, F.bround(intensity_raw, 2)))
        .withColumn("traffic_condition", condition_col)
        .withColumn("speed_unit", F.lit("mph"))
        .withColumn("gold_run_id", F.lit(run_id))
        .withColumn("computed_at_utc", F.lit(executed_at))
    )
    return _project_to_arrow_schema(scored, GOLD_OBSERVATION_CONGESTION_SCHEMA)


def _dominant_condition_expr() -> Column:
    """Deterministic tie-break matching analytics._dominant_condition (later in CONDITION_ORDER wins)."""
    count_cols = {c: F.col(f"{c}_count") for c in CONDITION_ORDER}
    max_cnt = F.greatest(*count_cols.values())
    expr: Column = F.lit("unknown")
    for cond in CONDITION_ORDER:
        c = count_cols[cond]
        expr = F.when((c >= max_cnt) & (c > F.lit(0)), F.lit(cond)).otherwise(expr)
    return expr


def _build_hourly_metrics(
    obs_df: DataFrame,
    run_id: str,
    executed_at: datetime,
) -> DataFrame:
    """Aggregate evaluated observations by (link_id, local_date, hour_of_day)."""
    grouped = obs_df.groupBy("link_id", "local_date", "hour_of_day").agg(
        F.first("borough").alias("borough"),
        F.first("link_name").alias("link_name"),
        F.first("day_of_week").cast("int").alias("day_of_week"),
        F.first("time_period").alias("time_period"),
        F.count("*").cast("long").alias("observation_count"),
        F.sum(F.when(F.col("is_dst_ambiguous"), 1).otherwise(0)).cast("long").alias("dst_ambiguous_obs_count"),
        F.bround(F.mean("speed_mph"), 4).alias("avg_speed_mph"),
        F.bround(F.percentile("speed_mph", F.lit(0.5)), 4).alias("median_speed_mph"),
        F.bround(F.min("speed_mph"), 4).alias("min_speed_mph"),
        F.bround(F.max("speed_mph"), 4).alias("max_speed_mph"),
        F.bround(F.mean("travel_time_seconds"), 4).alias("avg_travel_time_seconds"),
        F.bround(F.mean("baseline_speed_mph"), 4).alias("avg_baseline_speed_mph"),
        F.bround(F.mean("speed_reduction_pct"), 4).alias("avg_speed_reduction_pct"),
        F.bround(F.mean("congestion_intensity"), 2).alias("avg_congestion_intensity"),
        F.bround(F.max("congestion_intensity"), 2).alias("max_congestion_intensity"),
        F.sum(F.when(F.col("traffic_condition") == "normal", 1).otherwise(0)).cast("long").alias("normal_count"),
        F.sum(F.when(F.col("traffic_condition") == "moderate", 1).otherwise(0)).cast("long").alias("moderate_count"),
        F.sum(F.when(F.col("traffic_condition") == "heavy", 1).otherwise(0)).cast("long").alias("heavy_count"),
        F.sum(F.when(F.col("traffic_condition") == "severe", 1).otherwise(0)).cast("long").alias("severe_count"),
        F.sum(F.when(F.col("traffic_condition") == "unknown", 1).otherwise(0)).cast("long").alias("unknown_count"),
    )
    enriched = (
        grouped.withColumn("dominant_condition", _dominant_condition_expr())
        .withColumn("speed_unit", F.lit("mph"))
        .withColumn("gold_run_id", F.lit(run_id))
        .withColumn("computed_at_utc", F.lit(executed_at))
    )
    return _project_to_arrow_schema(enriched, GOLD_HOURLY_SEGMENT_METRICS_SCHEMA)


def _build_borough_metrics(
    obs_df: DataFrame,
    run_id: str,
    executed_at: datetime,
) -> DataFrame:
    """Aggregate evaluated observations by (borough, local_date, time_period)."""
    with_b = obs_df.withColumn("borough", F.coalesce(F.col("borough"), F.lit("Unknown")))
    grouped = with_b.groupBy("borough", "local_date", "time_period").agg(
        F.first("day_of_week").cast("int").alias("day_of_week"),
        F.countDistinct("link_id").cast("long").alias("distinct_links_count"),
        F.count("*").cast("long").alias("observation_count"),
        F.sum(F.when(F.col("is_dst_ambiguous"), 1).otherwise(0)).cast("long").alias("dst_ambiguous_obs_count"),
        F.bround(F.mean("speed_mph"), 4).alias("avg_speed_mph"),
        F.bround(F.percentile("speed_mph", F.lit(0.5)), 4).alias("median_speed_mph"),
        F.bround(F.mean("speed_reduction_pct"), 4).alias("avg_speed_reduction_pct"),
        F.bround(F.mean("congestion_intensity"), 2).alias("avg_congestion_intensity"),
        F.sum(F.when(F.col("traffic_condition") == "normal", 1).otherwise(0)).cast("long").alias("normal_obs_count"),
        F.sum(F.when(F.col("traffic_condition") == "moderate", 1).otherwise(0)).cast("long").alias("moderate_obs_count"),
        F.sum(F.when(F.col("traffic_condition") == "heavy", 1).otherwise(0)).cast("long").alias("heavy_obs_count"),
        F.sum(F.when(F.col("traffic_condition") == "severe", 1).otherwise(0)).cast("long").alias("severe_obs_count"),
        F.sum(F.when(F.col("traffic_condition") == "unknown", 1).otherwise(0)).cast("long").alias("unknown_obs_count"),
    )
    congested = (
        F.col("moderate_obs_count") + F.col("heavy_obs_count") + F.col("severe_obs_count")
    ).cast("long")
    enriched = (
        grouped.withColumn("congested_obs_count", congested)
        .withColumn(
            "congested_share_pct",
            F.when(
                F.col("observation_count") > 0,
                F.bround((congested / F.col("observation_count")) * F.lit(100.0), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("speed_unit", F.lit("mph"))
        .withColumn("gold_run_id", F.lit(run_id))
        .withColumn("computed_at_utc", F.lit(executed_at))
    )
    return _project_to_arrow_schema(enriched, GOLD_BOROUGH_PERIOD_METRICS_SCHEMA)


def _write_partitioned_single_file(
    df: DataFrame,
    target_root: Path,
    partition_cols: list[str],
    year_expr: Column | None = None,
) -> list[str]:
    """Repartition by partition columns so each partition folder gets a single Parquet file."""
    target_root.mkdir(parents=True, exist_ok=True)
    out_df = df.withColumn("year", year_expr) if year_expr is not None else df
    out_df.repartition(*partition_cols).write.mode("overwrite").partitionBy(*partition_cols).parquet(
        str(target_root)
    )
    return sorted(p.relative_to(target_root).as_posix() for p in target_root.rglob("*.parquet"))


def _write_delta_table_single_file(
    spark: SparkSession,
    df: DataFrame,
    target_root: Path,
    partition_cols: list[str],
    year_expr: Column | None = None,
    replace_where: str | None = None,
) -> tuple[list[str], int]:
    """Write DataFrame as a Delta table repartitioned by partition_cols and return (files, version)."""
    target_root.mkdir(parents=True, exist_ok=True)
    out_df = df.withColumn("year", year_expr) if year_expr is not None else df
    writer = out_df.repartition(*partition_cols).write.format("delta").mode("overwrite")
    if replace_where is not None and DeltaTable.isDeltaTable(spark, str(target_root)):
        writer = writer.option("replaceWhere", replace_where)
    else:
        writer = writer.option("overwriteSchema", "true")
    writer.partitionBy(*partition_cols).save(str(target_root))
    version_row = spark.sql(f"DESCRIBE HISTORY delta.`{target_root}` LIMIT 1").select("version").first()
    version = int(version_row["version"]) if version_row is not None else 0
    files = sorted(
        p.relative_to(target_root).as_posix()
        for p in target_root.rglob("*.parquet")
        if "_delta_log" not in p.parts
    )
    return files, version


class SparkGoldJob:
    """PySpark Gold analytics job with parity against pandas GoldAnalyticsPipeline."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        spark: SparkSession | None = None,
        project_root: Path | None = None,
        silver_input_dir: Path | None = None,
        output_format: str | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.cfg = spark_cfg.base
        self._external_spark = spark
        self.output_format = (output_format or spark_cfg.output_format).lower()
        self.project_root = (project_root or Path.cwd()).resolve()
        self.silver_traffic_dir = silver_input_dir or (spark_cfg.silver_dir / "traffic_speeds")
        self.gold_baselines_dir = spark_cfg.gold_dir / "segment_baselines"
        self.gold_observations_dir = spark_cfg.gold_dir / "observation_congestion"
        self.gold_hourly_dir = spark_cfg.gold_dir / "hourly_segment_metrics"
        self.gold_borough_dir = spark_cfg.gold_dir / "borough_period_metrics"
        self.reports_dir = spark_cfg.gold_dir / "_reports"

    def _build_gold_report(
        self,
        run_id: str,
        executed_at_utc: datetime,
        silver_files: list[Path],
        silver_input_rows: int,
        baseline_count: int,
        obs_df: DataFrame,
        obs_count: int,
        hourly_count: int,
        borough_count: int,
        written_files: dict[str, list[str]],
        delta_versions: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        tier_rows = obs_df.groupBy("baseline_tier").count().collect()
        tier_counts = dict(sorted((str(r["baseline_tier"]), int(r["count"])) for r in tier_rows))

        cond_rows = obs_df.groupBy("traffic_condition").count().collect()
        condition_counts = dict(sorted((str(r["traffic_condition"]), int(r["count"])) for r in cond_rows))

        dst_ambiguous_count = obs_df.filter(F.col("is_dst_ambiguous")).count()

        link_rows = (
            obs_df.groupBy("link_id")
            .agg(
                F.count("*").cast("long").alias("observation_count"),
                F.sum(F.when(F.col("traffic_condition") == "normal", 1).otherwise(0)).alias("normal"),
                F.sum(F.when(F.col("traffic_condition") == "moderate", 1).otherwise(0)).alias("moderate"),
                F.sum(F.when(F.col("traffic_condition") == "heavy", 1).otherwise(0)).alias("heavy"),
                F.sum(F.when(F.col("traffic_condition") == "severe", 1).otherwise(0)).alias("severe"),
                F.sum(F.when(F.col("traffic_condition") == "unknown", 1).otherwise(0)).alias("unknown"),
                F.bround(F.mean("congestion_intensity"), 2).alias("avg_intensity"),
                F.bround(F.max("congestion_intensity"), 2).alias("max_intensity"),
            )
            .collect()
        )
        per_link_summary: dict[str, dict[str, Any]] = {}
        for r in sorted(link_rows, key=lambda x: str(x["link_id"])):
            per_link_summary[str(r["link_id"])] = {
                "observation_count": int(r["observation_count"]),
                "normal": int(r["normal"] or 0),
                "moderate": int(r["moderate"] or 0),
                "heavy": int(r["heavy"] or 0),
                "severe": int(r["severe"] or 0),
                "unknown": int(r["unknown"] or 0),
                "avg_congestion_intensity": float(r["avg_intensity"]) if r["avg_intensity"] is not None else None,
                "max_congestion_intensity": float(r["max_intensity"]) if r["max_intensity"] is not None else None,
            }

        gold_cfg = self.cfg.gold
        report = {
            "engine": "spark",
            "format": self.output_format,
            "run_id": run_id,
            "executed_at_utc": executed_at_utc.isoformat(),
            "silver_source_dir": _to_posix_path(self.silver_traffic_dir, self.project_root),
            "silver_files_read": len(silver_files),
            "quarantine_excluded": True,
            "gold_config": {
                "min_samples_dow_hour": gold_cfg.min_samples_dow_hour,
                "min_samples_hour_of_day": gold_cfg.min_samples_hour_of_day,
                "min_samples_link_overall": gold_cfg.min_samples_link_overall,
                "exclude_same_episode_when_multi_date": gold_cfg.exclude_same_episode_when_multi_date,
                "congestion_thresholds": {
                    "moderate_reduction_pct": gold_cfg.congestion_thresholds.moderate_reduction_pct,
                    "heavy_reduction_pct": gold_cfg.congestion_thresholds.heavy_reduction_pct,
                    "severe_reduction_pct": gold_cfg.congestion_thresholds.severe_reduction_pct,
                },
            },
            "counts": {
                "silver_input_rows": silver_input_rows,
                "segment_baselines_rows": baseline_count,
                "observation_congestion_rows": obs_count,
                "hourly_segment_metrics_rows": hourly_count,
                "borough_period_metrics_rows": borough_count,
                "dst_ambiguous_observations_preserved": int(dst_ambiguous_count),
            },
            "reconciliation": {
                "silver_input_equals_observation_congestion": silver_input_rows == obs_count,
                "difference": silver_input_rows - obs_count,
            },
            "baseline_tier_breakdown": tier_counts,
            "traffic_condition_breakdown": condition_counts,
            "per_link_summary": per_link_summary,
            "outputs": written_files,
        }
        if delta_versions is not None:
            report["delta_versions"] = delta_versions
        return report

    def run_incremental(self, affected_links: list[str]) -> dict[str, Any]:
        """Recompute Gold baselines, observations, and hourly metrics for affected_links only, plus full borough rollup."""
        if not affected_links:
            raise ValueError("affected_links must not be empty for run_incremental")
        if not self.silver_traffic_dir.exists():
            raise FileNotFoundError(
                f"Silver traffic_speeds directory not found: {self.silver_traffic_dir}"
            )
        silver_files = sorted(self.silver_traffic_dir.rglob("*.parquet"))
        if not silver_files:
            raise FileNotFoundError(
                f"No Silver Parquet files found in: {self.silver_traffic_dir}"
            )

        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-gold-incremental", delta=True)

        escaped_links = ", ".join(f"'{lid}'" for lid in sorted(set(affected_links)))
        replace_where = f"link_id IN ({escaped_links})"

        try:
            raw_silver_df = (
                spark.read.format("delta")
                .load(str(self.silver_traffic_dir))
                .filter(F.col("link_id").isin(affected_links))
            )
            obs_base_df = _enrich_time_columns(
                raw_silver_df.filter((F.col("status_code") == 0) & F.col("speed_mph").isNotNull())
            ).cache()
            pool_df = _filter_baseline_pool(obs_base_df, self.cfg.gold).cache()

            silver_input_rows = obs_base_df.count()
            baselines_df = _compute_segment_baselines(
                pool_df, self.cfg.gold, run_id, executed_at
            ).cache()
            obs_congestion_df = _evaluate_observations(
                obs_base_df, pool_df, self.cfg.gold, run_id, executed_at
            ).cache()
            hourly_df = _build_hourly_metrics(obs_congestion_df, run_id, executed_at).cache()

            baseline_count = baselines_df.count()
            obs_count = obs_congestion_df.count()
            hourly_count = hourly_df.count()

            try:
                b_files, b_ver = _write_delta_table_single_file(
                    spark,
                    baselines_df,
                    self.gold_baselines_dir,
                    ["link_id"],
                    replace_where=replace_where,
                )
                o_files, o_ver = _write_delta_table_single_file(
                    spark,
                    obs_congestion_df,
                    self.gold_observations_dir,
                    ["link_id", "year"],
                    F.year(F.col("data_as_of_local")).cast("string"),
                    replace_where=replace_where,
                )
                h_files, h_ver = _write_delta_table_single_file(
                    spark,
                    hourly_df,
                    self.gold_hourly_dir,
                    ["link_id", "year"],
                    F.substring(F.col("local_date"), 1, 4),
                    replace_where=replace_where,
                )

                # Recompute borough_period_metrics fully from the full observation_congestion Delta table
                full_obs_df = spark.read.format("delta").load(str(self.gold_observations_dir))
                borough_df = _build_borough_metrics(full_obs_df, run_id, executed_at).cache()
                borough_count = borough_df.count()
                try:
                    bo_files, bo_ver = _write_delta_table_single_file(
                        spark,
                        borough_df,
                        self.gold_borough_dir,
                        ["borough", "year"],
                        F.substring(F.col("local_date"), 1, 4),
                    )
                finally:
                    borough_df.unpersist()

                written_files = {
                    "segment_baselines": b_files,
                    "observation_congestion": o_files,
                    "hourly_segment_metrics": h_files,
                    "borough_period_metrics": bo_files,
                }
                report = self._build_gold_report(
                    run_id=run_id,
                    executed_at_utc=executed_at,
                    silver_files=silver_files,
                    silver_input_rows=silver_input_rows,
                    baseline_count=baseline_count,
                    obs_df=obs_congestion_df,
                    obs_count=obs_count,
                    hourly_count=hourly_count,
                    borough_count=borough_count,
                    written_files=written_files,
                    delta_versions={
                        "segment_baselines": b_ver,
                        "observation_congestion": o_ver,
                        "hourly_segment_metrics": h_ver,
                        "borough_period_metrics": bo_ver,
                    },
                )
                report["mode"] = "incremental"
                report["affected_links_count"] = len(set(affected_links))
            finally:
                obs_base_df.unpersist()
                pool_df.unpersist()
                baselines_df.unpersist()
                obs_congestion_df.unpersist()
                hourly_df.unpersist()

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / f"gold_report_{run_id}.json", report)
            atomic_write_json(self.reports_dir / "latest_gold_report.json", report)

            LOGGER.info(
                "Spark Gold incremental run %s complete: links=%d | baselines=%d | observations=%d | hourly=%d | borough=%d",
                run_id,
                len(set(affected_links)),
                baseline_count,
                obs_count,
                hourly_count,
                borough_count,
            )
            return report
        finally:
            if own_spark:
                spark.stop()

    def run(self) -> dict[str, Any]:
        """Execute PySpark Gold analytics, staging, atomic swap, and reporting."""
        if not self.silver_traffic_dir.exists():
            raise FileNotFoundError(
                f"Silver traffic_speeds directory not found: {self.silver_traffic_dir}"
            )
        silver_files = sorted(self.silver_traffic_dir.rglob("*.parquet"))
        if not silver_files:
            raise FileNotFoundError(
                f"No Silver Parquet files found in: {self.silver_traffic_dir}"
            )

        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-gold")

        try:
            if self.output_format == "delta":
                raw_silver_df = spark.read.format("delta").load(str(self.silver_traffic_dir))
            else:
                raw_silver_df = spark.read.parquet(str(self.silver_traffic_dir))
            obs_base_df = _enrich_time_columns(
                raw_silver_df.filter((F.col("status_code") == 0) & F.col("speed_mph").isNotNull())
            ).cache()
            pool_df = _filter_baseline_pool(obs_base_df, self.cfg.gold).cache()

            silver_input_rows = obs_base_df.count()
            baselines_df = _compute_segment_baselines(
                pool_df, self.cfg.gold, run_id, executed_at
            ).cache()
            obs_congestion_df = _evaluate_observations(
                obs_base_df, pool_df, self.cfg.gold, run_id, executed_at
            ).cache()
            hourly_df = _build_hourly_metrics(obs_congestion_df, run_id, executed_at).cache()
            borough_df = _build_borough_metrics(obs_congestion_df, run_id, executed_at).cache()

            baseline_count = baselines_df.count()
            obs_count = obs_congestion_df.count()
            hourly_count = hourly_df.count()
            borough_count = borough_df.count()

            try:
                if self.output_format == "delta":
                    b_files, b_ver = _write_delta_table_single_file(
                        spark, baselines_df, self.gold_baselines_dir, ["link_id"]
                    )
                    o_files, o_ver = _write_delta_table_single_file(
                        spark,
                        obs_congestion_df,
                        self.gold_observations_dir,
                        ["link_id", "year"],
                        F.year(F.col("data_as_of_local")).cast("string"),
                    )
                    h_files, h_ver = _write_delta_table_single_file(
                        spark,
                        hourly_df,
                        self.gold_hourly_dir,
                        ["link_id", "year"],
                        F.substring(F.col("local_date"), 1, 4),
                    )
                    bo_files, bo_ver = _write_delta_table_single_file(
                        spark,
                        borough_df,
                        self.gold_borough_dir,
                        ["borough", "year"],
                        F.substring(F.col("local_date"), 1, 4),
                    )
                    written_files = {
                        "segment_baselines": b_files,
                        "observation_congestion": o_files,
                        "hourly_segment_metrics": h_files,
                        "borough_period_metrics": bo_files,
                    }
                    report = self._build_gold_report(
                        run_id=run_id,
                        executed_at_utc=executed_at,
                        silver_files=silver_files,
                        silver_input_rows=silver_input_rows,
                        baseline_count=baseline_count,
                        obs_df=obs_congestion_df,
                        obs_count=obs_count,
                        hourly_count=hourly_count,
                        borough_count=borough_count,
                        written_files=written_files,
                        delta_versions={
                            "segment_baselines": b_ver,
                            "observation_congestion": o_ver,
                            "hourly_segment_metrics": h_ver,
                            "borough_period_metrics": bo_ver,
                        },
                    )
                else:
                    staging_root = self.spark_cfg.gold_dir / f".staging_{run_id}"
                    staged_baselines = staging_root / "segment_baselines"
                    staged_observations = staging_root / "observation_congestion"
                    staged_hourly = staging_root / "hourly_segment_metrics"
                    staged_borough = staging_root / "borough_period_metrics"

                    try:
                        written_files = {
                            "segment_baselines": _write_partitioned_single_file(
                                baselines_df, staged_baselines, ["link_id"]
                            ),
                            "observation_congestion": _write_partitioned_single_file(
                                obs_congestion_df,
                                staged_observations,
                                ["link_id", "year"],
                                F.year(F.col("data_as_of_local")).cast("string"),
                            ),
                            "hourly_segment_metrics": _write_partitioned_single_file(
                                hourly_df,
                                staged_hourly,
                                ["link_id", "year"],
                                F.substring(F.col("local_date"), 1, 4),
                            ),
                            "borough_period_metrics": _write_partitioned_single_file(
                                borough_df,
                                staged_borough,
                                ["borough", "year"],
                                F.substring(F.col("local_date"), 1, 4),
                            ),
                        }

                        report = self._build_gold_report(
                            run_id=run_id,
                            executed_at_utc=executed_at,
                            silver_files=silver_files,
                            silver_input_rows=silver_input_rows,
                            baseline_count=baseline_count,
                            obs_df=obs_congestion_df,
                            obs_count=obs_count,
                            hourly_count=hourly_count,
                            borough_count=borough_count,
                            written_files=written_files,
                        )

                        _swap_dataset_dir(staged_baselines, self.gold_baselines_dir)
                        _swap_dataset_dir(staged_observations, self.gold_observations_dir)
                        _swap_dataset_dir(staged_hourly, self.gold_hourly_dir)
                        _swap_dataset_dir(staged_borough, self.gold_borough_dir)
                    finally:
                        if staging_root.exists():
                            shutil.rmtree(staging_root)
            finally:
                obs_base_df.unpersist()
                pool_df.unpersist()
                baselines_df.unpersist()
                obs_congestion_df.unpersist()
                hourly_df.unpersist()
                borough_df.unpersist()

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / f"gold_report_{run_id}.json", report)
            atomic_write_json(self.reports_dir / "latest_gold_report.json", report)

            LOGGER.info(
                "Spark Gold run %s complete: baselines=%d | observations=%d | hourly=%d | borough=%d",
                run_id,
                baseline_count,
                obs_count,
                hourly_count,
                borough_count,
            )
            return report
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark Gold analytics.")
    parser.add_argument(
        "--format",
        choices=["delta", "parquet"],
        default=None,
        help="Output format override (default from configs/spark.yaml).",
    )
    args = parser.parse_args(argv)

    spark_cfg = load_spark_config(output_format=args.format)
    configure_logging(spark_cfg.base.log_level)
    job = SparkGoldJob(spark_cfg)
    job.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
