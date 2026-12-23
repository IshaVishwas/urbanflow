"""Spark tests for CurrentCongestionJob: latest observation, age/freshness, snapshot append."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from urbanflow.config import load_config
from urbanflow.monitoring.freshness import FreshnessThresholds
from urbanflow.spark.config import SparkConfig
from urbanflow.spark.current_congestion_job import CurrentCongestionJob

CAUSAL_SYNTH_SCHEMA = StructType(
    [
        StructField("socrata_row_id", StringType(), False),
        StructField("link_id", StringType(), False),
        StructField("link_name", StringType(), True),
        StructField("borough", StringType(), True),
        StructField("data_as_of_local", TimestampNTZType(), False),
        StructField("data_as_of_utc", TimestampType(), True),
        StructField("speed_mph", DoubleType(), True),
        StructField("baseline_speed_mph", DoubleType(), True),
        StructField("speed_reduction_pct", DoubleType(), True),
        StructField("congestion_intensity", DoubleType(), True),
        StructField("traffic_condition", StringType(), True),
        StructField("baseline_tier", StringType(), True),
    ]
)


@pytest.mark.spark
def test_current_congestion_latest_per_link_freshness_and_snapshot_append(spark, tmp_path: Path) -> None:
    from pyspark.sql import Row

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(base=base_cfg, output_root=tmp_path / "delta", shuffle_partitions=2, output_format="delta")

    causal_dir = spark_cfg.gold_dir / "live" / "observation_scores_causal"
    dim_dir = spark_cfg.gold_dir / "dim_links"
    crashes_dir = spark_cfg.silver_dir / "crashes"
    for d in (causal_dir, dim_dir, crashes_dir):
        d.mkdir(parents=True, exist_ok=True)

    # Link L1 has two observations (11:00 and 11:50); L2 has 05:00 (stale relative to 12:00 NY)
    causal_rows = [
        ("r1", "L1", "Link 1", "Bronx", datetime(2026, 12, 1, 11, 0), datetime(2026, 12, 1, 16, 0, tzinfo=timezone.utc), 40.0, 50.0, 20.0, 25.0, "moderate", "link_dow_hour"),
        ("r2", "L1", "Link 1", "Bronx", datetime(2026, 12, 1, 11, 50), datetime(2026, 12, 1, 16, 50, tzinfo=timezone.utc), 48.0, 50.0, 4.0, 5.0, "normal", "link_dow_hour"),
        ("r3", "L2", "Link 2", "Queens", datetime(2026, 12, 1, 5, 0), datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc), 20.0, 50.0, 60.0, 75.0, "severe", "link_hour"),
    ]
    spark.createDataFrame(causal_rows, schema=CAUSAL_SYNTH_SCHEMA).write.format("delta").mode("overwrite").save(str(causal_dir))

    dim_rows = [
        Row(
            link_id="L1",
            link_name="Link 1",
            borough="Bronx",
            point_count=2,
            points=[Row(lat=40.80, lon=-73.90), Row(lat=40.81, lon=-73.90)],
            centroid_lat=40.805,
            centroid_lon=-73.90,
            min_lat=40.80,
            max_lat=40.81,
            min_lon=-73.90,
            max_lon=-73.90,
            first_seen_local=datetime(2026, 9, 1, 0, 0),
            last_seen_local=datetime(2026, 12, 1, 12, 0),
        ),
        Row(
            link_id="L2",
            link_name="Link 2",
            borough="Queens",
            point_count=2,
            points=[Row(lat=40.70, lon=-73.80), Row(lat=40.71, lon=-73.80)],
            centroid_lat=40.705,
            centroid_lon=-73.80,
            min_lat=40.70,
            max_lat=40.71,
            min_lon=-73.80,
            max_lon=-73.80,
            first_seen_local=datetime(2026, 9, 1, 0, 0),
            last_seen_local=datetime(2026, 12, 1, 12, 0),
        ),
    ]
    spark.createDataFrame(dim_rows).write.format("delta").mode("overwrite").save(str(dim_dir))

    crash_rows = [
        Row(
            collision_id="c1",
            crash_datetime_local=datetime(2026, 12, 1, 11, 30),
            crash_date_local="2026-12-01",
            crash_hour=11,
            is_dst_ambiguous=False,
            borough="Bronx",
            on_street_name="CROSS BRONX EXPRESSWAY",
            cross_street_name="",
            off_street_name="",
            number_of_persons_injured=1,
            number_of_persons_killed=0,
            is_injury=True,
            is_fatal=False,
            latitude=40.805,
            longitude=-73.90,
            source_updated_at=datetime(2026, 12, 1, 16, 40, tzinfo=timezone.utc),
        )
    ]
    spark.createDataFrame(crash_rows).write.format("delta").mode("overwrite").save(str(crashes_dir))

    # now_utc = 17:00 UTC == 12:00 NY -> L1 age = 10 min (fresh), L2 age = 420 min = 7h (stale)
    now_1 = datetime(2026, 12, 1, 17, 0, tzinfo=timezone.utc)
    res1 = CurrentCongestionJob(
        spark_cfg,
        thresholds=FreshnessThresholds(30.0, 6.0),
        spark=spark,
        project_root=tmp_path,
        now_utc=now_1,
    ).run()
    assert res1["current_congestion_rows"] == 2
    assert res1["freshness_counts"] == {"fresh": 1, "stale": 1}

    cur = {r["link_id"]: r for r in spark.read.format("delta").load(str(spark_cfg.gold_dir / "live" / "current_congestion")).collect()}
    assert cur["L1"]["speed_mph"] == 48.0
    assert cur["L1"]["age_minutes"] == 10.0
    assert cur["L1"]["freshness_status"] == "fresh"
    assert cur["L2"]["freshness_status"] == "stale"

    # Run a second time -> snapshots should append (2 -> 4 rows)
    now_2 = datetime(2026, 12, 1, 17, 30, tzinfo=timezone.utc)
    CurrentCongestionJob(
        spark_cfg,
        thresholds=FreshnessThresholds(30.0, 6.0),
        spark=spark,
        project_root=tmp_path,
        now_utc=now_2,
    ).run()
    snap_cnt = spark.read.format("delta").load(str(spark_cfg.gold_dir / "live" / "congestion_snapshots")).count()
    assert snap_cnt == 4
