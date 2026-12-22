"""Spark tests for causal backward-looking baselines and incremental MERGE."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from urbanflow.config import CongestionThresholdsConfig, SeverityWeightsConfig
from urbanflow.spark.causal_scoring_job import CausalConfig, CausalScoringJob
from urbanflow.spark.config import load_spark_config

SILVER_SYNTH_SCHEMA = StructType(
    [
        StructField("socrata_row_id", StringType(), False),
        StructField("link_id", StringType(), False),
        StructField("link_name", StringType(), True),
        StructField("borough", StringType(), True),
        StructField("data_as_of_local", TimestampNTZType(), False),
        StructField("data_as_of_utc", TimestampType(), True),
        StructField("status_code", IntegerType(), False),
        StructField("speed_mph", DoubleType(), True),
        StructField("travel_time_seconds", DoubleType(), True),
        StructField("is_dst_ambiguous", BooleanType(), False),
        StructField("is_zero_speed", BooleanType(), False),
        StructField("bronze_batch_id", StringType(), False),
    ]
)


def _causal_cfg() -> CausalConfig:
    return CausalConfig(
        dow_hour_lookback_days=56,
        min_samples_dow_hour=3,
        hour_lookback_days=14,
        min_samples_hour_of_day=3,
        overall_lookback_days=28,
        min_samples_link_overall=3,
        min_baseline_speed_mph=1.0,
        exclude_zero_speed_from_baseline=True,
        thresholds=CongestionThresholdsConfig(20.0, 40.0, 60.0),
        weights=SeverityWeightsConfig(0.70, 0.30, 4.0, 2.0),
    )


@pytest.mark.spark
def test_causal_baselines_strictly_past_and_incremental_equals_full(spark, tmp_path: Path) -> None:
    spark_cfg_full = replace(load_spark_config(output_format="delta"), output_root=tmp_path / "full")
    spark_cfg_inc = replace(load_spark_config(output_format="delta"), output_root=tmp_path / "inc")

    # Build 4 days of data on link L1 at hour 10:
    # - Day 1 (Nov 02): 40 mph (cold start -> insufficient_history)
    # - Day 2 (Nov 09, same weekday): 50 mph -> only Day 1 exists (1 sample < 3 -> insufficient_history)
    # - Day 3 (Nov 16, same weekday): 50 mph -> Days 1,2 exist (2 samples < 3 -> insufficient_history)
    # - Day 4 (Nov 23, same weekday): 20 mph -> Days 1,2,3 exist (3 samples -> median 50.0, never sees Day 5!)
    # - Day 5 (Nov 30, same weekday, batch b2): 10 mph -> must NOT affect Day 4!
    rows = []
    days = [
        (datetime(2026, 11, 2, 10, 0), 40.0, "b1"),
        (datetime(2026, 11, 9, 10, 0), 50.0, "b1"),
        (datetime(2026, 11, 16, 10, 0), 50.0, "b1"),
        (datetime(2026, 11, 23, 10, 0), 20.0, "b1"),
        (datetime(2026, 11, 30, 10, 0), 10.0, "b2"),
    ]
    for idx, (dt, spd, bid) in enumerate(days):
        rows.append(
            Row(
                socrata_row_id=f"r-{idx}",
                link_id="L1",
                link_name="Test Link",
                borough="Bronx",
                data_as_of_local=dt,
                data_as_of_utc=dt + timedelta(hours=5),
                status_code=0,
                speed_mph=spd,
                travel_time_seconds=100.0,
                is_dst_ambiguous=False,
                is_zero_speed=False,
                bronze_batch_id=bid,
            )
        )

    for cfg_root in (spark_cfg_full, spark_cfg_inc):
        silver_dir = cfg_root.silver_dir / "traffic_speeds"
        silver_dir.mkdir(parents=True, exist_ok=True)
        spark.createDataFrame(rows, schema=SILVER_SYNTH_SCHEMA).write.format("delta").mode("overwrite").save(
            str(silver_dir)
        )

    # Full run
    CausalScoringJob(spark_cfg_full, _causal_cfg(), spark=spark).run(full=True)
    full_rows = {
        r["socrata_row_id"]: r
        for r in spark.read.format("delta").load(str(spark_cfg_full.gold_dir / "live" / "observation_scores_causal")).collect()
    }

    # Cold start: Day 1 has no prior days -> insufficient_history
    assert full_rows["r-0"]["baseline_tier"] == "insufficient_history"
    # Day 4 (r-3) sees only Days 1..3 (median of [40, 50, 50] = 50.0), NOT Day 5 (10.0)
    assert full_rows["r-3"]["baseline_tier"] == "link_dow_hour"
    assert full_rows["r-3"]["baseline_speed_mph"] == 50.0
    assert full_rows["r-3"]["traffic_condition"] == "severe"

    # Incremental: score b1 first, then b2 -> must match full exactly
    CausalScoringJob(spark_cfg_inc, _causal_cfg(), spark=spark).run(full=False, batch_ids=["b1"])
    CausalScoringJob(spark_cfg_inc, _causal_cfg(), spark=spark).run(full=False, batch_ids=["b2"])
    inc_rows = {
        r["socrata_row_id"]: r
        for r in spark.read.format("delta").load(str(spark_cfg_inc.gold_dir / "live" / "observation_scores_causal")).collect()
    }
    assert set(inc_rows.keys()) == set(full_rows.keys())
    for k in full_rows:
        assert inc_rows[k]["baseline_tier"] == full_rows[k]["baseline_tier"]
        assert inc_rows[k]["baseline_speed_mph"] == full_rows[k]["baseline_speed_mph"]
        assert inc_rows[k]["traffic_condition"] == full_rows[k]["traffic_condition"]
