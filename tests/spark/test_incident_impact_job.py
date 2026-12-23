"""Spark test for IncidentImpactJob on a synthetic link with crash and placebo weeks."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.gold.schemas import GOLD_OBSERVATION_CONGESTION_SCHEMA  # noqa: E402
from urbanflow.incidents.impact import ImpactParams  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.incident_impact_job import IncidentImpactJob  # noqa: E402
from urbanflow.spark.silver_job import _arrow_schema_to_spark  # noqa: E402


def _make_obs_series(
    link_id: str,
    center_ts: datetime,
    pre_ratio: float,
    post_ratios: list[float],
    baseline_mph: float = 50.0,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    # 12 pre observations (-60 to -5 min)
    for m in range(-60, 0, 5):
        ts = center_ts + timedelta(minutes=m)
        rows.append(_obs_row(link_id, ts, baseline_mph * pre_ratio, baseline_mph))
    # Post observations (0 to +120 min)
    for j, r in enumerate(post_ratios):
        ts = center_ts + timedelta(minutes=5 * j)
        rows.append(_obs_row(link_id, ts, baseline_mph * r, baseline_mph))
    return rows


def _obs_row(link_id: str, ts: datetime, speed_mph: float, baseline_mph: float) -> dict[str, Any]:
    return {
        "socrata_row_id": f"{link_id}-{ts.isoformat()}",
        "link_id": link_id,
        "borough": "Bronx",
        "link_name": "CBE E TEST",
        "data_as_of_local": ts,
        "data_as_of_utc": ts.replace(tzinfo=timezone.utc),
        "observation_timezone": "America/New_York",
        "is_dst_ambiguous": False,
        "local_date": ts.strftime("%Y-%m-%d"),
        "day_of_week": ts.weekday(),
        "hour_of_day": ts.hour,
        "time_period": "midday",
        "speed_mph": float(speed_mph),
        "travel_time_seconds": 100.0,
        "speed_unit": "mph",
        "is_suspicious": False,
        "suspicious_flags": None,
        "baseline_tier": "link_dow_hour",
        "baseline_sample_count": 20,
        "baseline_speed_mph": float(baseline_mph),
        "baseline_p25_mph": float(baseline_mph * 0.9),
        "baseline_p75_mph": float(baseline_mph * 1.1),
        "baseline_iqr_mph": float(baseline_mph * 0.2),
        "speed_delta_mph": float(speed_mph - baseline_mph),
        "speed_reduction_mph": max(0.0, float(baseline_mph - speed_mph)),
        "speed_reduction_pct": max(0.0, (baseline_mph - speed_mph) / baseline_mph * 100.0),
        "iqr_z_drop": 0.0,
        "congestion_intensity": 0.0,
        "traffic_condition": "normal",
        "gold_run_id": "g1",
        "computed_at_utc": datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc),
    }


@pytest.mark.spark
def test_incident_impact_job_synthetic_crash_and_placebo(spark, tmp_path: Path) -> None:
    crash_ts = datetime(2026, 10, 15, 14, 0)
    # 2 placebo weeks (-7d, +7d) with normal speeds (ratio 1.0)
    placebo_1 = crash_ts - timedelta(days=7)
    placebo_2 = crash_ts + timedelta(days=7)
    # A third week (+14d) has another crash within 1 hour -> excluded from placebo!
    excluded_week = crash_ts + timedelta(days=14)

    obs_rows = (
        _make_obs_series(
            "L1",
            crash_ts,
            pre_ratio=1.0,
            post_ratios=[0.95, 0.90, 0.55, 0.50, 0.60, 0.70, 0.85, 0.92, 0.95, 0.96] + [1.0] * 15,
        )
        + _make_obs_series("L1", placebo_1, pre_ratio=1.0, post_ratios=[1.0] * 25)
        + _make_obs_series("L1", placebo_2, pre_ratio=1.0, post_ratios=[0.98] * 25)
        + _make_obs_series("L1", excluded_week, pre_ratio=1.0, post_ratios=[0.40] * 25)
    )

    obs_dir = tmp_path / "delta" / "gold" / "observation_congestion"
    obs_dir.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(obs_rows, schema=_arrow_schema_to_spark(GOLD_OBSERVATION_CONGESTION_SCHEMA)).write.format(
        "delta"
    ).mode("overwrite").save(str(obs_dir))

    matches_rows = [
        (
            "C_MAIN",
            "L1",
            "CBE E TEST",
            "Bronx",
            12.5,
            1,
            True,
            True,
            "CROSS BRONX EXPY",
            "high",
            True,
            crash_ts,
            "2026-10-15",
            14,
            False,
            "Bronx",
            "CROSS BRONX EXPY",
            "CASTLE HILL AVE",
            1,
            0,
            True,
            False,
            40.83,
            -73.86,
        ),
        # Low-confidence crash on excluded_week -> excluded from analysis scope, but MUST exclude +14d placebo!
        (
            "C_OTHER",
            "L1",
            "CBE E TEST",
            "Bronx",
            130.0,
            1,
            True,
            False,
            None,
            "low",
            True,
            excluded_week + timedelta(minutes=30),
            "2026-10-29",
            14,
            False,
            "Bronx",
            "LOCAL ST",
            None,
            0,
            0,
            False,
            False,
            40.83,
            -73.86,
        ),
    ]
    matches_schema = (
        "collision_id STRING, link_id STRING, link_name STRING, link_borough STRING, "
        "distance_m DOUBLE, distance_rank INT, is_nearest BOOLEAN, name_match BOOLEAN, "
        "matched_street STRING, match_confidence STRING, in_traffic_coverage BOOLEAN, "
        "crash_datetime_local TIMESTAMP_NTZ, crash_date_local STRING, crash_hour INT, "
        "is_dst_ambiguous BOOLEAN, borough STRING, on_street_name STRING, cross_street_name STRING, "
        "persons_injured INT, persons_killed INT, is_injury BOOLEAN, is_fatal BOOLEAN, "
        "latitude DOUBLE, longitude DOUBLE"
    )
    matches_dir = tmp_path / "delta" / "gold" / "crash_link_matches"
    matches_dir.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(matches_rows, schema=matches_schema).write.format("delta").mode("overwrite").save(
        str(matches_dir)
    )

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(
        output_root=tmp_path / "delta",
        shuffle_partitions=4,
        base=base_cfg,
        output_format="delta",
    )
    report = IncidentImpactJob(
        spark_cfg=spark_cfg,
        params=ImpactParams(),
        placebo_weeks=4,
        placebo_exclusion_hours=3,
        confidences_used=("high", "medium"),
        spark=spark,
        project_root=tmp_path,
        matches_dir=matches_dir,
        obs_dir=obs_dir,
    ).run()

    assert report["funnel"]["analysed_pairs"] == 1
    assert report["primary"]["crash_rate_pct"] == 100.0
    assert report["primary"]["placebo_n"] == 2
    assert report["primary"]["placebo_rate_pct"] == 0.0
    assert report["v1_broad"]["crash_rate_pct"] == 100.0
    assert len(report["sensitivity_grid"]) == 9

    impacts = spark.read.format("delta").load(str(spark_cfg.gold_dir / "incident_impacts")).collect()
    assert len(impacts) == 1
    row = impacts[0]
    assert row["impact_detected"] is True
    assert row["impact_onset_min"] == 10.0
    assert row["recovered"] is True
    assert row["recovery_min"] == 35.0
    assert row["impact_detected_primary"] is True
    assert row["impact_onset_min_primary"] == 10.0
    assert row["recovered_primary"] is True
    assert row["recovery_min_primary"] == 35.0
    assert row["placebo_windows_count"] == 2
    assert row["placebo_impact_rate"] == 0.0

    # Restricting placebo windows to analysis_start..analysis_end excludes placebo_2 (Oct 22)
    report_win = IncidentImpactJob(
        spark_cfg=spark_cfg,
        params=ImpactParams(),
        placebo_weeks=4,
        placebo_exclusion_hours=3,
        confidences_used=("high", "medium"),
        spark=spark,
        project_root=tmp_path,
        matches_dir=matches_dir,
        obs_dir=obs_dir,
        analysis_start="2026-10-01 00:00:00",
        analysis_end="2026-10-18 23:59:59",
        restrict_placebo_to_window=True,
    ).run()
    assert report_win["primary"]["placebo_n"] == 1

    # Snapshot versionAsOf=0 keeps reading v0 even after obs_dir is overwritten to v1
    spark.createDataFrame(obs_rows[:5], schema=_arrow_schema_to_spark(GOLD_OBSERVATION_CONGESTION_SCHEMA)).write.format(
        "delta"
    ).mode("overwrite").save(str(obs_dir))
    report_snap = IncidentImpactJob(
        spark_cfg=spark_cfg,
        params=ImpactParams(),
        placebo_weeks=4,
        placebo_exclusion_hours=3,
        confidences_used=("high", "medium"),
        spark=spark,
        project_root=tmp_path,
        matches_dir=matches_dir,
        obs_dir=obs_dir,
        snapshots={"observation_congestion": {"version": 0}},
    ).run()
    assert report_snap["funnel"]["analysed_pairs"] == 1
    assert report_snap["input_snapshots"]["observation_congestion"] == {"version": 0, "pinned": True}
