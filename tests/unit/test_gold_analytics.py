"""Focused unit tests for Gold baseline calculation, leakage prevention, and congestion logic."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from urbanflow.config import CongestionThresholdsConfig, GoldConfig
from urbanflow.gold.analytics import (
    build_borough_period_metrics,
    build_hourly_segment_metrics,
    classify_traffic_condition,
    compute_reference_baselines,
    evaluate_observations_against_baselines,
)


def _silver_row(
    row_id: str,
    link_id: str,
    ts_local: str,
    speed_mph: float,
    borough: str = "Bronx",
    status_code: int = 0,
    is_dst_ambiguous: bool = False,
    ts_utc: datetime | None = None,
    is_zero_speed: bool = False,
) -> dict[str, object]:
    local_dt = datetime.fromisoformat(ts_local)
    return {
        "socrata_row_id": row_id,
        "record_id": 184,
        "link_id": link_id,
        "speed_mph": speed_mph,
        "speed_unit": "mph",
        "travel_time_seconds": 60.0,
        "status_code": status_code,
        "data_as_of_local": local_dt,
        "data_as_of_utc": None if is_dst_ambiguous else (ts_utc or datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc)),
        "observation_timezone": "America/New_York",
        "utc_offset_minutes": None if is_dst_ambiguous else -300,
        "is_dst_ambiguous": is_dst_ambiguous,
        "borough": borough,
        "owner": "NYC_DOT_LIC",
        "transcom_id": link_id,
        "link_name": f"Link {link_id}",
        "link_points": "40.83,-73.86 40.84,-73.85",
        "encoded_poly_line": "_pfxF`}yaMdFsW",
        "encoded_poly_line_lvls": "BB",
        "is_link_points_valid": True,
        "link_points_error": None,
        "is_encoded_polyline_valid": True,
        "encoded_polyline_error": None,
        "has_valid_geometry": True,
        "is_zero_speed": is_zero_speed,
        "is_suspicious": is_dst_ambiguous or is_zero_speed,
        "suspicious_flags": "dst_ambiguous_timestamp" if is_dst_ambiguous else None,
        "raw_id": "184",
        "raw_speed": str(speed_mph),
        "raw_travel_time": "60",
        "raw_status": str(status_code),
        "raw_data_as_of": ts_local,
        "ingested_at_utc": datetime(2026, 12, 7, 22, 0, tzinfo=timezone.utc),
        "bronze_batch_id": "b1",
        "source_dataset_id": "i4gi-tjb9",
        "silver_run_id": "s1",
        "processed_at_utc": datetime(2026, 12, 8, 11, 0, tzinfo=timezone.utc),
    }


def test_congestion_classification_uses_configurable_thresholds() -> None:
    custom = CongestionThresholdsConfig(
        moderate_reduction_pct=15.0,
        heavy_reduction_pct=35.0,
        severe_reduction_pct=55.0,
    )
    assert classify_traffic_condition(None, custom) == "unknown"
    assert classify_traffic_condition(10.0, custom) == "normal"
    assert classify_traffic_condition(15.0, custom) == "moderate"
    assert classify_traffic_condition(35.0, custom) == "heavy"
    assert classify_traffic_condition(55.0, custom) == "severe"


def test_baseline_excludes_self_episode_and_falls_back_cleanly() -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    # 5 historical normal observations in (4616253, hour=8) across earlier dates, all ~50 mph
    # Plus 5 congested observations on 2026-11-05 hour=8 at 15 mph (70% reduction).
    # Because dow_hour only has 5 rows on 2026-11-05 (same episode), LOO on dow_hour would leave
    # 4 rows from the SAME incident (15 mph) if same-episode wasn't considered; Wait:
    # Let's test BOTH:
    # 1) Multi-date in same dow_hour: Nov 5 (congested 15 mph) vs Oct 29 (normal 50 mph, 5 obs)
    #    Out-of-episode selects Oct 29 (50 mph), so Nov 5 sees 50 mph baseline -> 70% drop (severe)!
    rows = [
        _silver_row(f"ref-{i}", "4616253", f"2026-10-29T08:{i*5:02d}:00", 50.0)
        for i in range(5)
    ] + [
        _silver_row(f"inc-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 15.0)
        for i in range(5)
    ] + [
        # Sparse link with only 2 observations -> insufficient_history
        _silver_row("sparse-1", "9999999", "2026-11-05T10:00:00", 30.0, borough="Queens"),
        _silver_row("sparse-2", "9999999", "2026-11-05T10:05:00", 28.0, borough="Queens"),
    ]
    df = pd.DataFrame(rows)

    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g1")
    by_id = {r["socrata_row_id"]: r for r in evaluated}

    # Severe congestion evaluated against out-of-episode 50 mph baseline (not self-diluted!)
    inc0 = by_id["inc-0"]
    assert inc0["baseline_tier"] == "link_dow_hour"
    assert inc0["baseline_speed_mph"] == 50.0
    assert inc0["speed_delta_mph"] == -35.0
    assert inc0["speed_reduction_mph"] == 35.0
    assert inc0["speed_reduction_pct"] == 70.0
    assert inc0["traffic_condition"] == "severe"
    assert inc0["congestion_intensity"] is not None and inc0["congestion_intensity"] > 70.0

    # Sparse link triggers insufficient_history fallback without fabricating baseline
    sp1 = by_id["sparse-1"]
    assert sp1["baseline_tier"] == "insufficient_history"
    assert sp1["baseline_speed_mph"] is None
    assert sp1["traffic_condition"] == "unknown"
    assert sp1["congestion_intensity"] is None


def test_tier_fallback_dow_hour_to_hour_to_overall_and_quarantine_exclusion() -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
    )
    rows = [
        # Different day-of-week, same hour=14 (4 obs -> enables link_hour fallback)
        _silver_row("h-1", "4616267", "2026-11-02T14:00:00", 40.0),
        _silver_row("h-2", "4616267", "2026-11-03T14:00:00", 40.0),
        _silver_row("h-3", "4616267", "2026-11-04T14:00:00", 40.0),
        _silver_row("h-4", "4616267", "2026-11-06T14:00:00", 40.0),
        # Target row on Saturday hour=14 (1 obs in dow_hour -> falls back to link_hour)
        _silver_row("target-hour", "4616267", "2026-11-07T14:00:00", 30.0),
        # Target row on Saturday hour=22 (0 other obs in hour=22 -> falls back to link_overall)
        _silver_row("target-overall", "4616267", "2026-11-07T22:00:00", 20.0),
        # Untrusted status=-101 injected defensively -> MUST be excluded from baselines & outputs
        _silver_row("bad-status", "4616267", "2026-11-07T14:05:00", 0.0, status_code=-101),
    ]
    df = pd.DataFrame(rows)

    baselines = compute_reference_baselines(df, cfg, gold_run_id="g2")
    assert all(b["min_speed_mph"] >= 20.0 for b in baselines)  # status=-101 speed=0 excluded

    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g2")
    by_id = {r["socrata_row_id"]: r for r in evaluated}
    assert "bad-status" not in by_id

    assert by_id["target-hour"]["baseline_tier"] == "link_hour"
    assert by_id["target-hour"]["baseline_speed_mph"] == 40.0
    assert by_id["target-hour"]["speed_reduction_pct"] == 25.0
    assert by_id["target-hour"]["traffic_condition"] == "moderate"

    assert by_id["target-overall"]["baseline_tier"] == "link_overall"
    assert by_id["target-overall"]["baseline_speed_mph"] == 40.0
    assert by_id["target-overall"]["speed_reduction_pct"] == 50.0
    assert by_id["target-overall"]["traffic_condition"] == "heavy"


def test_dst_ambiguous_observations_preserved_and_aggregated_accurately() -> None:
    cfg = GoldConfig(min_samples_dow_hour=3, min_samples_hour_of_day=3, min_samples_link_overall=3)
    rows = [
        _silver_row("n-1", "4616253", "2026-11-01T00:10:00", 45.0, borough="Bronx"),
        _silver_row("n-2", "4616253", "2026-11-01T02:10:00", 45.0, borough="Bronx"),
        _silver_row("n-3", "4616253", "2026-11-01T03:10:00", 45.0, borough="Bronx"),
        # Two ambiguous Fall Back observations in hour 01 (EDT & EST)
        _silver_row("dst-1", "4616253", "2026-11-01T01:15:00", 44.0, borough="Bronx", is_dst_ambiguous=True),
        _silver_row("dst-2", "4616253", "2026-11-01T01:15:00", 22.0, borough="Bronx", is_dst_ambiguous=True),
    ]
    df = pd.DataFrame(rows)
    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g3")
    assert len(evaluated) == 5

    dst_rows = [r for r in evaluated if r["is_dst_ambiguous"]]
    assert len(dst_rows) == 2
    assert all(r["data_as_of_utc"] is None for r in dst_rows)  # Never invent UTC

    hourly = build_hourly_segment_metrics(evaluated, gold_run_id="g3")
    hour_1 = [h for h in hourly if h["hour_of_day"] == 1][0]
    assert hour_1["observation_count"] == 2
    assert hour_1["dst_ambiguous_obs_count"] == 2

    borough = build_borough_period_metrics(evaluated, gold_run_id="g3")
    assert len(borough) == 1
    assert borough[0]["borough"] == "Bronx"
    assert borough[0]["time_period"] == "overnight"
    assert borough[0]["observation_count"] == 5
    assert borough[0]["dst_ambiguous_obs_count"] == 2


def test_single_date_dow_hour_never_uses_same_episode_loo_and_falls_back() -> None:
    """In a 7-day window (1 date per dow/hour), a congested hour must not mask itself via LOO."""
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    # Single-day sustained incident at 2026-11-05 (Thursday) hour=8: 6 obs all at 12.0 mph.
    # Other calendar dates at hour=8 (Mon, Tue, Wed, Fri) have normal 48.0 mph.
    # Because Thursday hour=8 has only 1 calendar date, link_dow_hour MUST step down
    # to link_hour (using Mon/Tue/Wed/Fri = 48.0 mph) rather than LOO inside Thursday hour=8!
    rows = [
        _silver_row(f"thu-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 12.0)
        for i in range(6)
    ] + [
        _silver_row("mon-8", "4616253", "2026-11-02T08:00:00", 48.0),
        _silver_row("tue-8", "4616253", "2026-11-03T08:00:00", 48.0),
        _silver_row("wed-8", "4616253", "2026-11-04T08:00:00", 48.0),
        _silver_row("fri-8", "4616253", "2026-11-06T08:00:00", 48.0),
    ]
    df = pd.DataFrame(rows)
    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g-reg1")
    by_id = {r["socrata_row_id"]: r for r in evaluated}

    for i in range(6):
        obs = by_id[f"thu-{i}"]
        assert obs["baseline_tier"] == "link_hour"
        assert obs["baseline_speed_mph"] == 48.0
        assert obs["speed_reduction_pct"] == 75.0
        assert obs["traffic_condition"] == "severe"


def test_sparse_other_dates_in_dow_hour_never_trigger_same_episode_loo() -> None:
    """Even with 2 dates in dow_hour, insufficient out-of-episode rows must fall back safely."""
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    # 2026-10-29 (Thu) hour=8 has only 2 rows (< min_samples=4).
    # 2026-11-05 (Thu) hour=8 has 5 congested rows (15 mph).
    # Total in dow_hour = 7, so LOO would have 6 rows (mostly same-episode 15 mph!).
    # Safe behavior: dow_hour rejects (out_ep=2 < 4), falls back to link_hour/link_overall/unknown.
    rows = [
        _silver_row("prev-1", "4616253", "2026-10-29T08:00:00", 50.0),
        _silver_row("prev-2", "4616253", "2026-10-29T08:05:00", 50.0),
    ] + [
        _silver_row(f"cur-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 15.0)
        for i in range(5)
    ]
    df = pd.DataFrame(rows)
    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g-reg2")
    by_id = {r["socrata_row_id"]: r for r in evaluated}

    # For cur-0..4: out-of-episode count at dow_hour=2 (<4), hour=2 (<4), overall=2 (<3) -> unknown!
    assert by_id["cur-0"]["baseline_tier"] == "insufficient_history"
    assert by_id["cur-0"]["traffic_condition"] == "unknown"
    assert by_id["cur-0"]["baseline_speed_mph"] is None

    # Whereas prev-1 sees 5 out-of-episode rows on 2026-11-05 -> uses link_dow_hour (no self-leak)
    assert by_id["prev-1"]["baseline_tier"] == "link_dow_hour"
    assert by_id["prev-1"]["baseline_speed_mph"] == 15.0


def test_link_overall_prefers_out_of_date_over_adjacent_same_day_hours() -> None:
    """When multi-date samples exist, link_overall excludes same-day adjacent hours."""
    cfg = GoldConfig(
        min_samples_dow_hour=5,
        min_samples_hour_of_day=5,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    rows = [
        # Prior calendar day normal speeds across different hours (3 obs at 50 mph)
        _silver_row("d1-1", "4616309", "2026-11-04T09:00:00", 50.0),
        _silver_row("d1-2", "4616309", "2026-11-04T10:00:00", 50.0),
        _silver_row("d1-3", "4616309", "2026-11-04T11:00:00", 50.0),
        # Target day experiencing multi-hour afternoon congestion (adjacent hours 14, 15, 16 at 10 mph)
        _silver_row("d2-14", "4616309", "2026-11-05T14:00:00", 10.0),
        _silver_row("d2-15", "4616309", "2026-11-05T15:00:00", 10.0),
        _silver_row("d2-16", "4616309", "2026-11-05T16:00:00", 10.0),
    ]
    df = pd.DataFrame(rows)
    evaluated = evaluate_observations_against_baselines(df, cfg, gold_run_id="g-reg3")
    by_id = {r["socrata_row_id"]: r for r in evaluated}

    # d2-15 must compare against d1 (50 mph), NOT d2-14 & d2-16 (10 mph)!
    assert by_id["d2-15"]["baseline_tier"] == "link_overall"
    assert by_id["d2-15"]["baseline_speed_mph"] == 50.0
    assert by_id["d2-15"]["traffic_condition"] == "severe"
