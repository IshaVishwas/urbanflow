"""Unit tests for pure-pandas crash window impact analysis."""

from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd

from urbanflow.incidents.impact import (
    ImpactParams,
    analyze_pre_window,
    analyze_window,
    filter_clean_start_windows,
    intervals_overlap,
    pair_subgroup_placebos,
)


def _build_obs_df(
    crash_time: datetime,
    pre_ratios: list[float],
    post_ratios: list[float],
    baseline_mph: float = 50.0,
    travel_time_s: float = 100.0,
) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    # Pre observations at -5, -10, ... before crash
    n_pre = len(pre_ratios)
    for i, r in enumerate(pre_ratios):
        ts = crash_time - timedelta(minutes=5 * (n_pre - i))
        rows.append(
            {
                "data_as_of_local": ts,
                "speed_mph": baseline_mph * r,
                "baseline_speed_mph": baseline_mph,
                "travel_time_seconds": travel_time_s,
            }
        )
    # Post observations at +0, +5, +10, ...
    for j, r in enumerate(post_ratios):
        ts = crash_time + timedelta(minutes=5 * j)
        rows.append(
            {
                "data_as_of_local": ts,
                "speed_mph": baseline_mph * r,
                "baseline_speed_mph": baseline_mph,
                "travel_time_seconds": travel_time_s,
            }
        )
    return pd.DataFrame(rows)


def test_clear_drop_at_10_min_recovering_at_55_min() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    pre = [1.0] * 10
    # +0=0.95, +5=0.90, +10=0.60, +15=0.50, +20=0.55, ..., +50=0.85, +55=0.92, +60=0.95, +65=0.96
    post = [0.95, 0.90, 0.60, 0.50, 0.55, 0.65, 0.70, 0.75, 0.80, 0.85, 0.88, 0.92, 0.95, 0.96]
    df = _build_obs_df(crash_time, pre, post)
    res = analyze_window(df, crash_time, ImpactParams())

    assert res["status"] == "ok"
    assert res["impact_detected"] is True
    assert res["impact_onset_min"] == 10.0
    assert res["recovered"] is True
    assert res["recovery_min"] == 55.0
    assert res["peak_drop_pct"] == 50.0
    assert res["minutes_to_peak"] == 15.0
    assert res["avg_extra_travel_seconds"] > 0.0


def test_no_drop() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    df = _build_obs_df(crash_time, [1.0] * 8, [0.98] * 15)
    res = analyze_window(df, crash_time, ImpactParams())

    assert res["status"] == "ok"
    assert res["impact_detected"] is False
    assert res["impact_onset_min"] is None
    assert res["recovered"] is False
    assert res["recovery_min"] is None


def test_single_reading_dip_is_not_impact() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    post = [0.95, 0.95, 0.40, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95]
    df = _build_obs_df(crash_time, [1.0] * 8, post)
    res = analyze_window(df, crash_time, ImpactParams(impact_consecutive_obs=2))

    assert res["status"] == "ok"
    assert res["impact_detected"] is False
    assert res["peak_drop_pct"] == 60.0


def test_pre_congested_still_measured() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    # pre median = 0.50 < 0.60; post drops further to 0.30 (<= 0.50 - 0.15 = 0.35)
    df = _build_obs_df(crash_time, [0.50] * 8, [0.50, 0.30, 0.30] + [0.50] * 10)
    res = analyze_window(df, crash_time, ImpactParams())

    assert res["status"] == "pre_congested"
    assert res["impact_detected"] is True
    assert res["impact_onset_min"] == 5.0


def test_insufficient_data() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    df = _build_obs_df(crash_time, [1.0] * 3, [0.9] * 15)
    res = analyze_window(df, crash_time, ImpactParams(min_pre_obs=6, min_post_obs=12))

    assert res["status"] == "insufficient_data"
    assert res["pre_obs_count"] == 3
    assert res["post_obs_count"] == 15
    assert res["impact_detected"] is False


def test_not_recovered_within_120_min() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    post = [0.95, 0.60, 0.55, 0.60, 0.65, 0.70, 0.75, 0.80, 0.85, 0.85, 0.88, 0.89]
    df = _build_obs_df(crash_time, [1.0] * 8, post)
    res = analyze_window(df, crash_time, ImpactParams())

    assert res["status"] == "ok"
    assert res["impact_detected"] is True
    assert res["impact_onset_min"] == 5.0
    assert res["recovered"] is False
    assert res["recovery_min"] is None


def test_onset_window_early_late_and_pre_crash_boundaries() -> None:
    crash_time = datetime(2026, 10, 15, 14, 0)
    primary = ImpactParams(impact_consecutive_obs=3, onset_min_min=-10.0, onset_max_min=30.0)

    # 1. Early drop at +10 min -> counted
    early_post = [0.95, 0.90, 0.60, 0.55, 0.60] + [0.95] * 10
    res_early = analyze_window(_build_obs_df(crash_time, [1.0] * 8, early_post), crash_time, primary)
    assert res_early["impact_detected"] is True
    assert res_early["impact_onset_min"] == 10.0

    # 2. Late drop at +100 min -> NOT counted when onset_max_min=30
    late_post = [0.95] * 20 + [0.50, 0.50, 0.50, 0.95]
    res_late = analyze_window(_build_obs_df(crash_time, [1.0] * 8, late_post), crash_time, primary)
    assert res_late["impact_detected"] is False
    assert res_late["impact_onset_min"] is None

    # 3. Drop starting at -5 min and continuing across crash -> counted
    pre_with_drop = [1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 0.60]
    post_cont = [0.55, 0.60] + [0.95] * 12
    res_neg = analyze_window(_build_obs_df(crash_time, pre_with_drop, post_cont), crash_time, primary)
    assert res_neg["impact_detected"] is True
    assert res_neg["impact_onset_min"] == -5.0

    # 4. Pre-window detector detects sustained drop in pre-window and ignores 1-reading blip
    pre_sustained = [1.0, 1.0, 0.55, 0.55, 0.55, 1.0, 1.0, 1.0]
    pre_res = analyze_pre_window(_build_obs_df(crash_time, pre_sustained, [1.0] * 12), crash_time, primary)
    assert pre_res["pre_impact_detected"] is True

    pre_blip = [1.0, 1.0, 0.55, 1.0, 1.0, 1.0, 1.0, 1.0]
    pre_res_blip = analyze_pre_window(_build_obs_df(crash_time, pre_blip, [1.0] * 12), crash_time, primary)
    assert pre_res_blip["pre_impact_detected"] is False


def test_pair_subgroup_placebos_clean_start_and_intervals_overlap() -> None:
    crash_df = pd.DataFrame(
        [
            {"collision_id": "c1", "link_id": "L1", "is_injury": True, "pre_window_impact": False},
            {"collision_id": "c2", "link_id": "L2", "is_injury": False, "pre_window_impact": True},
        ]
    )
    placebo_df = pd.DataFrame(
        [
            {"collision_id": "c1", "link_id": "L1", "pre_window_impact": False},
            {"collision_id": "c1", "link_id": "L1", "pre_window_impact": True},
            {"collision_id": "c2", "link_id": "L2", "pre_window_impact": False},
        ]
    )

    sub_c, sub_p = pair_subgroup_placebos(crash_df, placebo_df, crash_df["is_injury"])
    assert list(sub_c["collision_id"]) == ["c1"]
    assert list(sub_p["collision_id"]) == ["c1", "c1"]

    clean_c, clean_p = filter_clean_start_windows(crash_df, placebo_df)
    assert list(clean_c["collision_id"]) == ["c1"]
    assert len(clean_p) == 2
    assert not clean_p["pre_window_impact"].any()

    assert intervals_overlap([3.0, 8.0], [6.0, 11.0]) is True
    assert intervals_overlap([3.0, 5.0], [6.0, 11.0]) is False
