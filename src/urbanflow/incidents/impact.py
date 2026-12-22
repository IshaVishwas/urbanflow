"""Pure pandas/Python crash-window speed impact and recovery analysis."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class ImpactParams:
    """Parameters for crash-window impact and recovery detection."""

    pre_window_min: int = 60
    post_window_min: int = 120
    min_pre_obs: int = 6
    min_post_obs: int = 12
    impact_ratio_threshold: float = 0.80
    impact_drop_vs_pre: float = 0.15
    impact_consecutive_obs: int = 2
    recovery_ratio_threshold: float = 0.90
    recovery_consecutive_obs: int = 3
    pre_congested_ratio: float = 0.60


def _first_run_start(flags: list[bool], run_len: int) -> int | None:
    """Return index of first True run of length >= run_len, or None."""
    if run_len <= 0:
        return None
    streak = 0
    for idx, flag in enumerate(flags):
        if flag:
            streak += 1
            if streak >= run_len:
                return idx - run_len + 1
        else:
            streak = 0
    return None


def analyze_window(
    obs_df: pd.DataFrame,
    crash_time: datetime | pd.Timestamp,
    params: ImpactParams,
) -> dict[str, Any]:
    """Analyze pre/post speed ratios around a single crash or placebo timestamp."""
    crash_ts = pd.Timestamp(crash_time)
    pre_start = crash_ts - timedelta(minutes=params.pre_window_min)
    post_end = crash_ts + timedelta(minutes=params.post_window_min)

    if obs_df.empty:
        return {
            "status": "insufficient_data",
            "pre_obs_count": 0,
            "post_obs_count": 0,
            "pre_median_ratio": None,
            "post_min_ratio": None,
            "peak_drop_pct": None,
            "minutes_to_peak": None,
            "impact_detected": False,
            "impact_onset_min": None,
            "recovered": False,
            "recovery_min": None,
            "avg_extra_travel_seconds": None,
        }

    df = obs_df.copy()
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    valid = df[
        df["speed_mph"].notna()
        & df["baseline_speed_mph"].notna()
        & (df["baseline_speed_mph"] > 0)
    ].sort_values("data_as_of_local")

    pre = valid[(valid["data_as_of_local"] >= pre_start) & (valid["data_as_of_local"] < crash_ts)]
    post = valid[(valid["data_as_of_local"] >= crash_ts) & (valid["data_as_of_local"] <= post_end)]

    pre_cnt = int(len(pre))
    post_cnt = int(len(post))
    if pre_cnt < params.min_pre_obs or post_cnt < params.min_post_obs:
        return {
            "status": "insufficient_data",
            "pre_obs_count": pre_cnt,
            "post_obs_count": post_cnt,
            "pre_median_ratio": None,
            "post_min_ratio": None,
            "peak_drop_pct": None,
            "minutes_to_peak": None,
            "impact_detected": False,
            "impact_onset_min": None,
            "recovered": False,
            "recovery_min": None,
            "avg_extra_travel_seconds": None,
        }

    pre_ratios = (pre["speed_mph"] / pre["baseline_speed_mph"]).astype(float)
    post_ratios = (post["speed_mph"] / post["baseline_speed_mph"]).astype(float)

    pre_median_ratio = float(pre_ratios.median())
    status = "pre_congested" if pre_median_ratio < params.pre_congested_ratio else "ok"

    post_min_ratio = float(post_ratios.min())
    peak_drop_pct = (1.0 - post_min_ratio) * 100.0
    min_pos = int(post_ratios.to_numpy().argmin())
    peak_ts = post.iloc[min_pos]["data_as_of_local"]
    minutes_to_peak = float((peak_ts - crash_ts).total_seconds() / 60.0)

    impact_thresh = min(
        params.impact_ratio_threshold,
        pre_median_ratio - params.impact_drop_vs_pre,
    )
    post_ratio_list = post_ratios.tolist()
    impact_flags = [r <= impact_thresh for r in post_ratio_list]
    onset_pos = _first_run_start(impact_flags, params.impact_consecutive_obs)

    if onset_pos is not None:
        impact_detected = True
        onset_ts = post.iloc[onset_pos]["data_as_of_local"]
        impact_onset_min = float((onset_ts - crash_ts).total_seconds() / 60.0)

        after_ratios = post_ratio_list[onset_pos + 1 :]
        rec_flags = [r >= params.recovery_ratio_threshold for r in after_ratios]
        rec_rel_pos = _first_run_start(rec_flags, params.recovery_consecutive_obs)
        if rec_rel_pos is not None:
            recovered = True
            rec_ts = post.iloc[onset_pos + 1 + rec_rel_pos]["data_as_of_local"]
            recovery_min: float | None = float((rec_ts - crash_ts).total_seconds() / 60.0)
        else:
            recovered = False
            recovery_min = None
    else:
        impact_detected = False
        impact_onset_min = None
        recovered = False
        recovery_min = None

    extra_sec = (
        post["travel_time_seconds"].astype(float) * (1.0 - post_ratios)
    ).clip(lower=0.0)
    avg_extra_travel_seconds = float(extra_sec.mean())

    return {
        "status": status,
        "pre_obs_count": pre_cnt,
        "post_obs_count": post_cnt,
        "pre_median_ratio": round(pre_median_ratio, 4),
        "post_min_ratio": round(post_min_ratio, 4),
        "peak_drop_pct": round(peak_drop_pct, 2),
        "minutes_to_peak": round(minutes_to_peak, 2),
        "impact_detected": impact_detected,
        "impact_onset_min": round(impact_onset_min, 2) if impact_onset_min is not None else None,
        "recovered": recovered,
        "recovery_min": round(recovery_min, 2) if recovery_min is not None else None,
        "avg_extra_travel_seconds": round(avg_extra_travel_seconds, 2),
    }
