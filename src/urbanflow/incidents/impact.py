"""Pure pandas/Python crash-window speed impact and recovery analysis."""

from __future__ import annotations

from dataclasses import dataclass, replace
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
    onset_min_min: float = -10.0
    onset_max_min: float | None = None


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


def _first_run_in_onset_window(
    ratios: list[float],
    rel_minutes: list[float],
    threshold: float,
    run_len: int,
    onset_min_min: float,
    onset_max_min: float | None,
) -> int | None:
    """Find first run of length >= run_len with ratio <= threshold starting in [onset_min_min, onset_max_min]."""
    if run_len <= 0:
        return None
    n = len(ratios)
    i = 0
    while i <= n - run_len:
        if all(ratios[i + k] <= threshold for k in range(run_len)):
            t_start = rel_minutes[i]
            if t_start >= onset_min_min and (onset_max_min is None or t_start <= onset_max_min):
                return i
            if onset_max_min is not None and t_start > onset_max_min:
                return None
        i += 1
    return None


def _clean_valid_obs(obs_df: pd.DataFrame) -> pd.DataFrame:
    df = obs_df.copy()
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    return df[
        df["speed_mph"].notna()
        & df["baseline_speed_mph"].notna()
        & (df["baseline_speed_mph"] > 0)
    ].sort_values("data_as_of_local")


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

    valid = _clean_valid_obs(obs_df)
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

    scan_start = crash_ts + timedelta(minutes=params.onset_min_min)
    scan_df = valid[(valid["data_as_of_local"] >= scan_start) & (valid["data_as_of_local"] <= post_end)]
    scan_ratios = (scan_df["speed_mph"] / scan_df["baseline_speed_mph"]).astype(float).tolist()
    scan_rel_min = [
        float((ts - crash_ts).total_seconds() / 60.0)
        for ts in scan_df["data_as_of_local"]
    ]

    onset_pos = _first_run_in_onset_window(
        ratios=scan_ratios,
        rel_minutes=scan_rel_min,
        threshold=impact_thresh,
        run_len=params.impact_consecutive_obs,
        onset_min_min=params.onset_min_min,
        onset_max_min=params.onset_max_min,
    )

    if onset_pos is not None:
        impact_detected = True
        impact_onset_min = scan_rel_min[onset_pos]

        after_ratios = scan_ratios[onset_pos + 1 :]
        rec_flags = [r >= params.recovery_ratio_threshold for r in after_ratios]
        rec_rel_pos = _first_run_start(rec_flags, params.recovery_consecutive_obs)
        if rec_rel_pos is not None:
            recovered = True
            recovery_min: float | None = scan_rel_min[onset_pos + 1 + rec_rel_pos]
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


def analyze_pre_window(
    obs_df: pd.DataFrame,
    crash_time: datetime | pd.Timestamp,
    params: ImpactParams,
) -> dict[str, Any]:
    """Apply the sustained-drop detector to the 60-minute pre-crash window (falsification check)."""
    crash_ts = pd.Timestamp(crash_time)
    pre_start = crash_ts - timedelta(minutes=params.pre_window_min)
    if obs_df.empty:
        return {"status": "insufficient_data", "pre_obs_count": 0, "pre_impact_detected": False}

    valid = _clean_valid_obs(obs_df)
    pre = valid[(valid["data_as_of_local"] >= pre_start) & (valid["data_as_of_local"] < crash_ts)]
    pre_cnt = int(len(pre))
    if pre_cnt < params.min_pre_obs:
        return {"status": "insufficient_data", "pre_obs_count": pre_cnt, "pre_impact_detected": False}

    pre_ratios = (pre["speed_mph"] / pre["baseline_speed_mph"]).astype(float).tolist()
    thresh = min(params.impact_ratio_threshold, 1.0 - params.impact_drop_vs_pre)
    onset_pos = _first_run_start([r <= thresh for r in pre_ratios], params.impact_consecutive_obs)
    return {
        "status": "ok",
        "pre_obs_count": pre_cnt,
        "pre_impact_detected": onset_pos is not None,
    }


def evaluate_grid_specs(
    obs_df: pd.DataFrame,
    crash_time: datetime | pd.Timestamp,
    base_params: ImpactParams,
    consecutive_values: tuple[int, ...] = (2, 3, 4),
    onset_max_values: tuple[int | None, ...] = (None, 30, 45),
) -> dict[str, bool]:
    """Evaluate all (consecutive, onset_max_min) sensitivity specs on an already-validated window."""
    out: dict[str, bool] = {}
    for cons in consecutive_values:
        for omax in onset_max_values:
            key = f"g_c{cons}_m{'none' if omax is None else omax}"
            p = replace(
                base_params,
                impact_consecutive_obs=cons,
                onset_min_min=-10.0 if omax is not None else 0.0,
                onset_max_min=float(omax) if omax is not None else None,
            )
            out[key] = bool(analyze_window(obs_df, crash_time, p)["impact_detected"])
    return out


def pair_subgroup_placebos(
    crash_df: pd.DataFrame,
    placebo_df: pd.DataFrame,
    mask: pd.Series,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Filter crash_df by mask and return only placebo windows paired with those crash-link pairs."""
    sub_crashes = crash_df.loc[mask].copy()
    if sub_crashes.empty or placebo_df.empty:
        return sub_crashes, placebo_df.iloc[0:0].copy()
    keys = sub_crashes[["collision_id", "link_id"]].drop_duplicates()
    sub_placebos = placebo_df.merge(keys, on=["collision_id", "link_id"], how="inner")
    return sub_crashes, sub_placebos


def filter_clean_start_windows(
    crash_df: pd.DataFrame,
    placebo_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Restrict crash and placebo windows to those with no pre-window impact."""
    clean_crashes = crash_df.loc[~crash_df["pre_window_impact"].astype(bool)].copy()
    clean_placebos = placebo_df.loc[~placebo_df["pre_window_impact"].astype(bool)].copy()
    return clean_crashes, clean_placebos


def intervals_overlap(
    ci_a: list[float] | tuple[float, float],
    ci_b: list[float] | tuple[float, float],
) -> bool:
    """Return True if two closed [low, high] confidence intervals overlap."""
    return max(float(ci_a[0]), float(ci_b[0])) <= min(float(ci_a[1]), float(ci_b[1]))
