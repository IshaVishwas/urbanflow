"""Pure Gold analytical computations: baselines, leakage-free deviation, and aggregations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from urbanflow.config import CongestionThresholdsConfig, GoldConfig

CONDITION_ORDER = ["normal", "moderate", "heavy", "severe", "unknown"]


def classify_time_period(hour_of_day: int) -> str:
    """Map local America/New_York hour (0-23) into operational traffic periods."""
    if 0 <= hour_of_day <= 5:
        return "overnight"
    if 6 <= hour_of_day <= 9:
        return "am_peak"
    if 10 <= hour_of_day <= 15:
        return "midday"
    if 16 <= hour_of_day <= 19:
        return "pm_peak"
    return "evening"


def classify_traffic_condition(
    reduction_pct: float | None,
    thresholds: CongestionThresholdsConfig,
) -> str:
    """Classify traffic condition from speed reduction percentage vs baseline."""
    if reduction_pct is None:
        return "unknown"
    if reduction_pct >= thresholds.severe_reduction_pct:
        return "severe"
    if reduction_pct >= thresholds.heavy_reduction_pct:
        return "heavy"
    if reduction_pct >= thresholds.moderate_reduction_pct:
        return "moderate"
    return "normal"


@dataclass(frozen=True)
class BaselineStats:
    """Summary statistics computed over a reference sample of speeds."""

    sample_count: int
    median_mph: float
    mean_mph: float
    std_mph: float
    p25_mph: float
    p75_mph: float
    iqr_mph: float
    min_mph: float
    max_mph: float


def _summarize_speeds(speeds: np.ndarray) -> BaselineStats:
    p25, median, p75 = np.percentile(speeds, [25.0, 50.0, 75.0])
    std = float(np.std(speeds, ddof=1)) if len(speeds) > 1 else 0.0
    return BaselineStats(
        sample_count=int(len(speeds)),
        median_mph=float(median),
        mean_mph=float(np.mean(speeds)),
        std_mph=std,
        p25_mph=float(p25),
        p75_mph=float(p75),
        iqr_mph=float(p75 - p25),
        min_mph=float(np.min(speeds)),
        max_mph=float(np.max(speeds)),
    )


def compute_congestion_metrics(
    speed_mph: float,
    baseline_median_mph: float,
    baseline_iqr_mph: float,
    gold_cfg: GoldConfig,
) -> tuple[float, float, float, float, float, str]:
    """Compute deviation, IQR drop, intensity (0-100), and traffic condition."""
    delta_mph = speed_mph - baseline_median_mph
    reduction_mph = max(0.0, baseline_median_mph - speed_mph)
    reduction_pct = (reduction_mph / baseline_median_mph) * 100.0

    weights = gold_cfg.severity_weights
    robust_scale = max(baseline_iqr_mph / 1.349, weights.iqr_floor_mph)
    iqr_z_drop = max(0.0, reduction_mph / robust_scale)

    pct_component = min(reduction_pct, 100.0)
    z_component = min(iqr_z_drop / weights.iqr_z_cap, 1.0) * 100.0
    intensity = round(
        weights.reduction_pct_weight * pct_component + weights.iqr_z_weight * z_component,
        2,
    )
    condition = classify_traffic_condition(reduction_pct, gold_cfg.congestion_thresholds)
    return (
        round(delta_mph, 4),
        round(reduction_mph, 4),
        round(reduction_pct, 4),
        round(iqr_z_drop, 4),
        intensity,
        condition,
    )


def filter_valid_baseline_pool(df: pd.DataFrame, gold_cfg: GoldConfig) -> pd.DataFrame:
    """Filter Silver observations to trusted status=0 rows eligible for baselines."""
    if df.empty:
        return df.copy()
    mask = (df["status_code"] == 0) & df["speed_mph"].notna() & (df["speed_mph"] >= 0)
    if gold_cfg.exclude_zero_speed_from_baseline and "is_zero_speed" in df.columns:
        mask = mask & (~df["is_zero_speed"].fillna(False))
    elif gold_cfg.exclude_zero_speed_from_baseline:
        mask = mask & (df["speed_mph"] > 0)
    return df.loc[mask].copy()


def _enrich_time_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    local_ts = pd.to_datetime(out["data_as_of_local"])
    out["data_as_of_local"] = local_ts
    out["local_date"] = local_ts.dt.strftime("%Y-%m-%d")
    out["day_of_week"] = local_ts.dt.day_of_week.astype("int32")
    out["hour_of_day"] = local_ts.dt.hour.astype("int32")
    out["time_period"] = out["hour_of_day"].map(classify_time_period)
    return out


def compute_reference_baselines(
    silver_df: pd.DataFrame,
    gold_cfg: GoldConfig,
    gold_run_id: str,
    computed_at_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Compute segment baselines at dow_hour, hour_of_day, and link_overall granularities."""
    ts_utc = computed_at_utc or datetime.now(timezone.utc)
    pool = filter_valid_baseline_pool(silver_df, gold_cfg)
    if pool.empty:
        return []
    pool = _enrich_time_columns(pool)

    # Latest metadata per link_id
    meta_by_link = (
        pool.sort_values("data_as_of_local")
        .groupby("link_id", as_index=True)[["borough", "link_name"]]
        .last()
    )

    specs: list[tuple[str, list[str], int]] = [
        ("dow_hour", ["link_id", "day_of_week", "hour_of_day"], gold_cfg.min_samples_dow_hour),
        ("hour_of_day", ["link_id", "hour_of_day"], gold_cfg.min_samples_hour_of_day),
        ("link_overall", ["link_id"], gold_cfg.min_samples_link_overall),
    ]

    rows: list[dict[str, Any]] = []
    for granularity, group_cols, min_samples in specs:
        for key, grp in pool.groupby(group_cols, sort=True):
            key_tuple = (key,) if not isinstance(key, tuple) else key
            link_id = str(key_tuple[0])
            dow = int(key_tuple[1]) if granularity == "dow_hour" else None
            hour = (
                int(key_tuple[2])
                if granularity == "dow_hour"
                else (int(key_tuple[1]) if granularity == "hour_of_day" else None)
            )
            speeds = grp["speed_mph"].to_numpy(dtype=float)
            stats = _summarize_speeds(speeds)
            link_meta = meta_by_link.loc[link_id]
            rows.append(
                {
                    "link_id": link_id,
                    "borough": link_meta["borough"],
                    "link_name": link_meta["link_name"],
                    "baseline_granularity": granularity,
                    "day_of_week": dow,
                    "hour_of_day": hour,
                    "sample_count": stats.sample_count,
                    "distinct_dates_count": int(grp["local_date"].nunique()),
                    "baseline_median_mph": round(stats.median_mph, 4),
                    "baseline_mean_mph": round(stats.mean_mph, 4),
                    "baseline_std_mph": round(stats.std_mph, 4),
                    "baseline_p25_mph": round(stats.p25_mph, 4),
                    "baseline_p75_mph": round(stats.p75_mph, 4),
                    "baseline_iqr_mph": round(stats.iqr_mph, 4),
                    "min_speed_mph": round(stats.min_mph, 4),
                    "max_speed_mph": round(stats.max_mph, 4),
                    "meets_min_sample_threshold": stats.sample_count >= min_samples,
                    "speed_unit": "mph",
                    "gold_run_id": gold_run_id,
                    "computed_at_utc": ts_utc,
                }
            )
    return rows


class _BaselinePoolIndex:
    """Fast lookup index supporting out-of-episode and Leave-One-Out baseline extraction."""

    def __init__(self, ref_pool: pd.DataFrame) -> None:
        self._groups: dict[tuple[Any, ...], dict[str, Any]] = {}
        self._build_level(ref_pool, "dow_hour", ["link_id", "day_of_week", "hour_of_day"])
        self._build_level(ref_pool, "hour_of_day", ["link_id", "hour_of_day"])
        self._build_level(ref_pool, "link_overall", ["link_id"])

    def _build_level(self, df: pd.DataFrame, level: str, cols: list[str]) -> None:
        if df.empty:
            return
        for key, grp in df.groupby(cols, sort=False):
            key_tuple = (key,) if not isinstance(key, tuple) else key
            full_key = (level, *key_tuple)
            speeds = grp["speed_mph"].to_numpy(dtype=float)
            row_ids = grp["socrata_row_id"].astype(str).to_numpy()
            dates = grp["local_date"].astype(str).to_numpy()
            episodes = (grp["local_date"].astype(str) + "|" + grp["hour_of_day"].astype(str)).to_numpy()
            self._groups[full_key] = {
                "speeds": speeds,
                "row_ids": row_ids,
                "dates": dates,
                "episodes": episodes,
            }

    def select_reference_speeds(
        self,
        full_key: tuple[Any, ...],
        current_row_id: str,
        current_episode: str,
        current_date: str,
        min_samples: int,
        exclude_same_episode: bool,
        prefer_exclude_same_date: bool = False,
    ) -> np.ndarray | None:
        """Select reference speeds without leaking the evaluated date/hour episode."""
        entry = self._groups.get(full_key)
        if entry is None:
            return None

        speeds: np.ndarray = entry["speeds"]
        row_ids: np.ndarray = entry["row_ids"]
        dates: np.ndarray = entry["dates"]
        episodes: np.ndarray = entry["episodes"]

        if exclude_same_episode:
            # For coarse link_overall fallback, prefer strictly other calendar dates
            # when enough samples exist to avoid adjacent-hour temporal autocorrelation.
            if prefer_exclude_same_date:
                out_date = speeds[dates != current_date]
                if len(out_date) >= min_samples:
                    return out_date

            # Strictly exclude all observations from the evaluated (local_date, hour)
            # episode. Never fall back to same-episode Leave-One-Out when independent
            # episodes are insufficient; step down to the next tier instead.
            out_ep = speeds[episodes != current_episode]
            if len(out_ep) >= min_samples:
                return out_ep
            return None

        # Only reached when episode exclusion is explicitly disabled
        loo_speeds = speeds[row_ids != current_row_id]
        if len(loo_speeds) >= min_samples:
            return loo_speeds
        return None


def evaluate_observations_against_baselines(
    silver_df: pd.DataFrame,
    gold_cfg: GoldConfig,
    gold_run_id: str,
    reference_df: pd.DataFrame | None = None,
    computed_at_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Evaluate every valid Silver observation against leakage-free fallback baselines."""
    if silver_df.empty:
        return []

    ts_utc = computed_at_utc or datetime.now(timezone.utc)
    obs_df = _enrich_time_columns(
        silver_df.loc[(silver_df["status_code"] == 0) & silver_df["speed_mph"].notna()].copy()
    )
    if obs_df.empty:
        return []

    ref_source = reference_df if reference_df is not None else obs_df
    ref_pool = _enrich_time_columns(filter_valid_baseline_pool(ref_source, gold_cfg))
    index = _BaselinePoolIndex(ref_pool)

    tier_defs = [
        ("link_dow_hour", "dow_hour", lambda r: (r["link_id"], int(r["day_of_week"]), int(r["hour_of_day"])), gold_cfg.min_samples_dow_hour, False),
        ("link_hour", "hour_of_day", lambda r: (r["link_id"], int(r["hour_of_day"])), gold_cfg.min_samples_hour_of_day, False),
        ("link_overall", "link_overall", lambda r: (r["link_id"],), gold_cfg.min_samples_link_overall, True),
    ]

    results: list[dict[str, Any]] = []
    for row in obs_df.to_dict(orient="records"):
        row_id = str(row["socrata_row_id"])
        current_date = str(row["local_date"])
        episode = f"{current_date}|{row['hour_of_day']}"
        speed_mph = float(row["speed_mph"])

        chosen_tier = "insufficient_history"
        chosen_stats: BaselineStats | None = None

        for tier_name, level_key, key_fn, min_samples, prefer_exclude_date in tier_defs:
            ref_speeds = index.select_reference_speeds(
                full_key=(level_key, *key_fn(row)),
                current_row_id=row_id,
                current_episode=episode,
                current_date=current_date,
                min_samples=min_samples,
                exclude_same_episode=gold_cfg.exclude_same_episode_when_multi_date,
                prefer_exclude_same_date=prefer_exclude_date,
            )
            if ref_speeds is not None:
                stats = _summarize_speeds(ref_speeds)
                if stats.median_mph >= gold_cfg.min_baseline_speed_mph:
                    chosen_tier = tier_name
                    chosen_stats = stats
                    break

        if chosen_stats is None:
            baseline_sample_count = 0
            baseline_speed = None
            baseline_p25 = None
            baseline_p75 = None
            baseline_iqr = None
            delta_mph = None
            reduction_mph = None
            reduction_pct = None
            iqr_z_drop = None
            intensity = None
            condition = "unknown"
        else:
            baseline_sample_count = chosen_stats.sample_count
            baseline_speed = round(chosen_stats.median_mph, 4)
            baseline_p25 = round(chosen_stats.p25_mph, 4)
            baseline_p75 = round(chosen_stats.p75_mph, 4)
            baseline_iqr = round(chosen_stats.iqr_mph, 4)
            (
                delta_mph,
                reduction_mph,
                reduction_pct,
                iqr_z_drop,
                intensity,
                condition,
            ) = compute_congestion_metrics(
                speed_mph=speed_mph,
                baseline_median_mph=chosen_stats.median_mph,
                baseline_iqr_mph=chosen_stats.iqr_mph,
                gold_cfg=gold_cfg,
            )

        results.append(
            {
                "socrata_row_id": row_id,
                "link_id": str(row["link_id"]),
                "borough": row["borough"],
                "link_name": row["link_name"],
                "data_as_of_local": row["data_as_of_local"].to_pydatetime(),
                "data_as_of_utc": (
                    row["data_as_of_utc"].to_pydatetime()
                    if pd.notna(row["data_as_of_utc"])
                    else None
                ),
                "observation_timezone": str(row["observation_timezone"]),
                "is_dst_ambiguous": bool(row["is_dst_ambiguous"]),
                "local_date": str(row["local_date"]),
                "day_of_week": int(row["day_of_week"]),
                "hour_of_day": int(row["hour_of_day"]),
                "time_period": str(row["time_period"]),
                "speed_mph": speed_mph,
                "travel_time_seconds": float(row["travel_time_seconds"]),
                "speed_unit": "mph",
                "is_suspicious": bool(row["is_suspicious"]),
                "suspicious_flags": row["suspicious_flags"] if pd.notna(row["suspicious_flags"]) else None,
                "baseline_tier": chosen_tier,
                "baseline_sample_count": baseline_sample_count,
                "baseline_speed_mph": baseline_speed,
                "baseline_p25_mph": baseline_p25,
                "baseline_p75_mph": baseline_p75,
                "baseline_iqr_mph": baseline_iqr,
                "speed_delta_mph": delta_mph,
                "speed_reduction_mph": reduction_mph,
                "speed_reduction_pct": reduction_pct,
                "iqr_z_drop": iqr_z_drop,
                "congestion_intensity": intensity,
                "traffic_condition": condition,
                "gold_run_id": gold_run_id,
                "computed_at_utc": ts_utc,
            }
        )
    return results


def _dominant_condition(counts: dict[str, int]) -> str:
    # Deterministic tie-break preferring higher severity when counts tie
    best_cond = "unknown"
    best_count = -1
    for cond in CONDITION_ORDER:
        c = counts.get(cond, 0)
        if c >= best_count and c > 0:
            best_count = c
            best_cond = cond
    return best_cond


def build_hourly_segment_metrics(
    obs_rows: list[dict[str, Any]],
    gold_run_id: str,
    computed_at_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Aggregate evaluated Gold observations by (link_id, local_date, hour_of_day)."""
    if not obs_rows:
        return []
    ts_utc = computed_at_utc or datetime.now(timezone.utc)
    df = pd.DataFrame(obs_rows)

    out_rows: list[dict[str, Any]] = []
    for (link_id, local_date, hour_of_day), grp in df.groupby(
        ["link_id", "local_date", "hour_of_day"], sort=True
    ):
        cond_counts = grp["traffic_condition"].value_counts().to_dict()
        base_vals = grp["baseline_speed_mph"].dropna()
        red_vals = grp["speed_reduction_pct"].dropna()
        int_vals = grp["congestion_intensity"].dropna()
        first = grp.iloc[0]

        out_rows.append(
            {
                "link_id": str(link_id),
                "borough": first["borough"],
                "link_name": first["link_name"],
                "local_date": str(local_date),
                "day_of_week": int(first["day_of_week"]),
                "hour_of_day": int(hour_of_day),
                "time_period": str(first["time_period"]),
                "observation_count": int(len(grp)),
                "dst_ambiguous_obs_count": int(grp["is_dst_ambiguous"].sum()),
                "avg_speed_mph": round(float(grp["speed_mph"].mean()), 4),
                "median_speed_mph": round(float(grp["speed_mph"].median()), 4),
                "min_speed_mph": round(float(grp["speed_mph"].min()), 4),
                "max_speed_mph": round(float(grp["speed_mph"].max()), 4),
                "avg_travel_time_seconds": round(float(grp["travel_time_seconds"].mean()), 4),
                "avg_baseline_speed_mph": (
                    round(float(base_vals.mean()), 4) if len(base_vals) else None
                ),
                "avg_speed_reduction_pct": (
                    round(float(red_vals.mean()), 4) if len(red_vals) else None
                ),
                "avg_congestion_intensity": (
                    round(float(int_vals.mean()), 2) if len(int_vals) else None
                ),
                "max_congestion_intensity": (
                    round(float(int_vals.max()), 2) if len(int_vals) else None
                ),
                "normal_count": int(cond_counts.get("normal", 0)),
                "moderate_count": int(cond_counts.get("moderate", 0)),
                "heavy_count": int(cond_counts.get("heavy", 0)),
                "severe_count": int(cond_counts.get("severe", 0)),
                "unknown_count": int(cond_counts.get("unknown", 0)),
                "dominant_condition": _dominant_condition(cond_counts),
                "speed_unit": "mph",
                "gold_run_id": gold_run_id,
                "computed_at_utc": ts_utc,
            }
        )
    return out_rows


def build_borough_period_metrics(
    obs_rows: list[dict[str, Any]],
    gold_run_id: str,
    computed_at_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Aggregate evaluated Gold observations by (borough, local_date, time_period)."""
    if not obs_rows:
        return []
    ts_utc = computed_at_utc or datetime.now(timezone.utc)
    df = pd.DataFrame(obs_rows)
    df["borough_norm"] = df["borough"].fillna("Unknown")

    out_rows: list[dict[str, Any]] = []
    for (borough, local_date, time_period), grp in df.groupby(
        ["borough_norm", "local_date", "time_period"], sort=True
    ):
        cond_counts = grp["traffic_condition"].value_counts().to_dict()
        red_vals = grp["speed_reduction_pct"].dropna()
        int_vals = grp["congestion_intensity"].dropna()
        total_obs = int(len(grp))
        normal_c = int(cond_counts.get("normal", 0))
        mod_c = int(cond_counts.get("moderate", 0))
        heavy_c = int(cond_counts.get("heavy", 0))
        severe_c = int(cond_counts.get("severe", 0))
        unk_c = int(cond_counts.get("unknown", 0))
        congested_c = mod_c + heavy_c + severe_c

        out_rows.append(
            {
                "borough": str(borough),
                "local_date": str(local_date),
                "day_of_week": int(grp.iloc[0]["day_of_week"]),
                "time_period": str(time_period),
                "distinct_links_count": int(grp["link_id"].nunique()),
                "observation_count": total_obs,
                "dst_ambiguous_obs_count": int(grp["is_dst_ambiguous"].sum()),
                "avg_speed_mph": round(float(grp["speed_mph"].mean()), 4),
                "median_speed_mph": round(float(grp["speed_mph"].median()), 4),
                "avg_speed_reduction_pct": (
                    round(float(red_vals.mean()), 4) if len(red_vals) else None
                ),
                "avg_congestion_intensity": (
                    round(float(int_vals.mean()), 2) if len(int_vals) else None
                ),
                "normal_obs_count": normal_c,
                "moderate_obs_count": mod_c,
                "heavy_obs_count": heavy_c,
                "severe_obs_count": severe_c,
                "unknown_obs_count": unk_c,
                "congested_obs_count": congested_c,
                "congested_share_pct": round((congested_c / total_obs) * 100.0, 2) if total_obs else 0.0,
                "speed_unit": "mph",
                "gold_run_id": gold_run_id,
                "computed_at_utc": ts_utc,
            }
        )
    return out_rows
