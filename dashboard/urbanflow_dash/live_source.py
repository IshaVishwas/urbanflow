"""Live Socrata fetch, Silver validation, causal scoring, and snapshot fallback."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import streamlit as st

NY_TZ = ZoneInfo("America/New_York")
LIVE_TRAFFIC_URL = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"
LIVE_CRASHES_URL = "https://data.cityofnewyork.us/resource/h9gi-nx95.json"

_MODERATE_PCT = 20.0
_HEAVY_PCT = 40.0
_SEVERE_PCT = 60.0
_RED_WEIGHT = 0.70
_IQR_WEIGHT = 0.30
_IQR_Z_CAP = 4.0
_IQR_FLOOR_MPH = 2.0


def _ensure_src_on_path(project_root: Path) -> None:
    src_dir = str((project_root / "src").resolve())
    if (project_root / "src").exists() and src_dir not in sys.path:
        sys.path.insert(0, src_dir)


def _get_socrata_app_token() -> str | None:
    """Read SOCRATA_APP_TOKEN from st.secrets or env without logging or exposing it."""
    try:
        tok = st.secrets.get("SOCRATA_APP_TOKEN", "")
        if tok and str(tok).strip():
            return str(tok).strip()
    except Exception:
        pass
    env_tok = os.environ.get("SOCRATA_APP_TOKEN", "").strip()
    return env_tok or None


def fetch_live_traffic_raw(
    link_ids: list[str],
    now_utc: datetime | None = None,
    timeout: float = 8.0,
) -> list[dict[str, Any]]:
    """Query Socrata i4gi-tjb9 for readings in the last 6 hours for our 84 links."""
    if not link_ids:
        return []
    now = now_utc or datetime.now(timezone.utc)
    cutoff_ny = (now.astimezone(NY_TZ) - timedelta(hours=6)).replace(tzinfo=None)
    in_clause = ",".join(f"'{lid}'" for lid in link_ids)
    params = {
        "$where": f"link_id in ({in_clause}) AND data_as_of > '{cutoff_ny.strftime('%Y-%m-%dT%H:%M:%S')}'",
        "$order": "data_as_of DESC",
        "$limit": 2000,
    }
    headers: dict[str, str] = {}
    token = _get_socrata_app_token()
    if token:
        headers["X-App-Token"] = token
    try:
        resp = requests.get(LIVE_TRAFFIC_URL, params=params, headers=headers, timeout=timeout)
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, list) else []
    except Exception:
        return []


def fetch_live_crashes_raw(
    now_utc: datetime | None = None,
    timeout: float = 8.0,
    page_size: int = 2000,
    max_pages: int = 5,
) -> list[dict[str, Any]]:
    """Query Socrata h9gi-nx95 for recent crashes (14-day window, paginated so newest are never truncated)."""
    now = now_utc or datetime.now(timezone.utc)
    cutoff_ny = (now.astimezone(NY_TZ) - timedelta(days=14)).replace(tzinfo=None)
    headers: dict[str, str] = {}
    token = _get_socrata_app_token()
    if token:
        headers["X-App-Token"] = token

    all_rows: list[dict[str, Any]] = []
    for page in range(max_pages):
        params = {
            "$where": f"crash_date >= '{cutoff_ny.strftime('%Y-%m-%dT00:00:00')}'",
            "$order": "crash_date DESC, crash_time DESC",
            "$limit": page_size,
            "$offset": page * page_size,
        }
        try:
            resp = requests.get(LIVE_CRASHES_URL, params=params, headers=headers, timeout=timeout)
            resp.raise_for_status()
            batch = resp.json()
            if not isinstance(batch, list) or not batch:
                break
            all_rows.extend(batch)
            if len(batch) < page_size:
                break
        except Exception:
            break
    return all_rows


def validate_live_traffic(
    raw_rows: list[dict[str, Any]],
    project_root: Path,
    now_utc: datetime | None = None,
    force_fallback: bool = False,
) -> pd.DataFrame:
    """Validate raw Socrata traffic rows using Silver's validate_single_record (with pure-Python fallback)."""
    if not raw_rows:
        return pd.DataFrame()
    _ensure_src_on_path(project_root)
    if force_fallback:
        validate_single_record = None  # type: ignore[assignment]
    else:
        try:
            from urbanflow.quality.validators import validate_single_record
        except ImportError:
            validate_single_record = None  # type: ignore[assignment]

    now = now_utc or datetime.now(timezone.utc)
    valid_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if validate_single_record is not None:
            rec = {
                "id": row.get("id"),
                "link_id": row.get("link_id"),
                "data_as_of": row.get("data_as_of"),
                "speed": row.get("speed"),
                "travel_time": row.get("travel_time"),
                "status": row.get("status"),
                "link_points": row.get("link_points"),
                "encoded_poly_line": row.get("encoded_poly_line"),
                "encoded_poly_line_lvls": row.get("encoded_poly_line_lvls"),
                "borough": row.get("borough"),
                "link_name": row.get("link_name"),
                "owner": row.get("owner"),
                "transcom_id": row.get("transcom_id"),
                "socrata_row_id": str(row.get("id") or ""),
                "ingested_at_utc": now,
                "batch_id": "live_dashboard",
                "source_dataset_id": "i4gi-tjb9",
            }
            outcome = validate_single_record(rec, silver_run_id="live_dashboard", processed_at_utc=now)
            if not outcome.is_quarantined and outcome.silver_row is not None:
                valid_rows.append(outcome.silver_row)
        else:
            if str(row.get("status", "")).strip() != "0":
                continue
            try:
                spd = float(row.get("speed", "nan"))
                tt = float(row.get("travel_time", "nan"))
                dt_local = datetime.fromisoformat(str(row.get("data_as_of", "")).replace("Z", ""))
                if spd < 0 or tt < 0:
                    continue
                valid_rows.append(
                    {
                        "socrata_row_id": str(row.get("id") or ""),
                        "link_id": str(row.get("link_id") or ""),
                        "link_name": row.get("link_name"),
                        "borough": row.get("borough"),
                        "data_as_of_local": dt_local,
                        "speed_mph": spd,
                    }
                )
            except Exception:
                continue

    if not valid_rows:
        return pd.DataFrame()
    df = pd.DataFrame(valid_rows)
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    return df


def validate_live_crashes(
    raw_rows: list[dict[str, Any]],
) -> pd.DataFrame:
    """Filter live crashes to valid NYC coordinates within 48h of the newest available crash."""
    if not raw_rows:
        return pd.DataFrame()
    cleaned: list[dict[str, Any]] = []
    for r in raw_rows:
        try:
            lat = float(r.get("latitude", "nan"))
            lon = float(r.get("longitude", "nan"))
            if not (40.47 <= lat <= 40.95 and -74.28 <= lon <= -73.68):
                continue
            d_str = str(r.get("crash_date", ""))[:10]
            t_str = str(r.get("crash_time", "0:00")).strip()
            hh, mm = (t_str.split(":") + ["0"])[:2]
            dt_ny = datetime.strptime(f"{d_str} {int(hh):02d}:{int(mm):02d}", "%Y-%m-%d %H:%M")
            cleaned.append(
                {
                    "collision_id": str(r.get("collision_id", "")),
                    "crash_datetime_local": dt_ny,
                    "latitude": lat,
                    "longitude": lon,
                    "on_street_name": r.get("on_street_name"),
                }
            )
        except Exception:
            continue
    if not cleaned:
        return pd.DataFrame()
    df = pd.DataFrame(cleaned)
    max_dt = df["crash_datetime_local"].max()
    cutoff = max_dt - timedelta(hours=48)
    return df[df["crash_datetime_local"] >= cutoff].reset_index(drop=True)


def _load_match_threshold_m(project_root: Path | None = None) -> float:
    if project_root is not None:
        cfg_path = project_root / "configs" / "incidents.yaml"
        if cfg_path.exists():
            import yaml

            raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
            return float(raw.get("incidents", raw).get("match_threshold_m", 150.0))
    return 150.0


def filter_crashes_near_monitored_roads(
    crashes_df: pd.DataFrame,
    dim_df: pd.DataFrame,
    match_threshold_m: float = 150.0,
) -> pd.DataFrame:
    """Filter crashes to those within match_threshold_m of our 84 monitored links (NYC planar projection)."""
    import math

    if crashes_df.empty or dim_df.empty:
        return crashes_df.iloc[0:0].copy() if not crashes_df.empty else crashes_df

    cos_lat = math.cos(math.radians(40.70))
    scale_x = cos_lat * 111320.0
    scale_y = 110574.0

    # Precompute segment coordinates in metres
    segs: list[tuple[float, float, float, float]] = []
    for pts in dim_df["points"]:
        if pts is None:
            continue
        coords = [
            ((float(p["lon"]) + 73.95) * scale_x, (float(p["lat"]) - 40.70) * scale_y)
            for p in list(pts)
            if isinstance(p, dict) and "lon" in p and "lat" in p
        ]
        for (x1, y1), (x2, y2) in zip(coords[:-1], coords[1:]):
            segs.append((x1, y1, x2, y2))

    if not segs:
        return crashes_df.iloc[0:0].copy()

    thresh_sq = match_threshold_m * match_threshold_m
    keep = []
    for idx, row in crashes_df.iterrows():
        px = (float(row["longitude"]) + 73.95) * scale_x
        py = (float(row["latitude"]) - 40.70) * scale_y
        matched = False
        for x1, y1, x2, y2 in segs:
            # Quick bbox reject
            if px < min(x1, x2) - match_threshold_m or px > max(x1, x2) + match_threshold_m:
                continue
            if py < min(y1, y2) - match_threshold_m or py > max(y1, y2) + match_threshold_m:
                continue
            dx, dy = x2 - x1, y2 - y1
            len_sq = dx * dx + dy * dy
            t = 0.0 if len_sq == 0.0 else max(0.0, min(1.0, ((px - x1) * dx + (py - y1) * dy) / len_sq))
            dist_sq = (px - (x1 + t * dx)) ** 2 + (py - (y1 + t * dy)) ** 2
            if dist_sq <= thresh_sq:
                matched = True
                break
        if matched:
            keep.append(idx)
    return crashes_df.loc[keep].reset_index(drop=True)


def score_live_observations(
    valid_df: pd.DataFrame,
    baselines_df: pd.DataFrame,
    dim_df: pd.DataFrame,
    now_utc: datetime | None = None,
) -> pd.DataFrame:
    """Score newest observation per link using causal baseline tiers and Gold congestion thresholds."""
    if valid_df.empty:
        return pd.DataFrame()

    now = now_utc or datetime.now(timezone.utc)
    now_ny_naive = now.astimezone(NY_TZ).replace(tzinfo=None)

    df = valid_df.copy()
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    df = df.sort_values(["link_id", "data_as_of_local", "socrata_row_id"], ascending=[True, False, False])
    df = df.drop_duplicates(subset=["link_id"], keep="first").reset_index(drop=True)

    df["day_of_week"] = df["data_as_of_local"].dt.dayofweek.astype(int)
    df["hour_of_day"] = df["data_as_of_local"].dt.hour.astype(int)

    # Build lookup dicts for the 3 causal tiers
    b_dow: dict[tuple[str, int, int], tuple[float, float]] = {}
    b_hr: dict[tuple[str, int], tuple[float, float]] = {}
    b_all: dict[str, tuple[float, float]] = {}
    if not baselines_df.empty:
        for _, r in baselines_df.iterrows():
            tier = str(r["baseline_tier"])
            lid = str(r["link_id"])
            val = (float(r["baseline_speed_mph"]), float(r["baseline_iqr_mph"] or 0.0))
            if tier == "link_dow_hour":
                b_dow[(lid, int(r["day_of_week"]), int(r["hour_of_day"]))] = val
            elif tier == "link_hour":
                b_hr[(lid, int(r["hour_of_day"]))] = val
            elif tier == "link_overall":
                b_all[lid] = val

    dim_meta = dim_df.set_index("link_id")[["link_name", "borough"]].to_dict("index") if not dim_df.empty else {}

    out_rows: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        lid = str(row["link_id"])
        dow = int(row["day_of_week"])
        hr = int(row["hour_of_day"])
        spd = float(row["speed_mph"])
        obs_dt = pd.Timestamp(row["data_as_of_local"]).to_pydatetime().replace(tzinfo=None)

        if (lid, dow, hr) in b_dow:
            b_spd, b_iqr = b_dow[(lid, dow, hr)]
            tier = "link_dow_hour"
        elif (lid, hr) in b_hr:
            b_spd, b_iqr = b_hr[(lid, hr)]
            tier = "link_hour"
        elif lid in b_all:
            b_spd, b_iqr = b_all[lid]
            tier = "link_overall"
        else:
            b_spd, b_iqr = None, None
            tier = "insufficient_history"

        if b_spd is not None and b_spd > 0:
            red_mph = max(0.0, b_spd - spd)
            red_pct_raw = (red_mph / b_spd) * 100.0
            scale = max((b_iqr or 0.0) / 1.349, _IQR_FLOOR_MPH)
            z_raw = red_mph / scale
            intensity = round(
                _RED_WEIGHT * min(red_pct_raw, 100.0) + _IQR_WEIGHT * min(z_raw / _IQR_Z_CAP, 1.0) * 100.0,
                2,
            )
            if red_pct_raw >= _SEVERE_PCT:
                cond = "severe"
            elif red_pct_raw >= _HEAVY_PCT:
                cond = "heavy"
            elif red_pct_raw >= _MODERATE_PCT:
                cond = "moderate"
            else:
                cond = "normal"
            red_pct = round(red_pct_raw, 4)
        else:
            red_pct = None
            intensity = None
            cond = "unknown"

        age_min = round((now_ny_naive - obs_dt).total_seconds() / 60.0, 2)
        if age_min < 60.0:
            fresh_status = "fresh"
        elif age_min <= 360.0:
            fresh_status = "delayed"
        else:
            fresh_status = "stale"

        meta = dim_meta.get(lid, {})
        out_rows.append(
            {
                "link_id": lid,
                "link_name": meta.get("link_name", row.get("link_name")),
                "borough": meta.get("borough", row.get("borough")),
                "data_as_of_local": obs_dt,
                "speed_mph": spd,
                "baseline_speed_mph": b_spd,
                "speed_reduction_pct": red_pct,
                "congestion_intensity": intensity,
                "traffic_condition": cond,
                "baseline_tier": tier,
                "age_minutes": age_min,
                "freshness_status": fresh_status,
            }
        )

    return pd.DataFrame(out_rows)


def evaluate_live_status(
    scored_df: pd.DataFrame,
    snapshot_curr_df: pd.DataFrame,
    snapshot_crash_df: pd.DataFrame,
    live_crash_df: pd.DataFrame,
    snapshot_last_date: str = "11 Dec",
) -> dict[str, Any]:
    """Decide whether to serve live readings or fall back silently to the snapshot."""
    if not scored_df.empty:
        min_age = float(scored_df["age_minutes"].min())
        max_ts = pd.to_datetime(scored_df["data_as_of_local"]).max()
        if min_age < 60.0:
            return {
                "curr_df": scored_df,
                "crash_df": live_crash_df if not live_crash_df.empty else snapshot_crash_df,
                "pill_text": f"Live · updated {max_ts.strftime('%H:%M')} ET",
                "is_stale": False,
                "using_live": True,
                "freshness_status": "fresh",
            }
        if min_age <= 360.0:
            return {
                "curr_df": scored_df,
                "crash_df": live_crash_df if not live_crash_df.empty else snapshot_crash_df,
                "pill_text": f"Delayed · updated {max_ts.strftime('%H:%M')} ET",
                "is_stale": True,
                "using_live": True,
                "freshness_status": "delayed",
            }

    return {
        "curr_df": snapshot_curr_df,
        "crash_df": snapshot_crash_df,
        "pill_text": f"Traffic feed paused since {snapshot_last_date}",
        "is_stale": True,
        "using_live": False,
        "freshness_status": "stale",
    }


@st.cache_data(ttl=600, show_spinner=False)
def get_live_dashboard_state(
    project_root_str: str,
    _dim_df: pd.DataFrame,
    _baselines_df: pd.DataFrame,
    _snapshot_curr_df: pd.DataFrame,
    _snapshot_crash_df: pd.DataFrame,
    snapshot_last_date: str = "11 Dec",
) -> dict[str, Any]:
    """Fetch live Socrata data (cached 10 min) and fall back silently to snapshot when stale or errored."""
    root = Path(project_root_str)
    link_ids = _dim_df["link_id"].astype(str).tolist() if not _dim_df.empty else []
    raw_traffic = fetch_live_traffic_raw(link_ids)
    valid_traffic = validate_live_traffic(raw_traffic, root)
    scored_df = score_live_observations(valid_traffic, _baselines_df, _dim_df) if not valid_traffic.empty else pd.DataFrame()
    raw_crashes = fetch_live_crashes_raw() if not scored_df.empty and float(scored_df["age_minutes"].min()) <= 360.0 else []
    live_crashes = validate_live_crashes(raw_crashes) if raw_crashes else pd.DataFrame()
    if not live_crashes.empty:
        thresh_m = _load_match_threshold_m(root)
        live_crashes = filter_crashes_near_monitored_roads(live_crashes, _dim_df, match_threshold_m=thresh_m)
    return evaluate_live_status(scored_df, _snapshot_curr_df, _snapshot_crash_df, live_crashes, snapshot_last_date)


@st.cache_data(ttl=600, show_spinner=False)
def get_live_sidebar_pill(project_root_str: str, link_ids: tuple[str, ...], snapshot_last_date: str = "11 Dec") -> tuple[str, bool]:
    """Lightweight live-status check for the sidebar freshness pill across all pages."""
    root = Path(project_root_str)
    raw_traffic = fetch_live_traffic_raw(list(link_ids))
    valid_traffic = validate_live_traffic(raw_traffic, root)
    if not valid_traffic.empty:
        now_ny_naive = datetime.now(timezone.utc).astimezone(NY_TZ).replace(tzinfo=None)
        max_ts = pd.to_datetime(valid_traffic["data_as_of_local"]).max().to_pydatetime().replace(tzinfo=None)
        min_age = (now_ny_naive - max_ts).total_seconds() / 60.0
        if min_age < 60.0:
            return f"Live · updated {max_ts.strftime('%H:%M')} ET", False
        if min_age <= 360.0:
            return f"Delayed · updated {max_ts.strftime('%H:%M')} ET", True
    return f"Traffic feed paused since {snapshot_last_date}", True
