"""Spark-free read-only Delta Lake & report loader for the UrbanFlow dashboard."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import yaml


def get_project_root() -> Path:
    env_root = os.environ.get("URBANFLOW_PROJECT_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()
    return Path.cwd().resolve()


def get_data_mode(project_root: Path | None = None) -> Literal["local", "demo"]:
    """Return 'local' (Delta under data/delta) or 'demo' (Parquet snapshot under demo_data)."""
    mode = os.environ.get("URBANFLOW_DATA_MODE", "").strip().lower()
    if mode in ("local", "demo"):
        return mode  # type: ignore[return-value]
    root = project_root or get_project_root()
    if (root / "data" / "delta").exists():
        return "local"
    return "demo"


def _resolve_root_from_delta_path(table_path: Path) -> Path:
    # table_path is <root>/data/delta/<layer>/<table>
    for parent in table_path.parents:
        if parent.name == "data":
            return parent.parent
    return get_project_root()


def _demo_table_path(project_root: Path, table_name: str) -> Path:
    mapped = "observation_congestion" if table_name == "traffic_speeds" else table_name
    return project_root / "demo_data" / "tables" / f"{mapped}.parquet"


def delta_path(project_root: Path, *parts: str) -> Path:
    return project_root / "data" / "delta" / Path(*parts)


def delta_table_exists(table_path: Path) -> bool:
    if get_data_mode(_resolve_root_from_delta_path(table_path)) == "demo":
        root = _resolve_root_from_delta_path(table_path)
        return _demo_table_path(root, table_path.name).exists()
    return (table_path / "_delta_log").exists()


def _build_pa_filter(
    filters: list[tuple[str, str, Any]] | None,
    schema_names: set[str],
) -> ds.Expression | None:
    if not filters:
        return None
    expr: ds.Expression | None = None
    for col, op, val in filters:
        if col not in schema_names:
            continue
        f = ds.field(col)
        if op == "=":
            cond = f == val
        elif op == "!=":
            cond = f != val
        elif op == "<":
            cond = f < val
        elif op == "<=":
            cond = f <= val
        elif op == ">":
            cond = f > val
        elif op == ">=":
            cond = f >= val
        elif op == "in":
            cond = f.isin(val)
        else:
            continue
        expr = cond if expr is None else (expr & cond)
    return expr


def read_delta_table(
    table_path: Path,
    columns: list[str] | None = None,
    filters: list[tuple[str, str, Any]] | None = None,
    version: int | None = None,
) -> pd.DataFrame:
    """Read a table via delta-rs (local mode) or pyarrow.dataset Parquet (demo mode)."""
    root = _resolve_root_from_delta_path(table_path)
    if get_data_mode(root) == "demo":
        pq_path = _demo_table_path(root, table_path.name)
        if not pq_path.exists():
            raise FileNotFoundError(f"Demo snapshot file not found: {pq_path}")
        dset = ds.dataset(str(pq_path), format="parquet")
        expr = _build_pa_filter(filters, set(dset.schema.names))
        return dset.to_table(columns=columns, filter=expr).to_pandas()

    from deltalake import DeltaTable

    if not (table_path / "_delta_log").exists():
        raise FileNotFoundError(f"Delta table not found: {table_path}")
    dt = DeltaTable(str(table_path), version=version)
    arrow_tbl = dt.to_pyarrow_table(columns=columns, filters=filters)
    return arrow_tbl.to_pandas()


def count_delta_rows(table_path: Path, version: int | None = None) -> int:
    """Count active rows using metadata without loading full tables."""
    root = _resolve_root_from_delta_path(table_path)
    if get_data_mode(root) == "demo":
        pq_path = _demo_table_path(root, table_path.name)
        if not pq_path.exists():
            return 0
        return int(pq.read_metadata(str(pq_path)).num_rows)

    from deltalake import DeltaTable

    if not (table_path / "_delta_log").exists():
        return 0
    dt = DeltaTable(str(table_path), version=version)
    try:
        actions = dt.get_add_actions(flatten=True).to_pydict()
        if "num_records" in actions and all(v is not None for v in actions["num_records"]):
            return int(sum(actions["num_records"]))
    except Exception:
        pass
    first_col = dt.schema().fields[0].name
    return int(dt.to_pyarrow_table(columns=[first_col]).num_rows)


def load_json_report(path: Path) -> dict[str, Any]:
    """Load a JSON report or status file safely (routes to demo_data/reports in demo mode)."""
    root = _resolve_root_from_delta_path(path)
    if get_data_mode(root) == "demo":
        demo_rep = root / "demo_data" / "reports" / path.name
        if not demo_rep.exists():
            return {}
        return json.loads(demo_rep.read_text(encoding="utf-8"))
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def load_incidents_snapshots(project_root: Path) -> dict[str, dict[str, Any]]:
    """Read pinned snapshot versions from configs/incidents.yaml or demo_data/reports/pinned_snapshots.json."""
    if get_data_mode(project_root) == "demo":
        demo_snaps = project_root / "demo_data" / "reports" / "pinned_snapshots.json"
        if demo_snaps.exists():
            return dict(json.loads(demo_snaps.read_text(encoding="utf-8")))
    cfg_path = project_root / "configs" / "incidents.yaml"
    if not cfg_path.exists():
        return {}
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    return dict(raw.get("incidents", raw).get("snapshots") or {})


def load_dim_links_pinned(project_root: Path) -> tuple[pd.DataFrame, int | None]:
    """Read gold/dim_links at the pinned version from configs/incidents.yaml (default v2)."""
    snaps = load_incidents_snapshots(project_root)
    pinned_ver = snaps.get("dim_links", {}).get("version", 2)
    ver = int(pinned_ver) if pinned_ver is not None else None
    df = read_delta_table(delta_path(project_root, "gold", "dim_links"), version=ver)
    return df, ver


def load_replay_slot_df(project_root: Path, slot_dt: datetime) -> pd.DataFrame:
    """Load 1 observation per link for a 5-minute replay slot (floor to 5 min or nearest within +/- 5 min)."""
    obs_path = delta_path(project_root, "gold", "observation_congestion")
    if not delta_table_exists(obs_path):
        return pd.DataFrame()

    w_start = slot_dt - timedelta(minutes=5)
    w_end = slot_dt + timedelta(minutes=5)
    df = read_delta_table(
        obs_path,
        columns=[
            "link_id",
            "data_as_of_local",
            "speed_mph",
            "baseline_speed_mph",
            "speed_reduction_pct",
            "traffic_condition",
        ],
        filters=[
            ("year", "=", str(slot_dt.year)),
            ("data_as_of_local", ">=", w_start),
            ("data_as_of_local", "<=", w_end),
        ],
    )
    if df.empty:
        return df

    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    df["slot_5m"] = df["data_as_of_local"].dt.floor("5min")
    df["in_exact_slot"] = (df["slot_5m"] == pd.Timestamp(slot_dt)).astype(int)
    df["dist_sec"] = (df["data_as_of_local"] - pd.Timestamp(slot_dt)).abs().dt.total_seconds()
    df = df.sort_values(
        ["link_id", "in_exact_slot", "dist_sec"],
        ascending=[True, False, True],
    )
    return df.drop_duplicates(subset=["link_id"], keep="first").reset_index(drop=True)


def build_crash_drilldown(
    obs_df: pd.DataFrame,
    crash_ts: pd.Timestamp,
    analysis_start: pd.Timestamp = pd.Timestamp("2026-09-01 00:00:00"),
    analysis_end: pd.Timestamp = pd.Timestamp("2026-11-30 23:59:59"),
    placebo_weeks: int = 8,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build sorted crash-window (-60..+120m) and 5-min bucketed placebo median curves."""
    if obs_df.empty:
        return pd.DataFrame(), pd.DataFrame()

    df = obs_df.copy()
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    if "speed_ratio" not in df.columns:
        df["speed_ratio"] = df["speed_mph"] / df["baseline_speed_mph"]

    win = df[
        (df["data_as_of_local"] >= crash_ts - pd.Timedelta(minutes=60))
        & (df["data_as_of_local"] <= crash_ts + pd.Timedelta(minutes=120))
    ].copy()
    win["rel_min"] = (win["data_as_of_local"] - crash_ts).dt.total_seconds() / 60.0
    win = win.sort_values("rel_min").drop_duplicates(subset=["data_as_of_local"]).reset_index(drop=True)

    plac_frames: list[pd.DataFrame] = []
    for wk in range(-placebo_weeks, placebo_weeks + 1):
        if wk == 0:
            continue
        p_ts = crash_ts + pd.Timedelta(weeks=wk)
        p_start = p_ts - pd.Timedelta(minutes=60)
        p_end = p_ts + pd.Timedelta(minutes=120)
        if p_start < analysis_start or p_end > analysis_end:
            continue
        pw = df[(df["data_as_of_local"] >= p_start) & (df["data_as_of_local"] <= p_end)].copy()
        if not pw.empty:
            pw["rel_min"] = ((pw["data_as_of_local"] - p_ts).dt.total_seconds() / 60.0 / 5.0).round(0) * 5.0
            plac_frames.append(pw[["rel_min", "speed_ratio"]])

    if plac_frames:
        plac_all = pd.concat(plac_frames, ignore_index=True)
        plac_med = (
            plac_all.groupby("rel_min", as_index=False)["speed_ratio"]
            .agg(speed_ratio="median", window_obs="count")
            .sort_values("rel_min")
            .reset_index(drop=True)
        )
    else:
        plac_med = pd.DataFrame(columns=["rel_min", "speed_ratio", "window_obs"])

    return win, plac_med


def build_coverage_matrix(project_root: Path) -> pd.DataFrame:
    """Build 84-row categorical coverage matrix over a complete date range, sorted by first reporting date."""
    obs_path = delta_path(project_root, "gold", "observation_congestion")
    if not delta_table_exists(obs_path):
        return pd.DataFrame()
    dim_df, _ = load_dim_links_pinned(project_root)
    if get_data_mode(project_root) == "demo":
        tbl = pq.read_table(str(_demo_table_path(project_root, "observation_congestion")), columns=["link_id", "local_date"])
    else:
        from deltalake import DeltaTable

        tbl = DeltaTable(str(obs_path)).to_pyarrow_table(columns=["link_id", "local_date"])
    cov_df = tbl.group_by(["link_id", "local_date"]).aggregate([("local_date", "count")]).to_pandas()
    cov_df = cov_df.rename(columns={"local_date_count": "rows"})
    piv = cov_df.pivot(index="link_id", columns="local_date", values="rows").fillna(0)

    all_dates = pd.date_range(cov_df["local_date"].min(), cov_df["local_date"].max(), freq="D").strftime("%Y-%m-%d").tolist()
    first_dates = cov_df.groupby("link_id")["local_date"].min().to_dict()
    meta = dim_df[["link_id", "link_name", "borough"]].drop_duplicates("link_id").copy()
    meta["friendly"] = [friendly_road_name(ln, b) for ln, b in zip(meta["link_name"], meta["borough"])]
    meta["first_date"] = meta["link_id"].map(lambda lid: first_dates.get(lid, "9999-99-99"))
    meta = meta.sort_values(["first_date", "friendly", "link_id"])

    piv = piv.reindex(index=meta["link_id"], columns=all_dates, fill_value=0).fillna(0)
    piv.index = meta["friendly"].tolist()
    return piv


def friendly_crash_reason(code: str) -> str:
    mapping = {
        "duplicate_collision_id": "Re-published copy",
        "zero_coordinates": "Zero coordinates",
        "missing_coordinates": "Missing coordinates",
        "outside_nyc_bbox": "Outside NYC bounds",
        "invalid_datetime": "Invalid date or time",
        "missing_collision_id": "Missing crash ID",
    }
    return mapping.get(code, code.replace("_", " ").capitalize())


def friendly_traffic_reason(code: str) -> str:
    mapping = {
        "duplicate_socrata_row_id": "Duplicate record",
        "untrusted_status_-101": "Sensor error code",
        "zero_speed_and_travel_time": "Zero speed and travel time",
        "duplicate_observation_key": "Duplicate timestamp",
        "negative_travel_time": "Negative travel time",
    }
    return mapping.get(code, code.replace("_", " ").capitalize())


def load_crash_quarantine_summary(project_root: Path) -> dict[str, Any]:
    """Load in-analysis-window crash quarantine summary from crash_quality_report.json."""
    rep = load_json_report(delta_path(project_root, "silver", "_reports", "crash_quality_report.json"))
    if not rep:
        return {}
    raw_reasons = rep.get("rejection_reason_counts", {})
    reasons = {friendly_crash_reason(k): int(v) for k, v in raw_reasons.items()}
    return {
        "quarantined_rows": int(rep.get("counts", {}).get("quarantined_rows", 0)),
        "accepted_rows": int(rep.get("counts", {}).get("accepted_rows", 0)),
        "analysis_start": rep.get("analysis_start", "2026-09-01"),
        "out_of_analysis_window": int(rep.get("out_of_analysis_window", {}).get("total", 0)),
        "reasons": reasons,
    }


def list_airflow_runs(project_root: Path, limit: int = 20) -> list[dict[str, Any]]:
    """Load recent Airflow run status files from data/_runs/ or demo_data/reports/airflow_runs.json."""
    if get_data_mode(project_root) == "demo":
        demo_runs = project_root / "demo_data" / "reports" / "airflow_runs.json"
        if not demo_runs.exists():
            return []
        return list(json.loads(demo_runs.read_text(encoding="utf-8")))[:limit]
    runs_dir = project_root / "data" / "_runs"
    if not runs_dir.exists():
        return []
    dirs = sorted(
        [d for d in runs_dir.iterdir() if d.is_dir()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )[:limit]
    out: list[dict[str, Any]] = []
    for d in dirs:
        tasks: dict[str, Any] = {}
        has_gates = False
        for f in sorted(d.glob("*.json")):
            try:
                tasks[f.stem] = json.loads(f.read_text(encoding="utf-8"))
                if f.stem.startswith("gate_"):
                    has_gates = True
            except Exception:
                pass
        if has_gates:
            run_kind = "urbanflow_pipeline"
        elif any(k.startswith("live_") for k in tasks):
            run_kind = "urbanflow_live"
        elif any(k.startswith("reconcile_") for k in tasks):
            run_kind = "urbanflow_reconcile"
        else:
            run_kind = "other"
        out.append({"run_id": d.name, "run_kind": run_kind, "has_gates": has_gates, "tasks": tasks})
    return out


PREFIX_MAP: dict[str, str] = {
    "BE": "Bruckner Expwy",
    "BKN Bridge": "Brooklyn Bridge",
    "BQE": "Brooklyn-Queens Expwy",
    "BRP": "Bronx River Pkwy",
    "BWB": "Bronx-Whitestone Bridge",
    "Belt Pkwy": "Belt Pkwy",
    "CBE": "Cross Bronx Expwy",
    "CIP": "Cross Island Pkwy",
    "CVE": "Clearview Expwy",
    "FDR": "FDR Dr",
    "GOW": "Gowanus Expwy",
    "GWB": "George Washington Bridge",
    "HRP": "Hutchinson River Pkwy",
    "I-87 NYST": "I-87 Thruway",
    "LIE": "Long Island Expwy",
    "LINCOLN TUNNEL": "Lincoln Tunnel",
    "Laurelton Pkwy": "Laurelton Pkwy",
    "MDE": "Major Deegan Expwy",
    "SIE": "Staten Island Expwy",
    "TNB": "Throgs Neck Bridge",
    "VWE": "Van Wyck Expwy",
    "WSE": "West Shore Expwy",
    "Whitestone Expwy": "Whitestone Expwy",
}

_DIR_MAP: dict[str, str] = {
    "N": "northbound",
    "NB": "northbound",
    "S": "southbound",
    "SB": "southbound",
    "E": "eastbound",
    "EB": "eastbound",
    "W": "westbound",
    "WB": "westbound",
}


def _smart_title(text: str) -> str:
    import re

    keep_upper = {
        "I-87", "FDR", "BQE", "LIE", "JFK", "SSP", "GCP", "NY", "NJ", "TNB", "BWB", "GWB",
        "U/LVL", "L/LVL", "BE", "CBE", "GOW", "MDE", "HRP", "BRP", "VWE", "CIP", "CVE",
        "SIE", "WSE", "NYST", "NB", "SB", "EB", "WB",
    }
    typos = {
        "altantic": "Atlantic",
        "bloomuingdale": "Bloomingdale",
        "bllomingdale": "Bloomingdale",
        "roackaway": "Rockaway",
        "lafayatte": "Lafayette",
    }
    # Normalize "AVE(U/LVL)" -> "AVE (U/LVL)" and split stray junction tokens cleanly
    cleaned = re.sub(r"\(([^)]+)\)", r" (\1) ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    words: list[str] = []
    for w in cleaned.split():
        # Strip surrounding punctuation only for matching, preserve parens
        core = w.strip("()")
        u = core.upper()
        l = core.lower()
        if l in typos:
            rep = typos[l]
            words.append(f"({rep})" if w.startswith("(") and w.endswith(")") else rep)
        elif u in keep_upper or re.match(r"^MP\d", u):
            up = u if not re.match(r"^MP\d", u) else ("MP" + core[2:])
            words.append(f"({up})" if w.startswith("(") and w.endswith(")") else up)
        else:
            cap = core.capitalize()
            words.append(f"({cap})" if w.startswith("(") and w.endswith(")") else cap)
    return " ".join(words)


def friendly_road_name(link_name: str, borough: str | None = None) -> str:
    """Convert raw DOT link_name into a readable corridor name with direction and borough."""
    import re

    raw = re.sub(r"\s+", " ", str(link_name or "")).strip()
    if not raw:
        return "Unnamed corridor"

    # Special compound junction prefixes found in NYC DOT link names
    compound = [
        ("BQE S - GOW S ", "Brooklyn-Queens Expwy / Gowanus Expwy southbound"),
        ("SIE W - WSE S ", "Staten Island Expwy westbound / West Shore Expwy southbound"),
        ("WSE N-SIE E ", "West Shore Expwy northbound / Staten Island Expwy eastbound"),
    ]
    matched_header = None
    rest = raw
    for pref, header in compound:
        if raw.startswith(pref):
            matched_header = header
            rest = raw[len(pref) :].strip()
            break

    if matched_header is None:
        matched_prefix = None
        for pref in sorted(PREFIX_MAP.keys(), key=len, reverse=True):
            if raw.startswith(pref + " "):
                matched_prefix = PREFIX_MAP[pref]
                rest = raw[len(pref) + 1 :].strip()
                break

        if matched_prefix is None:
            base = _smart_title(raw.replace(" - ", " → "))
            return f"{base} ({borough})" if borough else base

        tokens = rest.split()
        dir_word = ""
        if tokens and tokens[0].upper() in _DIR_MAP:
            dir_word = " " + _DIR_MAP[tokens[0].upper()]
            rest = " ".join(tokens[1:]).strip()
        matched_header = f"{matched_prefix}{dir_word}"

    # Clean up separator and any leading/trailing dashes
    rest = re.sub(r"^\s*-\s*", "", rest)
    rest = re.sub(r"\s*-\s*$", "", rest)
    seg_part = _smart_title(rest.replace(" - ", " → "))
    out = f"{matched_header} · {seg_part}" if seg_part else matched_header
    return f"{out} ({borough})" if borough else out


def load_published_unique_crashes(project_root: Path) -> int:
    """Count unique collision_ids in gold/incident_impacts."""
    imp_path = delta_path(project_root, "gold", "incident_impacts")
    if not delta_table_exists(imp_path):
        return 0
    df = read_delta_table(imp_path, columns=["collision_id"])
    return int(df["collision_id"].nunique())


def load_sep_nov_crashes_count(project_root: Path) -> int:
    """Count cleaned crashes in the pinned silver/crashes snapshot within Sep-Nov 2026."""
    cr_path = delta_path(project_root, "silver", "crashes")
    if not delta_table_exists(cr_path):
        return 0
    snaps = load_incidents_snapshots(project_root)
    c_ver = snaps.get("crashes", {}).get("version", 1)
    ver = int(c_ver) if c_ver is not None else None
    df = read_delta_table(cr_path, columns=["crash_datetime_local"], version=ver)
    dt = pd.to_datetime(df["crash_datetime_local"])
    return int(((dt >= "2026-09-01") & (dt <= "2026-11-30 23:59:59")).sum())


def load_sep_nov_traffic_count(project_root: Path) -> int:
    """Count accepted traffic readings in silver/traffic_speeds within Sep-Nov 2026."""
    ts_path = delta_path(project_root, "silver", "traffic_speeds")
    if not delta_table_exists(ts_path):
        return 0
    df = read_delta_table(
        ts_path,
        columns=["link_id"],
        filters=[
            ("data_as_of_local", ">=", pd.Timestamp("2026-09-01")),
            ("data_as_of_local", "<=", pd.Timestamp("2026-11-30 23:59:59")),
        ],
    )
    return int(len(df))


def load_live_baselines(project_root: Path) -> pd.DataFrame:
    """Load causal live baselines (link_dow_hour, link_hour, link_overall) for live scoring."""
    lb_pq = project_root / "demo_data" / "tables" / "live_baselines.parquet"
    if lb_pq.exists():
        return pq.read_table(str(lb_pq)).to_pandas()
    return pd.DataFrame(
        columns=["link_id", "baseline_tier", "day_of_week", "hour_of_day", "baseline_speed_mph", "baseline_iqr_mph"]
    )


def get_dashboard_version_marker(project_root: Path) -> str:
    """Return a short live-code version marker (build tag or latest dashboard file mtime ET)."""
    from zoneinfo import ZoneInfo

    tag = os.environ.get("URBANFLOW_BUILD_TAG", "").strip()
    if tag:
        return tag
    dash_dir = project_root / "dashboard"
    mtimes = [p.stat().st_mtime for p in dash_dir.rglob("*.py") if p.is_file()]
    if not mtimes:
        return "dev"
    latest_dt = datetime.fromtimestamp(max(mtimes), tz=ZoneInfo("America/New_York"))
    return f"code-mtime-{latest_dt.strftime('%Y%m%d-%H%M%S-ET')}"


def load_weekday_8am_typical(project_root: Path) -> pd.DataFrame:
    """Compute weekday 8 AM % congested and modal traffic_condition per link."""
    obs_path = delta_path(project_root, "gold", "observation_congestion")
    if not delta_table_exists(obs_path):
        return pd.DataFrame(columns=["link_id", "traffic_condition", "congested_pct"])
    df = read_delta_table(
        obs_path,
        columns=["link_id", "traffic_condition"],
        filters=[("hour_of_day", "=", 8), ("day_of_week", "<", 5)],
    )
    if df.empty:
        return pd.DataFrame(columns=["link_id", "traffic_condition", "congested_pct"])
    df["is_cong"] = df["traffic_condition"].isin(["moderate", "heavy", "severe"]).astype(float)
    pct_df = df.groupby("link_id", as_index=False)["is_cong"].mean().rename(columns={"is_cong": "congested_pct"})
    pct_df["congested_pct"] = (pct_df["congested_pct"] * 100.0).round(1)
    counts = df.groupby(["link_id", "traffic_condition"], as_index=False).size().sort_values(["link_id", "size"], ascending=[True, False])
    modal = counts.drop_duplicates("link_id")[["link_id", "traffic_condition"]]
    return modal.merge(pct_df, on="link_id", how="left").reset_index(drop=True)


def search_segments(segs_df: pd.DataFrame, query: str) -> pd.DataFrame:
    """Case-insensitive search ranking road-name/alias matches above from/to matches, then alphabetically."""
    import re

    q = query.strip().lower()
    if not q:
        return segs_df
    patterns = [re.compile(re.escape(q))]
    for abbr, full in PREFIX_MAP.items():
        if q in full.lower() or abbr.lower() == q:
            patterns.append(re.compile(r"\b" + re.escape(abbr.lower()) + r"\b"))
            patterns.append(re.compile(re.escape(full.lower())))

    fnames = segs_df.get("friendly_name", segs_df["link_name"]).astype(str)
    rnames = segs_df["link_name"].astype(str)
    boroughs = segs_df["borough"].astype(str)

    ranks: list[int] = []
    keep_idx: list[int] = []
    for idx, (fn, rn, bo) in enumerate(zip(fnames, rnames, boroughs)):
        road_part = fn.split(" · ", 1)[0].lower()
        rn_low = rn.lower()
        full_hay = f"{fn} {rn} {bo}".lower()
        if any(p.search(road_part) for p in patterns) or any(rn_low.startswith(abbr.lower() + " ") for abbr, full in PREFIX_MAP.items() if q in full.lower() or abbr.lower() == q):
            ranks.append(0)
            keep_idx.append(idx)
        elif any(p.search(full_hay) for p in patterns):
            ranks.append(1)
            keep_idx.append(idx)

    if not keep_idx:
        return segs_df.iloc[0:0].copy()
    out = segs_df.iloc[keep_idx].copy()
    out["_rank"] = ranks
    out["_sort_name"] = out.get("friendly_name", out["link_name"]).astype(str)
    out = out.sort_values(["_rank", "_sort_name"]).drop(columns=["_rank", "_sort_name"]).reset_index(drop=True)
    return out


def compute_road_headline_and_best_hours(
    nc_df: pd.DataFrame, weekday_idx: int
) -> tuple[str, pd.DataFrame]:
    """Compute a plain-English road headline (same weekday & 7am-8pm window as chart) and 24-hour table."""
    full_day_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    df = nc_df.copy()
    df["is_congested"] = df["traffic_condition"].isin(["moderate", "heavy", "severe"]).astype(float)
    overall_pct = round(float(df["is_congested"].mean()) * 100.0, 1) if not df.empty else 0.0

    def _fmt_hr(h: int) -> str:
        if h == 0:
            return "12 am"
        if h < 12:
            return f"{h} am"
        if h == 12:
            return "12 pm"
        return f"{h - 12} pm"

    day_df = df[df["day_of_week"] == weekday_idx]
    by_h = day_df.groupby("hour_of_day", as_index=False).agg(
        congested_pct=("is_congested", lambda s: round(float(s.mean()) * 100.0, 1)),
        obs_count=("is_congested", "count"),
    )
    full = pd.DataFrame({"hour_of_day": list(range(24))}).merge(by_h, on="hour_of_day", how="left")
    full["congested_pct"] = full["congested_pct"].fillna(0.0)
    full["obs_count"] = full["obs_count"].fillna(0).astype(int)
    full["hour_label"] = full["hour_of_day"].apply(_fmt_hr)

    # Best & worst among daytime hours (7 am - 8 pm) for the selected weekday
    daytime_mask = full["hour_of_day"].between(7, 20) & (full["obs_count"] > 0)
    full["status"] = "typical"
    b_hr: int | None = None
    w_hr: int | None = None
    if daytime_mask.any():
        dt_sub = full[daytime_mask]
        b_idx = dt_sub.sort_values(["congested_pct", "hour_of_day"]).index[0]
        w_idx = dt_sub.sort_values(["congested_pct", "hour_of_day"], ascending=[False, True]).index[0]
        b_hr = int(full.loc[b_idx, "hour_of_day"])
        w_hr = int(full.loc[w_idx, "hour_of_day"])
        if b_idx != w_idx:
            full.loc[b_idx, "status"] = "best"
            full.loc[w_idx, "status"] = "worst"
        else:
            full.loc[b_idx, "status"] = "best"

    day_lbl = full_day_names[int(weekday_idx)]
    if b_hr is not None and w_hr is not None:
        headline = (
            f"Congested {overall_pct:.0f}% of the time · On {day_lbl}s: "
            f"worst {_fmt_hr(w_hr)}–{_fmt_hr((w_hr + 1) % 24)} · "
            f"best {_fmt_hr(b_hr)}–{_fmt_hr((b_hr + 1) % 24)}"
        )
    else:
        headline = f"Congested {overall_pct:.0f}% of the time"

    full["display_pct"] = full.apply(
        lambda r: max(float(r["congested_pct"]), 1.8) if r["status"] == "best" else float(r["congested_pct"]),
        axis=1,
    )
    return headline, full.sort_values("hour_of_day").reset_index(drop=True)


def load_crash_quarantine_unique(project_root: Path) -> dict[str, Any]:
    """Load unique quarantined collision_ids per reason plus row-copy counts and out-of-window total."""
    rep = load_json_report(delta_path(project_root, "silver", "_reports", "crash_quality_report.json"))
    cq_path = delta_path(project_root, "silver", "crashes_quarantine")
    unique_reasons: dict[str, int] = {}
    copy_reasons: dict[str, int] = {}
    total_rows = int(rep.get("counts", {}).get("quarantined_rows", 0))
    unique_crashes = 0

    if delta_table_exists(cq_path):
        cq = read_delta_table(cq_path, columns=["collision_id", "rejection_reasons"])
        total_rows = len(cq)
        unique_crashes = int(cq["collision_id"].nunique())
        seen: dict[str, set[str]] = {}
        for cid, r_str in zip(cq["collision_id"], cq["rejection_reasons"]):
            if not r_str:
                continue
            for code in str(r_str).split("|"):
                if not code:
                    continue
                label = friendly_crash_reason(code)
                copy_reasons[label] = copy_reasons.get(label, 0) + 1
                seen.setdefault(label, set()).add(str(cid))
        unique_reasons = {k: len(v) for k, v in seen.items()}

    return {
        "quarantined_rows": total_rows,
        "unique_crashes": unique_crashes,
        "accepted_rows": int(rep.get("counts", {}).get("accepted_rows", 0)),
        "analysis_start": rep.get("analysis_start", "2026-09-01"),
        "out_of_analysis_window": int(rep.get("out_of_analysis_window", {}).get("total", 0)),
        "unique_reasons": unique_reasons,
        "copy_reasons": copy_reasons,
    }


def summarize_coverage_onset(cov_piv: pd.DataFrame) -> str:
    """Compute real counts of segments by first reporting date and 12 Oct outage."""
    if cov_piv.empty:
        return "No coverage data available."
    cols = sorted(str(c) for c in cov_piv.columns)
    first_dates: list[tuple[str, str]] = []
    for label in cov_piv.index:
        row = cov_piv.loc[label]
        active_cols = [str(c) for c in cols if row[c] > 0]
        if active_cols:
            first_dates.append((str(label), min(active_cols)))

    sep1 = sum(1 for _, fd in first_dates if fd == "2026-09-01")
    sep2 = sum(1 for _, fd in first_dates if fd == "2026-09-02")
    nov_early = sum(1 for _, fd in first_dates if fd >= "2026-11-01")
    oct12_zero = "every segment was dark on 12 Oct" if ("2026-10-12" not in cov_piv.columns or cov_piv["2026-10-12"].sum() == 0) else "12 Oct had partial data"
    return (
        f"{sep1} segments started on 1 Sep and {sep2} on 2 Sep; {nov_early} West Shore segments "
        f"started on 3 Nov; {oct12_zero}."
    )


def load_last_alert(project_root: Path) -> dict[str, Any]:
    """Read the most recent alert from airflow/alerts/alerts.jsonl or demo_data/reports/last_alert.json."""
    if get_data_mode(project_root) == "demo":
        demo_alert = project_root / "demo_data" / "reports" / "last_alert.json"
        if not demo_alert.exists():
            return {}
        return dict(json.loads(demo_alert.read_text(encoding="utf-8")))
    alerts_path = project_root / "airflow" / "alerts" / "alerts.jsonl"
    if not alerts_path.exists():
        return {}
    lines = [ln.strip() for ln in alerts_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        return {}
    try:
        return json.loads(lines[-1])
    except Exception:
        return {}
