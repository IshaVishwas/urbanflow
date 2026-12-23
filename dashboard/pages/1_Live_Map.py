"""Live Map & Historical Replay page."""

from __future__ import annotations

from datetime import date, datetime, time

import pandas as pd
import pydeck as pdk
import streamlit as st

from urbanflow_dash.data import (
    delta_path,
    delta_table_exists,
    get_project_root,
    load_dim_links_pinned,
    load_json_report,
    read_delta_table,
)
from urbanflow_dash.theme import CARTO_POSITRON_STYLE, CONDITION_HEX, condition_color_rgb

st.set_page_config(page_title="Live Map — UrbanFlow", page_icon="🗺️", layout="wide")


@st.cache_data(ttl=300)
def _load_map_base() -> tuple[pd.DataFrame, int | None, pd.DataFrame, pd.DataFrame, dict]:
    root = get_project_root()
    dim_df, dim_ver = load_dim_links_pinned(root)
    curr_path = delta_path(root, "gold", "live", "current_congestion")
    curr_df = read_delta_table(curr_path) if delta_table_exists(curr_path) else pd.DataFrame()
    crash_path = delta_path(root, "gold", "live", "recent_crashes")
    crash_df = read_delta_table(crash_path) if delta_table_exists(crash_path) else pd.DataFrame()
    fresh_rep = load_json_report(delta_path(root, "gold", "live", "_reports", "current_congestion_report.json"))
    return dim_df, dim_ver, curr_df, crash_df, fresh_rep


@st.cache_data(ttl=300)
def _load_replay_slot(slot_dt: datetime) -> pd.DataFrame:
    root = get_project_root()
    obs_path = delta_path(root, "gold", "observation_congestion")
    if not delta_table_exists(obs_path):
        return pd.DataFrame()
    return read_delta_table(
        obs_path,
        columns=["link_id", "data_as_of_local", "speed_mph", "baseline_speed_mph", "speed_reduction_pct", "traffic_condition"],
        filters=[("year", "=", str(slot_dt.year)), ("data_as_of_local", "=", slot_dt)],
    )


def _extract_path(points: object) -> list[list[float]]:
    if points is None:
        return []
    out: list[list[float]] = []
    for pt in list(points):
        if isinstance(pt, dict) and "lon" in pt and "lat" in pt:
            out.append([float(pt["lon"]), float(pt["lat"])])
    return out


def main() -> None:
    st.title("Live Expressway Map & Historical Replay")
    try:
        dim_df, dim_ver, curr_df, crash_df, fresh_rep = _load_map_base()
    except Exception as exc:
        st.error(f"Failed to load map data: {exc}")
        return

    mode = st.radio("Map mode", ["Live (current_congestion)", "Historical replay (Sep–Nov 2026)"], horizontal=True)

    if mode == "Live (current_congestion)":
        stale_sources = [s for s in fresh_rep.get("source_freshness", []) if s.get("status") != "fresh"]
        if stale_sources:
            st.warning(
                "Live feed is currently **STALE** (NYC DOT `i4gi-tjb9` last updated `2026-12-11`). "
                "Showing the latest available observation per link."
            )
        obs_df = curr_df.copy()
        if not obs_df.empty:
            obs_df["age_str"] = obs_df["age_minutes"].round(0).astype(str) + " min"
        show_crashes = st.checkbox("Show recent crashes (48h)", value=True)
    else:
        c1, c2 = st.columns(2)
        sel_date = c1.date_input("Date (America/New_York)", value=date(2026, 11, 13), min_value=date(2026, 9, 1), max_value=date(2026, 11, 30))
        slots = [time(h, m) for h in range(24) for m in range(0, 60, 5)]
        sel_time = c2.selectbox("5-minute slot", slots, index=17 * 12)
        slot_dt = datetime.combine(sel_date, sel_time)
        obs_df = _load_replay_slot(slot_dt)
        if not obs_df.empty:
            obs_df["age_str"] = "replay @ " + slot_dt.strftime("%Y-%m-%d %H:%M")
        else:
            st.info(f"No observations found at `{slot_dt}` (try another 5-minute slot or avoid the 2026-10-12 outage).")
        show_crashes = False

    merged = dim_df[["link_id", "link_name", "borough", "points"]].merge(
        obs_df, on="link_id", how="left", suffixes=("", "_obs")
    )
    merged["traffic_condition"] = merged.get("traffic_condition", pd.Series(dtype=str)).fillna("unknown")
    merged["path"] = merged["points"].apply(_extract_path)
    merged = merged[merged["path"].map(len) >= 2].copy()
    merged["color"] = merged["traffic_condition"].apply(condition_color_rgb)
    merged["speed_str"] = merged.get("speed_mph", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f} mph" if pd.notna(v) else "N/A")
    merged["base_str"] = merged.get("baseline_speed_mph", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f} mph" if pd.notna(v) else "N/A")
    merged["red_str"] = merged.get("speed_reduction_pct", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f}%" if pd.notna(v) else "N/A")
    if "age_str" not in merged.columns:
        merged["age_str"] = "N/A"
    merged["age_str"] = merged["age_str"].fillna("N/A")

    layers = [
        pdk.Layer(
            "PathLayer",
            data=merged[["link_name", "borough", "traffic_condition", "speed_str", "base_str", "red_str", "age_str", "path", "color"]],
            get_path="path",
            get_color="color",
            width_scale=20,
            width_min_pixels=3,
            pickable=True,
        )
    ]

    if show_crashes and not crash_df.empty:
        crashes_plot = crash_df.dropna(subset=["latitude", "longitude"]).copy()
        crashes_plot["tooltip_title"] = "Crash " + crashes_plot["collision_id"].astype(str)
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=crashes_plot,
                get_position=["longitude", "latitude"],
                get_fill_color=[220, 38, 38, 220],
                get_radius=120,
                pickable=True,
            )
        )

    deck = pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(latitude=40.73, longitude=-73.94, zoom=10.3, pitch=0),
        map_style=CARTO_POSITRON_STYLE,
        tooltip={
            "html": "<b>{link_name}</b><br/>Condition: {traffic_condition}<br/>Speed: {speed_str} (Base: {base_str})<br/>Reduction: {red_str}<br/>Age/Slot: {age_str}",
            "style": {"backgroundColor": "#1e293b", "color": "white"},
        },
    )
    st.pydeck_chart(deck, use_container_width=True)
    st.caption(
        f"Road segments rendered from pinned `gold/dim_links` v{dim_ver} (`configs/incidents.yaml`); "
        "later `dim_links` versions exhibit post-November polyline geometry drift. "
        f"Colors: normal ({CONDITION_HEX['normal']}), moderate ({CONDITION_HEX['moderate']}), "
        f"heavy ({CONDITION_HEX['heavy']}), severe ({CONDITION_HEX['severe']})."
    )


if __name__ == "__main__":
    main()
