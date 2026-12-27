"""Live Map & Historical Replay page."""

from __future__ import annotations

from datetime import date, datetime, time

import pandas as pd
import pydeck as pdk
import streamlit as st

from urbanflow_dash.data import (
    delta_path,
    delta_table_exists,
    friendly_road_name,
    get_project_root,
    load_dim_links_pinned,
    load_json_report,
    load_live_baselines,
    load_replay_slot_df,
    read_delta_table,
)
from urbanflow_dash.live_source import get_live_dashboard_state
from urbanflow_dash.theme import (
    CARTO_DARK_MATTER_STYLE,
    CONDITION_ICONS,
    CONDITION_LABELS,
    condition_color_rgb,
    inject_global_css,
    render_sidebar_chrome,
)


@st.cache_data(ttl=300, show_spinner=False)
def _load_map_base() -> tuple[pd.DataFrame, int | None, pd.DataFrame, pd.DataFrame, dict]:
    root = get_project_root()
    dim_df, dim_ver = load_dim_links_pinned(root)
    curr_path = delta_path(root, "gold", "live", "current_congestion")
    curr_df = read_delta_table(curr_path) if delta_table_exists(curr_path) else pd.DataFrame()
    crash_path = delta_path(root, "gold", "live", "recent_crashes")
    crash_df = read_delta_table(crash_path) if delta_table_exists(crash_path) else pd.DataFrame()
    fresh_rep = load_json_report(delta_path(root, "gold", "live", "_reports", "current_congestion_report.json"))
    baselines_df = load_live_baselines(root)
    return dim_df, dim_ver, curr_df, crash_df, fresh_rep, baselines_df


@st.cache_data(ttl=300, show_spinner=False)
def _load_replay_slot(slot_dt: datetime) -> pd.DataFrame:
    return load_replay_slot_df(get_project_root(), slot_dt)


def _extract_path(points: object) -> list[list[float]]:
    if points is None:
        return []
    return [
        [float(pt["lon"]), float(pt["lat"])]
        for pt in list(points)
        if isinstance(pt, dict) and "lon" in pt and "lat" in pt
    ]


def summarize_map_conditions(obs_df: pd.DataFrame) -> dict[str, int]:
    if obs_df.empty or "traffic_condition" not in obs_df.columns:
        return {"normal": 0, "moderate": 0, "heavy": 0, "severe": 0}
    vc = obs_df["traffic_condition"].str.lower().value_counts().to_dict()
    return {c: int(vc.get(c, 0)) for c in ("normal", "moderate", "heavy", "severe")}


def main() -> None:
    inject_global_css()
    with st.spinner("Loading NYC expressway map..."):
        dim_df, dim_ver, snap_curr_df, snap_crash_df, fresh_rep, baselines_df = _load_map_base()

    sources = fresh_rep.get("source_freshness", [])
    traffic_src = next((s for s in sources if s.get("source") == "traffic"), {})
    last_date = str(traffic_src.get("max_event_time_utc", "2026-12-11"))[:10]
    live_state = get_live_dashboard_state(
        str(get_project_root()),
        dim_df,
        baselines_df,
        snap_curr_df,
        snap_crash_df,
        snapshot_last_date="11 Dec",
    )
    pill_text = str(live_state["pill_text"])
    is_stale = bool(live_state["is_stale"])
    using_live = bool(live_state["using_live"])
    curr_df = live_state["curr_df"]
    crash_df = live_state["crash_df"]
    render_sidebar_chrome(pill_text, is_stale=is_stale)

    st.title("Live Expressway Map")
    st.markdown("Check current expressway speeds across NYC or replay any 5-minute window from autumn 2026.")

    ctrl1, ctrl2 = st.columns([1.2, 2.0])
    with ctrl1:
        mode = st.radio("View", ["Latest available", "Replay a past day"], horizontal=True)
    with ctrl2:
        if mode == "Latest available":
            pill_cls = "uf-pill uf-pill-ok" if not is_stale else "uf-pill uf-pill-warn"
            suffix = " — showing live Socrata readings" if using_live else " — showing latest snapshot readings"
            st.markdown(f'<span class="uf-pill {pill_cls}">{pill_text}{suffix}</span>', unsafe_allow_html=True)

    if mode == "Latest available":
        obs_df = curr_df.copy()
        if not obs_df.empty:
            obs_df["age_str"] = obs_df["age_minutes"].round(0).astype(int).astype(str) + " min ago"
        moment_label = "Latest (live)" if using_live else f"Latest ({last_date})"
        c_range = ""
        if not crash_df.empty and "crash_datetime_local" in crash_df.columns:
            c_dt = pd.to_datetime(crash_df["crash_datetime_local"]).dropna()
            if not c_dt.empty:
                c_min, c_max = c_dt.min(), c_dt.max()
                c_range = (
                    f"{c_min.day}–{c_max.strftime('%d %b')}"
                    if (c_min.year, c_min.month) == (c_max.year, c_max.month)
                    else f"{c_min.strftime('%d %b')}–{c_max.strftime('%d %b')}"
                )
        if using_live:
            crash_label = f"Show recent crashes (48h up to {c_range})" if c_range else "Show recent crashes (48h)"
            show_crashes = st.checkbox(crash_label, value=True)
        else:
            crash_label = f"Show crashes reported {c_range}" if c_range else "Show snapshot crashes"
            show_crashes = st.checkbox(crash_label, value=False)
    else:
        r1, r2 = st.columns(2)
        sel_date = r1.date_input("Date", value=date(2026, 11, 13), min_value=date(2026, 9, 1), max_value=date(2026, 11, 30))
        step_mode = r2.radio("Time selector", ["Exact 5-min slot", "Day slider (15-min steps)"], horizontal=True)
        if step_mode == "Day slider (15-min steps)":
            q_slots = [time(h, m) for h in range(24) for m in (0, 15, 30, 45)]
            sel_time = st.select_slider("Scrub through the day", options=q_slots, value=time(8, 0), format_func=lambda t: t.strftime("%H:%M"))
        else:
            slots = [time(h, m) for h in range(24) for m in range(0, 60, 5)]
            sel_time = st.selectbox("5-minute slot", slots, index=8 * 12, format_func=lambda t: t.strftime("%H:%M"))

        slot_dt = datetime.combine(sel_date, sel_time)
        with st.spinner("Loading this time slot…"):
            obs_df = _load_replay_slot(slot_dt)
        moment_label = slot_dt.strftime("%d %b, %H:%M ET")
        if not obs_df.empty:
            obs_df["age_str"] = obs_df["data_as_of_local"].dt.strftime("%d %b %H:%M ET")
        else:
            st.info("No readings at this time slot; try another time (12 Oct 2026 had a full-day sensor outage).")
        show_crashes = False

    counts = summarize_map_conditions(obs_df)
    total_links = len(dim_df)
    reporting = sum(counts.values())
    prefix_txt = f"{reporting} of {total_links} segments reporting: " if reporting < total_links else ""
    st.markdown(
        f"**{moment_label}** — {prefix_txt}"
        f"{CONDITION_ICONS['normal']} {counts['normal']} normal · "
        f"{CONDITION_ICONS['moderate']} {counts['moderate']} moderate · "
        f"{CONDITION_ICONS['heavy']} {counts['heavy']} heavy · "
        f"{CONDITION_ICONS['severe']} {counts['severe']} severe"
    )

    merged = dim_df[["link_id", "link_name", "borough", "points"]].merge(obs_df, on="link_id", how="left", suffixes=("", "_obs"))
    merged["friendly_name"] = [friendly_road_name(ln, b) for ln, b in zip(merged["link_name"], merged["borough"])]
    merged["traffic_condition"] = merged.get("traffic_condition", pd.Series(dtype=str)).fillna("unknown")
    merged["path"] = merged["points"].apply(_extract_path)
    merged = merged[merged["path"].map(len) >= 2].copy()
    merged["color"] = merged["traffic_condition"].apply(condition_color_rgb)
    merged["cond_text"] = merged["traffic_condition"].map(lambda c: f"{CONDITION_ICONS.get(c, '')} {CONDITION_LABELS.get(c, c)}")
    merged["speed_str"] = merged.get("speed_mph", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f} mph" if pd.notna(v) else "—")
    merged["base_str"] = merged.get("baseline_speed_mph", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f} mph" if pd.notna(v) else "—")
    merged["red_str"] = merged.get("speed_reduction_pct", pd.Series(dtype=float)).apply(lambda v: f"{v:.1f}% slower" if pd.notna(v) else "—")
    if "age_str" not in merged.columns:
        merged["age_str"] = "—"
    merged["age_str"] = merged["age_str"].fillna("—")

    layers = [
        pdk.Layer(
            "PathLayer",
            data=merged[["friendly_name", "cond_text", "speed_str", "base_str", "red_str", "age_str", "path", "color"]],
            get_path="path",
            get_color="color",
            width_scale=28,
            width_min_pixels=4,
            pickable=True,
        )
    ]

    if show_crashes and not crash_df.empty:
        crashes_plot = crash_df.dropna(subset=["latitude", "longitude"]).copy()
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=crashes_plot,
                get_position=["longitude", "latitude"],
                get_fill_color=[239, 68, 68, 230],
                get_radius=140,
                pickable=True,
            )
        )

    deck = pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(latitude=40.70, longitude=-73.90, zoom=10.6, pitch=0),
        map_style=CARTO_DARK_MATTER_STYLE,
        tooltip={
            "html": (
                "<div style='padding:6px 8px;border-radius:8px;'>"
                "<b>{friendly_name}</b><br/>"
                "Level: {cond_text}<br/>"
                "Speed: {speed_str} (normal: {base_str})<br/>"
                "Delay: {red_str}<br/>"
                "Reading: {age_str}"
                "</div>"
            ),
            "style": {"backgroundColor": "#1e293b", "color": "#f8fafc", "border": "1px solid #38bdf8", "borderRadius": "8px"},
        },
        height=520,
    )
    st.pydeck_chart(deck, use_container_width=True)
    if mode == "Latest available":
        t_max = pd.to_datetime(obs_df["data_as_of_local"]).max() if not obs_df.empty and "data_as_of_local" in obs_df.columns else None
        t_lbl = t_max.strftime("%d %b, %H:%M ET") if pd.notna(t_max) else last_date
        if using_live:
            st.caption(f"Traffic: {t_lbl} (live) · Crashes: 48 h up to {c_range or last_date} (live)")
        else:
            t_short = t_max.strftime("%d %b") if pd.notna(t_max) else "11 Dec"
            st.caption(
                f"Traffic: latest readings {t_short} (NYC traffic feed paused) · "
                f"Crashes: {c_range or 'snapshot'} (crash feed is more recent). "
                "Crash dots are not from the same time as the road colours."
            )
    st.caption(
        "Legend: 🟢 Normal (<20% slower) · 🟡 Moderate (20–40%) · 🟠 Heavy (40–60%) · 🔴 Severe (>60%) · Red dots: recent crashes."
    )

    with st.expander("Technical details", expanded=False):
        st.caption(f"Road geometry pinned to `dim_links` v{dim_ver} to avoid post-November polyline drift. Replay queries partition-filtered `observation_congestion` (±5 min).")


if __name__ == "__main__":
    main()
