"""Overview — Landing page & recruiter/driver hero."""

from __future__ import annotations

import pandas as pd
import pydeck as pdk
import streamlit as st

from urbanflow_dash.data import (
    count_delta_rows,
    delta_path,
    friendly_road_name,
    get_project_root,
    load_dim_links_pinned,
    load_json_report,
    load_published_unique_crashes,
    load_sep_nov_crashes_count,
    load_sep_nov_traffic_count,
    load_weekday_8am_typical,
)
from urbanflow_dash.theme import (
    CARTO_DARK_MATTER_STYLE,
    inject_global_css,
    render_sidebar_chrome,
)


@st.cache_data(ttl=300, show_spinner=False)
def _load_overview_data() -> dict:
    root = get_project_root()
    traffic_total = count_delta_rows(delta_path(root, "silver", "traffic_speeds"))
    traffic_sep_nov = load_sep_nov_traffic_count(root)
    dim_df, dim_ver = load_dim_links_pinned(root)
    crashes_sep_nov = load_sep_nov_crashes_count(root)
    unique_crashes = load_published_unique_crashes(root)
    impact_rep = load_json_report(delta_path(root, "gold", "_reports", "incident_impact_report.json"))
    fresh_rep = load_json_report(delta_path(root, "gold", "live", "_reports", "current_congestion_report.json"))
    typical_8am = load_weekday_8am_typical(root)
    return {
        "traffic_total": traffic_total,
        "traffic_sep_nov": traffic_sep_nov,
        "dim_df": dim_df,
        "dim_ver": dim_ver,
        "crashes_sep_nov": crashes_sep_nov,
        "unique_crashes": unique_crashes,
        "impact_rep": impact_rep,
        "fresh_rep": fresh_rep,
        "typical_8am": typical_8am,
    }


def _extract_path(points: object) -> list[list[float]]:
    if points is None:
        return []
    return [
        [float(pt["lon"]), float(pt["lat"])]
        for pt in list(points)
        if isinstance(pt, dict) and "lon" in pt and "lat" in pt
    ]


def _pct_to_rgb(pct: float) -> list[int]:
    if pct >= 40:
        return [239, 68, 68, 240]
    if pct >= 20:
        return [249, 115, 22, 230]
    if pct >= 8:
        return [234, 179, 8, 225]
    return [34, 197, 94, 210]


def main() -> None:
    inject_global_css()
    with st.spinner("Loading UrbanFlow summary..."):
        data = _load_overview_data()

    fresh_rep = data["fresh_rep"]
    sources = fresh_rep.get("source_freshness", [])
    is_stale = any(s.get("status") != "fresh" for s in sources) if sources else True
    pill_text = "Traffic feed paused since 11 Dec" if is_stale else "Live feeds healthy"
    render_sidebar_chrome(pill_text, is_stale=is_stale)

    st.title("UrbanFlow")
    st.markdown("Tracking NYC expressway traffic and measuring how crashes slow it down.")

    impact_rep = data["impact_rep"]
    p = impact_rep.get("primary", {})
    dist_p = impact_rep.get("impacted_distribution_primary", {})
    analysed_windows = impact_rep.get("funnel", {}).get("analysed_pairs", 0)
    unique_crashes = data["unique_crashes"]
    rr = p.get("risk_ratio", 1.6)
    rec_med = dist_p.get("recovery_min_p50", 59)

    c_rate = float(p.get("crash_rate_pct", 0.0))
    p_rate = float(p.get("placebo_rate_pct", 0.0))
    lift_official = float(p.get("lift_pp", 0.0))
    hero_left, hero_right = st.columns([1.2, 1.0])
    with hero_left:
        st.markdown(
            f"""
            <div class="uf-card">
                <span class="uf-pill {'uf-pill-warn' if is_stale else 'uf-pill-ok'}">{pill_text}</span>
                <div class="uf-hero-stat">Crashes make a sustained slowdown {rr:.1f}x more likely</div>
                <p style="color:#cbd5e1; margin-bottom:6px;">
                    <strong>{c_rate:.2f}%</strong> of crash windows vs
                    <strong>{p_rate:.2f}%</strong> of comparable normal-week windows, Sep–Nov 2026
                    (+{lift_official:.2f} percentage points).
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )
        try:
            st.page_link("pages/3_Crash_Impact.py", label="Explore the crash impact findings →", icon=":material/car_crash:")
        except KeyError:
            st.markdown("[Explore the crash impact findings →](/Crash_Impact)")

        # 2x2 KPI cards under hero so both columns align cleanly
        r1c1, r1c2 = st.columns(2)
        with r1c1:
            st.metric("Speed readings", f"{data['traffic_sep_nov'] / 1e6:.2f}M")
            st.caption(f"Sep–Nov 2026 · {data['traffic_total'] / 1e6:.2f}M through 11 Dec")
        with r1c2:
            st.metric("Expressway segments", f"{len(data['dim_df'])}")
            st.caption("Active NYC expressway corridors")

        r2c1, r2c2 = st.columns(2)
        with r2c1:
            st.metric("Crashes analysed", f"{unique_crashes:,}")
            st.caption(f"{analysed_windows:,} crash-road windows · from {data['crashes_sep_nov']:,} cleaned crashes, Sep–Nov 2026")
        with r2c2:
            st.metric("Median recovery", f"~{float(rec_med):.0f} min")
            st.caption("Time until speeds return to normal")

    with hero_right:
        dim_df = data["dim_df"][["link_id", "link_name", "borough", "points"]].merge(
            data["typical_8am"], on="link_id", how="left"
        )
        dim_df["congested_pct"] = dim_df["congested_pct"].fillna(0.0)
        dim_df["friendly_name"] = [friendly_road_name(ln, b) for ln, b in zip(dim_df["link_name"], dim_df["borough"])]
        dim_df["path"] = dim_df["points"].apply(_extract_path)
        dim_df = dim_df[dim_df["path"].map(len) >= 2].copy()
        dim_df["color"] = dim_df["congested_pct"].apply(_pct_to_rgb)
        dim_df["pct_str"] = dim_df["congested_pct"].apply(lambda v: f"{v:.1f}% congested")

        deck = pdk.Deck(
            layers=[
                pdk.Layer(
                    "PathLayer",
                    data=dim_df[["friendly_name", "pct_str", "path", "color"]],
                    get_path="path",
                    get_color="color",
                    width_scale=26,
                    width_min_pixels=3,
                    pickable=True,
                )
            ],
            initial_view_state=pdk.ViewState(latitude=40.71, longitude=-73.92, zoom=10.1, pitch=0),
            map_style=CARTO_DARK_MATTER_STYLE,
            tooltip={"html": "<b>{friendly_name}</b><br/>Weekday 8 am: {pct_str}"},
            height=430,
        )
        st.pydeck_chart(deck, use_container_width=True)
        st.caption("Coloured by % of weekday 8 am readings congested (green <8%, yellow 8–20%, orange 20–40%, red ≥40%) so busy corridors stand out.")

    st.divider()

    st.subheader("How it works")
    s1, s2 = st.columns(2)
    with s1:
        st.markdown('<div class="uf-step"><b>1. Collect</b><br/><span style="color:#94a3b8;">Pull NYC open data every 30 minutes with resumable checkpoints.</span></div>', unsafe_allow_html=True)
        st.markdown("")
        st.markdown('<div class="uf-step"><b>3. Analyse</b><br/><span style="color:#94a3b8;">Score normal-speed baselines, match crashes to roads, and run normal-week comparisons.</span></div>', unsafe_allow_html=True)
    with s2:
        st.markdown('<div class="uf-step"><b>2. Clean</b><br/><span style="color:#94a3b8;">Validate speeds, handle daylight saving time, and quarantine bad sensors.</span></div>', unsafe_allow_html=True)
        st.markdown("")
        st.markdown('<div class="uf-step"><b>4. Serve</b><br/><span style="color:#94a3b8;">Power this read-only dashboard and freshness alerts automatically.</span></div>', unsafe_allow_html=True)

    st.markdown("")
    st.markdown(
        "**Tech stack:** "
        '<span class="uf-pill">PySpark</span>'
        '<span class="uf-pill">Delta Lake</span>'
        '<span class="uf-pill">Apache Airflow</span>'
        '<span class="uf-pill">Docker</span>'
        '<span class="uf-pill">Streamlit</span>'
        '<span class="uf-pill">GitHub Actions</span>',
        unsafe_allow_html=True,
    )

    with st.expander("Technical details", expanded=False):
        st.graphviz_chart(
            """
            digraph UrbanFlow {
                rankdir=LR;
                bgcolor="transparent";
                node [shape=box, style="rounded,filled", fillcolor="#1e293b", color="#38bdf8", fontcolor="#f8fafc", fontname="Helvetica", fontsize=10];
                edge [color="#94a3b8"];
                S_T [label="NYC DOT Traffic\\n(i4gi-tjb9)"];
                S_C [label="NYPD Crashes\\n(h9gi-nx95)"];
                B_T [label="Traffic Bronze\\n(Parquet)"];
                B_C [label="Crash Bronze\\n(Parquet)"];
                SV_T [label="Traffic Silver + Quarantine\\n(Delta MERGE / pandas)"];
                SV_C [label="Crash Silver + History\\n(Delta CDC)"];
                GD [label="Traffic Gold\\n(Baselines, Hourly, Borough)"];
                DL [label="dim_links\\n(84 segments)"];
                IMP [label="Spatial Match &\\nIncident Impact"];
                LIVE [label="Causal Scoring &\\ncurrent_congestion"];
                AF [label="Airflow 3 + Quality Gates\\n(DockerOperator, pool=spark)"];

                S_T -> B_T -> SV_T -> GD -> IMP;
                SV_T -> DL -> IMP;
                S_C -> B_C -> SV_C -> IMP;
                SV_T -> LIVE;
                DL -> LIVE;
                SV_C -> LIVE;
                AF -> SV_T [style=dashed];
                AF -> LIVE [style=dashed];
            }
            """
        )
        snaps = impact_rep.get("input_snapshots", {})
        if snaps:
            st.caption("Pinned snapshots: " + ", ".join(f"{k} v{v.get('version')}" for k, v in snaps.items()))


if __name__ == "__main__":
    main()
