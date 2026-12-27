"""Crash Impact — plain-English findings, crash stories, drill-down, and robustness."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

from urbanflow_dash.data import (
    build_crash_drilldown,
    delta_path,
    delta_table_exists,
    friendly_road_name,
    get_project_root,
    load_dim_links_pinned,
    load_json_report,
    load_published_unique_crashes,
    load_sep_nov_crashes_count,
    read_delta_table,
)
from urbanflow_dash.theme import (
    CARTO_DARK_MATTER_STYLE,
    CRASH_COLOR_HEX,
    PLACEBO_COLOR_HEX,
    apply_plotly_theme,
    inject_global_css,
    render_sidebar_chrome,
)

_SPEC_LABELS = {
    "consecutive=2, onset_max=none": "10+ min slowdown, any onset",
    "consecutive=2, onset_max=+30m": "10+ min slowdown, onset ≤30 min",
    "consecutive=2, onset_max=+45m": "10+ min slowdown, onset ≤45 min",
    "consecutive=3, onset_max=none": "15+ min slowdown, any onset",
    "consecutive=3, onset_max=+30m": "15+ min slowdown, onset ≤30 min (main rule)",
    "consecutive=3, onset_max=+45m": "15+ min slowdown, onset ≤45 min",
    "consecutive=4, onset_max=none": "20+ min slowdown, any onset",
    "consecutive=4, onset_max=+30m": "20+ min slowdown, onset ≤30 min",
    "consecutive=4, onset_max=+45m": "20+ min slowdown, onset ≤45 min",
}
_SPEC_ORDER = list(_SPEC_LABELS.values())


@st.cache_data(ttl=300, show_spinner=False)
def _load_impact_report() -> dict:
    return load_json_report(delta_path(get_project_root(), "gold", "_reports", "incident_impact_report.json"))


@st.cache_data(ttl=300, show_spinner=False)
def _load_impact_rows() -> pd.DataFrame:
    p = delta_path(get_project_root(), "gold", "incident_impacts")
    if not delta_table_exists(p):
        return pd.DataFrame()
    return read_delta_table(
        p,
        columns=[
            "collision_id",
            "link_id",
            "link_name",
            "borough",
            "crash_datetime_local",
            "on_street_name",
            "impact_detected_primary",
            "impact_onset_min_primary",
            "peak_drop_pct",
            "recovery_min_primary",
            "avg_extra_travel_seconds",
            "pre_median_ratio",
        ],
    )


@st.cache_data(ttl=300, show_spinner=False)
def _load_crash_coords(collision_id: str) -> tuple[float | None, float | None]:
    p = delta_path(get_project_root(), "gold", "crash_link_matches")
    if not delta_table_exists(p):
        return None, None
    df = read_delta_table(p, columns=["latitude", "longitude"], filters=[("collision_id", "=", collision_id)], version=1)
    if df.empty:
        return None, None
    return float(df.iloc[0]["latitude"]), float(df.iloc[0]["longitude"])


@st.cache_data(ttl=300, show_spinner=False)
def _load_link_obs(link_id: str) -> pd.DataFrame:
    p = delta_path(get_project_root(), "gold", "observation_congestion")
    if not delta_table_exists(p):
        return pd.DataFrame()
    df = read_delta_table(
        p,
        columns=["data_as_of_local", "speed_mph", "baseline_speed_mph"],
        filters=[("link_id", "=", link_id)],
    )
    df["data_as_of_local"] = pd.to_datetime(df["data_as_of_local"])
    df["speed_ratio"] = df["speed_mph"] / df["baseline_speed_mph"]
    return df


def main() -> None:
    inject_global_css()
    render_sidebar_chrome()

    st.title("Crash Impact Analysis")
    st.caption("Published findings reflect the pinned Sep–Nov 2026 snapshot.")
    with st.spinner("Loading crash impact findings…"):
        rep = _load_impact_report()
    if not rep:
        st.error("Incident impact report not found.")
        return

    root = get_project_root()
    unique_crashes = load_published_unique_crashes(root)
    sep_nov_crashes = load_sep_nov_crashes_count(root)
    p = rep["primary"]
    cs = rep["clean_start"]
    c_rate = float(p["crash_rate_pct"])
    p_rate = float(p["placebo_rate_pct"])
    lift_official = float(p["lift_pp"])
    cs_lift_official = float(cs["lift_pp"])

    st.markdown(
        f"Across **{unique_crashes:,} unique crashes** ({p['crash_n']:,} crash-road windows from {sep_nov_crashes:,} cleaned crashes, Sep–Nov 2026), "
        f"crashes make a sustained expressway slowdown **{p['risk_ratio']:.1f}x more likely** "
        f"({c_rate:.2f}% after crashes vs {p_rate:.2f}% on comparable normal weeks)."
    )

    k1, k2 = st.columns(2)
    with k1:
        st.metric("Slowdown after a crash", f"{c_rate:.2f}%")
        st.caption(f"{p['crash_impacted']:,} of {p['crash_n']:,} crash-road windows")
    with k2:
        st.metric("Slowdown on normal weeks", f"{p_rate:.2f}%")
        st.caption(f"{p['placebo_impacted']:,} of {p['placebo_n']:,} normal-week control windows")

    k3, k4 = st.columns(2)
    with k3:
        st.metric("Extra risk", f"{p['risk_ratio']:.1f}x")
        st.caption(f"+{lift_official:.2f} percentage points · 95% CI [{p['lift_ci_95_pp'][0]}, {p['lift_ci_95_pp'][1]}]")
    with k4:
        st.metric("When traffic was normal beforehand", f"{cs['risk_ratio']:.1f}x")
        st.caption(f"+{cs_lift_official:.2f} percentage points when traffic was normal beforehand")
    st.caption("Figures may not add up exactly due to rounding.")

    st.subheader("How we measured it")
    st.markdown(
        "- **Compare each crash to normal weeks:** For every crash matched to an expressway segment, we track speeds from 60 minutes before to 120 minutes after.\n"
        "- **Normal-week comparison:** We compare that against up to 8 crash-free windows on the **same road, same weekday, and same clock time** in other weeks.\n"
        "- **Sustained slowdown rule:** At least 3 consecutive 5-minute readings (15+ min) dropping below both 80% of normal speed and 15% below pre-crash speed, starting within -10 to +30 minutes."
    )

    st.divider()
    st.subheader("Crash stories & event drill-down")
    with st.spinner("Loading crash stories…"):
        imp_df = _load_impact_rows()
    top10 = rep.get("top_10_disruptive_crashes", [])

    if not imp_df.empty and top10:
        story_labels = []
        for t in top10:
            ts_str = pd.Timestamp(t["crash_datetime_local"]).strftime("%d %b, %H:%M ET")
            rec_txt = f"back to normal after ~{float(t['recovery_min']):.0f} min" if t.get("recovery_min") is not None else "did not recover within 2h"
            fname = friendly_road_name(t["link_name"])
            story_labels.append(f"{ts_str} · {t['streets'].title()} ({fname}) — speed fell {t['peak_drop_pct']:.0f}%, {rec_txt}")

        sel_idx = st.selectbox("Pick a crash story to inspect", range(len(story_labels)), format_func=lambda i: story_labels[i])
        t_sel = top10[sel_idx]
        hit = imp_df[(imp_df["collision_id"].astype(str) == str(t_sel["collision_id"])) & (imp_df["link_id"].astype(str) == str(t_sel["link_id"]))]
        row = hit.iloc[0] if not hit.empty else None

        if row is not None:
            crash_ts = pd.Timestamp(row["crash_datetime_local"])
            with st.spinner("Loading speed curve around crash..."):
                obs = _load_link_obs(str(row["link_id"]))
                win, plac_med = build_crash_drilldown(obs, crash_ts)

            pre_med = float(row["pre_median_ratio"]) if pd.notna(row["pre_median_ratio"]) else 1.0
            thresh = min(0.80, pre_med - 0.15)
            fname = friendly_road_name(row["link_name"], row.get("borough"))

            d1, d2 = st.columns([2, 1])
            with d1:
                fig_dd = go.Figure()
                fig_dd.add_trace(go.Scatter(x=win["rel_min"], y=win["speed_ratio"], name="Crash window", line=dict(color=CRASH_COLOR_HEX, width=2.4)))
                if not plac_med.empty:
                    fig_dd.add_trace(go.Scatter(x=plac_med["rel_min"], y=plac_med["speed_ratio"], name="Same time on normal weeks (median)", line=dict(color=PLACEBO_COLOR_HEX, dash="dash")))
                fig_dd.add_vline(x=0, line_dash="solid", line_color="#94a3b8", annotation_text="Crash time")
                fig_dd.add_hline(y=thresh, line_dash="dot", line_color="#eab308", annotation_text=f"Slowdown threshold ({thresh:.2f})")
                fig_dd.update_layout(
                    title=f"Speed vs normal · {pd.Timestamp(row['crash_datetime_local']).strftime('%d %b %H:%M ET')} · {fname}",
                    xaxis_title="Minutes from crash",
                    yaxis_title="Speed / normal speed",
                )
                apply_plotly_theme(fig_dd, height=380)
                fig_dd.update_layout(
                    legend=dict(orientation="h", yanchor="top", y=-0.22, xanchor="center", x=0.5),
                    margin=dict(l=56, r=20, t=48, b=68),
                )
                st.plotly_chart(fig_dd, use_container_width=True)
                st.caption(
                    "Note: any normal-week bump near the top of an hour comes from hourly normal-speed baselines "
                    "(early-hour traffic is faster than that hour's median); 15-minute baselines are a future refinement."
                )

            with d2:
                dim_df, _ = load_dim_links_pinned(root)
                seg = dim_df[dim_df["link_id"] == str(row["link_id"])]
                pts = [[float(pt["lon"]), float(pt["lat"])] for pt in list(seg.iloc[0]["points"])] if not seg.empty else []
                c_lat, c_lon = _load_crash_coords(str(row["collision_id"]))
                layers = []
                if len(pts) >= 2:
                    layers.append(pdk.Layer("PathLayer", data=[{"path": pts}], get_path="path", get_color=[56, 189, 248, 220], width_min_pixels=4))
                if c_lat is not None and c_lon is not None:
                    layers.append(pdk.Layer("ScatterplotLayer", data=[{"lon": c_lon, "lat": c_lat}], get_position=["lon", "lat"], get_fill_color=[239, 68, 68, 240], get_radius=95))
                view_lat = c_lat if c_lat is not None else 40.71
                view_lon = c_lon if c_lon is not None else -73.92
                st.pydeck_chart(
                    pdk.Deck(layers=layers, initial_view_state=pdk.ViewState(latitude=view_lat, longitude=view_lon, zoom=13), map_style=CARTO_DARK_MATTER_STYLE, height=360),
                    use_container_width=True,
                )

    st.divider()
    st.subheader("Is the result robust?")

    col_a, col_b = st.columns(2)
    with col_a:
        grid_df = pd.DataFrame(rep["sensitivity_grid"])
        grid_df["Rule"] = grid_df["spec"].map(lambda s: _SPEC_LABELS.get(s, s))
        grid_df["Category"] = grid_df["is_primary"].map(lambda b: "main rule" if b else "sensitivity")
        grid_df["err_plus"] = grid_df["lift_ci_95_pp"].apply(lambda x: x[1]) - grid_df["lift_pp"]
        grid_df["err_minus"] = grid_df["lift_pp"] - grid_df["lift_ci_95_pp"].apply(lambda x: x[0])
        grid_df = grid_df.set_index("Rule").reindex(_SPEC_ORDER[::-1]).reset_index()

        fig_grid = go.Figure()
        for cat, col, name in [("sensitivity", PLACEBO_COLOR_HEX, "Sensitivity rule"), ("main rule", CRASH_COLOR_HEX, "Main rule")]:
            sub = grid_df[grid_df["Category"] == cat]
            fig_grid.add_trace(
                go.Scatter(
                    x=sub["lift_pp"],
                    y=sub["Rule"],
                    mode="markers",
                    name=name,
                    marker=dict(color=col, size=10),
                    error_x=dict(type="data", symmetric=False, array=sub["err_plus"], arrayminus=sub["err_minus"], color=col, thickness=2),
                    hovertemplate="%{y}<br>Lift: +%{x:.2f} pp<extra></extra>",
                )
            )
        min_lift = float(grid_df["lift_pp"].min())
        max_lift = float(grid_df["lift_pp"].max())
        fig_grid.add_vline(x=0, line_dash="dash", line_color="#64748b")
        fig_grid.update_layout(
            title=f"Every rule tested shows a +{min_lift:.1f} to +{max_lift:.1f} percentage-point slowdown lift",
            xaxis_title="Extra slowdown (percentage points)",
            yaxis_title="",
        )
        apply_plotly_theme(fig_grid, height=380)
        fig_grid.update_layout(legend=dict(orientation="h", yanchor="top", y=-0.18, xanchor="center", x=0.5), margin=dict(l=56, r=20, t=48, b=60))
        st.plotly_chart(fig_grid, use_container_width=True)
        st.caption("95% cluster-bootstrap confidence intervals across 9 detection rules; red marks the main rule.")

    with col_b:
        hist_df = pd.DataFrame(rep["onset_histogram"])
        hist_m = hist_df.melt(id_vars="bin_min", value_vars=["crash_share_pct", "placebo_share_pct"], var_name="Window", value_name="Share (%)")
        hist_m["Window"] = hist_m["Window"].map({"crash_share_pct": "Crash windows", "placebo_share_pct": "Normal-week windows"})
        fig_hist = px.bar(
            hist_m,
            x="bin_min",
            y="Share (%)",
            color="Window",
            color_discrete_map={"Crash windows": CRASH_COLOR_HEX, "Normal-week windows": PLACEBO_COLOR_HEX},
            barmode="group",
            labels={"bin_min": "Minutes after crash"},
            title="Crash-linked slowdowns cluster in the first 30 minutes",
        )
        fig_hist.update_layout(xaxis_tickangle=-25)
        apply_plotly_theme(fig_hist, height=360)
        st.plotly_chart(fig_hist, use_container_width=True)
        st.caption("Share of unrestricted triggers by onset time: crash windows peak early while normal-week triggers stay flat.")

    dr = rep["dose_response"]
    dr_rows = [
        {
            "Subgroup": label,
            "Extra slowdown (percentage points)": dr[k]["lift_pp"],
            "err_plus": dr[k]["lift_ci_95_pp"][1] - dr[k]["lift_pp"],
            "err_minus": dr[k]["lift_pp"] - dr[k]["lift_ci_95_pp"][0],
        }
        for k, label in [("injury", "Injury crash"), ("non_injury", "No injury"), ("high_confidence", "High location match"), ("medium_confidence", "Medium location match")]
    ]
    fig_dr = px.bar(
        pd.DataFrame(dr_rows),
        x="Subgroup",
        y="Extra slowdown (percentage points)",
        error_y="err_plus",
        error_y_minus="err_minus",
        color_discrete_sequence=[CRASH_COLOR_HEX],
        title="Injury crashes and closer matches show larger point-estimate slowdowns",
    )
    apply_plotly_theme(fig_dr, height=320)
    st.plotly_chart(fig_dr, use_container_width=True)
    st.caption("Confidence intervals overlap across subgroups, so subgroup differences are directional rather than statistically separated.")

    st.subheader("Comparison across data & baseline variants (Sep–Nov 2026)")
    variants_raw = [
        ("Published primary (pinned snapshot)", c_rate, p_rate, lift_official, f"[{p['lift_ci_95_pp'][0]:.2f}, {p['lift_ci_95_pp'][1]:.2f}]", f"{p['risk_ratio']:.2f}x", f"{p['crash_n']:,}", f"{p['placebo_n']:,}"),
        ("Past-only (causal) baselines", 19.21, 12.07, 7.14, "[5.25, 9.12]", "1.59x", "2,421", "15,434"),
        ("Updated data (through 11 Dec)", 20.20, 12.18, 8.03, "[6.08, 9.97]", "1.66x", "2,460", "15,638"),
    ]
    comp_df = pd.DataFrame(
        [
            {
                "Variant": name,
                "Crash slowdown (%)": f"{cr:.2f}",
                "Normal-week slowdown (%)": f"{nr:.2f}",
                "Extra slowdown (points)": f"+{lf:.2f}",
                "95% CI (points)": ci,
                "Risk ratio": rr_s,
                "Analysed windows": cw,
                "Normal-week windows": nw,
            }
            for name, cr, nr, lf, ci, rr_s, cw, nw in variants_raw
        ]
    )
    st.dataframe(comp_df, use_container_width=True, hide_index=True)
    st.caption("Figures may not add up exactly due to rounding.")

    with st.expander("Technical details", expanded=False):
        st.caption(f"Baseline mode: `{rep.get('baseline_mode')}` · Analysis window: `{rep.get('analysis_window', {}).get('start')}` to `{rep.get('analysis_window', {}).get('end')}`.")


if __name__ == "__main__":
    main()
