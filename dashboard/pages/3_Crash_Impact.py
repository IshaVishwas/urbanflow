"""Crash Impact & Drill-Down page."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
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
from urbanflow_dash.theme import CARTO_POSITRON_STYLE

st.set_page_config(page_title="Crash Impact — UrbanFlow", page_icon="💥", layout="wide")


@st.cache_data(ttl=300)
def _load_impact_report() -> dict:
    return load_json_report(delta_path(get_project_root(), "gold", "_reports", "incident_impact_report.json"))


@st.cache_data(ttl=300)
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
            "crash_datetime_local",
            "on_street_name",
            "impact_detected_primary",
            "peak_drop_pct",
            "recovery_min_primary",
            "avg_extra_travel_seconds",
            "pre_median_ratio",
        ],
    )


@st.cache_data(ttl=300)
def _load_crash_coords(collision_id: str) -> tuple[float | None, float | None]:
    p = delta_path(get_project_root(), "gold", "crash_link_matches")
    if not delta_table_exists(p):
        return None, None
    df = read_delta_table(
        p,
        columns=["latitude", "longitude"],
        filters=[("collision_id", "=", collision_id)],
        version=1,
    )
    if df.empty:
        return None, None
    return float(df.iloc[0]["latitude"]), float(df.iloc[0]["longitude"])


@st.cache_data(ttl=300)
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
    st.title("Crash Incident Impact Analysis")
    rep = _load_impact_report()
    if not rep:
        st.error("Incident impact report JSON not found.")
        return

    p = rep["primary"]
    cs = rep["clean_start"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Crash Impact Rate", f"{p['crash_rate_pct']}%", f"{p['crash_impacted']}/{p['crash_n']}")
    c2.metric("Placebo Impact Rate", f"{p['placebo_rate_pct']}%", f"{p['placebo_impacted']}/{p['placebo_n']}")
    c3.metric("Primary Lift (95% CI)", f"+{p['lift_pp']:.2f} pp", f"[{p['lift_ci_95_pp'][0]}, {p['lift_ci_95_pp'][1]}] | RR {p['risk_ratio']}")
    c4.metric("Clean-Start Lift", f"+{cs['lift_pp']:.2f} pp", f"[{cs['lift_ci_95_pp'][0]}, {cs['lift_ci_95_pp'][1]}] | RR {cs['risk_ratio']}")

    st.subheader("Variant Comparison (Sep–Nov 2026)")
    comp_df = pd.DataFrame(
        [
            {"Variant": "Published / Snapshot + placebo fix", "Crash %": 19.82, "Placebo %": 12.23, "Lift (pp)": "+7.60", "95% CI": "[5.78, 9.33]", "RR": 1.621, "Analysed": 2235, "Placebo Windows": 14298},
            {"Variant": "Causal baselines + placebo fix", "Crash %": 19.21, "Placebo %": 12.07, "Lift (pp)": "+7.14", "95% CI": "[5.25, 9.12]", "RR": 1.591, "Analysed": 2421, "Placebo Windows": 15434},
            {"Variant": "Live data + placebo fix (27-link geom drift)", "Crash %": 20.20, "Placebo %": 12.18, "Lift (pp)": "+8.03", "95% CI": "[6.08, 9.97]", "RR": 1.659, "Analysed": 2460, "Placebo Windows": 15638},
        ]
    )
    st.dataframe(comp_df, use_container_width=True, hide_index=True)

    col_a, col_b = st.columns(2)
    with col_a:
        grid_df = pd.DataFrame(rep["sensitivity_grid"])
        grid_df["err_plus"] = grid_df["lift_ci_95_pp"].apply(lambda x: x[1]) - grid_df["lift_pp"]
        grid_df["err_minus"] = grid_df["lift_pp"] - grid_df["lift_ci_95_pp"].apply(lambda x: x[0])
        fig_grid = px.scatter(
            grid_df,
            x="spec",
            y="lift_pp",
            error_y="err_plus",
            error_y_minus="err_minus",
            color="is_primary",
            title="Sensitivity Grid (9 Specs, 95% Cluster Bootstrap CI)",
        )
        fig_grid.update_layout(xaxis_tickangle=-25, showlegend=False)
        st.plotly_chart(fig_grid, use_container_width=True)
        st.caption("Positive lift holds across all 9 consecutive-reading and onset-window specifications.")

    with col_b:
        hist_df = pd.DataFrame(rep["onset_histogram"])
        hist_m = hist_df.melt(id_vars="bin_min", value_vars=["crash_share_pct", "placebo_share_pct"], var_name="Window", value_name="Share (%)")
        fig_hist = px.bar(hist_m, x="bin_min", y="Share (%)", color="Window", barmode="group", title="Onset Timing Histogram (Unrestricted Rule)")
        fig_hist.update_layout(xaxis_tickangle=-25)
        st.plotly_chart(fig_hist, use_container_width=True)
        st.caption("Crash-window impacts cluster in the first 0–30 minutes after the reported collision.")

    dr = rep["dose_response"]
    dr_rows = []
    for k, label in [("injury", "Injury"), ("non_injury", "Non-Injury"), ("high_confidence", "High Match Confidence"), ("medium_confidence", "Medium Match Confidence")]:
        item = dr[k]
        dr_rows.append(
            {
                "Subgroup": label,
                "lift_pp": item["lift_pp"],
                "err_plus": item["lift_ci_95_pp"][1] - item["lift_pp"],
                "err_minus": item["lift_pp"] - item["lift_ci_95_pp"][0],
            }
        )
    fig_dr = px.bar(pd.DataFrame(dr_rows), x="Subgroup", y="lift_pp", error_y="err_plus", error_y_minus="err_minus", title="Dose-Response Subgroups (Paired Placebos, 95% CI)")
    st.plotly_chart(fig_dr, use_container_width=True)

    # Crash Drill-down
    st.divider()
    st.subheader("Crash Event Drill-Down (-60 to +120 min)")
    imp_df = _load_impact_rows()
    top10 = rep.get("top_10_disruptive_crashes", [])
    if imp_df.empty or not top10:
        st.info("No crash impact rows available for drill-down.")
        return

    top_labels = [f"{t['crash_datetime_local']} | {t['streets']} ({t['link_name']}) — {t['peak_drop_pct']}% drop" for t in top10]
    sel_idx = st.selectbox("Pick a top disruptive crash", range(len(top_labels)), format_func=lambda i: top_labels[i])
    search_id = st.text_input("Or enter a specific collision_id (optional)", value="")

    if search_id.strip():
        hit = imp_df[imp_df["collision_id"].astype(str) == search_id.strip()]
        if hit.empty:
            st.warning(f"collision_id `{search_id}` not found in `incident_impacts`.")
            return
        row = hit.iloc[0]
    else:
        t_sel = top10[sel_idx]
        hit = imp_df[(imp_df["collision_id"].astype(str) == str(t_sel["collision_id"])) & (imp_df["link_id"].astype(str) == str(t_sel["link_id"]))]
        if hit.empty:
            st.warning("Selected crash row not found.")
            return
        row = hit.iloc[0]

    crash_ts = pd.Timestamp(row["crash_datetime_local"])
    obs = _load_link_obs(str(row["link_id"]))
    win = obs[(obs["data_as_of_local"] >= crash_ts - pd.Timedelta(minutes=60)) & (obs["data_as_of_local"] <= crash_ts + pd.Timedelta(minutes=120))].copy()
    win["rel_min"] = (win["data_as_of_local"] - crash_ts).dt.total_seconds() / 60.0

    # Compute placebo median curve across +/- 8 weeks on the same link
    plac_frames = []
    for wk in range(-8, 9):
        if wk == 0:
            continue
        p_ts = crash_ts + pd.Timedelta(weeks=wk)
        pw = obs[(obs["data_as_of_local"] >= p_ts - pd.Timedelta(minutes=60)) & (obs["data_as_of_local"] <= p_ts + pd.Timedelta(minutes=120))].copy()
        if not pw.empty:
            pw["rel_min"] = ((pw["data_as_of_local"] - p_ts).dt.total_seconds() / 60.0).round(0)
            plac_frames.append(pw[["rel_min", "speed_ratio"]])
    plac_med = pd.concat(plac_frames, ignore_index=True).groupby("rel_min", as_index=False)["speed_ratio"].median() if plac_frames else pd.DataFrame()

    pre_med = float(row["pre_median_ratio"]) if pd.notna(row["pre_median_ratio"]) else 1.0
    thresh = min(0.80, pre_med - 0.15)

    d_col1, d_col2 = st.columns([2, 1])
    with d_col1:
        fig_dd = go.Figure()
        fig_dd.add_trace(go.Scatter(x=win["rel_min"], y=win["speed_ratio"], name="Crash Window Speed Ratio", line=dict(color="#e74c3c", width=2.2)))
        if not plac_med.empty:
            fig_dd.add_trace(go.Scatter(x=plac_med["rel_min"], y=plac_med["speed_ratio"], name="Placebo Median Ratio", line=dict(color="#2ecc71", dash="dash")))
        fig_dd.add_vline(x=0, line_dash="solid", line_color="#34495e", annotation_text="Crash time")
        fig_dd.add_hline(y=thresh, line_dash="dot", line_color="#e67e22", annotation_text=f"Threshold ({thresh:.2f})")
        fig_dd.update_layout(title=f"Speed Ratio Around Crash {row['collision_id']}", xaxis_title="Minutes from crash", yaxis_title="speed / baseline", height=360)
        st.plotly_chart(fig_dd, use_container_width=True)

    with d_col2:
        dim_df, _ = load_dim_links_pinned(get_project_root())
        seg = dim_df[dim_df["link_id"] == str(row["link_id"])]
        pts = [[float(pt["lon"]), float(pt["lat"])] for pt in list(seg.iloc[0]["points"])] if not seg.empty else []
        c_lat, c_lon = _load_crash_coords(str(row["collision_id"]))
        layers = []
        if len(pts) >= 2:
            layers.append(pdk.Layer("PathLayer", data=[{"path": pts}], get_path="path", get_color=[52, 152, 219, 220], width_min_pixels=4))
        if c_lat is not None and c_lon is not None:
            layers.append(pdk.Layer("ScatterplotLayer", data=[{"lon": c_lon, "lat": c_lat}], get_position=["lon", "lat"], get_fill_color=[231, 76, 60, 240], get_radius=90))
        view_lat = c_lat if c_lat is not None else (float(seg.iloc[0]["centroid_lat"]) if not seg.empty else 40.73)
        view_lon = c_lon if c_lon is not None else (float(seg.iloc[0]["centroid_lon"]) if not seg.empty else -73.94)
        st.pydeck_chart(
            pdk.Deck(
                layers=layers,
                initial_view_state=pdk.ViewState(latitude=view_lat, longitude=view_lon, zoom=13),
                map_style=CARTO_POSITRON_STYLE,
            ),
            use_container_width=True,
        )


if __name__ == "__main__":
    main()
