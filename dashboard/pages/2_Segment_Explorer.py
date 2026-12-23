"""Segment Explorer page — time series, heatmap, coverage, and crash impacts."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from urbanflow_dash.data import (
    delta_path,
    delta_table_exists,
    get_project_root,
    load_dim_links_pinned,
    read_delta_table,
)
from urbanflow_dash.theme import CONDITION_HEX, CONDITION_ORDER

st.set_page_config(page_title="Segment Explorer — UrbanFlow", page_icon="📈", layout="wide")


@st.cache_data(ttl=300)
def _load_segments() -> pd.DataFrame:
    df, _ = load_dim_links_pinned(get_project_root())
    return df[["link_id", "link_name", "borough"]].sort_values("link_name")


@st.cache_data(ttl=300)
def _load_segment_series(link_id: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    root = get_project_root()
    noncausal_path = delta_path(root, "gold", "observation_congestion")
    causal_path = delta_path(root, "gold", "live", "observation_scores_causal")
    impacts_path = delta_path(root, "gold", "incident_impacts")

    nc_df = (
        read_delta_table(
            noncausal_path,
            columns=[
                "data_as_of_local",
                "local_date",
                "day_of_week",
                "hour_of_day",
                "speed_mph",
                "baseline_speed_mph",
                "speed_reduction_pct",
                "traffic_condition",
            ],
            filters=[("link_id", "=", link_id)],
        )
        if delta_table_exists(noncausal_path)
        else pd.DataFrame()
    )
    c_df = (
        read_delta_table(
            causal_path,
            columns=["data_as_of_local", "baseline_speed_mph"],
            filters=[("link_id", "=", link_id)],
        )
        if delta_table_exists(causal_path)
        else pd.DataFrame()
    )
    imp_df = (
        read_delta_table(
            impacts_path,
            columns=[
                "collision_id",
                "crash_datetime_local",
                "on_street_name",
                "impact_detected_primary",
                "peak_drop_pct",
                "recovery_min_primary",
                "avg_extra_travel_seconds",
            ],
            filters=[("link_id", "=", link_id)],
        )
        if delta_table_exists(impacts_path)
        else pd.DataFrame()
    )
    return nc_df, c_df, imp_df


def main() -> None:
    st.title("Segment Explorer")
    try:
        segs = _load_segments()
    except Exception as exc:
        st.error(f"Could not load segments: {exc}")
        return

    labels = [f"{r['link_name']} ({r['borough']}, {r['link_id']})" for _, r in segs.iterrows()]
    choice = st.selectbox("Select road segment", labels, index=0)
    sel_link_id = segs.iloc[labels.index(choice)]["link_id"]

    nc_df, c_df, imp_df = _load_segment_series(sel_link_id)
    if nc_df.empty:
        st.info("No observations available for this segment.")
        return

    nc_df["data_as_of_local"] = pd.to_datetime(nc_df["data_as_of_local"])
    min_d = nc_df["data_as_of_local"].min().date()
    max_d = nc_df["data_as_of_local"].max().date()
    default_start = max(min_d, date(2026, 11, 1))
    default_end = min(max_d, date(2026, 11, 7))
    d_range = st.date_input("Date range for speed vs baseline", value=(default_start, default_end), min_value=min_d, max_value=max_d)

    if isinstance(d_range, tuple) and len(d_range) == 2:
        s_dt, e_dt = pd.Timestamp(d_range[0]), pd.Timestamp(d_range[1]) + pd.Timedelta(days=1)
        win_nc = nc_df[(nc_df["data_as_of_local"] >= s_dt) & (nc_df["data_as_of_local"] < e_dt)].sort_values("data_as_of_local")
    else:
        win_nc = nc_df.sort_values("data_as_of_local")

    fig_ts = go.Figure()
    fig_ts.add_trace(go.Scatter(x=win_nc["data_as_of_local"], y=win_nc["speed_mph"], name="Observed Speed (mph)", line=dict(color="#1f77b4", width=1.6)))
    fig_ts.add_trace(go.Scatter(x=win_nc["data_as_of_local"], y=win_nc["baseline_speed_mph"], name="Non-Causal Baseline (mph)", line=dict(color="#2ecc71", dash="dash")))
    if not c_df.empty:
        c_df["data_as_of_local"] = pd.to_datetime(c_df["data_as_of_local"])
        if isinstance(d_range, tuple) and len(d_range) == 2:
            win_c = c_df[(c_df["data_as_of_local"] >= s_dt) & (c_df["data_as_of_local"] < e_dt)].sort_values("data_as_of_local")
        else:
            win_c = c_df.sort_values("data_as_of_local")
        fig_ts.add_trace(go.Scatter(x=win_c["data_as_of_local"], y=win_c["baseline_speed_mph"], name="Causal Baseline (mph)", line=dict(color="#e67e22", dash="dot")))
    fig_ts.update_layout(title="Observed Speed vs Non-Causal & Causal Baselines", yaxis_title="mph", height=360)
    st.plotly_chart(fig_ts, use_container_width=True)
    st.caption("5-minute segment speeds compared against historical non-causal baselines and strictly past causal baselines.")

    col1, col2 = st.columns(2)
    with col1:
        hm = nc_df.groupby(["day_of_week", "hour_of_day"], as_index=False)["speed_reduction_pct"].median()
        day_names = {0: "Mon", 1: "Tue", 2: "Wed", 3: "Thu", 4: "Fri", 5: "Sat", 6: "Sun"}
        hm["day"] = hm["day_of_week"].map(day_names)
        piv = hm.pivot(index="day", columns="hour_of_day", values="speed_reduction_pct").reindex(["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"])
        fig_hm = px.imshow(piv, color_continuous_scale="YlOrRd", labels=dict(x="Hour of Day", y="Weekday", color="Median Reduction %"), title="Weekday × Hour Congestion Heatmap")
        st.plotly_chart(fig_hm, use_container_width=True)
        st.caption("Median speed reduction (%) across all available weeks for this segment.")

    with col2:
        cond_counts = nc_df["traffic_condition"].value_counts().reindex(CONDITION_ORDER, fill_value=0).reset_index()
        cond_counts.columns = ["traffic_condition", "count"]
        cond_counts = cond_counts[cond_counts["count"] > 0]
        fig_cond = px.bar(cond_counts, x="traffic_condition", y="count", color="traffic_condition", color_discrete_map=CONDITION_HEX, title="Traffic Condition Breakdown")
        fig_cond.update_layout(showlegend=False)
        st.plotly_chart(fig_cond, use_container_width=True)
        st.caption("Observation counts by congestion tier.")

    # Daily coverage chart (Oct 12 outage visible)
    cov = nc_df.groupby("local_date", as_index=False).size().rename(columns={"size": "observations"})
    cov["local_date"] = pd.to_datetime(cov["local_date"])
    fig_cov = px.bar(cov, x="local_date", y="observations", title="Daily Observation Coverage (288 expected/day; 2026-10-12 outage visible)")
    st.plotly_chart(fig_cov, use_container_width=True)

    st.subheader("Matched Crash Impacts on This Segment")
    if imp_df.empty:
        st.info("No analysed crash impacts on this segment in the pinned Sep–Nov 2026 dataset.")
    else:
        st.dataframe(imp_df.sort_values("crash_datetime_local", ascending=False), use_container_width=True)


if __name__ == "__main__":
    main()
