"""Road Explorer — driver-friendly congestion patterns, best time to drive, and crash history."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from urbanflow_dash.data import (
    compute_road_headline_and_best_hours,
    delta_path,
    delta_table_exists,
    friendly_road_name,
    get_project_root,
    load_dim_links_pinned,
    read_delta_table,
    search_segments,
)
from urbanflow_dash.theme import (
    ACCENT_HEX,
    CONDITION_HEX,
    CONDITION_LABELS,
    CONDITION_ORDER,
    CRASH_COLOR_HEX,
    apply_plotly_theme,
    inject_global_css,
    render_sidebar_chrome,
)


@st.cache_data(ttl=300, show_spinner=False)
def _load_segments() -> pd.DataFrame:
    df, _ = load_dim_links_pinned(get_project_root())
    out = df[["link_id", "link_name", "borough"]].copy()
    out["friendly_name"] = [friendly_road_name(ln, b) for ln, b in zip(out["link_name"], out["borough"])]
    return out.sort_values("friendly_name").reset_index(drop=True)


@st.cache_data(ttl=300, show_spinner=False)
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
    inject_global_css()
    render_sidebar_chrome()

    st.title("Road Explorer")
    st.markdown("Look up any NYC expressway corridor to see when it slows down and the best hours to drive.")
    st.caption("Corridor analytics reflect the snapshot through 11 Dec 2026.")

    try:
        with st.spinner("Loading road corridors…"):
            segs = _load_segments()
    except Exception as exc:
        st.error(f"Could not load road segments: {exc}")
        return

    s1, s2 = st.columns([1.2, 2.0])
    query = s1.text_input("Search roads (e.g. Bruckner, BQE, Van Wyck, FDR)", value="")
    filtered_segs = search_segments(segs, query)
    if filtered_segs.empty:
        st.info("No matching roads found; showing all 84 corridors.")
        filtered_segs = segs

    labels = filtered_segs["friendly_name"].tolist()
    choice = s2.selectbox("Select corridor", labels, index=0)
    sel_row = filtered_segs.iloc[labels.index(choice)]
    sel_link_id = str(sel_row["link_id"])

    with st.spinner("Loading road readings…"):
        nc_df, c_df, imp_df = _load_segment_series(sel_link_id)

    if nc_df.empty:
        st.info("No readings available for this corridor.")
        return

    nc_df["data_as_of_local"] = pd.to_datetime(nc_df["data_as_of_local"])
    day_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    sel_day = st.selectbox("Weekday for 'Best time to drive'", day_names, index=4)
    headline, best_df = compute_road_headline_and_best_hours(nc_df, day_names.index(sel_day))

    st.info(f"**{sel_row['friendly_name']}:** {headline}")

    # Best time to drive: force chronological 0..23 order
    ordered_hours = best_df.sort_values("hour_of_day")["hour_label"].tolist()
    fig_best = px.bar(
        best_df,
        x="hour_label",
        y="display_pct",
        color="status",
        color_discrete_map={"best": CONDITION_HEX["normal"], "worst": CRASH_COLOR_HEX, "typical": ACCENT_HEX},
        category_orders={"hour_label": ordered_hours},
        custom_data=["congested_pct", "obs_count"],
        labels={"hour_label": "Hour of day", "display_pct": "% congested"},
        title=f"Best time to drive on {sel_day}s (7 am–8 pm best & worst highlighted)",
    )
    fig_best.update_traces(
        hovertemplate="Hour: %{x}<br>Congested: %{customdata[0]:.1f}%<br>Readings: %{customdata[1]}<extra></extra>"
    )
    apply_plotly_theme(fig_best, height=320)
    fig_best.update_xaxes(type="category", categoryorder="array", categoryarray=ordered_hours)
    st.plotly_chart(fig_best, use_container_width=True)
    st.caption("Green marks the smoothest daytime hour (7 am–8 pm); red marks the most congested daytime hour.")

    # Speed vs Normal baseline (1 dashed line by default; past-only toggle)
    min_d = nc_df["data_as_of_local"].min().date()
    max_d = nc_df["data_as_of_local"].max().date()
    c_date, c_tog = st.columns([2.0, 1.0])
    d_range = c_date.date_input("Date range for speed vs normal", value=(max(min_d, date(2026, 11, 1)), min(max_d, date(2026, 11, 7))), min_value=min_d, max_value=max_d)
    show_causal = c_tog.checkbox("Show past-only baseline", value=False)

    if isinstance(d_range, tuple) and len(d_range) == 2:
        s_dt = pd.Timestamp(d_range[0])
        e_dt = pd.Timestamp(d_range[1]) + pd.Timedelta(days=1)
        win_nc = nc_df[(nc_df["data_as_of_local"] >= s_dt) & (nc_df["data_as_of_local"] < e_dt)].sort_values("data_as_of_local")
    else:
        win_nc = nc_df.sort_values("data_as_of_local")

    fig_ts = go.Figure()
    fig_ts.add_trace(go.Scatter(x=win_nc["data_as_of_local"], y=win_nc["speed_mph"], name="Observed speed", line=dict(color=ACCENT_HEX, width=1.8)))
    fig_ts.add_trace(go.Scatter(x=win_nc["data_as_of_local"], y=win_nc["baseline_speed_mph"], name="Normal speed", line=dict(color=CONDITION_HEX["normal"], dash="dash")))
    if show_causal and not c_df.empty:
        c_df["data_as_of_local"] = pd.to_datetime(c_df["data_as_of_local"])
        win_c = c_df[(c_df["data_as_of_local"] >= s_dt) & (c_df["data_as_of_local"] < e_dt)].sort_values("data_as_of_local") if isinstance(d_range, tuple) and len(d_range) == 2 else c_df.sort_values("data_as_of_local")
        fig_ts.add_trace(go.Scatter(x=win_c["data_as_of_local"], y=win_c["baseline_speed_mph"], name="Past-only normal speed", line=dict(color="#f97316", dash="dot")))
    fig_ts.update_layout(title="Observed speed vs normal expectations", yaxis_title="Speed (mph)")
    apply_plotly_theme(fig_ts, height=340)
    st.plotly_chart(fig_ts, use_container_width=True)
    st.caption("Dips below the dashed line are slowdowns.")

    # 100% stacked bar for condition breakdown
    total_n = len(nc_df)
    cond_counts = nc_df["traffic_condition"].value_counts().reindex(CONDITION_ORDER[:4], fill_value=0)
    pct_parts = [f"{CONDITION_LABELS[k]} {cond_counts[k] / total_n * 100:.0f}%" for k in CONDITION_ORDER[:4] if cond_counts[k] > 0]
    fig_stack = go.Figure()
    for k in CONDITION_ORDER[:4]:
        pct = cond_counts[k] / total_n * 100.0
        if pct > 0:
            fig_stack.add_trace(
                go.Bar(
                    y=["Conditions"],
                    x=[pct],
                    name=CONDITION_LABELS[k],
                    orientation="h",
                    marker_color=CONDITION_HEX[k],
                    hovertemplate=f"{CONDITION_LABELS[k]}: {pct:.1f}% ({cond_counts[k]:,} readings)<extra></extra>",
                )
            )
    fig_stack.update_layout(
        title="Overall condition split",
        barmode="stack",
        xaxis=dict(range=[0, 100], title="Share (%)"),
        yaxis=dict(showticklabels=False),
    )
    apply_plotly_theme(fig_stack, height=160)
    st.plotly_chart(fig_stack, use_container_width=True)
    st.caption(" · ".join(pct_parts))

    # Weekday x hour heatmap + daily coverage
    col1, col2 = st.columns(2)
    with col1:
        nc_df["is_congested"] = nc_df["traffic_condition"].isin(["moderate", "heavy", "severe"]).astype(float)
        hm = nc_df.groupby(["day_of_week", "hour_of_day"], as_index=False).agg(
            congested_pct=("is_congested", lambda s: round(s.mean() * 100.0, 1)),
            obs_count=("is_congested", "count"),
        )
        short_days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
        hm["day"] = hm["day_of_week"].map(lambda i: short_days[int(i)])
        piv_pct = hm.pivot(index="day", columns="hour_of_day", values="congested_pct").reindex(short_days).fillna(0.0)
        piv_cnt = hm.pivot(index="day", columns="hour_of_day", values="obs_count").reindex(short_days).fillna(0).astype(int)

        fig_hm = go.Figure(
            data=go.Heatmap(
                z=piv_pct.values,
                x=[str(h) for h in piv_pct.columns],
                y=piv_pct.index.tolist(),
                customdata=piv_cnt.values,
                colorscale="YlOrRd",
                zauto=False,
                zmin=0,
                zmax=100,
                colorbar=dict(title="Congested %"),
                hovertemplate="Weekday: %{y}<br>Hour: %{x}:00<br>Moderate or worse: %{z:.1f}%<br>Readings: %{customdata}<extra></extra>",
            )
        )
        fig_hm.update_layout(title="Rush hours stand out clearly across weekdays", xaxis_title="Hour of day", yaxis_title="Weekday")
        apply_plotly_theme(fig_hm, height=340)
        st.plotly_chart(fig_hm, use_container_width=True)
        st.caption("Share of 5-minute readings that are moderate, heavy, or severe congestion.")

    with col2:
        cov = nc_df.groupby("local_date", as_index=False).size().rename(columns={"size": "Readings"})
        cov["Date"] = pd.to_datetime(cov["local_date"])
        fig_cov = px.bar(cov, x="Date", y="Readings", color_discrete_sequence=[ACCENT_HEX], title="Daily sensor coverage drops to zero on 12 Oct")
        apply_plotly_theme(fig_cov, height=340)
        st.plotly_chart(fig_cov, use_container_width=True)
        st.caption("288 readings/day is full 5-minute coverage (300 on 1 Nov DST fallback).")

    st.subheader("Crashes analysed on this corridor")
    if imp_df.empty:
        st.info("No analysed crashes on this corridor in Sep–Nov 2026.")
    else:
        show_imp = imp_df.sort_values("crash_datetime_local", ascending=False).copy()
        show_imp["Crash time"] = pd.to_datetime(show_imp["crash_datetime_local"]).dt.strftime("%d %b, %H:%M ET")
        show_imp["Street"] = show_imp["on_street_name"].fillna("—").astype(str).str.title()
        show_imp["Slowdown?"] = show_imp["impact_detected_primary"].apply(
            lambda b: "—" if pd.isna(b) else ("Yes" if bool(b) else "No")
        )
        show_imp["Peak drop (%)"] = show_imp["peak_drop_pct"].apply(
            lambda v: "—" if pd.isna(v) else ("No drop" if float(v) <= 0 else f"{float(v):.1f}%")
        )
        show_imp["Recovery (min)"] = [
            f"{float(rec):.0f}" if (pd.notna(det) and bool(det) and pd.notna(rec)) else "—"
            for det, rec in zip(show_imp["impact_detected_primary"], show_imp["recovery_min_primary"])
        ]
        show_imp["Extra travel (s)"] = show_imp["avg_extra_travel_seconds"].apply(lambda v: f"{v:.0f}" if pd.notna(v) else "—")

        cols_out = ["Crash time", "Street", "Slowdown?", "Peak drop (%)", "Recovery (min)", "Extra travel (s)"]
        styled = show_imp[cols_out].style.apply(
            lambda r: ["background-color: rgba(239, 68, 68, 0.14)" if r["Slowdown?"] == "Yes" else "" for _ in r],
            axis=1,
        )
        st.dataframe(styled, use_container_width=True, hide_index=True)
        st.caption(
            "A large peak drop is only classified as a 'Slowdown' if speeds stay depressed for 15+ minutes "
            "(3 consecutive readings) and start within -10 to +30 minutes of the crash."
        )

    with st.expander("Technical details", expanded=False):
        st.caption(f"Segment ID `{sel_link_id}` · raw name `{sel_row['link_name']}` · non-causal rows={len(nc_df):,} · causal rows={len(c_df):,}.")


if __name__ == "__main__":
    main()
