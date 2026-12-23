"""Data Quality & Pipeline Health page."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from urbanflow_dash.data import (
    delta_path,
    delta_table_exists,
    get_project_root,
    list_airflow_runs,
    load_json_report,
    read_delta_table,
)

st.set_page_config(page_title="Data Quality & Pipeline — UrbanFlow", page_icon="🛡️", layout="wide")


@st.cache_data(ttl=300)
def _load_dq_data() -> dict:
    root = get_project_root()
    q_path = delta_path(root, "silver", "quarantine")
    t_reasons: dict[str, int] = {}
    if delta_table_exists(q_path):
        q_df = read_delta_table(q_path, columns=["rejection_reasons"])
        for val in q_df["rejection_reasons"].dropna():
            for r in str(val).split("|"):
                if r:
                    t_reasons[r] = t_reasons.get(r, 0) + 1

    crash_rep = load_json_report(delta_path(root, "silver", "_reports", "crash_quality_report.json"))
    c_reasons = crash_rep.get("rejection_reason_counts", {})

    obs_path = delta_path(root, "gold", "observation_congestion")
    cov_df = pd.DataFrame()
    if delta_table_exists(obs_path):
        obs_df = read_delta_table(obs_path, columns=["link_id", "local_date"])
        cov_df = obs_df.groupby(["link_id", "local_date"], as_index=False).size().rename(columns={"size": "rows"})

    sf_path = delta_path(root, "gold", "live", "source_freshness")
    sf_df = read_delta_table(sf_path) if delta_table_exists(sf_path) else pd.DataFrame()

    runs = list_airflow_runs(root, limit=6)
    return {"t_reasons": t_reasons, "c_reasons": c_reasons, "cov_df": cov_df, "sf_df": sf_df, "runs": runs}


def main() -> None:
    st.title("Data Quality & Pipeline Health")
    try:
        dq = _load_dq_data()
    except Exception as exc:
        st.error(f"Could not load data quality metrics: {exc}")
        return

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Traffic Silver Quarantine Reasons")
        if dq["t_reasons"]:
            df_tr = pd.DataFrame([{"reason": k, "count": v} for k, v in sorted(dq["t_reasons"].items(), key=lambda x: -x[1])])
            st.plotly_chart(px.bar(df_tr, x="reason", y="count", title="Traffic Quarantine Breakdown"), use_container_width=True)
        else:
            st.info("No traffic quarantine data.")

    with c2:
        st.subheader("Crash Silver Quarantine Reasons")
        if dq["c_reasons"]:
            df_cr = pd.DataFrame([{"reason": k, "count": v} for k, v in sorted(dq["c_reasons"].items(), key=lambda x: -x[1])])
            st.plotly_chart(px.bar(df_cr, x="reason", y="count", title="Crash Quarantine Breakdown"), use_container_width=True)
        else:
            st.info("No crash quarantine data.")

    st.subheader("Segment × Day Coverage Heatmap")
    if not dq["cov_df"].empty:
        piv = dq["cov_df"].pivot(index="link_id", columns="local_date", values="rows").fillna(0)
        fig_hm = px.imshow(piv, color_continuous_scale="Blues", aspect="auto", title="Accepted Observations per Link × Day (2026-10-12 Outage Visible)")
        st.plotly_chart(fig_hm, use_container_width=True)
        st.caption("Expected 288 observations/day (300 on DST fall-back 2026-11-01). The full-day 2026-10-12 outage appears as a vertical gap.")

    st.subheader("Latest Quality Gates & Airflow Run Summaries (`data/_runs/`)")
    runs = dq["runs"]
    if runs:
        sel_run = st.selectbox("Select run_id", [r["run_id"] for r in runs])
        run_obj = next(r for r in runs if r["run_id"] == sel_run)
        rows = []
        for task_name, payload in run_obj["tasks"].items():
            rows.append(
                {
                    "task": task_name,
                    "passed": payload.get("passed", payload.get("status", "ok")),
                    "summary": payload.get("summary", payload.get("mode", "")),
                    "warnings": "; ".join(payload.get("warnings", [])) if payload.get("warnings") else "",
                }
            )
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    else:
        st.info("No run status files found under `data/_runs/`.")

    st.subheader("Source Freshness History")
    if not dq["sf_df"].empty:
        st.dataframe(dq["sf_df"].sort_values("checked_at_utc", ascending=False).head(30), use_container_width=True, hide_index=True)
    else:
        st.info("No `source_freshness` records yet.")


if __name__ == "__main__":
    main()
