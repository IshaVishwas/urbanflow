"""Pipeline Health — data quality, quarantine, coverage insights, and run checks."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from urbanflow_dash.data import (
    build_coverage_matrix,
    count_delta_rows,
    delta_path,
    delta_table_exists,
    friendly_traffic_reason,
    get_project_root,
    list_airflow_runs,
    load_crash_quarantine_unique,
    load_json_report,
    load_last_alert,
    read_delta_table,
    summarize_coverage_onset,
)
from urbanflow_dash.theme import (
    ACCENT_HEX,
    CRASH_COLOR_HEX,
    apply_plotly_theme,
    inject_global_css,
    render_sidebar_chrome,
)

_ET = ZoneInfo("America/New_York")

_TASK_LABELS = {
    "ingest_traffic": "Traffic download",
    "ingest_crashes": "Crash download",
    "silver_gold_traffic": "Traffic cleaning & scoring",
    "gate_silver_traffic": "Traffic cleaning checks",
    "gate_gold_traffic": "Traffic baseline checks",
    "gate_crashes": "Crash cleaning checks",
    "gate_dim_links": "Road map checks",
    "gate_crash_match": "Crash-to-road matching",
    "gate_incident_impact": "Crash impact checks",
}


def _fmt_run_label(run_id: str) -> str:
    # e.g. manual__2026-12-23T13_29_01.816881_00_00 or scheduled__2026-12-23T16_30_00_00_00
    parts = run_id.split("__", 1)
    kind = parts[0] if len(parts) == 2 else "run"
    raw_ts = parts[1] if len(parts) == 2 else run_id
    try:
        iso_part = raw_ts.split(".")[0].replace("_00_00", "").replace("_", ":")
        dt = datetime.fromisoformat(iso_part).replace(tzinfo=timezone.utc).astimezone(_ET)
        return f"{dt.strftime('%d %b %Y, %H:%M ET')} ({kind})"
    except Exception:
        return run_id


def _fmt_short_date(ts_str: str) -> str:
    try:
        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00")).astimezone(_ET)
        return dt.strftime("%d %b ET")
    except Exception:
        return ""


def _friendly_gate_note(task_name: str, payload: dict) -> str:
    warn_list = payload.get("warnings") or []
    if task_name == "gate_crashes" and warn_list:
        pct = payload.get("warning_details", {}).get("identical_republish_share")
        if pct is not None:
            return f"{pct * 100:.0f}% of crash records were re-published copies — expected and de-duplicated"
    if task_name == "gate_silver_traffic" and warn_list:
        dups = payload.get("warning_details", {}).get("duplicate_socrata_row_id_by_source", {})
        if "reconcile" in dups:
            return f"All {dups['reconcile']:,} downloaded rows were already stored — normal during the daily re-check"
        return "Some downloaded records were already stored — de-duplicated automatically"
    if payload.get("reason"):
        return str(payload["reason"])
    if warn_list:
        return "; ".join(str(w) for w in warn_list)
    if "new_rows" in payload:
        return f"{payload.get('new_rows', 0):,} new rows downloaded"
    if "new_bronze_rows" in payload:
        return f"{payload.get('new_bronze_rows', 0):,} new rows processed"
    return "All checks within expected bounds"


@st.cache_data(ttl=3600, show_spinner=False)
def _load_coverage_matrix() -> tuple[pd.DataFrame, str]:
    cov_piv = build_coverage_matrix(get_project_root())
    return cov_piv, summarize_coverage_onset(cov_piv)


@st.cache_data(ttl=300, show_spinner=False)
def _load_dq_data() -> dict:
    root = get_project_root()
    accepted_n = count_delta_rows(delta_path(root, "silver", "traffic_speeds"))
    q_path = delta_path(root, "silver", "quarantine")
    t_reasons: dict[str, int] = {}
    quarantined_n = 0
    if delta_table_exists(q_path):
        q_df = read_delta_table(q_path, columns=["rejection_reasons"])
        quarantined_n = len(q_df)
        for val, cnt in q_df["rejection_reasons"].dropna().value_counts().items():
            for r in str(val).split("|"):
                if r:
                    lbl = friendly_traffic_reason(r)
                    t_reasons[lbl] = t_reasons.get(lbl, 0) + int(cnt)

    crash_q = load_crash_quarantine_unique(root)
    fresh_rep = load_json_report(delta_path(root, "gold", "live", "_reports", "current_congestion_report.json"))

    sf_path = delta_path(root, "gold", "live", "source_freshness")
    sf_df = read_delta_table(sf_path) if delta_table_exists(sf_path) else pd.DataFrame()
    runs = list_airflow_runs(root, limit=25)
    last_alert = load_last_alert(root)

    return {
        "accepted_n": accepted_n,
        "quarantined_n": quarantined_n,
        "t_reasons": t_reasons,
        "crash_q": crash_q,
        "fresh_rep": fresh_rep,
        "sf_df": sf_df,
        "runs": runs,
        "last_alert": last_alert,
    }


def main() -> None:
    inject_global_css()
    with st.spinner("Loading pipeline checks…"):
        dq = _load_dq_data()
        cov_piv, cov_insight = _load_coverage_matrix()

    fresh_rep = dq["fresh_rep"]
    sources = fresh_rep.get("source_freshness", [])
    is_stale = any(s.get("status") != "fresh" for s in sources) if sources else True
    render_sidebar_chrome()

    st.title("Pipeline Health & Data Quality")
    st.markdown("Automated quality checks verify every batch, set aside bad sensor readings, and track feed freshness.")
    st.caption("Pipeline quality checks and coverage metrics reflect the snapshot through 11 Dec 2026.")

    runs = dq["runs"]
    pipe_runs = [r for r in runs if r["has_gates"]]
    live_runs = [r for r in runs if r["run_kind"] == "urbanflow_live"]
    latest_pipe = pipe_runs[0] if pipe_runs else None
    latest_live = live_runs[0] if live_runs else None
    all_gates_ok = (
        all(v.get("passed", True) for k, v in latest_pipe["tasks"].items() if k.startswith("gate_"))
        if latest_pipe
        else False
    )
    run_when = _fmt_run_label(latest_pipe["run_id"]) if latest_pipe else "—"
    live_when = _fmt_run_label(latest_live["run_id"]) if latest_live else "—"
    total_obs = dq["accepted_n"] + dq["quarantined_n"]
    acc_pct = (dq["accepted_n"] / total_obs * 100.0) if total_obs else 0.0

    last_alert = dq["last_alert"]
    alert_date = _fmt_short_date(str(last_alert.get("timestamp", "")))
    if last_alert.get("type") == "freshness":
        src_name = "Traffic" if last_alert.get("source") == "traffic" else "Crash"
        alert_headline = f"{src_name} feed became stale · {alert_date}" if alert_date else f"{src_name} feed became stale"
    elif last_alert.get("gate_reason"):
        alert_headline = f"Quality check warning · {alert_date}" if alert_date else "Quality check warning"
    else:
        alert_headline = "No active alerts"

    s1, s2 = st.columns(2)
    with s1:
        st.metric("Last full pipeline run (batch)", "All checks passed" if all_gates_ok else "Attention needed")
        st.caption(f"{run_when} · last live check: {live_when}")
    with s2:
        st.metric("Feed freshness", "Traffic paused since 11 Dec" if is_stale else "Live feeds healthy")
        st.caption("Traffic & crash feeds monitored every 30 min · NYPD crash reports normally arrive 2–3 days late")

    s3, s4 = st.columns(2)
    with s3:
        st.metric("Readings accepted (through 11 Dec)", f"{acc_pct:.1f}%")
        st.caption(f"{dq['accepted_n']:,} valid · {dq['quarantined_n']:,} quarantined · through 11 Dec")
    with s4:
        st.metric("Last alert", alert_headline)
        st.caption("Only emitted when feed status changes or a check fails")

    st.divider()

    c1, c2 = st.columns(2)
    with c1:
        if dq["t_reasons"]:
            df_tr = pd.DataFrame([{"Reason": k, "Rows": v} for k, v in sorted(dq["t_reasons"].items(), key=lambda x: -x[1])])
            fig_tr = px.bar(df_tr, x="Reason", y="Rows", color_discrete_sequence=[ACCENT_HEX], title="Most rejected traffic readings come from sensors reporting an error status")
            apply_plotly_theme(fig_tr, height=340)
            st.plotly_chart(fig_tr, use_container_width=True)
            st.caption("Multi-label counts: a single rejected reading can trigger more than one rule.")

    with c2:
        cq = dq["crash_q"]
        if cq and cq.get("unique_reasons"):
            df_cr = pd.DataFrame(
                [
                    {
                        "Reason": k,
                        "Unique crashes": v,
                        "Row copies": cq["copy_reasons"].get(k, v),
                    }
                    for k, v in sorted(cq["unique_reasons"].items(), key=lambda x: -x[1])
                ]
            )
            fig_cr = px.bar(
                df_cr,
                x="Reason",
                y="Unique crashes",
                custom_data=["Row copies"],
                color_discrete_sequence=[CRASH_COLOR_HEX],
                title="Rejected crashes are mostly missing/zero coordinates or re-published copies",
            )
            fig_cr.update_traces(hovertemplate="Reason: %{x}<br>Unique crashes: %{y:,}<br>Row copies: %{customdata[0]:,}<extra></extra>")
            apply_plotly_theme(fig_cr, height=340)
            st.plotly_chart(fig_cr, use_container_width=True)
            st.caption(
                f"Counts show unique crashes since {cq['analysis_start']} (hover for row copies; "
                f"{cq['out_of_analysis_window']:,} older pre-window crashes excluded separately)."
            )

    st.subheader("Daily sensor coverage across all 84 corridors")
    if not cov_piv.empty:
        st.info(cov_insight)
        # 3-level categorical matrix: 0 = No data, 1 = Partial (<250), 2 = Full day (>=250)
        cat_vals = cov_piv.map(lambda v: 0 if v == 0 else (1 if v < 250 else 2))
        fig_hm = go.Figure(
            data=go.Heatmap(
                z=cat_vals.values,
                x=[str(c) for c in cov_piv.columns],
                y=cov_piv.index.tolist(),
                customdata=cov_piv.values,
                colorscale=[
                    [0.0, "#475569"],
                    [0.333, "#475569"],
                    [0.333, "#eab308"],
                    [0.666, "#eab308"],
                    [0.666, "#22c55e"],
                    [1.0, "#22c55e"],
                ],
                zmin=0,
                zmax=2,
                colorbar=dict(title="Day status", tickvals=[0.33, 1.0, 1.67], ticktext=["No data", "Partial", "Full day"]),
                hovertemplate="Corridor: %{y}<br>Date: %{x}<br>Readings: %{customdata}<extra></extra>",
            )
        )
        fig_hm.update_layout(title="Every corridor went dark on 12 Oct; 2 West Shore corridors joined on 3 Nov", xaxis_title="Date", yaxis_title="Corridor")
        apply_plotly_theme(fig_hm, height=540)
        fig_hm.update_yaxes(type="category", autorange="reversed")
        st.plotly_chart(fig_hm, use_container_width=True)

    st.subheader("Latest pipeline quality checks")
    if latest_pipe:
        rows = []
        for task_name, payload in latest_pipe["tasks"].items():
            warn_list = payload.get("warnings") or []
            if "passed" in payload:
                if not payload["passed"]:
                    status = "❌ Failed"
                elif warn_list:
                    status = "⚠️ Passed with warning"
                else:
                    status = "✅ Passed"
            else:
                status = "✅ Passed"
            rows.append(
                {
                    "Check": _TASK_LABELS.get(task_name, task_name.replace("_", " ").title()),
                    "Status": status,
                    "Notes": _friendly_gate_note(task_name, payload),
                }
            )
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    with st.expander("Technical details", expanded=False):
        inspect_runs = live_runs if live_runs else runs
        if inspect_runs:
            run_labels = [_fmt_run_label(r["run_id"]) for r in inspect_runs]
            sel_idx = st.selectbox("Inspect a recent live-ingest run", range(len(inspect_runs)), format_func=lambda i: run_labels[i])
            st.json(inspect_runs[sel_idx]["tasks"])
        if not dq["sf_df"].empty:
            sf_show = dq["sf_df"].sort_values("checked_at_utc", ascending=False).head(20).copy()
            sf_show["Checked (ET)"] = pd.to_datetime(sf_show["checked_at_utc"], utc=True).dt.tz_convert(_ET).dt.strftime("%d %b %Y, %H:%M ET")
            sf_show = sf_show.rename(
                columns={"source": "Source", "lag_hours": "Lag (h)", "status": "Status", "new_rows_last_run": "New rows"}
            )
            st.dataframe(sf_show[["Source", "Checked (ET)", "Lag (h)", "Status", "New rows"]], use_container_width=True, hide_index=True)
            st.caption("Note: NYPD crash data normally arrives 2–3 days after an incident; lag within that expected window reflects normal reporting delay.")


if __name__ == "__main__":
    main()
