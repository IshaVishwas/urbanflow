"""UrbanFlow Overview (Home) — Read-only Streamlit dashboard."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from urbanflow_dash.data import (
    count_delta_rows,
    delta_path,
    get_project_root,
    load_json_report,
    read_delta_table,
)

st.set_page_config(page_title="UrbanFlow — NYC Traffic & Crash Impact", page_icon="🚦", layout="wide")


@st.cache_data(ttl=300)
def _load_overview_data() -> dict:
    root = get_project_root()
    silver_accepted = count_delta_rows(delta_path(root, "silver", "traffic_speeds"))
    silver_quarantine = count_delta_rows(delta_path(root, "silver", "quarantine"))
    gold_obs = count_delta_rows(delta_path(root, "gold", "observation_congestion"))
    dim_links_n = count_delta_rows(delta_path(root, "gold", "dim_links"), version=2)
    crashes_accepted = count_delta_rows(delta_path(root, "silver", "crashes"))

    impact_rep = load_json_report(delta_path(root, "gold", "_reports", "incident_impact_report.json"))
    fresh_rep = load_json_report(delta_path(root, "gold", "live", "_reports", "current_congestion_report.json"))

    fresh_df = pd.DataFrame()
    sf_path = delta_path(root, "gold", "live", "source_freshness")
    if (sf_path / "_delta_log").exists():
        fresh_df = read_delta_table(sf_path)

    return {
        "silver_accepted": silver_accepted,
        "silver_quarantine": silver_quarantine,
        "gold_obs": gold_obs,
        "dim_links_n": dim_links_n,
        "crashes_accepted": crashes_accepted,
        "impact_rep": impact_rep,
        "fresh_rep": fresh_rep,
        "fresh_df": fresh_df,
        "findings_md": (root / "docs" / "incident_impact_findings.md").read_text(encoding="utf-8")
        if (root / "docs" / "incident_impact_findings.md").exists()
        else "",
    }


def main() -> None:
    st.title("UrbanFlow — NYC Traffic & Crash Impact Lakehouse")
    st.markdown(
        "UrbanFlow is a medallion-architecture (Bronze → Silver → Gold) data engineering pipeline over NYC DOT "
        "expressway speeds (`i4gi-tjb9`) and NYPD motor vehicle crashes (`h9gi-nx95`), built with Delta Lake, "
        "PySpark, Airflow 3, and verified pandas parity."
    )

    try:
        data = _load_overview_data()
    except Exception as exc:
        st.error(f"Could not load dashboard overview data: {exc}")
        return

    # Freshness banner
    fresh_rep = data["fresh_rep"]
    sources = fresh_rep.get("source_freshness", [])
    if sources:
        stale_msgs = []
        for s in sources:
            src = s.get("source", "unknown")
            status = s.get("status", "unknown")
            max_evt = str(s.get("max_event_time_utc", ""))[:10]
            lag = s.get("lag_hours")
            if status != "fresh":
                stale_msgs.append(f"NYC {src} feed is **{status.upper()}** (last data `{max_evt}`, ~{lag}h behind)")
        if stale_msgs:
            st.warning(" | ".join(stale_msgs))
        else:
            st.success("All live NYC data feeds are fresh.")

    # KPI cards
    bronze_est = data["silver_accepted"] + data["silver_quarantine"]
    impact_rep = data["impact_rep"]
    analysed_n = impact_rep.get("funnel", {}).get("analysed_pairs", 0)

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Traffic Bronze (unique+dup)", f"{bronze_est:,}", help="Silver accepted + quarantined rows")
    c2.metric("Traffic Silver Accepted", f"{data['silver_accepted']:,}")
    c3.metric("Gold Observations", f"{data['gold_obs']:,}")
    c4.metric("Road Segments", f"{data['dim_links_n']}", help="Pinned dim_links v2")
    c5.metric("Crashes Analysed", f"{analysed_n:,}", help=f"{data['crashes_accepted']:,} Silver crashes")
    c6.metric("Automated Tests", "74+", help="47 unit + 23 Spark + 3 DAG + dashboard tests")

    st.divider()

    # Headline Finding Card
    st.subheader("Headline Incident Impact Finding (Sep–Nov 2026)")
    p = impact_rep.get("primary", {})
    if p:
        h1, h2 = st.columns([2, 1])
        with h1:
            st.info(
                f"**Primary Result (pinned snapshot + Sep–Nov placebo bounds):** "
                f"**{p.get('crash_rate_pct')}%** of crash windows (`{p.get('crash_impacted'):,} / {p.get('crash_n'):,}`) "
                f"experienced a sustained speed drop vs **{p.get('placebo_rate_pct')}%** of same-link, same-weekday, "
                f"same-hour placebo windows (`{p.get('placebo_impacted'):,} / {p.get('placebo_n'):,}`) — "
                f"a lift of **+{p.get('lift_pp'):.2f} pp** (95% cluster CI: `{p.get('lift_ci_95_pp')}`, "
                f"RR **{p.get('risk_ratio'):.2f}**)."
            )
            st.caption(
                "**Causal (past-only) baseline robustness:** 19.21% vs 12.07% (+7.14 pp, 95% CI [5.25, 9.12], "
                "RR 1.591, 2,421 analysed pairs; see `docs/incident_impact_findings.md`)."
            )
        with h2:
            snaps = impact_rep.get("input_snapshots", {})
            st.markdown("**Pinned Delta Snapshots**")
            for tbl, meta in snaps.items():
                st.caption(f"- `{tbl}`: v{meta.get('version')} (`pinned={meta.get('pinned')}`)")
            if data["findings_md"]:
                with st.expander("Read full `docs/incident_impact_findings.md`"):
                    st.markdown(data["findings_md"])
    else:
        st.info("Incident impact report not found.")

    st.divider()

    # Architecture Diagram
    st.subheader("Pipeline Architecture")
    st.caption("Dual-engine medallion lakehouse orchestrated by Apache Airflow 3 over Delta Lake.")
    st.graphviz_chart(
        """
        digraph UrbanFlow {
            rankdir=LR;
            node [shape=box, style="rounded,filled", fillcolor="#f8f9fa", fontname="Helvetica", fontsize=10];
            S_T [label="Socrata Traffic\\n(i4gi-tjb9)"];
            S_C [label="Socrata Crashes\\n(h9gi-nx95)"];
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


if __name__ == "__main__":
    main()
