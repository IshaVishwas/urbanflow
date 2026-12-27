"""About & Method — plain-English explanation, glossary, limitations, and links."""

from __future__ import annotations

import streamlit as st

from urbanflow_dash.data import get_dashboard_version_marker, get_data_mode, get_project_root
from urbanflow_dash.theme import inject_global_css, render_sidebar_chrome


def main() -> None:
    inject_global_css()
    render_sidebar_chrome()

    st.title("About UrbanFlow & Methodology")
    st.markdown(
        "UrbanFlow is an end-to-end data engineering and traffic analytics project that measures how motor vehicle crashes "
        "affect NYC expressway speeds."
    )

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Who it is for")
        st.markdown(
            "- **Drivers & commuters:** Check current expressway conditions, replay past rush hours, and find the smoothest hours to drive a corridor.\n"
            "- **Engineers curious how it's built:** Inspect a production-style medallion lakehouse with PySpark, Delta Lake time travel, Airflow 3 orchestration, and automated quality gates."
        )
        st.subheader("Data sources")
        st.markdown(
            "- **NYC DOT Traffic Speeds** via NYC Open Data (5-minute sensor readings across 84 active expressway segments).\n"
            "- **NYPD Motor Vehicle Collisions** via NYC Open Data (citywide crash timestamps, coordinates, and injury counts).\n"
            "- **Update cadence:** Live ingestion runs every 30 minutes via watermarks, with a daily reconciliation check and monthly historical rollups."
        )
        st.subheader("Tech stack")
        st.markdown(
            "- **Compute & Storage:** PySpark 4.3, Delta Lake 4.5 (`deltalake` for read-only serving), pandas/PyArrow reference engine\n"
            "- **Orchestration & Runtime:** Apache Airflow 3 (`DockerOperator`), Docker Compose\n"
            "- **Dashboard & Quality:** Streamlit, Plotly, PyDeck, pytest"
        )

    with c2:
        st.subheader("Glossary")
        st.markdown(
            "- **Normal speed (baseline):** Typical speed for a road, weekday, and hour on comparable days.\n"
            "- **Congestion levels:** Normal (<20% slower than baseline), Moderate (20–40%), Heavy (40–60%), Severe (>60%).\n"
            "- **Normal-week comparison (placebo window):** A crash-free window on the same road, weekday, and clock time used as a control.\n"
            "- **Lift & Risk ratio:** Extra slowdown rate after crashes (percentage points) and relative likelihood (crash rate ÷ normal-week rate).\n"
            "- **Confidence interval (95% CI):** Uncertainty range from 1,000 road-clustered bootstrap resamples.\n"
            "- **Quarantine:** Invalid or duplicate readings set aside with explicit reasons so downstream analytics stay clean."
        )

    st.divider()
    st.subheader("Known limitations")
    st.markdown(
        "- **Traffic feed lag:** NYC Open Data's traffic speed feed paused after 11 Dec 2026; the live map displays the latest available readings with a clear status pill.\n"
        "- **Approximate crash timestamps:** Police collision times are rounded to the minute and occasionally recorded slightly late.\n"
        "- **Unknown travel direction:** Crash records do not state direction of travel, so divided-highway crashes match both directions.\n"
        "- **Hourly baselines:** Normal speeds are grouped by hour; 15-minute baselines are a planned refinement to smooth top-of-hour transitions.\n"
        "- **Low-baseline segments:** A few segments have very low normal speeds (e.g. Belt Pkwy eastbound at ~9 mph on weekday evenings), which makes their speed ratios noisy.\n"
        "- **Geometry drift:** Road shapes are pinned to the pre-December snapshot because later sensor rows altered 27 polyline shapes."
    )

    st.markdown(
        "**Links:** [GitHub Repository](https://github.com/IshaVishwas/urbanflow) · "
        "[Incident Impact Findings](https://github.com/IshaVishwas/urbanflow/blob/main/docs/incident_impact_findings.md) · "
        "[Dashboard Architecture](https://github.com/IshaVishwas/urbanflow/blob/main/docs/dashboard.md) · "
        "[Project Handoff](https://github.com/IshaVishwas/urbanflow/blob/main/docs/HANDOFF.md)"
    )

    with st.expander("Technical details", expanded=False):
        root = get_project_root()
        ver_marker = get_dashboard_version_marker(root)
        st.caption(f"Live dashboard code marker: `{ver_marker}` · Data mode: `{get_data_mode(root)}`")


if __name__ == "__main__":
    main()
