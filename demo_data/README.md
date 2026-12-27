# UrbanFlow Demo Snapshot

This directory contains a derived, read-only, compressed Parquet + JSON snapshot exported from the UrbanFlow local Delta Lakehouse (`data/delta/`) for Streamlit Community Cloud deployment.

- **Data sources:**
  - [NYC DOT Traffic Speeds](https://data.cityofnewyork.us/Transportation/DOT-Traffic-Speeds-NBE/i4gi-tjb9) via NYC Open Data
  - [NYPD Motor Vehicle Collisions – Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95) via NYC Open Data
- **Terms of Use:** Public data provided by the City of New York under NYC Open Data Terms of Use.
- **Scope:** Cleaned and column-projected snapshot covering Sep 1 – Dec 11, 2026 (`observation_congestion`, `observation_scores_causal`, `dim_links` v2, `crashes` v1, `crash_link_matches` v1, `incident_impacts`, live/freshness tables, and pipeline quality reports).
- **Regeneration:** Built locally from `data/delta/` using `python scripts/export_demo_snapshot.py`. See `docs/deployment.md` for details.
