# UrbanFlow Dashboard (Phase 9)

A read-only, Spark-free **Streamlit** multipage application reading Delta Lake tables directly via `deltalake` (delta-rs), PyArrow, pandas, Plotly, and PyDeck.

## Running the Dashboard

```bash
docker compose build dashboard
docker compose up -d --force-recreate dashboard
```

- **URL:** `http://localhost:8501`
- **Live code reload on Windows:** Docker Desktop bind mounts on Windows do not reliably propagate filesystem inotify events into the Linux container for Streamlit's file watcher. After editing files under `dashboard/`, always recreate the container (`docker compose up -d --force-recreate dashboard`) and confirm the live code marker under **About & Method → Technical details**.
- **Time zone:** All displayed timestamps use New York local time (**ET**).
- **Read-only isolation:** `./data`, `./configs`, `./docs`, `./airflow/alerts`, `./dashboard`, and `./dashboard/.streamlit` (at `/app/.streamlit`) are mounted `:ro` into the container (`mem_limit: 1g`). The dashboard never writes to `data/`.
- **Minimal viewer mode:** `/app/.streamlit/config.toml` and `STREAMLIT_CLIENT_TOOLBAR_MODE=viewer` hide the Streamlit Deploy button and developer menu on every page, paired with a dark theme matching the Carto Dark Matter maps.
- **Friendly road names:** DOT link abbreviations and cardinal directions are mapped to plain-English expressway names across all selectors, tooltips, tables, and charts (with raw 7-digit link IDs kept only inside Technical details).

## Pages & Data Sources

| Page | File | What it shows | Data sources |
|---|---|---|---|
| **Overview** | `dashboard/pages/0_Overview.py` (`app.py` nav) | Hero finding (1,316 unique crashes / 2,235 crash-road windows), weekday 8 am `% congested` preview map, 2×2 KPI cards, 4-step workflow, tech stack, architecture expander | `silver/traffic_speeds`, `gold/dim_links` (v2), `gold/observation_congestion`, `silver/crashes`, `gold/incident_impacts`, `incident_impact_report.json`, `current_congestion_report.json` |
| **Live Map** | `dashboard/pages/1_Live_Map.py` | Latest conditions, recent crashes, status pill, 5-min replay & 15-min day slider | `gold/dim_links` (v2), `gold/live/current_congestion`, `gold/live/recent_crashes`, `gold/observation_congestion` |
| **Road Explorer** | `dashboard/pages/2_Road_Explorer.py` | Fuzzy road search, same-weekday headline & 24h "Best time to drive" (`0..23`, 7 am–8 pm best/worst), speed vs normal, 100% stacked condition split, weekday × hour % congested heatmap, coverage, road crashes (`Yes`/`No` slowdown, `"No drop"` for `<= 0`) | `gold/dim_links` (v2), `gold/observation_congestion`, `gold/live/observation_scores_causal`, `gold/incident_impacts` |
| **Crash Impact** | `dashboard/pages/3_Crash_Impact.py` | Plain-English KPIs, crash stories + `-60..+120` min drill-down & map, horizontal forest sensitivity plot, onset timing, dose-response, variant table | `incident_impact_report.json`, `gold/incident_impacts`, `gold/observation_congestion`, `gold/crash_link_matches` (v1), `gold/dim_links` (v2) |
| **Pipeline Health** | `dashboard/pages/4_Pipeline_Health.py` | Friendly status cards, traffic & unique-crash quarantine charts, 84-row discrete 3-colour coverage heatmap (`Full day` / `Partial` / `No data` over complete date range including `2026-10-12`) + verified onset insight, plain-English quality checks, run/freshness expander | `silver/quarantine`, `silver/crashes_quarantine`, `crash_quality_report.json`, `gold/observation_congestion`, `gold/live/source_freshness`, `data/_runs/`, `airflow/alerts/alerts.jsonl` |
| **About & Method** | `dashboard/pages/5_About_and_Method.py` | Audience, data sources, glossary, limitations, and GitHub/doc links | Static narrative + repo links |

## Pinned Geometry Note

Road segments on all maps are loaded from `gold/dim_links` at the pinned version configured in `configs/incidents.yaml` (`version: 2`, matching the published Sep–Nov 2026 analysis). Later `dim_links` versions exhibit polyline geometry drift on 27 links introduced by December observations.

## Tests

```bash
docker compose run --rm dashboard pytest tests/dashboard -v
```
