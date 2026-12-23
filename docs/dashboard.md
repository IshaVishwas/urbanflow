# UrbanFlow Dashboard (Phase 9)

A read-only, Spark-free **Streamlit** multipage dashboard reading Delta Lake tables directly via `deltalake` (delta-rs), PyArrow, pandas, Plotly, and PyDeck.

## Running the Dashboard

```bash
docker compose build dashboard
docker compose up -d dashboard
```

- **URL:** `http://localhost:8501`
- **Read-only isolation:** `./data`, `./configs`, `./docs`, and `./dashboard` are mounted `:ro` into the container (`mem_limit: 1g`). The dashboard never writes to `data/`.

## Pages & Data Sources

| Page | File | What it shows | Data sources |
|---|---|---|---|
| **Overview** | `dashboard/app.py` | KPI cards, pinned headline finding + causal robustness, Graphviz architecture, freshness banner | `silver/traffic_speeds`, `silver/quarantine`, `gold/observation_congestion`, `gold/dim_links` (v2), `silver/crashes`, `incident_impact_report.json`, `current_congestion_report.json` |
| **Live Map** | `dashboard/pages/1_Live_Map.py` | Expressways colored by `traffic_condition`, recent crashes, stale notice, and Sep–Nov 5-minute replay | `gold/dim_links` (v2), `gold/live/current_congestion`, `gold/live/recent_crashes`, `gold/observation_congestion` (partition-filtered) |
| **Segment Explorer** | `dashboard/pages/2_Segment_Explorer.py` | Speed vs non-causal & causal baselines, weekday × hour heatmap, condition breakdown, daily coverage, segment crashes | `gold/dim_links` (v2), `gold/observation_congestion`, `gold/live/observation_scores_causal`, `gold/incident_impacts` |
| **Crash Impact** | `dashboard/pages/3_Crash_Impact.py` | Headline CI, variant comparison, 9-spec sensitivity grid, onset histogram, dose-response, `-60..+120` min crash drill-down & map | `incident_impact_report.json`, `gold/incident_impacts`, `gold/observation_congestion`, `gold/dim_links` (v2) |
| **Data Quality & Pipeline** | `dashboard/pages/4_Data_Quality_and_Pipeline.py` | Traffic & crash quarantine reasons, link × day coverage heatmap (`2026-10-12` outage), quality gates + warnings, `source_freshness` | `silver/quarantine`, `crash_quality_report.json`, `gold/observation_congestion`, `gold/live/source_freshness`, `data/_runs/` |

## Pinned Geometry Note

Road segments on all maps are loaded from `gold/dim_links` at the pinned version configured in `configs/incidents.yaml` (`version: 2`, matching the published Sep–Nov 2026 analysis). Later `dim_links` versions (`v5`) exhibit polyline geometry drift on 27 links introduced by December observations.

## Tests

```bash
docker compose run --rm dashboard pytest tests/dashboard -v
```
