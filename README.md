# UrbanFlow — NYC Expressway Traffic & Crash Impact Lakehouse

[![CI](https://github.com/IshaVishwas/urbanflow/actions/workflows/ci.yml/badge.svg)](https://github.com/IshaVishwas/urbanflow/actions/workflows/ci.yml)
[![Spark CI](https://github.com/IshaVishwas/urbanflow/actions/workflows/spark.yml/badge.svg)](https://github.com/IshaVishwas/urbanflow/actions/workflows/spark.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB.svg)](https://www.python.org/downloads/)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-Streamlit-FF4B4B.svg)](https://urbanflow-isha.streamlit.app)

End-to-end NYC expressway traffic lakehouse and quasi-experimental crash-impact analytics built with **PySpark 4.3, Delta Lake 4.5, Apache Airflow 3, and Streamlit**.

**Live demo:** [https://urbanflow-isha.streamlit.app](https://urbanflow-isha.streamlit.app) — The hosted app automatically fetches live NYC Open Data when the feed is active (falling back to the parity-tested `demo_data/` snapshot when paused), while the full pipeline runs locally in Docker.

![UrbanFlow Dashboard Overview](docs/images/dashboard_overview.png)

## Key Finding

**Crashes make a sustained expressway slowdown 1.6x more likely: 19.82% vs 12.23% of comparable normal-week windows, Sep–Nov 2026.**

| Metric | Value |
|---|---|
| Extra slowdown | **+7.60 points** (95% CI 5.78–9.33) |
| Unique crashes analysed | **1,316** (2,235 crash-road windows, from 21,242 cleaned Sep–Nov crashes) |
| Speed readings | **1.80M** Sep–Nov (2.04M through 11 Dec) |
| Readings accepted | **84.4%** |
| Median recovery | **~59 min** |
| Extra time per affected trip | **~149 s** |

- **Clean-start check:** Restricting to windows that were uncongested beforehand keeps the effect strong (**1.9x**, **+8.39** percentage points).
- **Causal (past-only) baselines:** Using strictly backward-looking baselines yields **+7.14** percentage points.
- **Updated data through 11 Dec:** Re-running on unpinned post-November data yields **+8.03** percentage points.

## What It Does

- **Resumable Lakehouse Ingestion:** Incrementally pulls NYC DOT Traffic Speeds and NYPD Collisions via watermarked + keyset-paginated Socrata APIs with DST-safe New York time handling.
- **Automated Quality Gates & CDC:** Quarantines invalid or duplicate readings with explicit reasons, tracks crash revisions via latest-wins SCD1 + history, and gates every stage in Airflow.
- **Causal & Quasi-Experimental Analytics:** Scores 5-minute congestion against leakage-free and past-only baselines and measures crash slowdown lift against same-road, same-weekday, same-hour normal-week controls.
- **Interactive Serving Layer:** Powers a read-only 6-page Streamlit dashboard for drivers and engineers, with parity-tested local Delta and Cloud Parquet modes.

| Live Map | Crash Impact |
|---|---|
| ![Live Map](docs/images/dashboard_live_map.png)<br>*Live and 5-minute historical replay across 84 NYC expressway corridors.* | ![Crash Impact](docs/images/dashboard_crash_impact.png)<br>*Horizontal sensitivity forest plot and onset timing across 9 detection rules.* |

| Event Drill-Down | Road Explorer |
|---|---|
| ![Crash Drill-Down](docs/images/dashboard_drilldown.png)<br>*Speed relative to normal (-60 to +120 min) vs normal-week median.* | ![Road Explorer](docs/images/dashboard_segment.png)<br>*Chronological 24-hour best/worst time to drive and weekday congestion heatmap.* |

| Pipeline Health | Airflow Orchestration |
|---|---|
| ![Pipeline Health](docs/images/dashboard_pipeline_health.png)<br>*Automated quality checks, quarantine breakdown, and 84-corridor coverage.* | ![Airflow DAG](docs/images/airflow_graph.png)<br>*Airflow DAG: 15 tasks, ingest → quality gates → incident impact (successful run, 23 Dec 2026).* |

## Architecture

```mermaid
flowchart LR
    API["NYC Open Data (Socrata)<br/>Traffic Speeds & NYPD Crashes"] --> B["Bronze (Parquet)<br/>Checkpoints & Watermarks"]
    B --> S["Silver + Quarantine (Delta MERGE / CDC)<br/>Validation, Dedup & Latest-Wins History"]
    S --> G["Gold (Delta)<br/>Baselines, Congestion, dim_links & Impact Analysis"]
    S --> L["Live Causal Scoring &<br/>Serving Tables"]
    G --> D["demo_data/ (zstd Parquet)<br/>Parity-Tested Snapshot"]
    G --> DASH["Streamlit Dashboard<br/>Local Delta / Cloud Demo"]
    L --> DASH
    D --> CLOUD["Streamlit Community Cloud<br/>https://urbanflow-isha.streamlit.app"]
    AF["Apache Airflow 3 (DockerOperator)<br/>1-Slot Spark Pool + Quality Gates"] -.-> B
    AF -.-> S
    AF -.-> G
    AF -.-> L
```

## Engineering Highlights

- **Medallion + Delta MERGE:** Incremental Delta processing proven bit-for-bit identical to full refresh ([`docs/delta_lake.md`](docs/delta_lake.md)).
- **Watermark CDC + Daily Reconcile:** `:updated_at > (watermark + 1 ms)` fast path paired with a 6-hour `--reconcile-hours` safety net ([`docs/cdc.md`](docs/cdc.md)).
- **Crash Latest-Wins CDC:** SCD Type 1 updates on `collision_id` with full audit history in `crashes_history` ([`docs/cdc.md`](docs/cdc.md)).
- **Quality Gates (Hard vs Soft):** Output-uniqueness invariants fail runs; high re-published duplicate shares emit structured warnings ([`configs/quality_gates.yaml`](configs/quality_gates.yaml)).
- **Causal Baselines:** Strictly past-only rolling baselines (`95.65%` agreement with non-causal baselines) so historical scores never drift ([`docs/causal_baselines.md`](docs/causal_baselines.md)).
- **Snapshot Pinning:** Reproducible findings pinned to pre-December Delta table versions in [`configs/incidents.yaml`](configs/incidents.yaml) ([`docs/incident_impact_findings.md`](docs/incident_impact_findings.md)).
- **DST-Safe Time Handling:** Naive New York local timestamps stored as `TIMESTAMP_NTZ` with fall-back disambiguation ([`docs/spark_pipeline.md`](docs/spark_pipeline.md)).
- **Small-Files Fix:** Partition-column repartitioning before Parquet/Delta writes ([`docs/spark_pipeline.md`](docs/spark_pipeline.md)).
- **Airflow 3 Orchestration:** `DockerOperator` tasks sharing a single 1-slot `spark` pool with data-aware branching ([`docs/airflow.md`](docs/airflow.md)).
- **Demo Serving Layer & Parity:** Column-projected `pyarrow.dataset` reader with automated local-vs-demo `AppTest` parity ([`docs/deployment.md`](docs/deployment.md)).
- **Automated CI:** GitHub Actions for `ruff` lint, Python 3.12/3.14 unit tests, Airflow 3.4.1 DAG integrity, dashboard demo parity, and Spark + Delta on synthetic DST fixtures ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## Quickstart

**Prerequisites:** Docker Desktop (with ~8 GB RAM allocated to WSL 2 on Windows) and Python 3.12+.

1. **Configure environment:**
   ```bash
   cp .env.example .env
   # Add your optional SOCRATA_APP_TOKEN and set URBANFLOW_HOST_PROJECT_DIR
   ```
2. **Backfill historical Bronze data (local venv):**
   ```bash
   python -m urbanflow.ingestion.backfill --start-month 2026-09 --end-month 2026-11
   python -m urbanflow.ingestion.crash_loader --start-month 2026-09 --end-month 2026-11
   ```
3. **Run the full pipeline via Airflow 3 (recommended):**
   ```bash
   docker compose build spark
   docker compose -f docker-compose.airflow.yml up -d --build
   # Open http://localhost:8080 and trigger urbanflow_pipeline
   # (ingest -> traffic Silver/Gold -> crash Silver -> dim_links -> crash match -> incident impact + quality gates)
   ```
   Or run each Spark + Delta job manually in Docker:
   ```bash
   docker compose run --rm spark python -m urbanflow.spark.run_all --format delta --mode full
   docker compose run --rm spark python -m urbanflow.spark.crash_silver_job
   docker compose run --rm spark python -m urbanflow.spark.dim_links_job
   docker compose run --rm spark python -m urbanflow.spark.crash_match_job
   docker compose run --rm spark python -m urbanflow.spark.incident_impact_job
   ```
4. **Start the Dashboard locally (`http://localhost:8501`):**
   ```bash
   docker compose up -d --build dashboard
   ```
   > **Windows note:** Docker Desktop bind mounts on Windows do not reliably trigger Streamlit's file watcher; recreate the container after code changes with `docker compose up -d --force-recreate dashboard`.
5. **Refresh the Cloud demo snapshot (`demo_data/`):**
   ```bash
   docker compose run --rm -v ./demo_data:/app/demo_data -v ./scripts:/app/scripts:ro dashboard python scripts/export_demo_snapshot.py
   ```

## Project Structure & Testing

```text
urbanflow/
├── airflow/           # Airflow 3 DAGs (batch, 30m live, daily reconcile) & alerts
├── configs/           # YAML configs for sources, analytics, quality gates, incidents
├── dashboard/         # Read-only 6-page Streamlit app & Cloud requirements.txt
├── demo_data/         # Compressed zstd Parquet + JSON snapshot (17.74 MB) for Cloud
├── docker/            # Dockerfiles for Spark, Airflow, and Dashboard
├── docs/              # Architecture, findings, handoff, deployment & screenshots
├── scripts/           # Snapshot exporter, parity/coverage checks & exploration/
├── src/urbanflow/     # Ingestion, quality, pandas reference, Spark jobs, gates, monitoring
└── tests/             # Unit, Spark + Delta, Airflow DAG integrity & dashboard parity tests
```

```bash
# Unit tests (no data/ required)
pytest tests/unit -m "not local_data"

# Dashboard demo-mode & parity tests (no data/ required)
URBANFLOW_DATA_MODE=demo pytest tests/dashboard -m "not local_data"

# Full Spark + Delta & dashboard parity inside Docker
docker compose run --rm spark pytest tests/spark -m spark
docker compose run --rm dashboard pytest tests/dashboard -v
```

## Known Limitations & Roadmap

- **Limitations:** NYC DOT traffic feed paused after 11 Dec 2026; NYPD crash timestamps are rounded to the minute and lack travel direction (matching both sides of divided highways); hourly baselines cause mild top-of-hour transitions; 27 links exhibit polyline geometry drift in December (`dim_links` is pinned to `v2`); a few segments have very low normal speeds (e.g., Belt Pkwy eastbound at ~9 mph on weekday evenings), making their speed ratios noisy.
- **Roadmap:** 15-minute rolling baselines, SCD Type 2 `dim_links` geometry versioning, and pre-warmed dashboard cache on startup.

## Data Attribution & License

- **Data Attribution:** Derived from [NYC DOT Traffic Speeds](https://data.cityofnewyork.us/Transportation/DOT-Traffic-Speeds-NBE/i4gi-tjb9) and [NYPD Motor Vehicle Collisions – Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95) via NYC Open Data, subject to NYC Open Data Terms of Use. Raw `data/` is not committed to the repository; only the derived demo snapshot in [`demo_data/`](demo_data/README.md) is tracked.
- **License:** [MIT License](LICENSE) — Copyright (c) 2026 Isha.
- **Author:** Isha · GitHub: [https://github.com/IshaVishwas](https://github.com/IshaVishwas)
