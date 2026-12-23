# UrbanFlow

UrbanFlow is a lakehouse-style data engineering pipeline over NYC DOT traffic speed observations (`i4gi-tjb9`) and NYC motor vehicle crashes (`h9gi-nx95`), implemented with a medallion architecture (Bronze -> Silver -> Gold), Delta Lake, and dual compute engines: a pandas/PyArrow reference pipeline and a Dockerized PySpark 4.3 engine with verified row-level parity.

## Architecture

```mermaid
flowchart LR
    API["Socrata Traffic (i4gi-tjb9)"] --> BR["Traffic Bronze (Parquet)"]
    BR --> SV_PD["Silver: pandas (reference)"]
    BR --> SV_SP["Silver: PySpark (Delta)"]
    SV_PD --> Q["Traffic Quarantine"]
    SV_SP --> Q
    SV_PD --> GD_PD["Gold: pandas"]
    SV_SP --> GD_SP["Gold: PySpark (Delta)"]
    GD_SP --> T1["segment_baselines & observation_congestion"]
    GD_SP --> T2["hourly_segment_metrics & borough_period_metrics"]
    SV_SP --> DL["dim_links (84 segments)"]

    C_API["Socrata Crashes (h9gi-nx95)"] --> C_BR["Crash Bronze (Parquet)"]
    C_BR --> C_SV["Crash Silver (Delta)"]
    C_SV --> C_Q["Crash Quarantine"]
    C_SV --> CM["Spatial Match (150m + street aliases)"]
    DL --> CM
    CM --> II["Incident Impact & Placebo Analysis"]
    T1 --> II
```

## Key Engineering Decisions

- **Checkpointed Resumable Ingestion**: Bronze writes atomic per-page Parquet files with per-segment/per-month checkpoints; Silver deduplication removes any overlap after interrupted runs.
- **DST-Safe Time Handling**: Timestamps are parsed as `America/New_York` (`TIMESTAMP_NTZ` in Spark); spring-forward invalid times are quarantined and fall-back ambiguous hours are preserved with `data_as_of_utc = NULL`.
- **Explicit Quarantine with Reasons**: Untrusted traffic `status != 0`, invalid/missing crash coordinates, and duplicates are routed to quarantine tables with pipe-delimited `rejection_reasons` and strict `input = accepted + quarantined` reconciliation.
- **Leakage-Free Baselines**: Gold excludes each observation's own `(local_date, hour)` episode when computing tiered baselines (`link_dow_hour` -> `link_hour` -> `link_overall`), preventing severe incidents from diluting their own reference speeds.
- **Parity & Regression Testing**: Automated tests verify Spark vs pandas parity on the 3-link pilot, Delta time-travel/incremental MERGE equivalence, and `pandas 2.3.3` vs `3.x` regression parity.

## Scale and Delta Lake (Phase 5)

Scaled from the 3-link pilot (6,078 rows) to **84 active NYC road links** across **Sep–Nov 2026**, stored as partitioned **Delta Lake** tables under `data/delta/` with full-refresh and idempotent incremental `MERGE` (`--mode incremental`):

- **Traffic Silver**: `2,150,178` Bronze rows -> `1,802,565` accepted, `347,613` quarantined (`6,078` pilot duplicates removed).
- **Traffic Gold**: `16,195` `segment_baselines`, `1,802,565` `observation_congestion` (`99.97%` using `link_dow_hour`), `157,640` `hourly_segment_metrics`, `2,223` `borough_period_metrics`.
- **Condition Breakdown**: `normal`: `1,520,016` · `moderate`: `146,042` · `heavy`: `83,946` · `severe`: `52,561`.

## Crash Impact Analysis (Phase 6)

Matched NYC crashes (`h9gi-nx95`) against `dim_links` road geometries (`84` usable segments, `3` rescued by lenient geometry repair) within `150m` + expressway street-alias verification, then compared post-crash speeds (`-60` to `+120` min) against up to 8 same-link, same-weekday, same-hour placebo windows:

- **Crash Silver & Matching**: `21,918` Bronze crashes -> `21,242` accepted (`676` quarantined); `2,041` crashes matched to `3,928` link pairs (`1,528` high / `1,190` medium / `1,210` low confidence; median distance `39.7m`).
- **Primary Result** (3+ consecutive low readings within `-10` to `+30` min, pinned pre-December Delta snapshot + Sep–Nov placebo bounds): **19.82%** of crash windows (`443 / 2,235`) vs **12.23%** of placebo windows (`1,748 / 14,298`) — a lift of **+7.60 pp** (95% link-clustered bootstrap CI: `5.78 to 9.33 pp`, RR `1.621`), confirmed by a **causal (past-only) baseline** robustness check (**19.21%** vs **12.07%**, **+7.14 pp**, 95% CI `5.25 to 9.12 pp`, RR `1.591`).
- **Clean-Start Check** (excluding windows with a pre-crash speed drop): **17.51%** vs **9.12%** (**+8.39 pp**, 95% CI `[6.5, 10.43]`, RR `1.92`), showing the slowdown is not merely pre-existing congestion.

See [docs/incident_impact_findings.md](docs/incident_impact_findings.md) for the full 9-spec sensitivity grid, falsification checks, recovery metrics, and limitations.

## How to Run

### Unit Tests (Local Python venv — 47 tests)
```powershell
.\venv\Scripts\python.exe -m pytest tests/unit
```

### PySpark Pipeline & Tests (Docker — 23 tests)
```bash
docker compose build
docker compose run --rm spark
docker compose run --rm spark python -m urbanflow.spark.run_all --format delta --mode full
docker compose run --rm spark python -m urbanflow.spark.crash_silver_job
docker compose run --rm spark python -m urbanflow.spark.dim_links_job
docker compose run --rm spark python -m urbanflow.spark.crash_match_job
docker compose run --rm spark python -m urbanflow.spark.incident_impact_job
```

### Orchestration (Apache Airflow 3 in Docker)
`urbanflow_pipeline` schedules monthly runs (`17 3 15 * *` IST), executes every stage in `urbanflow-spark:latest` via `DockerOperator`, enforces 6 `urbanflow.quality_gates` checks, skips downstream Spark stages when ingestion finds 0 new rows, and logs failure alerts to `airflow/alerts/alerts.jsonl`:
```bash
docker compose -f docker-compose.airflow.yml build
docker compose -f docker-compose.airflow.yml up -d
# UI: http://localhost:8080 (see docs/airflow.md)
```

### Near-Real-Time Path (Phase 8)
`urbanflow_live` runs every 30 minutes (`urbanflow_reconcile` daily at `02:17` IST) using `:updated_at` watermarks, causal backward-looking baselines (`observation_scores_causal`), `current_congestion` (84 links), `congestion_snapshots`, 48h `recent_crashes`, and change-only `source_freshness` alerting (see [docs/live.md](docs/live.md) and [docs/cdc.md](docs/cdc.md)).

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1–3 | Bronze ingestion, Silver validation/DST/quarantine, Gold baselines & rollups (pandas) | Done |
| 4 | PySpark Silver + Gold in Docker, parity-tested against pandas | Done |
| 5 | Scale (84 links, 3 months, 2.15M rows) + Delta Lake with MERGE, incremental loads | Done |
| 6 | Incident impact: NYC crashes spatial join, placebo comparison, recovery time | Done |
| 7 | Airflow DAG orchestration with retries, backfills, and quality gates | Done |
| 8 | Near-real-time micro-batch (watermarks, causal baselines, freshness monitoring) | **Done** |
| 9 | Streamlit map dashboard and CI | **Done** (`docker compose up dashboard`) |
