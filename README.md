# UrbanFlow

UrbanFlow is a lakehouse-style data engineering pipeline over NYC DOT traffic speed observations (Socrata `i4gi-tjb9`), implemented with a medallion architecture (Bronze -> Silver -> Gold) and dual compute engines: a pandas/PyArrow reference pipeline and a Dockerized PySpark 4.3 engine with verified row-level parity.

## Architecture

```mermaid
flowchart LR
    API["Socrata API (i4gi-tjb9)"] --> BR["Bronze (Raw Parquet + Checkpoints)"]
    BR --> SV_PD["Silver: pandas (reference)"]
    BR --> SV_SP["Silver: PySpark (Docker)"]
    SV_PD --> Q["Quarantine"]
    SV_SP --> Q
    SV_PD --> GD_PD["Gold: pandas"]
    SV_SP --> GD_SP["Gold: PySpark"]
    GD_SP --> T1["segment_baselines"]
    GD_SP --> T2["observation_congestion"]
    GD_SP --> T3["hourly_segment_metrics"]
    GD_SP --> T4["borough_period_metrics"]
```

## Key Engineering Decisions

- **Checkpointed Resumable Ingestion**: Bronze writes atomic per-page Parquet files with per-segment `last_socrata_id` checkpoints; Silver deduplication cleanly removes any overlap after interrupted runs.
- **DST-Safe Time Handling**: `data_as_of` is parsed as `America/New_York` (`TIMESTAMP_NTZ` in Spark); spring-forward invalid times are quarantined and fall-back ambiguous hours are preserved with `data_as_of_utc = NULL` rather than guessing an offset.
- **Explicit Quarantine with Reasons**: untrusted `status != 0` (such as `-101`), invalid/negative numerics, and duplicates are routed to `quarantine` with pipe-delimited `rejection_reasons` and strict `input = accepted + quarantined` reconciliation.
- **Leakage-Free Baselines**: Gold excludes each observation's own `(local_date, hour)` episode when computing tiered baselines (`link_dow_hour` -> `link_hour` -> `link_overall`), preventing severe incidents from diluting their own reference speeds.
- **Parity Testing**: automated tests compare Spark outputs against the pandas reference on both the real pilot dataset and synthetic edge cases (DST ambiguity, duplicate IDs, sparse dates).
- **Small-Files Fix**: Spark writers repartition by Hive partition keys (`link_id`, `year` / `borough`, `year`) so each partition folder contains one Parquet file.

## Pilot Results (3 Bronx Links, 2026-11-01 to 2026-11-08)

| Layer / Metric | Rows |
|---|---:|
| Bronze input | 6,078 |
| Silver accepted | 4,659 |
| Silver quarantined | 1,419 |
| Silver suspicious accepted | 46 |
| Gold `segment_baselines` | 485 |
| Gold `observation_congestion` | 4,659 |
| Gold `hourly_segment_metrics` | 415 |
| Gold `borough_period_metrics` | 35 |

**Traffic Condition Breakdown:** `normal`: 3,558 · `moderate`: 553 · `heavy`: 393 · `severe`: 155.

## How to Run

### Unit Tests (Local Python venv)
```powershell
.\venv\Scripts\python.exe -m pytest tests/unit
```

### PySpark Pipeline & Parity Tests (Docker)
```bash
docker compose build
docker compose run --rm spark
docker compose run --rm spark python -m urbanflow.spark.run_all
docker compose run --rm spark python scripts/compare_parity.py
```

See [docs/spark_pipeline.md](docs/spark_pipeline.md) and [docs/phase4_parity_report.md](docs/phase4_parity_report.md) for architecture details and parity benchmarks.

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1–3 | Bronze ingestion, Silver validation/DST/quarantine, Gold baselines & rollups (pandas) | Done |
| 4 | PySpark Silver + Gold in Docker, parity-tested against pandas | **Done** |
| 5 | Scale (125 links, 3–6 months) + Delta Lake with MERGE, incremental loads | Next |
| 6 | Incident impact: NYC crashes spatial join, before/after speed drop, recovery time | Planned |
| 7 | Airflow DAG orchestration with retries, backfills, and quality gates | Planned |
| 8 | Near-real-time micro-batch (trailing-window baselines) / Structured Streaming | Planned |
| 9 | Streamlit map dashboard and CI | Planned |
