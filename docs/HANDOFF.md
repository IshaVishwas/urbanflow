# UrbanFlow — Project Handoff

_Last updated: 21 Dec 2026. Written from a full audit of the repository (not from memory). Phases 1–4 are complete; Phase 5 (scale + Delta Lake) is next._

## 1. Goal

UrbanFlow is a portfolio project for **data engineering roles**: a lakehouse-style pipeline over NYC DOT traffic speed data (Socrata dataset `i4gi-tjb9`), growing into incident-impact analytics (NYC crashes, `h9gi-nx95`) and a near-real-time layer.

Working order: **historical first** (backfill + baselines), **near-real-time later** (incremental loads scored against historical baselines).

## 2. Current state (verified)

| Phase | Layer | Status | Entry point |
|---|---|---|---|
| 1 | Bronze ingestion (Socrata → raw Parquet) | Done, tested | `python -m urbanflow.ingestion.historical_loader` |
| 1 | Dataset profiler | Done, tested | `python -m urbanflow.ingestion.profiler` |
| 2 | Silver (validation, DST, dedup, quarantine) | Done, tested | `python -m urbanflow.silver.transformer` |
| 3 | Gold (baselines, congestion scoring, rollups) | Done, tested | `python -m urbanflow.gold.pipeline` |
| 4 | PySpark Silver + Gold (Docker, parity-tested) | Done, all PASS | `docker compose run --rm spark python -m urbanflow.spark.run_all` |
| 5 | Scale + Delta Lake | **Next** | — |

- 23 unit tests (venv) + 11 Spark tests (Docker), all passing.
- Re-running Silver and Gold on a copy of Bronze reproduces the saved reports exactly → the current outputs are a valid **parity reference** for Phase 4.

### Pilot scope
3 links (`4616253`, `4616267`, `4616309`, all Bronx), `2026-11-01` to `2026-11-08` local time.

| Stage | Rows |
|---|---|
| Bronze | 6,078 (2,026 per link) |
| Silver accepted | 4,659 |
| Silver quarantined | 1,419 (all `status=-101`; 1,031 also zero speed+time; 1 negative travel time) |
| Suspicious accepted | 46 (44 DST-ambiguous, 2 > 80 mph) |
| Gold segment_baselines | 485 |
| Gold observation_congestion | 4,659 |
| Gold hourly_segment_metrics | 415 |
| Gold borough_period_metrics | 35 |
| Baseline tiers used | link_hour 4,639 · link_overall 20 · link_dow_hour 0 |
| Conditions | normal 3,558 · moderate 553 · heavy 393 · severe 155 |

Link `4616309` is low quality: 1,310 / 2,026 rows (65%) quarantined.

## 3. Repository layout

```
src/urbanflow/
  config.py              frozen dataclasses; reads configs/*.yaml + .env
  logging_setup.py
  ingestion/             socrata_client.py, bronze_writer.py, historical_loader.py, profiler.py
  quality/               validators.py (rules, DST, dedup), geometry.py
  silver/                transformer.py, schemas.py
  gold/                  analytics.py (pure logic), pipeline.py, schemas.py
configs/                 sources.yaml (source + pilot), analytics.yaml (gold params)
tests/unit/              7 files, 23 tests
docs/data_dictionary.md  verified source-field findings
data/                    bronze/ silver/ gold/ (+ loose CSV/JSON)
*.py at root             one-off exploration scripts (not part of the pipeline)
```

## 4. Key design rules (must be preserved)

**Source facts (from profiling):** `data_as_of` is naive **America/New_York** local time; `speed` is **mph**; `travel_time` is **seconds**; only `status = "0"` is trusted (`-101` can carry non-zero values but is never valid); `link_points` often truncated, `encoded_poly_line` sometimes invalid; borough casing inconsistent.

**Bronze:** all source columns stored as strings + `socrata_row_id`, `ingested_at_utc`, `batch_id`, `source_dataset_id`. Partitioned `<source>/<link_id>/<year>/part-<batch>-<page>.parquet`. Atomic writes (tmp + `os.replace`). Per-segment checkpoints (`last_socrata_id`) allow resume; manifests per batch. If a crash happens after a page write but before the checkpoint save, the page is re-written under a new batch — Silver dedup removes it.

**Silver:**
- Reject: missing/invalid ids, status ≠ 0, missing/invalid/negative speed or travel time, speed = 0 AND travel_time = 0, invalid/out-of-range (2010–2035) or non-existent (spring-forward) timestamps.
- Flag (keep): `zero_speed`, `zero_travel_time`, `extreme_high_speed` (> 80 mph), `dst_ambiguous_timestamp`, `geometry_invalid`.
- DST fall-back hour: keep the row, `data_as_of_utc = NULL`, `is_dst_ambiguous = true` (never guess the offset).
- Dedup order: sort by (`ingested_at_utc`, `batch_id`, `socrata_row_id`, `link_id`, `data_as_of`). First duplicate `socrata_row_id` wins. Among accepted rows, `(link_id, data_as_of_local)` must be unique, except DST-ambiguous rows, which are only duplicates if `(link_id, data_as_of_local, speed, travel_time)` all match.
- Full rebuild every run: write to staging, then swap directories. Reconciliation: input = accepted + quarantined.

**Gold:**
- Baseline pool: status 0, speed ≥ 0, zero-speed excluded.
- Tiers: `link_dow_hour` (min 10) → `link_hour` (min 10) → `link_overall` (min 5). A tier is used only if it has enough samples **and** median ≥ 1.0 mph.
- Leakage rule: an observation's own **(local_date, hour) episode is always excluded** from its reference set; never fall back to leave-one-out. `link_overall` first tries to exclude the whole same date.
- Note: baselines use **all other dates, including later ones** → fine for historical analysis, **not causal**; real-time scoring will need a trailing-window option.
- Metrics: reduction % vs baseline median; IQR-based z-drop (scale = max(IQR/1.349, 2.0)); intensity = 0.7 × min(reduction%, 100) + 0.3 × min(z/4, 1) × 100; condition thresholds 20/40/60%.
- Rollups: hourly per (link, date, hour); borough per (borough, date, time_period). Time periods: overnight 0–5, am_peak 6–9, midday 10–15, pm_peak 16–19, evening 20–23.

## 5. Known issues (from audit)

1. `pyproject` promises "Real-Time … Incident Impact" — neither exists yet. `data/crashes_dec2016.csv` is from Dec 2016 and does not overlap the traffic window.
2. Gold `segment_baselines` marks 365 dow_hour baselines as meeting the sample threshold, but each comes from a single date and scoring can never use them → the published table does not match how scores were computed.
3. Oldest Gold report (`gold_report_20261208T113337Z_*`) predates the leakage fix (used dow_hour for 4,335 rows). Stale.
4. Reports/manifests store Windows absolute paths and backslash relative paths (not portable).
5. Gold swaps its 4 output folders one by one (not atomic as a set).
6. Gold imports private helpers from `silver.transformer`.
7. ~~numpy not declared; no dev extras; no `[project.scripts]`~~ — fixed in Phase 4.
8. ~~No git history; venv/data shipped~~ — fixed: git + GitHub, `.gitignore` ignores all of `data/`.
9. ~~No README~~ — README added in Phase 4. Still no Silver/Gold data dictionary.
10. Root scripts hard-code link `4616253`; `socrata_download.py` defaults to the Chicago domain; `check_delhi_feed.py` is unrelated exploration.
11. Not covered by tests: config loading, historical_loader end-to-end, geometry module on its own, an integration test on real pilot data.

## 6. Data freshness (matters for the real-time phase)

The Socrata copy of `i4gi-tjb9` lags: on 8 Dec 2026 the newest `data_as_of` was 7 Dec; a check around 20–21 Dec 2026 showed the newest as 11 Dec 2026. Treat this dataset as **batch/historical**. Before building the real-time phase, measure freshness over several days and look for a faster NYC DOT live feed.

## 7. Environment

- Developer machine: Windows, Python 3.14.6 venv. Repo at `E:\dev\urbanflow` (moved out of OneDrive), GitHub `IshaVishwas/urbanflow`, branch `main`. Code is written with the Antigravity IDE. Internet connection is slow/unstable: pip and Docker builds use long timeouts and retries.
- Spark runs **in Docker** (python:3.12-slim-bookworm + Java 17, `pyspark==4.3.0`), via Docker Desktop on WSL 2.

## 8. Roadmap

| Phase | What | Key DE skill shown |
|---|---|---|
| 4 | PySpark Silver + Gold in Docker, parity-tested against pandas | Spark, testing a migration |
| 5 | Scale (125 links, 3–6 months) + Delta Lake with MERGE, incremental loads | Lakehouse, idempotency |
| 6 | Incident impact: crashes for same window, nearest-link spatial join, before/after speed drop, recovery time | Spark joins, analytics design |
| 7 | Airflow DAG: Bronze → Silver → Gold → incidents, retries, backfills, quality gates | Orchestration |
| 8 | Near-real-time micro-batch (trailing-window baselines, current-congestion table); stretch: Kafka + Structured Streaming | Streaming |
| 9 | Streamlit map dashboard, README with architecture + metrics, CI | Communication |

## 9. Phase 4 outcome (21 Dec 2026)

- `src/urbanflow/spark/`: `session.py` (UTC, `inferTimestampNTZ=true`, partition type inference off so link_id stays string, shuffle partitions 8), `config.py`, `silver_job.py` (mapInPandas reusing `validate_single_record`, window-function dedup), `gold_job.py` (episode-level baseline join, exact `percentile()`, `bround()`), `run_all.py` (CLI `urbanflow-spark`).
- Outputs under `data/spark/silver|gold/`, Hive-style, one Parquet file per partition folder (repartition before write).
- `scripts/compare_parity.py` → `docs/phase4_parity_report.md`: every Silver/Gold metric and row-level check PASS.
- Pilot timings: pandas 2.13 s vs Spark 28.82 s (+5 s JVM startup) — expected overhead at 6k rows.
- Docs: `README.md`, `docs/spark_pipeline.md`. `.gitattributes` forces LF line endings.

## 10. Phase 4 decisions already made

- Spark replaces **compute** for Silver and Gold only. Bronze ingestion stays in Python (API-bound).
- Existing pandas modules are **not modified**; they are the reference implementation.
- Spark outputs go to a separate root: `data/spark/silver/…`, `data/spark/gold/…` with Hive-style partitions (`link_id=…/year=…`).
- Parity first: exact same semantics as pandas (episode-excluded baselines). Trailing-window baselines come later as an opt-in config.
- Fixes for known issues happen after Phase 4 parity, in both engines together.
