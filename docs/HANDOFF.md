# UrbanFlow — Project Handoff

_Last updated: 23 Dec 2026. Phases 1–8 are complete; Phase 9 (Streamlit dashboard & CI) is next._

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
| 5 | Scale (84 links, Sep–Nov 2026, 2.15M rows) + Delta Lake + incremental MERGE | Done | `docker compose run --rm spark python -m urbanflow.spark.run_all --format delta --mode full\|incremental` |
| 6 | Incident impact (crashes, `dim_links`, spatial match, placebo impact analysis) | Done | `docker compose run --rm spark python -m urbanflow.spark.incident_impact_job` |
| 7 | Airflow DAG orchestration (`urbanflow_pipeline` via `DockerOperator`) | Done | `docker compose -f docker-compose.airflow.yml up -d` |
| 8 | Near-real-time path (watermarks, causal baselines, crash CDC, `current_congestion`, `urbanflow_live`) | Done | `urbanflow_live` (30m) + `urbanflow_reconcile` (daily) |
| 9 | Streamlit map dashboard & CI | **Done** | `docker compose up -d dashboard` |

- 46 unit tests (venv) + 23 Spark tests (Docker), all passing.
- The pandas pipeline is the reference implementation; Spark matches it (parity tests on the 3 pilot links).

### Pilot scope (reference data for parity tests)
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

## 3. Repository layout

```
src/urbanflow/
  config.py              frozen dataclasses; reads configs/*.yaml + .env
  logging_setup.py
  ingestion/             socrata_client.py, bronze_writer.py, historical_loader.py, profiler.py, backfill.py
  quality/               validators.py (rules, DST, dedup), geometry.py
  silver/                transformer.py, schemas.py        (pandas reference)
  gold/                  analytics.py, pipeline.py, schemas.py  (pandas reference)
  spark/                 session.py, config.py, silver_job.py, gold_job.py, run_all.py
configs/                 sources.yaml, analytics.yaml, spark.yaml, links_active.yaml
docker/spark/Dockerfile, docker-compose.yml
tests/unit/              pandas + ingestion tests (venv)
tests/spark/             Spark parity, Delta and incremental tests (Docker)
scripts/                 discover_links.py, compare_parity.py, coverage_report.py
docs/                    data_dictionary.md, spark_pipeline.md, delta_lake.md, phase4_parity_report.md, data_coverage_sep_nov_2026.md
data/                    (git-ignored) bronze/ silver/ gold/ spark/ delta/
```

## 4. Key design rules (must be preserved)

**Source facts (from profiling):** `data_as_of` is naive **America/New_York** local time; `speed` is **mph**; `travel_time` is **seconds**; only `status = "0"` is trusted (`-101` can carry non-zero values but is never valid); `link_points` often truncated, `encoded_poly_line` sometimes invalid; borough casing inconsistent.

**Bronze:** all source columns stored as strings + `socrata_row_id`, `ingested_at_utc`, `batch_id`, `source_dataset_id`. Partitioned `<source>/<link_id>/<year>/part-<batch>-<page>.parquet`. Atomic writes (tmp + `os.replace`). Per-segment checkpoints (`last_socrata_id`) allow resume; manifests per batch. If a crash happens after a page write but before the checkpoint save, the page is re-written under a new batch — Silver dedup removes it.

**Silver:**
- Reject: missing/invalid ids, status ≠ 0, missing/invalid/negative speed or travel time, speed = 0 AND travel_time = 0, invalid/out-of-range (2010–2035) or non-existent (spring-forward) timestamps.
- Flag (keep): `zero_speed`, `zero_travel_time`, `extreme_high_speed` (> 80 mph), `dst_ambiguous_timestamp`, `geometry_invalid`.
- DST fall-back hour: keep the row, `data_as_of_utc = NULL`, `is_dst_ambiguous = true` (never guess the offset).
- Dedup order: sort by (`ingested_at_utc`, `batch_id`, `socrata_row_id`, `link_id`, `data_as_of`). First duplicate `socrata_row_id` wins. Among accepted rows, `(link_id, data_as_of_local)` must be unique, except DST-ambiguous rows, which are only duplicates if `(link_id, data_as_of_local, speed, travel_time)` all match.
- Reconciliation: input = accepted + quarantined.

**Gold:**
- Baseline pool: status 0, speed ≥ 0, zero-speed excluded.
- Tiers: `link_dow_hour` (min 10) → `link_hour` (min 10) → `link_overall` (min 5). A tier is used only if it has enough samples **and** median ≥ 1.0 mph.
- Leakage rule: an observation's own **(local_date, hour) episode is always excluded** from its reference set; never fall back to leave-one-out. `link_overall` first tries to exclude the whole same date.
- Note: baselines use **all other dates, including later ones** → fine for historical analysis, **not causal**; real-time scoring will need a trailing-window option.
- Metrics: reduction % vs baseline median; IQR-based z-drop (scale = max(IQR/1.349, 2.0)); intensity = 0.7 × min(reduction%, 100) + 0.3 × min(z/4, 1) × 100; condition thresholds 20/40/60%.
- Rollups: hourly per (link, date, hour); borough per (borough, date, time_period). Time periods: overnight 0–5, am_peak 6–9, midday 10–15, pm_peak 16–19, evening 20–23.

## 5. Known issues (from audit)

1. `pyproject` promises "Real-Time … Incident Impact" — incident impact is Phase 6; real-time is Phase 8. `data/crashes_dec2016.csv` is old exploration data (Dec 2016) and is not used.
2. Gold `segment_baselines` marks dow_hour baselines as meeting the sample threshold even when they come from a single date → the published table does not exactly match how scores were computed.
3. Oldest pandas Gold report (`gold_report_20261208T113337Z_*`) predates the leakage fix. Stale.
4. pandas reports/manifests store Windows absolute paths and backslash relative paths (Spark reports use POSIX relative paths).
5. pandas Gold swaps its 4 output folders one by one (not atomic as a set). Delta mode avoids this per table.
6. pandas Gold imports private helpers from `silver.transformer`.
7. ~~numpy not declared; no dev extras; no `[project.scripts]`~~ — fixed in Phase 4.
8. ~~No git history; venv/data shipped~~ — fixed: git + GitHub, `.gitignore` ignores all of `data/`.
9. ~~No README~~ — README added in Phase 4. Still no Silver/Gold data dictionary.
10. Root scripts hard-code link `4616253`; `socrata_download.py` defaults to the Chicago domain; `check_delhi_feed.py` is unrelated exploration.
11. Not covered by tests: config loading, historical_loader end-to-end, geometry module on its own.

## 6. Data freshness (matters for the real-time phase)

The Socrata copy of `i4gi-tjb9` lags: on 8 Dec 2026 the newest `data_as_of` was 7 Dec; a check around 20–21 Dec 2026 showed the newest as 11 Dec 2026. Treat this dataset as **batch/historical**. Before building the real-time phase, measure freshness over several days and look for a faster NYC DOT live feed.

Crashes (`h9gi-nx95`) for the traffic window, checked 22 Dec 2026: Sep 2026 6,992 (6,928 with latitude) · Oct 7,830 (7,775) · Nov 7,096 (7,039).

## 7. Environment

- Developer machine: Windows, 16 GB RAM, Python 3.14.6 venv (`pip install -e .` done). Repo at `E:\dev\urbanflow`, GitHub `IshaVishwas/urbanflow`, branch `main`. Code is written with the Antigravity IDE. Internet connection is slow/unstable: pip and Docker builds use long timeouts and retries. Socrata app token in `.env` (never print it).
- Spark runs **in Docker** (python:3.12-slim-bookworm + Java 17, `pyspark==4.3.0`, `delta-spark==4.5.0`, `pandas>=2.2,<3` resolving to `2.3.3` in the `spark` extra to avoid PySpark pandas 3.x warnings; jars baked into the image). Windows venv keeps pandas 3.x. WSL capped at 6 GB (`.wslconfig`); container `mem_limit: 5g`, driver memory 3g, `local[4]`, 16 shuffle partitions.

## 8. Roadmap

| Phase | What | Key DE skill shown |
|---|---|---|
| 4 | PySpark Silver + Gold in Docker, parity-tested against pandas | Spark, testing a migration |
| 5 | Scale + Delta Lake with MERGE, incremental loads | Lakehouse, idempotency |
| 6 | Incident impact: crashes for same window, nearest-link spatial join, before/after speed drop, recovery time | Spark joins, analytics design |
| 7 | Airflow DAG: Bronze → Silver → Gold → incidents, retries, backfills, quality gates | Orchestration |
| 8 | Near-real-time micro-batch (trailing-window baselines, current-congestion table); stretch: Kafka + Structured Streaming | Streaming |
| 9 | Streamlit map dashboard, README with architecture + metrics, CI | Communication |

## 9. Phase 4 outcome (21 Dec 2026)

- `src/urbanflow/spark/`: `session.py` (UTC, `inferTimestampNTZ=true`, partition type inference off so link_id stays string), `config.py`, `silver_job.py` (mapInPandas reusing `validate_single_record`, window-function dedup), `gold_job.py` (episode-level baseline join, exact `percentile()`, `bround()`), `run_all.py` (CLI `urbanflow-spark`).
- Outputs under `data/spark/silver|gold/`, Hive-style, one Parquet file per partition folder (repartition before write).
- `scripts/compare_parity.py` → `docs/phase4_parity_report.md`: every Silver/Gold metric and row-level check PASS.
- Pilot timings: pandas 2.13 s vs Spark 28.82 s (+5 s JVM startup) — expected overhead at 6k rows.
- Docs: `README.md`, `docs/spark_pipeline.md`. `.gitattributes` forces LF line endings.

## 10. Phase 5 outcome (21 Dec 2026)

- **Ingestion:** `scripts/discover_links.py` → `configs/links_active.yaml` (125 links found, 84 kept: ≥70% expected rows and ≥50% status-0 in Nov 2026). `src/urbanflow/ingestion/backfill.py` (monthly non-overlapping windows, reuses checkpoints, log in `data/bronze/_backfill/backfill_log.jsonl`). Backfill Sep–Nov 2026: Sep 709,826 · Oct 708,318 · Nov 725,956 (incl. 10-link trial) rows; Bronze 58.5 MB.
- **Scale run:** Silver input 2,150,178 → accepted 1,802,565, quarantined 347,613 (`-101` 342,954; zero speed+time 243,541; duplicate_socrata_row_id 6,078 = old pilot overlap; negative travel time 8); suspicious 77,870. Gold: baselines 16,195; observations 1,802,565; hourly 157,640; borough 2,223; tiers link_dow_hour 99.97%. Conditions: normal 1,520,016 · moderate 146,042 · heavy 83,946 · severe 52,561. Full run ≈ 3.7 min. pandas cannot run the full set in 5 GB (parity tests use the 3 pilot links' Bronze).
- **Gold cascade:** dow_hour for all episodes, hour only for unresolved, overall only for still unresolved.
- **Data quality:** `docs/data_coverage_sep_nov_2026.md` — full feed outage on 2026-10-12, partial on 10-11 (75.7%) and 10-13 (57.8%); partial 2026-09-01/02; November clean.
- **Delta Lake:** outputs under `data/delta/silver|gold/…`; `--format delta|parquet`. Docs: `docs/delta_lake.md`.
- **Incremental:** `--mode incremental --max-batches N`; batch log `<delta_root>/_meta/processed_batches`; Silver cross-run dedup (existing rows win; ignores rows from batches in progress for crash safety) + MERGE; Gold per-link `replaceWhere` for affected links + full borough recompute. Real-data demo (`data/delta_incremental_demo`, 5 batches) matches full refresh on all 6 tables (Silver and observation_congestion exact by hash; other Gold tables differ only in the last rounded decimal from floating-point summation order).
- **Known trade-off:** with monthly all-link batches and non-causal baselines, incremental is slower than a full refresh (338 s vs 229 s). Incremental pays off with small frequent batches and causal (trailing-window) baselines → Phase 8.

## 11. Phase 6 outcome (22 Dec 2026)

- **Crash Bronze & Silver:** `src/urbanflow/ingestion/crash_loader.py` (`configs/crashes.yaml`) ingested `21,918` NYPD crashes (`h9gi-nx95`) for Sep–Nov 2026 (Sep `6,992`, Oct `7,830`, Nov `7,096`). `src/urbanflow/spark/crash_silver_job.py` accepted `21,242` (`10,057` injury, `47` fatal, `25` DST-ambiguous) and quarantined `676` (`500` `zero_coordinates`, `176` `missing_coordinates`).
- **Road geometry (`dim_links`):** `src/urbanflow/spark/dim_links_job.py` built `84` segments (`81` valid + `3` rescued via lenient `link_points`/polyline repair = `84` usable) plus `data/delta/gold/dim_links.geojson`.
- **Spatial matching:** `src/urbanflow/spark/crash_match_job.py` (`configs/incidents.yaml`, `configs/street_aliases.yaml`) matched `2,041` crashes to `3,928` link pairs within `150m` (`1,528` high / `1,190` medium / `1,210` low confidence; p50 distance `39.7m`, p90 `127.24m`).
- **Incident impact & placebo analysis:** `src/urbanflow/incidents/impact.py` (pure pandas, unit-tested) + `src/urbanflow/spark/incident_impact_job.py` analysed `2,235` high/medium crash-link windows vs `14,298` same-link, same-weekday, same-hour placebo windows (±3h crash exclusion).
  - **Primary rule** (`3+` consecutive low readings starting `-10` to `+30` min): **19.82%** crash (`443 / 2,235`) vs **12.23%** placebo (`1,748 / 14,298`), lift **+7.60 pp** (95% `link_id`-clustered bootstrap CI `[5.78, 9.33]`, RR `1.621`, `169.9` estimated excess events). Positive lift holds across all 9 sensitivity specs.
  - **Clean-start check** (`pre_window_impact = false`): **17.51%** (`1,559`) vs **9.12%** (`10,514`), lift **+8.39 pp** (95% CI `[6.5, 10.43]`, RR `1.92`).
  - **Subgroups (paired placebos):** injury vs non-injury and high vs medium confidence show higher point-estimate lifts (`+9.24` vs `+6.01` pp; `+9.46` vs `+5.19` pp), though 95% CIs overlap.
- **Main files:** `configs/crashes.yaml`, `configs/incidents.yaml`, `configs/street_aliases.yaml`, `src/urbanflow/ingestion/crash_loader.py`, `src/urbanflow/incidents/impact.py`, `src/urbanflow/spark/crash_silver_job.py`, `dim_links_job.py`, `crash_match_job.py`, `incident_impact_job.py`, `docs/incident_impact_findings.md`, `scripts/regression_compare.py`.
- **Known limitations:** approximate/rounded NYPD crash timestamps, unknown travel direction, higher pre-window drop rate (`+3.78 pp` in `-60..0m`, addressed via clean-start check), non-causal Phase 4 baselines, Oct 12 outage, and clustered placebo correlation (addressed via link-clustered bootstrap).

## 12. Phase 7 outcome (22 Dec 2026)

- **Airflow stack:** `docker/airflow/Dockerfile` (`apache/airflow:3.4.1-python3.12` + `apache-airflow-providers-docker==4.6.1` with official 3.4.1 constraints) + `docker-compose.airflow.yml` (`postgres:16-alpine` + `airflow standalone` with `LocalExecutor`, `SimpleAuthManager` dev-only all-admins, `parallelism=2`, `max_active_tasks_per_dag=1`).
- **DockerOperator runtime:** Every task runs inside `urbanflow-spark:latest` mounting `URBANFLOW_HOST_PROJECT_DIR=E:/dev/urbanflow` at `/app` (`mount_tmp_dir=False`, `mem_limit=5g`). Verified with `airflow/dags/smoke_host_mount.py`.
- **Pipeline DAG (`airflow/dags/urbanflow_pipeline.py`):** 7 sequential tasks (`ingest_traffic` -> `ingest_crashes` -> `silver_gold_traffic` -> `crash_silver` -> `dim_links` -> `crash_match` -> `incident_impact`) with `start_month`, `end_month`, and `delta_mode` params; 2 retries (2m delay) on ingestion, 0 retries on Spark tasks.
- **Note on Windows checkpoints:** Existing `data/bronze/_checkpoints/*.json` store `part_files` with Windows backslashes (`nyc_dot_traffic_speeds\...`), while `completed` and `last_socrata_id` are unaffected so Linux container runs skip completed segments cleanly.
- **Docs:** `docs/airflow.md`.

## 13. Phase 8 outcome (23 Dec 2026)

- **Watermark ingestion & CDC:** `src/urbanflow/ingestion/live_loader.py` uses `:updated_at > (watermark + 1ms)` fast path (0-row immediate re-runs) plus `--reconcile-hours 6` daily safety net with pre-write deduplication against Bronze/Silver (`0` new rows on re-run after `5,999` traffic + `8,914` crash rescans), writing `source_updated_at` to Bronze (`docs/cdc.md`). `src/urbanflow/spark/crash_silver_job.py --cdc` enforces `analysis_start: "2026-09-01"` (`16,219` older rows excluded, not quarantined), full-recompute latest-wins CDC + atomic Delta overwrite (`25,458` accepted, `1` updated crash, `4,167` identical duplicates), and `data/delta/silver/crashes_history`. Traffic Silver stays insert-only (`0` mutations in `252` re-fetched rows).
- **Causal baselines:** `configs/analytics_causal.yaml` + `src/urbanflow/spark/causal_scoring_job.py` -> `data/delta/gold/live/observation_scores_causal` (backward-looking `link_dow_hour` 8w / `link_hour` 14d / `link_overall` 28d; incremental `MERGE` tracked in `_meta/causal_scored_batches`). Full validation (`1,802,565` rows in `68.42s`) shows `95.65%` condition agreement with non-causal `2026-11` (`0.62 mph` median abs diff) and `22.36%` cold-start `insufficient_history` in week 1 dropping to `<0.1%` in steady state (`docs/causal_baselines.md`).
- **Live Silver & serving tables:** `src/urbanflow/spark/live_job.py` (uses `_meta/live_processed_batches`) + `src/urbanflow/spark/current_congestion_job.py` -> `current_congestion` (84 rows), `congestion_snapshots`, 48h `recent_crashes`, and `source_freshness`.
- **Freshness monitoring, gates & Airflow:** `src/urbanflow/monitoring/freshness.py` (change-only alerts), `airflow/dags/urbanflow_live.py` (30m schedule), `airflow/dags/urbanflow_reconcile.py` (`02:17` IST), shared 1-slot Airflow pool `spark` across all 3 DAGs (`docs/live.md`), and redesigned `urbanflow.quality_gates` (hard Silver output-uniqueness invariants + soft duplicate-input warnings).
- **Reproducibility pinning & causal robustness (`incident_impact_job.py`):** `configs/incidents.yaml` pins `analysis_start`/`analysis_end` (`2026-09-01`..`2026-11-30`), restricts placebo windows to that window, and pins pre-December Delta snapshots (`observation_congestion v1`, `crash_link_matches v1`, `dim_links v2`, `crashes v1`). In the unpinned live variant, `+281` extra Sep–Nov matches (`+225` analysed pairs) came **100% from geometry drift** across `27` links in `dim_links` (`v2` → `v5`, where December rows carried different `encoded_poly_line` shapes) and **0** from the `2` new Sep–Nov crashes.
- **Known issue / next step:** `dim_links` should be versioned (SCD type 2 with `valid_from`/`valid_to`, or pinned per analysis window) so geometry changes are tracked instead of silently replacing old shapes.

| Variant | Crash % | Placebo % | Lift (pp) | 95% CI | RR | Analysed | Placebo windows |
|---|---:|---:|---:|---|---:|---:|---:|
| Published / Snapshot + placebo fix | 19.82 | 12.23 | +7.60 | [5.78, 9.33] | 1.621 | 2,235 | 14,298 |
| Live data + placebo fix | 20.20 | 12.18 | +8.03 | [6.08, 9.97] | 1.659 | 2,460 | 15,638 |
| Causal baselines + placebo fix | 19.21 | 12.07 | +7.14 | [5.25, 9.12] | 1.591 | 2,421 | 15,434 |

## 14. Phase 9 & Release Polish (27 Dec 2026)

- **Coverage facts (verified directly from `gold/observation_congestion`):** `74` segments started reporting on `2026-09-01`, `8` on `2026-09-02`, and `2` West Shore Expwy segments (`4616203`, `4616215`) on `2026-11-03`; all `84` segments had `0` readings on `2026-10-12` (full-day sensor outage), and mid-period white bands are transient sensor dropouts.
- **Interactive Dashboard (`dashboard/`):** Read-only, Spark-free 6-page Streamlit app (`Overview`, `Live Map`, `Road Explorer`, `Crash Impact`, `Pipeline Health`, `About & Method`) with friendly expressway names across all 84 corridors, ET timestamps, chronological `0..23` best-time-to-drive analysis, horizontal sensitivity forest plot, and discrete 3-level coverage heatmap. Live at `https://urbanflow-isha.streamlit.app`.
- **Demo snapshot & Cloud deployment (`demo_data/`, `docs/deployment.md`):** `scripts/export_demo_snapshot.py` exports a `17.74 MB` zstd Parquet + sanitized JSON snapshot (`17` files, max `10.19 MB`) with `MANIFEST.json` SHA-256 checksums. `URBANFLOW_DATA_MODE` (`local` vs `demo`, auto-detected) serves identical numbers in Cloud mode (`329.0 MB` peak RSS, verified in clean `python:3.12-slim` container and `tests/dashboard/test_demo_parity.py`).
- **CI/CD & Repo hygiene:** `.github/workflows/ci.yml` (`lint`, `unit-tests` 3.12/3.14, `dag-integrity` Airflow 3.4.1, `dashboard` demo parity) and `.github/workflows/spark.yml` (Java 17 + PySpark 4.3 + Delta 4.5 on `tests/fixtures/traffic_sample.json` including DST day `2026-11-01`). Exploratory scripts moved to `scripts/exploration/`; MIT `LICENSE` (`Copyright (c) 2026 Isha`).

## 15. Standing decisions

- Spark replaces **compute** for Silver and Gold only. Bronze ingestion stays in Python (API-bound).
- Existing pandas modules are **not modified**; they are the reference implementation.
- New analytics (Phase 6+) are built in Spark on the Delta tables under `data/delta/`.
- Fixes for known issues happen in both engines together.
