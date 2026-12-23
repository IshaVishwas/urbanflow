# UrbanFlow PySpark Pipeline (Phase 4)

The PySpark engine runs inside Docker (`python:3.12-slim-bookworm` + `openjdk-17-jre-headless` + `pyspark==4.3.0`) and reproduces the pandas Silver and Gold pipelines with verified parity.

## 1. Build & Run Commands

```bash
# Build the Spark Docker image
docker compose build

# Run all Spark tests (session, Silver parity, Gold parity)
docker compose run --rm spark

# Run the full Silver -> Gold pipeline in one SparkSession
docker compose run --rm spark python -m urbanflow.spark.run_all

# Or run individual stages
docker compose run --rm spark python -m urbanflow.spark.silver_job
docker compose run --rm spark python -m urbanflow.spark.gold_job

# Generate the side-by-side pandas vs Spark parity report
docker compose run --rm spark python scripts/compare_parity.py
```

## 2. Session & Timestamp Configuration

`urbanflow.spark.session.get_spark` configures:
- `spark.sql.session.timeZone = "UTC"`: ensures UTC timestamps (`data_as_of_utc`, `ingested_at_utc`, `processed_at_utc`) are never shifted by container local time.
- `spark.sql.parquet.inferTimestampNTZ.enabled = "true"`: preserves `data_as_of_local` (naive `America/New_York` wall-clock time) as `TIMESTAMP_NTZ` instead of coercing it to `TIMESTAMP` (UTC).
- `spark.sql.sources.partitionColumnTypeInference.enabled = "false"`: keeps Hive-partitioned `link_id` directories (`link_id=4616253/`) as `STRING` rather than inferring `INT`.
- `spark.sql.shuffle.partitions`: defaults to `8` (overridable via `URBANFLOW_SPARK_SHUFFLE_PARTITIONS`).

## 3. Silver Design (`silver_job.py`)

1. **Bronze Ingestion Read**: reads `data/bronze/nyc_dot_traffic_speeds` with `recursiveFileLookup=true` and an explicit schema derived from `BRONZE_ARROW_SCHEMA`.
2. **Row Validation (`mapInPandas`)**: calls `urbanflow.quality.validators.validate_single_record` directly on each row, passing a single `silver_run_id` and `processed_at_utc` across all partitions and emitting a unified schema.
3. **Deterministic Window Deduplication**:
   - Ordered by `(ingested_at_utc, bronze_batch_id, socrata_row_id, link_id, raw_data_as_of)`.
   - Non-empty `socrata_row_id` rank > 1 is quarantined with `duplicate_socrata_row_id` (appended once if already quarantined).
   - Remaining accepted rows are deduplicated by `(link_id, data_as_of_local)` for unambiguous timestamps, or `(link_id, data_as_of_local, speed_mph, travel_time_seconds)` for DST-ambiguous rows (`duplicate_observation_key`).
4. **Reconciliation & Atomic Swap**: verifies `input_rows == accepted + quarantined`, stages Hive-partitioned Parquet (`link_id`, `year`), swaps into `data/spark/silver/`, and writes POSIX-formatted JSON reports.

## 4. Gold Episode-Level Baseline Design (`gold_job.py`)

All observations sharing a `(link_id, local_date, hour_of_day)` episode share the same reference pool. Rather than scanning per observation, `SparkGoldJob` computes exact `percentile()` quartiles once per `(tier_key, episode)` via a distinct-episode join:

```mermaid
flowchart LR
    OBS["Valid Observations (status=0)"] --> EP["Distinct (tier_key, local_date, episode)"]
    OBS --> POOL["Baseline Pool (speed >= 0, non-zero)"]
    EP -->|"Join on tier_key + episode != pool.episode"| DH["link_dow_hour stats"]
    EP -->|"Join on tier_key + episode != pool.episode"| HR["link_hour stats"]
    EP -->|"Join on link_id + date/episode exclusion"| OV["link_overall stats"]
    DH -->|"Left Join + COALESCE"| SCORE["Observation Congestion & Metrics"]
    HR -->|"Left Join + COALESCE"| SCORE
    OV -->|"Left Join + COALESCE"| SCORE
    SCORE --> ROLL["Hourly & Borough Rollups"]
```

- Exact quantiles use Spark `percentile()` (not `percentile_approx()`).
- Rounding uses half-even `bround()` (4 decimals; intensity 2 decimals), matching Python `round()`.
- Condition classification uses the **unrounded** `speed_reduction_pct`.

## 5. Small-Files Fix

Before writing each Hive-partitioned dataset, both `silver_job.py` and `gold_job.py` call `.repartition(*partition_cols)` so each partition directory contains a single Snappy-compressed Parquet file instead of one file per shuffle task.

## 6. Known Limitations

- **Leave-one-out mode not ported**: `exclude_same_episode_when_multi_date=False` raises `NotImplementedError` in `SparkGoldJob` (Phase 4 only ports the leakage-free episode-exclusion path).
- **Non-causal historical baselines**: baselines use all other dates in the dataset (including future dates), which is appropriate for historical analysis; trailing-window causal baselines are planned for Phase 8.
- **`segment_baselines` table**: reproduces the pandas reference behavior verbatim (full pool without episode exclusion), preserving parity with Phase 3.
- **Test suite memory constraint (3 GB driver / 5 GB container)**: Running all 23 Spark tests in one JVM session can exhaust the 3 GB driver heap when `tests/spark/test_incremental.py` runs after 15 prior Delta tests. Run the suite in two parts (`pytest tests/spark --ignore=tests/spark/test_incremental.py -m spark` and `pytest tests/spark/test_incremental.py -m spark`).
