# Delta Lake Storage (Phase 5)

UrbanFlow stores Spark Silver and Gold outputs as **Delta Lake** tables by default (`output_format: "delta"` in `configs/spark.yaml`).

## Why Delta Lake?

- **Atomic Commits**: Delta's `_delta_log` transaction log makes every table overwrite atomic without manual staging-directory swaps.
- **Version History**: every write creates a new immutable table version (`0`, `1`, `2`, ...) with operation metrics and timestamps.
- **Time Travel**: readers can query any prior snapshot using `versionAsOf` or `timestampAsOf` for auditing or rollback.
- **Schema Enforcement**: Delta validates column names and types against the table schema on every write (with explicit `overwriteSchema=true` on full-refresh runs).

## Table Layout

- **Silver**:
  - `data/delta/silver/traffic_speeds` (partitioned by `link_id`, `year`)
  - `data/delta/silver/quarantine` (partitioned by `link_id`, `year`)
  - `data/delta/silver/_reports/` (quality report JSONs with `"format": "delta"` and `"delta_versions"`)
- **Gold**:
  - `data/delta/gold/segment_baselines` (partitioned by `link_id`)
  - `data/delta/gold/observation_congestion` (partitioned by `link_id`, `year`)
  - `data/delta/gold/hourly_segment_metrics` (partitioned by `link_id`, `year`)
  - `data/delta/gold/borough_period_metrics` (partitioned by `borough`, `year`)
  - `data/delta/gold/_reports/` (gold report JSONs with `"format": "delta"` and `"delta_versions"`)

Parquet mode remains available via `--format parquet` (writing to `data/spark/`).

## Inspecting History & Time Travel

```bash
# Run full pipeline in Delta mode
docker compose run --rm spark python -m urbanflow.spark.run_all --format delta

# Inspect Delta history for Silver traffic_speeds
docker compose run --rm spark python -c "from urbanflow.spark.session import get_spark; s = get_spark('hist'); s.sql('DESCRIBE HISTORY delta.\`data/delta/silver/traffic_speeds\`').show(truncate=False); s.stop()"

# Time travel to version 0
docker compose run --rm spark python -c "from urbanflow.spark.session import get_spark; s = get_spark('tt'); print(s.read.format('delta').option('versionAsOf', 0).load('data/delta/silver/traffic_speeds').count()); s.stop()"
```

## Incremental Loads

`python -m urbanflow.spark.run_all --format delta --mode incremental` processes only Bronze `batch_id`s not yet recorded in `<delta_root>/_meta/processed_batches`, ordered by minimum `ingested_at_utc` (optionally capped with `--max-batches N`).

### Design
- **Batch Tracking**: `<delta_root>/_meta/processed_batches(batch_id, bronze_rows, processed_at_utc, silver_version, gold_mode)` is updated **only after** both Silver and Gold succeed. If no new batches exist, the pipeline prints `No new Bronze batches` and creates no new Delta versions.
- **Silver Cross-Run Dedup & `MERGE`**: new rows are validated via `mapInPandas` and deduplicated within the run, then checked against existing Silver (`traffic_speeds` and `quarantine`). **Existing rows win** because they have earlier `ingested_at_utc` timestamps, matching the full-refresh sort order. Accepted rows are written with Delta `MERGE` on `socrata_row_id` (`WHEN NOT MATCHED INSERT`), and quarantined rows with `MERGE` on `(socrata_row_id, bronze_batch_id, rejection_reasons)`.
- **Crash Safety**: when checking new rows against existing Silver, any existing rows whose `bronze_batch_id` belongs to the batches currently being processed are ignored (they may be leftovers from a crashed earlier attempt), and the subsequent `MERGE` is idempotent.
- **Per-Link Gold Recompute**: baselines for a link depend only on that link's Silver rows. `SparkGoldJob.run_incremental` recomputes `segment_baselines`, `observation_congestion`, and `hourly_segment_metrics` using all Silver rows of the `affected_links` only, writing each via Delta `replaceWhere "link_id IN (...)"`. `borough_period_metrics` is recomputed from the full `observation_congestion` Delta table.

### Real-Data Incremental Demo Results (`data/delta_incremental_demo`)

| Run | Batch ID | Links | Bronze Input | Silver Accepted | Silver Quarantined | Silver (s) | Gold (s) | Total (s) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | `20261207T224745Z_e43c61d0` | 3 | 6,078 | 4,659 | 1,419 | 41.45 | 27.09 | 68.53 |
| 2 | `20261221T152214Z_cb460475` | 10 | 86,454 | 86,333 | 121 | 82.83 | 39.84 | 122.67 |
| 3 | `20261221T153216Z_1d549095` | 84 | 709,826 | 549,552 | 160,274 | 143.71 | 93.21 | 236.93 |
| 4 | `20261221T153910Z_ba341bee` | 84 | 708,318 | 587,351 | 120,967 | 179.56 | 110.16 | 289.73 |
| 5 | `20261221T160723Z_be043af1` | 74 | 639,502 | 574,670 | 64,832 | 211.48 | 126.77 | 338.25 |
| 6 | — | — | 0 | 0 | 0 | — | — | `No new Bronze batches` |

Comparing `data/delta_incremental_demo` against the full-refresh `data/delta`:
- `silver/traffic_speeds` (1,802,565 rows), `silver/quarantine` (347,613 rows), and `gold/observation_congestion` (1,802,565 rows) match bit-for-bit (`xxhash64` XOR + SUM).
- `gold/segment_baselines` (16,195 rows), `gold/hourly_segment_metrics` (157,640 rows), and `gold/borough_period_metrics` (2,223 rows) have 0 non-float mismatches and max float difference `<= 0.01` (`avg_congestion_intensity` half-even rounding boundary) / `<= 0.0001` (`avg_speed_mph`, `baseline_mean_mph`).

