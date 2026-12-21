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

## What Comes Next

- **Incremental `MERGE`**: replace full-table `overwrite` with key-based `MERGE INTO` on `(socrata_row_id)` / `(link_id, data_as_of_local)` so daily or micro-batch loads only reprocess new or updated partitions.
