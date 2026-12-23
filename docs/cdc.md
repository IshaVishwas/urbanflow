# Watermark Ingestion & Crash Silver CDC (Phase 8)

## Watermark Design (`src/urbanflow/ingestion/live_loader.py`)

- **Field:** Socrata system column `:updated_at` (indexed and <2s on both `i4gi-tjb9` and `h9gi-nx95`), stored in `data/bronze/_watermarks/<source>.json` (`traffic.json`, `crashes.json`).
- **Initialization:** When a watermark file does not exist, `live_loader` initializes it from the max `data_as_of_local` (`traffic_speeds`) or `crash_datetime_local` (`crashes`) in Silver, converted from `America/New_York` to UTC.
- **Boundary Fix (1ms Fast Path + Daily Reconcile Safety Net):**
  - Socrata stores `:updated_at` with sub-millisecond precision while serializing ISO strings truncated to milliseconds. Filtering `:updated_at > '<ms>'` therefore re-fetches rows sharing that exact millisecond.
  - **Fast path (default):** queries `:updated_at > (watermark + 1 millisecond)`. Because the watermark only advances after all pages are written successfully, every row in the boundary millisecond was already fetched, so an immediate second run returns `0` rows.
  - **Safety net (`--reconcile-hours N`, e.g. `6`):** queries `:updated_at >= (watermark - N hours)` to catch any theoretical sub-millisecond edge case or late-committed Socrata transaction; Silver deduplication cleanly handles overlap.
- **`source_updated_at` Column:** New `live_loader` Bronze files store `source_updated_at` explicitly; older Bronze files lack it, so Spark reads with `mergeSchema=true` and falls back to `raw_json` (`:updated_at`) for crashes when present (or `NULL` = oldest).

## Crash Silver Latest-Wins CDC (`src/urbanflow/spark/crash_silver_job.py --cdc`)

- **Analysis Window (`analysis_start: "2026-09-01"` in `configs/crashes.yaml`):** Live `:updated_at` queries return historical edits (e.g., 2013–2025 crashes). Bronze retains all rows; Crash Silver excludes valid crashes earlier than `analysis_start` before validation (never quarantined) and counts them under `out_of_analysis_window` by year.
- **How CDC is Implemented (Full Recompute + Atomic Delta Overwrite):** `crash_silver_job --cdc` reads all crash Bronze files (immutable), ranks each `collision_id` by `source_updated_at DESC NULLS LAST, ingested_at_utc DESC NULLS LAST, bronze_batch_id DESC, socrata_row_id DESC`, and writes `data/delta/silver/crashes`, `crashes_quarantine`, and `crashes_history` using atomic Delta `mode("overwrite")` (`overwriteSchema=true`).
  - **Identical republishes** (`content_hash` matches the winner) are routed to `crashes_quarantine` as `duplicate_collision_id`.
  - **Superseded older versions** (`content_hash` differs) are NOT counted as errors; they are derived on each run and archived in `data/delta/silver/crashes_history` with `superseded_at` and `superseded_by_batch`.
- **Why Full Recompute + Overwrite is Valid Here (and When to Switch to `MERGE`):** At NYC crash scale (~25k accepted rows, ~40s runtime), recomputing from immutable Bronze on each run is simpler, avoids partial-state drift, and remains atomic via Delta's transaction log. Switch to incremental Delta `MERGE` (as used in Traffic Silver) if the crash table grows into millions of rows or recompute cost becomes significant.
- **Downstream Recompute:** `CrashSilverJob` reports `changed_collision_ids` (changes to datetime, coordinates, streets, or injury/fatal counts). `crash_match` and `incident_impact` only need re-running when a changed crash falls inside the traffic coverage window.

## Why Traffic Silver Stays Insert-Only

- Probing re-fetched traffic observations (`252 / 252` overlapping rows) showed `0` field-level mutations: NYC DOT traffic speed readings are immutable 5-minute sensor snapshots. Traffic Silver therefore remains insert-only (`MERGE ... WHEN NOT MATCHED INSERT`).

