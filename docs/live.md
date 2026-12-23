# UrbanFlow Near-Real-Time Layer (Phase 8)

UrbanFlow's live path runs on a 30-minute cadence alongside the monthly historical pipeline, using watermark ingestion, backward-looking causal baselines, and change-only freshness monitoring.

## Architecture

```mermaid
flowchart LR
    T_API["Socrata Traffic (i4gi-tjb9)"] -->|":updated_at > wm+1ms"| LT["live_ingest_traffic"]
    C_API["Socrata Crashes (h9gi-nx95)"] -->|":updated_at > wm+1ms"| LC["live_ingest_crashes"]
    LT --> LC --> CHK{"check_new_data"}
    CHK -->|"new_rows > 0"| LJ["live_silver_causal (live_job)"]
    LJ --> CSC["crash_silver_cdc"]
    CHK -->|"0 new rows (skip)"| CC["current_congestion"]
    CSC --> CC
    CC --> FC["freshness_check"]
```

## Cadence & Daily Reconciliation

- **`urbanflow_live` (`*/30 * * * *`, `catchup=False`, `max_active_runs=1`):** Runs `live_loader` in 1ms fast-path mode for traffic and crashes. When `new_rows == 0` for both, `check_new_data` skips `live_silver_causal` and `crash_silver_cdc`, while `current_congestion` and `freshness_check` still run (`trigger_rule="none_failed_min_one_success"`) because observation ages and staleness change over time.
- **`urbanflow_reconcile` (`17 2 * * *` `Asia/Kolkata`):** Separate daily DAG running `live_loader --reconcile-hours 6` with `>=` to close any theoretical sub-millisecond or late-commit gap; Silver deduplication handles overlap.

## Live Gold Tables (`data/delta/gold/live/`)

- `observation_scores_causal`: All valid Silver traffic observations scored with strictly backward-looking causal baselines (`link_dow_hour` 8w / `link_hour` 14d / `link_overall` 28d).
- `current_congestion`: Overwritten each run (84 rows) with the latest causal observation per link, `age_minutes`, `freshness_status`, and `dim_links` centroid coordinates.
- `congestion_snapshots`: Append-only history of `current_congestion` with `snapshot_at_utc`, partitioned by `snapshot_date`.
- `recent_crashes`: Crashes within 48 hours of the crash dataset's max crash time, spatially matched to `dim_links`.
- `source_freshness`: Append-only per-run lag & status log for `traffic` and `crashes`.

## Freshness Statuses & Change-Only Alerting

Configured in `configs/live.yaml`:
- `fresh`: lag `<= 30` minutes
- `delayed`: lag `<= 6` hours
- `stale`: lag `> 6` hours

`freshness_check` (`src/urbanflow/monitoring/freshness.py`) emits an alert (`type: "freshness"`) to `airflow/alerts/alerts.jsonl` (and Slack if `SLACK_WEBHOOK_URL` is set) **only when a source's status changes** (e.g., `init -> stale`, `fresh -> delayed`, or `stale -> fresh` recovery), preventing alert fatigue on repeated runs.

## Shared `spark` Pool

Every `DockerOperator` task across `urbanflow_pipeline`, `urbanflow_live`, and `urbanflow_reconcile` shares Airflow pool `spark` (`1` slot), guaranteeing at most one 5 GB `urbanflow-spark:latest` container runs at a time on a 16 GB laptop.

## Data Freshness Note

NYC Open Data's copy of `i4gi-tjb9` has been stale since `2026-12-11` (`13:13:17` local time), so `urbanflow_live` reports `traffic` as `stale` by design. Replacing `i4gi-tjb9` with a live DOT feed (or 511NY feed) requires only pointing `live_loader` at the new endpoint while keeping the watermark, causal scoring, `current_congestion`, and freshness alerting architecture unchanged.
