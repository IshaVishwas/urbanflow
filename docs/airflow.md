# UrbanFlow Airflow Orchestration (Phase 7)

UrbanFlow uses **Apache Airflow 3.4.1** (`apache/airflow:3.4.1-python3.12`) with `apache-airflow-providers-docker==4.6.1` to orchestrate the full lakehouse pipeline. Airflow only schedules, checks gates, and monitors; every ingestion, Spark, and quality-gate task executes inside `urbanflow-spark:latest` via `DockerOperator`.

## DAG Flow

```mermaid
flowchart LR
    IT["ingest_traffic (retries=2, 30m)"] --> IC["ingest_crashes (retries=2, 30m)"]
    IC --> SC1{"check_any_new_data<br/>(skip if 0 new rows)"}
    SC1 -->|new data or force| SGT["silver_gold_traffic (30m)"]
    SGT --> GS["gate_silver_traffic (5m)"]
    GS --> GG["gate_gold_traffic (5m)"]
    GG --> SC2{"check_crash_or_batch_data<br/>(skip if no crashes/batches)"}
    SC2 -->|new crashes/batches or force| CS["crash_silver (30m)"]
    CS --> GC["gate_crashes (5m)"]
    GC --> DL["dim_links (30m)"]
    DL --> GD["gate_dim_links (5m)"]
    GD --> CM["crash_match (30m)"]
    CM --> GM["gate_crash_match (5m)"]
    GM --> II["incident_impact (30m)"]
    II --> GI["gate_incident_impact (5m)"]
```

## Start and Stop

Prerequisite: build `urbanflow-spark:latest` first (`docker compose build`).

```bash
docker compose -f docker-compose.airflow.yml build
docker compose -f docker-compose.airflow.yml up -d
docker compose -f docker-compose.airflow.yml down
```

- **Web UI:** [http://localhost:8080](http://localhost:8080)
- **Logs:** `./airflow/logs/` (git-ignored)
- **DAG integrity tests (inside Airflow container):**
  ```bash
  docker compose -f docker-compose.airflow.yml exec airflow python -m pytest /opt/airflow/tests/airflow/test_dag_integrity.py -v
  ```

## Schedule, Manual Triggers & Backfills

- **Monthly schedule:** `17 3 15 * *` in `Asia/Kolkata` (`catchup=False`), running on the 15th at 03:17 IST (accounting for ~10-day NYC Socrata lag). Scheduled and backfill runs derive the **previous calendar month** from `data_interval_start`.
- **Manual parameters:** `start_month` (`"2026-11"`), `end_month` (`"2026-11"`), `delta_mode` (`"incremental"` | `"full"`), `force_downstream` (`false`), and `gate_override_max_quarantine_share` (`null`, for failure testing).
  ```bash
  docker compose -f docker-compose.airflow.yml exec airflow airflow dags trigger urbanflow_pipeline \
    --conf '{"start_month":"2026-11","end_month":"2026-11","delta_mode":"incremental","force_downstream":true}'
  ```
- **Backfill:**
  ```bash
  docker compose -f docker-compose.airflow.yml exec airflow airflow backfill create \
    --dag-id urbanflow_pipeline --from-date 2026-10-01 --to-date 2026-12-20 --reprocess-behavior none
  ```
  Note: unpausing a scheduled DAG with `catchup=False` still creates the single latest missed scheduled run automatically (e.g. `scheduled__2026-12-14T21:47:00+00:00` for the 15 Dec 03:17 IST interval). When `airflow backfill create` runs with `--reprocess-behavior none`, it skips creating a duplicate run for any `logical_date` that already has a DAG run.

## Status Files & Data-Aware Skipping

- `./data` is mounted read-only into the Airflow container at `/opt/airflow/data:ro`.
- `backfill.py`, `crash_loader.py`, and `run_all.py` accept `--status-file` and write JSON under `data/_runs/<sanitized_run_id>/` (`new_rows`, `months`, `new_batches`, `status`, `silver_version`, `gold_versions`).
- `check_any_new_data` skips all Spark/gate stages (`skipped` state) when `ingest_traffic.new_rows == 0` and `ingest_crashes.new_rows == 0` (unless `force_downstream=true`).
- `check_crash_or_batch_data` skips `crash_silver` through `gate_incident_impact` when `ingest_crashes.new_rows == 0` and `silver_gold_traffic.new_batches` is empty (unless `force_downstream=true`).

## Data-Quality Gates (`configs/quality_gates.yaml`)

Each stage is validated by `python -m urbanflow.quality_gates --stage <stage> --run-dir <dir>` (5-minute timeout):

- `silver_traffic`: reconciliation true, `accepted_rows > 0`, quarantine share `<= 0.25`, duplicate `socrata_row_id` share `<= 0.01`.
- `gold_traffic`: `observation_congestion` rows == Silver accepted rows, `insufficient_history` share `<= 0.01`.
- `crashes`: crash reconciliation true, quarantine share `<= 0.10`.
- `dim_links`: row count == `configs/links_active.yaml` link count, all links `ok` or `repaired`.
- `crash_match`: `>= 1` high-confidence match, `unmapped_aliases == 0`.
- `incident_impact`: `analysed_pairs > 0`, primary 95% bootstrap CI computed.

## Failure Alerts

Both DAG-level and task-level `on_failure_callback` (`on_failure_alert`) append a JSON line (`dag_id`, `run_id`, `task_id`, `try_number`, `error`, `timestamp`) to `./airflow/alerts/alerts.jsonl` (git-ignored) and log it. If `SLACK_WEBHOOK_URL` is set in `.env`, a short alert is also posted to Slack; if unset, no error is raised.

## Host Path, Memory & Dev-Only Security Notes

- **Host path:** `URBANFLOW_HOST_PROJECT_DIR=E:/dev/urbanflow` in `.env` with `mount_tmp_dir=False`.
- **Memory:** `AIRFLOW__CORE__PARALLELISM=2` and `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1` ensure only one `5g` Spark container runs at a time (`Postgres 512m` + `Airflow 2g` + `Spark 5g`).
- **Dev-only security:** `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` (no login) and `/var/run/docker.sock` (`group_add: ["0"]`) are strictly for local development.
