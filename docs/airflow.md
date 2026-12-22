# UrbanFlow Airflow Orchestration (Phase 7)

UrbanFlow uses **Apache Airflow 3.4.1** (`apache/airflow:3.4.1-python3.12`) with `apache-airflow-providers-docker==4.6.1` to orchestrate the full lakehouse pipeline. Airflow only schedules and monitors; every task executes inside the existing `urbanflow-spark:latest` image via `DockerOperator`, keeping a single runtime environment.

## Start and Stop

Prerequisite: build `urbanflow-spark:latest` first (`docker compose build`).

```bash
# Build and start Airflow + Postgres in the background
docker compose -f docker-compose.airflow.yml build
docker compose -f docker-compose.airflow.yml up -d

# Stop (preserves Postgres metadata volume)
docker compose -f docker-compose.airflow.yml down
```

- **Web UI:** [http://localhost:8080](http://localhost:8080)
- **Logs:** stored locally under `./airflow/logs/` (git-ignored) and viewable in the UI.

## Triggering `urbanflow_pipeline`

The `urbanflow_pipeline` DAG is manual-trigger (`schedule=None`, `catchup=False`) with three runtime parameters:

- `start_month` (default `"2026-11"`)
- `end_month` (default `"2026-11"`)
- `delta_mode` (default `"incremental"`, options: `"incremental"` | `"full"`)

Trigger from the UI (**Trigger DAG w/ config**) or via CLI:

```bash
docker compose -f docker-compose.airflow.yml exec airflow airflow dags unpause urbanflow_pipeline
docker compose -f docker-compose.airflow.yml exec airflow airflow dags trigger urbanflow_pipeline \
  --conf '{"start_month":"2026-11","end_month":"2026-11","delta_mode":"incremental"}'
```

### Task Order & Retries

`ingest_traffic` (retries: 2, 2m delay) -> `ingest_crashes` (retries: 2, 2m delay) -> `silver_gold_traffic` (retries: 0) -> `crash_silver` (retries: 0) -> `dim_links` (retries: 0) -> `crash_match` (retries: 0) -> `incident_impact` (retries: 0).

## Host Path Setting (Windows Docker Desktop)

`DockerOperator` asks the host Docker daemon to bind-mount the project directory at `/app` inside each `urbanflow-spark:latest` task container. Set `URBANFLOW_HOST_PROJECT_DIR` in `.env` (see `.env.example`):

```dotenv
URBANFLOW_HOST_PROJECT_DIR=E:/dev/urbanflow
```

`mount_tmp_dir=False` is set on every `DockerOperator` task (required on Docker Desktop for Windows). You can verify the mount at any time with the `smoke_host_mount` DAG.

## Memory Notes (16 GB Laptop / 8 GB WSL)

- `AIRFLOW__CORE__PARALLELISM=2` and `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1` ensure **at most one** `urbanflow-spark:latest` container runs at a time.
- Container limits: Postgres `512m`, Airflow `2g`, each Spark task `5g` (`URBANFLOW_SPARK_DRIVER_MEMORY=3g`).

## Dev-Only Security Notes

This Compose stack is strictly for **local development**:

- **No-login admin UI:** `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` treats every UI/API visitor as an Admin without authentication. Never expose port `8080` on a shared or public network.
- **Docker socket mount:** `/var/run/docker.sock` is mounted into the Airflow container with `group_add: ["0"]` so `DockerOperator` can launch sibling containers. Access to the Docker socket is equivalent to root access on the Docker host.
- **Secrets:** `SOCRATA_APP_TOKEN` is loaded from `.env` via `env_file` and passed into task containers at runtime without being written to DAG files or logs.
