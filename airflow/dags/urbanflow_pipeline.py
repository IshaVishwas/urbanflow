"""End-to-end UrbanFlow lakehouse pipeline orchestrated by Airflow via DockerOperator."""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import Param, dag, task
from docker.types import Mount

LOGGER = logging.getLogger("urbanflow.airflow.pipeline")

HOST_PROJECT_DIR = os.environ.get("URBANFLOW_HOST_PROJECT_DIR", "E:/dev/urbanflow")
AIRFLOW_DATA_DIR = Path(os.environ.get("URBANFLOW_AIRFLOW_DATA_DIR", "/opt/airflow/data"))
ALERTS_PATH = Path(os.environ.get("URBANFLOW_ALERTS_PATH", "/opt/airflow/alerts/alerts.jsonl"))

SPARK_ENV = {
    "PYTHONPATH": "/app/src",
    "URBANFLOW_SPARK_MASTER": "local[4]",
    "URBANFLOW_SPARK_DRIVER_MEMORY": "3g",
    "SOCRATA_APP_TOKEN": os.environ.get("SOCRATA_APP_TOKEN", ""),
}

SAFE_RUN_ID = "{{ run_id | replace(':', '_') | replace('+', '_') }}"
START_MONTH_EXPR = (
    "{% if dag_run.run_type in ('scheduled', 'backfill') and data_interval_start %}"
    "{{ data_interval_start.in_timezone('Asia/Kolkata').subtract(months=1).strftime('%Y-%m') }}"
    "{% else %}{{ params.start_month }}{% endif %}"
)
END_MONTH_EXPR = (
    "{% if dag_run.run_type in ('scheduled', 'backfill') and data_interval_start %}"
    "{{ data_interval_start.in_timezone('Asia/Kolkata').subtract(months=1).strftime('%Y-%m') }}"
    "{% else %}{{ params.end_month }}{% endif %}"
)

DAG_DOC = """
### UrbanFlow Pipeline (Phase 7 — Production-Grade)

Orchestrates the full UrbanFlow medallion & incident-impact pipeline inside `urbanflow-spark:latest`:

1. **ingest_traffic / ingest_crashes**: Resumable monthly Socrata loaders writing status JSON under `data/_runs/<run_id>/`.
2. **check_any_new_data**: Short-circuits all Spark stages when both loaders wrote `0` new rows (unless `force_downstream=true`).
3. **silver_gold_traffic** + **gate_silver_traffic** + **gate_gold_traffic**: Traffic Silver & Gold Delta tables with reconciliation, quarantine-share, duplicate-ID, and baseline-coverage gates.
4. **check_crash_or_batch_data**: Short-circuits downstream crash/impact stages when no new crashes and no new traffic batches arrived (unless `force_downstream=true`).
5. **crash_silver -> dim_links -> crash_match -> incident_impact** (each followed by its `gate_*` task).
"""


def on_failure_alert(context: dict[str, Any]) -> None:
    """Append a structured failure alert to airflow/alerts/alerts.jsonl and optionally post to Slack."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    dag_obj = context.get("dag")
    exc = context.get("exception")

    run_id = dag_run.run_id if dag_run else (ti.run_id if ti else "unknown")
    task_id = ti.task_id if ti else None
    gate_reason = ""
    if task_id and run_id != "unknown":
        status_data = _read_status(run_id, task_id)
        gate_reason = str(status_data.get("reason") or "").strip()

    error_str = f"{type(exc).__name__}: {exc}" if exc else "unknown_error"
    if gate_reason:
        error_str = f"{gate_reason} ({error_str})"

    record = {
        "dag_id": dag_obj.dag_id if dag_obj else (ti.dag_id if ti else "unknown"),
        "run_id": run_id,
        "task_id": task_id,
        "try_number": ti.try_number if ti else None,
        "error": error_str,
        "gate_reason": gate_reason or None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    ALERTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ALERTS_PATH.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")
    LOGGER.error("UrbanFlow failure alert: %s", json.dumps(record))

    webhook = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
    if webhook:
        try:
            detail = gate_reason or record["error"]
            msg = (
                f":rotating_light: *UrbanFlow failed* | dag=`{record['dag_id']}` "
                f"task=`{record['task_id']}` run=`{record['run_id']}` | {detail}"
            )
            req = urllib.request.Request(
                webhook,
                data=json.dumps({"text": msg}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            urllib.request.urlopen(req, timeout=10).close()
        except Exception as slack_exc:
            LOGGER.warning("Optional Slack alert failed: %s", slack_exc)


def _safe_run_id(run_id: str) -> str:
    return run_id.replace(":", "_").replace("+", "_")


def _read_status(run_id: str, name: str) -> dict[str, Any]:
    path = AIRFLOW_DATA_DIR / "_runs" / _safe_run_id(run_id) / f"{name}.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _docker_task(
    task_id: str,
    command: str,
    retries: int = 0,
    retry_delay: timedelta = timedelta(minutes=2),
    execution_timeout: timedelta = timedelta(minutes=30),
) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image="urbanflow-spark:latest",
        command=command,
        mount_tmp_dir=False,
        auto_remove="success",
        mem_limit="5g",
        mounts=[Mount(source=HOST_PROJECT_DIR, target="/app", type="bind")],
        environment=SPARK_ENV,
        docker_url="unix://var/run/docker.sock",
        pool="spark",
        retries=retries,
        retry_delay=retry_delay,
        execution_timeout=execution_timeout,
        on_failure_callback=on_failure_alert,
    )


@dag(
    dag_id="urbanflow_pipeline",
    start_date=pendulum.datetime(2026, 9, 15, 3, 17, tz="Asia/Kolkata"),
    schedule="17 3 15 * *",
    catchup=False,
    max_active_runs=1,
    tags=["urbanflow", "delta", "spark", "nyc"],
    doc_md=DAG_DOC,
    on_failure_callback=on_failure_alert,
    params={
        "start_month": Param("2026-11", type="string", description="Inclusive start month (YYYY-MM)"),
        "end_month": Param("2026-11", type="string", description="Inclusive end month (YYYY-MM)"),
        "delta_mode": Param(
            "incremental",
            type="string",
            enum=["incremental", "full"],
            description="Traffic Silver/Gold Delta mode",
        ),
        "force_downstream": Param(
            False,
            type="boolean",
            description="Run all Spark stages even when ingestion finds 0 new rows",
        ),
        "gate_override_max_quarantine_share": Param(
            None,
            type=["null", "number"],
            description="Optional test override for gate_silver_traffic max_quarantine_share",
        ),
    },
)
def urbanflow_pipeline() -> None:
    ingest_traffic = _docker_task(
        task_id="ingest_traffic",
        command=(
            "python -m urbanflow.ingestion.backfill "
            f"--start-month {START_MONTH_EXPR} "
            f"--end-month {END_MONTH_EXPR} "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/ingest_traffic.json"
        ),
        retries=2,
        execution_timeout=timedelta(minutes=30),
    )
    ingest_crashes = _docker_task(
        task_id="ingest_crashes",
        command=(
            "python -m urbanflow.ingestion.crash_loader "
            f"--start-month {START_MONTH_EXPR} "
            f"--end-month {END_MONTH_EXPR} "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/ingest_crashes.json"
        ),
        retries=2,
        execution_timeout=timedelta(minutes=30),
    )

    @task.short_circuit(execution_timeout=timedelta(minutes=5), on_failure_callback=on_failure_alert)
    def check_any_new_data(**context: Any) -> bool:
        params = context["params"]
        if bool(params.get("force_downstream", False)):
            return True
        run_id = context["dag_run"].run_id
        t_rows = int(_read_status(run_id, "ingest_traffic").get("new_rows", 0))
        c_rows = int(_read_status(run_id, "ingest_crashes").get("new_rows", 0))
        LOGGER.info("check_any_new_data: traffic_new=%d, crashes_new=%d", t_rows, c_rows)
        return (t_rows > 0) or (c_rows > 0)

    silver_gold_traffic = _docker_task(
        task_id="silver_gold_traffic",
        command=(
            "python -m urbanflow.spark.run_all "
            "--format delta --mode {{ params.delta_mode }} "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/silver_gold_traffic.json"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    gate_silver_traffic = _docker_task(
        task_id="gate_silver_traffic",
        command=(
            "python -m urbanflow.quality_gates --stage silver_traffic "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
            "{% if params.gate_override_max_quarantine_share is not none %}"
            " --override-max-quarantine-share {{ params.gate_override_max_quarantine_share }}"
            "{% endif %}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
    gate_gold_traffic = _docker_task(
        task_id="gate_gold_traffic",
        command=(
            "python -m urbanflow.quality_gates --stage gold_traffic "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )

    @task.short_circuit(execution_timeout=timedelta(minutes=5), on_failure_callback=on_failure_alert)
    def check_crash_or_batch_data(**context: Any) -> bool:
        params = context["params"]
        if bool(params.get("force_downstream", False)):
            return True
        run_id = context["dag_run"].run_id
        c_rows = int(_read_status(run_id, "ingest_crashes").get("new_rows", 0))
        batches = _read_status(run_id, "silver_gold_traffic").get("new_batches", [])
        LOGGER.info("check_crash_or_batch_data: crashes_new=%d, new_batches=%d", c_rows, len(batches))
        return (c_rows > 0) or (len(batches) > 0)

    crash_silver = _docker_task(
        task_id="crash_silver",
        command="python -m urbanflow.spark.crash_silver_job",
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    gate_crashes = _docker_task(
        task_id="gate_crashes",
        command=(
            "python -m urbanflow.quality_gates --stage crashes "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
    dim_links = _docker_task(
        task_id="dim_links",
        command="python -m urbanflow.spark.dim_links_job",
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    gate_dim_links = _docker_task(
        task_id="gate_dim_links",
        command=(
            "python -m urbanflow.quality_gates --stage dim_links "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
    crash_match = _docker_task(
        task_id="crash_match",
        command="python -m urbanflow.spark.crash_match_job",
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    gate_crash_match = _docker_task(
        task_id="gate_crash_match",
        command=(
            "python -m urbanflow.quality_gates --stage crash_match "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
    incident_impact = _docker_task(
        task_id="incident_impact",
        command="python -m urbanflow.spark.incident_impact_job",
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    gate_incident_impact = _docker_task(
        task_id="gate_incident_impact",
        command=(
            "python -m urbanflow.quality_gates --stage incident_impact "
            f"--run-dir /app/data/_runs/{SAFE_RUN_ID}"
        ),
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )

    any_new = check_any_new_data()
    crash_or_batch = check_crash_or_batch_data()

    (
        ingest_traffic
        >> ingest_crashes
        >> any_new
        >> silver_gold_traffic
        >> gate_silver_traffic
        >> gate_gold_traffic
        >> crash_or_batch
        >> crash_silver
        >> gate_crashes
        >> dim_links
        >> gate_dim_links
        >> crash_match
        >> gate_crash_match
        >> incident_impact
        >> gate_incident_impact
    )


urbanflow_pipeline()
