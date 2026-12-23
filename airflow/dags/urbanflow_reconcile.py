"""Daily safety-net watermark reconciliation DAG (02:17 Asia/Kolkata)."""

from __future__ import annotations

import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag
from docker.types import Mount

if str(Path(__file__).resolve().parent.parent / "plugins") not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "plugins"))

from urbanflow_alerts import on_failure_alert

HOST_PROJECT_DIR = os.environ.get("URBANFLOW_HOST_PROJECT_DIR", "E:/dev/urbanflow")
SPARK_ENV = {
    "PYTHONPATH": "/app/src",
    "URBANFLOW_SPARK_MASTER": "local[4]",
    "URBANFLOW_SPARK_DRIVER_MEMORY": "3g",
    "SOCRATA_APP_TOKEN": os.environ.get("SOCRATA_APP_TOKEN", ""),
}


@dag(
    dag_id="urbanflow_reconcile",
    start_date=pendulum.datetime(2026, 12, 22, 2, 17, tz="Asia/Kolkata"),
    schedule="17 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["urbanflow", "reconcile", "live"],
    doc_md="Daily 6-hour safety-net watermark reconciliation for traffic and crashes.",
    on_failure_callback=on_failure_alert,
)
def urbanflow_reconcile() -> None:
    reconcile_traffic = DockerOperator(
        task_id="reconcile_traffic",
        image="urbanflow-spark:latest",
        command="python -m urbanflow.ingestion.live_loader --source traffic --reconcile-hours 6",
        mount_tmp_dir=False,
        auto_remove="success",
        mem_limit="5g",
        mounts=[Mount(source=HOST_PROJECT_DIR, target="/app", type="bind")],
        environment=SPARK_ENV,
        docker_url="unix://var/run/docker.sock",
        pool="spark",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=20),
        on_failure_callback=on_failure_alert,
    )
    reconcile_crashes = DockerOperator(
        task_id="reconcile_crashes",
        image="urbanflow-spark:latest",
        command="python -m urbanflow.ingestion.live_loader --source crashes --reconcile-hours 6",
        mount_tmp_dir=False,
        auto_remove="success",
        mem_limit="5g",
        mounts=[Mount(source=HOST_PROJECT_DIR, target="/app", type="bind")],
        environment=SPARK_ENV,
        docker_url="unix://var/run/docker.sock",
        pool="spark",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=20),
        on_failure_callback=on_failure_alert,
    )

    reconcile_traffic >> reconcile_crashes


urbanflow_reconcile()
