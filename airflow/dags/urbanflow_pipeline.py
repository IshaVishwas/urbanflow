"""End-to-end UrbanFlow lakehouse pipeline orchestrated by Airflow via DockerOperator."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import Param, dag
from docker.types import Mount

HOST_PROJECT_DIR = os.environ.get("URBANFLOW_HOST_PROJECT_DIR", "E:/dev/urbanflow")

SPARK_ENV = {
    "PYTHONPATH": "/app/src",
    "URBANFLOW_SPARK_MASTER": "local[4]",
    "URBANFLOW_SPARK_DRIVER_MEMORY": "3g",
    "SOCRATA_APP_TOKEN": os.environ.get("SOCRATA_APP_TOKEN", ""),
}

DAG_DOC = """
### UrbanFlow Pipeline (Phase 7)

Orchestrates the full UrbanFlow medallion & incident-impact pipeline inside `urbanflow-spark:latest`:

1. **ingest_traffic**: Resumable monthly Socrata `i4gi-tjb9` backfill (`urbanflow.ingestion.backfill`).
2. **ingest_crashes**: Resumable monthly Socrata `h9gi-nx95` loader (`urbanflow.ingestion.crash_loader`).
3. **silver_gold_traffic**: Traffic Silver + Gold Delta tables (`urbanflow.spark.run_all --format delta --mode <delta_mode>`).
4. **crash_silver**: Crash Silver validation, DST handling, and dedup (`urbanflow.spark.crash_silver_job`).
5. **dim_links**: Road-segment geometry table & lenient repair (`urbanflow.spark.dim_links_job`).
6. **crash_match**: Spatial crash-to-segment matching (`urbanflow.spark.crash_match_job`).
7. **incident_impact**: Placebo-controlled speed drop & recovery analysis (`urbanflow.spark.incident_impact_job`).
"""


def _docker_task(
    task_id: str,
    command: str,
    retries: int = 0,
    retry_delay: timedelta = timedelta(minutes=2),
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
        retries=retries,
        retry_delay=retry_delay,
    )


@dag(
    dag_id="urbanflow_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["urbanflow", "delta", "spark", "nyc"],
    doc_md=DAG_DOC,
    params={
        "start_month": Param("2026-11", type="string", description="Inclusive start month (YYYY-MM)"),
        "end_month": Param("2026-11", type="string", description="Inclusive end month (YYYY-MM)"),
        "delta_mode": Param(
            "incremental",
            type="string",
            enum=["incremental", "full"],
            description="Traffic Silver/Gold Delta mode",
        ),
    },
)
def urbanflow_pipeline() -> None:
    ingest_traffic = _docker_task(
        task_id="ingest_traffic",
        command=(
            "python -m urbanflow.ingestion.backfill "
            "--start-month {{ params.start_month }} "
            "--end-month {{ params.end_month }}"
        ),
        retries=2,
    )
    ingest_crashes = _docker_task(
        task_id="ingest_crashes",
        command=(
            "python -m urbanflow.ingestion.crash_loader "
            "--start-month {{ params.start_month }} "
            "--end-month {{ params.end_month }}"
        ),
        retries=2,
    )
    silver_gold_traffic = _docker_task(
        task_id="silver_gold_traffic",
        command=(
            "python -m urbanflow.spark.run_all "
            "--format delta --mode {{ params.delta_mode }}"
        ),
        retries=0,
    )
    crash_silver = _docker_task(
        task_id="crash_silver",
        command="python -m urbanflow.spark.crash_silver_job",
        retries=0,
    )
    dim_links = _docker_task(
        task_id="dim_links",
        command="python -m urbanflow.spark.dim_links_job",
        retries=0,
    )
    crash_match = _docker_task(
        task_id="crash_match",
        command="python -m urbanflow.spark.crash_match_job",
        retries=0,
    )
    incident_impact = _docker_task(
        task_id="incident_impact",
        command="python -m urbanflow.spark.incident_impact_job",
        retries=0,
    )

    (
        ingest_traffic
        >> ingest_crashes
        >> silver_gold_traffic
        >> crash_silver
        >> dim_links
        >> crash_match
        >> incident_impact
    )


urbanflow_pipeline()
