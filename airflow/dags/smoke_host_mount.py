"""Smoke DAG to verify DockerOperator bind-mounting the host project dir into urbanflow-spark."""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag
from docker.types import Mount

HOST_PROJECT_DIR = os.environ.get("URBANFLOW_HOST_PROJECT_DIR", "E:/dev/urbanflow")


@dag(
    dag_id="smoke_host_mount",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["smoke", "docker"],
    doc_md="Verify DockerOperator can mount URBANFLOW_HOST_PROJECT_DIR at /app in urbanflow-spark.",
)
def smoke_host_mount() -> None:
    DockerOperator(
        task_id="ls_app_data",
        image="urbanflow-spark:latest",
        command="ls -la /app/data",
        mount_tmp_dir=False,
        auto_remove="success",
        mem_limit="5g",
        mounts=[Mount(source=HOST_PROJECT_DIR, target="/app", type="bind")],
        docker_url="unix://var/run/docker.sock",
    )


smoke_host_mount()
