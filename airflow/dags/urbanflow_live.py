"""30-minute near-real-time UrbanFlow DAG: watermark ingest, causal scoring, serving tables, freshness alerts."""

from __future__ import annotations

import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag, task
from docker.types import Mount

if str(Path(__file__).resolve().parent.parent / "plugins") not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "plugins"))

from urbanflow_alerts import on_failure_alert

LOGGER = logging.getLogger("urbanflow.airflow.live")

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


def _safe_run_id(run_id: str) -> str:
    return run_id.replace(":", "_").replace("+", "_")


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _live_docker_task(
    task_id: str,
    command: str,
    retries: int = 0,
    execution_timeout: timedelta = timedelta(minutes=20),
    trigger_rule: str = "all_success",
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
        retry_delay=timedelta(minutes=2),
        execution_timeout=execution_timeout,
        trigger_rule=trigger_rule,
        on_failure_callback=on_failure_alert,
    )


@dag(
    dag_id="urbanflow_live",
    start_date=datetime(2026, 12, 22),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["urbanflow", "live", "causal", "spark"],
    doc_md=(
        "30-minute live UrbanFlow path: watermark ingestion -> short-circuit -> "
        "live Silver + causal scoring -> Crash Silver CDC -> current_congestion -> freshness_check."
    ),
    on_failure_callback=on_failure_alert,
)
def urbanflow_live() -> None:
    live_ingest_traffic = _live_docker_task(
        task_id="live_ingest_traffic",
        command=(
            "python -m urbanflow.ingestion.live_loader --source traffic "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/live_ingest_traffic.json"
        ),
        retries=2,
    )
    live_ingest_crashes = _live_docker_task(
        task_id="live_ingest_crashes",
        command=(
            "python -m urbanflow.ingestion.live_loader --source crashes "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/live_ingest_crashes.json"
        ),
        retries=2,
    )

    @task.branch(
        execution_timeout=timedelta(minutes=5),
        on_failure_callback=on_failure_alert,
    )
    def check_new_data(**context: Any) -> str:
        run_id = context["dag_run"].run_id
        base = AIRFLOW_DATA_DIR / "_runs" / _safe_run_id(run_id)
        t_rows = int(_read_json(base / "live_ingest_traffic.json").get("new_rows", 0))
        c_rows = int(_read_json(base / "live_ingest_crashes.json").get("new_rows", 0))
        LOGGER.info("check_new_data: traffic_new=%d, crashes_new=%d", t_rows, c_rows)
        return "live_silver_causal" if (t_rows > 0) or (c_rows > 0) else "current_congestion"

    live_silver_causal = _live_docker_task(
        task_id="live_silver_causal",
        command=(
            "python -m urbanflow.spark.live_job "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/live_silver_causal.json"
        ),
    )
    crash_silver_cdc = _live_docker_task(
        task_id="crash_silver_cdc",
        command=(
            "python -m urbanflow.spark.crash_silver_job --cdc "
            f"--status-file /app/data/_runs/{SAFE_RUN_ID}/crash_silver_cdc.json"
        ),
    )
    current_congestion = _live_docker_task(
        task_id="current_congestion",
        command="python -m urbanflow.spark.current_congestion_job",
        trigger_rule="none_failed_min_one_success",
    )

    @task(
        execution_timeout=timedelta(minutes=5),
        trigger_rule="none_failed_min_one_success",
        on_failure_callback=on_failure_alert,
    )
    def freshness_check(**context: Any) -> dict[str, Any]:
        report_path = AIRFLOW_DATA_DIR / "delta" / "gold" / "live" / "_reports" / "current_congestion_report.json"
        report = _read_json(report_path)
        alerts = report.get("freshness_alerts", [])
        if alerts:
            ALERTS_PATH.parent.mkdir(parents=True, exist_ok=True)
            webhook = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
            with ALERTS_PATH.open("a", encoding="utf-8") as handle:
                for alert in alerts:
                    payload = {
                        **alert,
                        "dag_id": "urbanflow_live",
                        "run_id": context["dag_run"].run_id,
                    }
                    handle.write(json.dumps(payload) + "\n")
                    LOGGER.warning("Freshness alert: %s", json.dumps(payload))
                    if webhook:
                        try:
                            msg = (
                                f":warning: *UrbanFlow freshness* | source=`{alert['source']}` "
                                f"`{alert['transition']}` (lag={alert['lag_hours']}h)"
                            )
                            req = urllib.request.Request(
                                webhook,
                                data=json.dumps({"text": msg}).encode("utf-8"),
                                headers={"Content-Type": "application/json"},
                                method="POST",
                            )
                            urllib.request.urlopen(req, timeout=10).close()
                        except Exception as exc:
                            LOGGER.warning("Optional Slack freshness alert failed: %s", exc)
        return {"alerts_emitted": len(alerts), "source_freshness": report.get("source_freshness", [])}

    chk = check_new_data()
    fc = freshness_check()

    (
        live_ingest_traffic
        >> live_ingest_crashes
        >> chk
        >> live_silver_causal
        >> crash_silver_cdc
        >> current_congestion
        >> fc
    )
    chk >> current_congestion


urbanflow_live()
