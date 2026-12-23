"""Shared failure alert callback for UrbanFlow Airflow DAGs."""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("urbanflow.airflow.alerts")

AIRFLOW_DATA_DIR = Path(os.environ.get("URBANFLOW_AIRFLOW_DATA_DIR", "/opt/airflow/data"))
ALERTS_PATH = Path(os.environ.get("URBANFLOW_ALERTS_PATH", "/opt/airflow/alerts/alerts.jsonl"))


def _safe_run_id(run_id: str) -> str:
    return run_id.replace(":", "_").replace("+", "_")


def _read_status(run_id: str, task_name: str) -> dict[str, Any]:
    path = AIRFLOW_DATA_DIR / "_runs" / _safe_run_id(run_id) / f"{task_name}.json"
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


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
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
        except Exception as exc_slack:
            LOGGER.warning("Failed to send Slack alert: %s", exc_slack)
