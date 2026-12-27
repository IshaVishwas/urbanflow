"""DAG integrity tests (run inside the Airflow container)."""

from __future__ import annotations

import os
from pathlib import Path

from airflow.models import DagBag

_DAGS_DIR = os.environ.get(
    "AIRFLOW__CORE__DAGS_FOLDER",
    str(Path(__file__).resolve().parent.parent.parent / "airflow" / "dags"),
)


def test_dagbag_loads_without_import_errors() -> None:
    dagbag = DagBag(dag_folder=_DAGS_DIR)
    assert dagbag.import_errors == {}
    assert "urbanflow_pipeline" in dagbag.dags
    assert "urbanflow_live" in dagbag.dags
    assert "urbanflow_reconcile" in dagbag.dags
    assert "smoke_host_mount" in dagbag.dags


def test_urbanflow_live_and_reconcile_structure_pools_and_trigger_rules() -> None:
    dagbag = DagBag(dag_folder=_DAGS_DIR)
    live = dagbag.dags.get("urbanflow_live")
    assert live is not None
    assert live.catchup is False
    assert live.max_active_runs == 1
    assert str(live.schedule) == "*/30 * * * *"

    docker_tasks = [
        "live_ingest_traffic",
        "live_ingest_crashes",
        "live_silver_causal",
        "crash_silver_cdc",
        "current_congestion",
    ]
    for tid in docker_tasks:
        assert live.get_task(tid).pool == "spark"
    assert live.get_task("current_congestion").trigger_rule == "none_failed_min_one_success"
    assert live.get_task("freshness_check").trigger_rule == "none_failed_min_one_success"

    rec = dagbag.dags.get("urbanflow_reconcile")
    assert rec is not None
    assert rec.catchup is False
    assert rec.max_active_runs == 1
    assert str(rec.schedule) == "17 2 * * *"
    for tid in ("reconcile_traffic", "reconcile_crashes"):
        assert rec.get_task(tid).pool == "spark"


def test_urbanflow_pipeline_structure_retries_timeouts_and_concurrency() -> None:
    dagbag = DagBag(dag_folder=_DAGS_DIR)
    dag = dagbag.dags.get("urbanflow_pipeline")
    assert dag is not None
    assert dag.catchup is False
    assert dag.max_active_runs == 1

    expected_order = [
        "ingest_traffic",
        "ingest_crashes",
        "check_any_new_data",
        "silver_gold_traffic",
        "gate_silver_traffic",
        "gate_gold_traffic",
        "check_crash_or_batch_data",
        "crash_silver",
        "gate_crashes",
        "dim_links",
        "gate_dim_links",
        "crash_match",
        "gate_crash_match",
        "incident_impact",
        "gate_incident_impact",
    ]
    assert set(dag.task_ids) == set(expected_order)

    for upstream, downstream in zip(expected_order[:-1], expected_order[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids

    for task_id in expected_order:
        t = dag.get_task(task_id)
        assert t.execution_timeout is not None
        assert t.max_active_tis_per_dag is None or t.max_active_tis_per_dag <= 1
        if task_id in ("ingest_traffic", "ingest_crashes"):
            assert t.retries == 2
        else:
            assert t.retries == 0
