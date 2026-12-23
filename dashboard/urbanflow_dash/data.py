"""Spark-free read-only Delta Lake & report loader for the UrbanFlow dashboard."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.dataset as ds
import yaml
from deltalake import DeltaTable


def get_project_root() -> Path:
    env_root = os.environ.get("URBANFLOW_PROJECT_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()
    return Path.cwd().resolve()


def delta_path(project_root: Path, *parts: str) -> Path:
    return project_root / "data" / "delta" / Path(*parts)


def delta_table_exists(table_path: Path) -> bool:
    return (table_path / "_delta_log").exists()


def read_delta_table(
    table_path: Path,
    columns: list[str] | None = None,
    filters: list[tuple[str, str, Any]] | None = None,
    version: int | None = None,
) -> pd.DataFrame:
    """Read a Delta table via delta-rs with optional column projection, filters, and version pinning."""
    if not delta_table_exists(table_path):
        raise FileNotFoundError(f"Delta table not found: {table_path}")
    dt = DeltaTable(str(table_path), version=version)
    arrow_tbl = dt.to_pyarrow_table(columns=columns, filters=filters)
    return arrow_tbl.to_pandas()


def count_delta_rows(table_path: Path, version: int | None = None) -> int:
    """Count active rows in a Delta table using transaction log metadata when available."""
    if not delta_table_exists(table_path):
        return 0
    dt = DeltaTable(str(table_path), version=version)
    try:
        actions = dt.get_add_actions(flatten=True).to_pydict()
        if "num_records" in actions and all(v is not None for v in actions["num_records"]):
            return int(sum(actions["num_records"]))
    except Exception:
        pass
    first_col = dt.schema().fields[0].name
    return int(dt.to_pyarrow_table(columns=[first_col]).num_rows)


def load_json_report(path: Path) -> dict[str, Any]:
    """Load a JSON report or status file safely."""
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def load_incidents_snapshots(project_root: Path) -> dict[str, dict[str, Any]]:
    """Read pinned snapshot versions from configs/incidents.yaml."""
    cfg_path = project_root / "configs" / "incidents.yaml"
    if not cfg_path.exists():
        return {}
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    return dict(raw.get("incidents", raw).get("snapshots") or {})


def load_dim_links_pinned(project_root: Path) -> tuple[pd.DataFrame, int | None]:
    """Read gold/dim_links at the pinned version from configs/incidents.yaml (default v2)."""
    snaps = load_incidents_snapshots(project_root)
    pinned_ver = snaps.get("dim_links", {}).get("version", 2)
    ver = int(pinned_ver) if pinned_ver is not None else None
    df = read_delta_table(delta_path(project_root, "gold", "dim_links"), version=ver)
    return df, ver


def list_airflow_runs(project_root: Path, limit: int = 8) -> list[dict[str, Any]]:
    """Load recent Airflow run status files from data/_runs/."""
    runs_dir = project_root / "data" / "_runs"
    if not runs_dir.exists():
        return []
    dirs = sorted(
        [d for d in runs_dir.iterdir() if d.is_dir()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )[:limit]
    out: list[dict[str, Any]] = []
    for d in dirs:
        tasks: dict[str, Any] = {}
        for f in sorted(d.glob("*.json")):
            try:
                tasks[f.stem] = json.loads(f.read_text(encoding="utf-8"))
            except Exception:
                pass
        out.append({"run_id": d.name, "tasks": tasks})
    return out
