"""Tests for the Spark-free dashboard data access layer (delta-rs)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

from urbanflow_dash.data import (
    count_delta_rows,
    load_dim_links_pinned,
    load_json_report,
    read_delta_table,
)


def test_filtered_reads_pinned_versions_and_reports(tmp_path: Path) -> None:
    table_dir = tmp_path / "data" / "delta" / "gold" / "dim_links"
    df_v0 = pd.DataFrame(
        [
            {"link_id": "L1", "link_name": "Link 1", "point_count": 10},
            {"link_id": "L2", "link_name": "Link 2", "point_count": 20},
        ]
    )
    write_deltalake(str(table_dir), df_v0, mode="overwrite")

    df_v1 = pd.DataFrame(
        [
            {"link_id": "L1", "link_name": "Link 1", "point_count": 5},
            {"link_id": "L2", "link_name": "Link 2", "point_count": 8},
            {"link_id": "L3", "link_name": "Link 3", "point_count": 12},
        ]
    )
    write_deltalake(str(table_dir), df_v1, mode="overwrite")

    # Latest read returns v1 (3 rows)
    latest = read_delta_table(table_dir)
    assert len(latest) == 3
    assert count_delta_rows(table_dir) == 3

    # Pinned version=0 returns v0 (2 rows)
    v0 = read_delta_table(table_dir, version=0)
    assert len(v0) == 2
    assert set(v0["link_id"]) == {"L1", "L2"}
    assert count_delta_rows(table_dir, version=0) == 2

    # Filtered + column-projected read
    filtered = read_delta_table(table_dir, columns=["link_id", "point_count"], filters=[("link_id", "=", "L2")], version=0)
    assert list(filtered.columns) == ["link_id", "point_count"]
    assert filtered.iloc[0]["point_count"] == 20

    # Pinned dim_links loader via configs/incidents.yaml
    (tmp_path / "configs").mkdir(parents=True, exist_ok=True)
    (tmp_path / "configs" / "incidents.yaml").write_text(
        "incidents:\n  snapshots:\n    dim_links:\n      version: 0\n",
        encoding="utf-8",
    )
    pinned_df, ver = load_dim_links_pinned(tmp_path)
    assert ver == 0
    assert len(pinned_df) == 2

    # Report loading (present and missing)
    rep_path = tmp_path / "report.json"
    rep_path.write_text(json.dumps({"ok": True, "count": 42}), encoding="utf-8")
    assert load_json_report(rep_path) == {"ok": True, "count": 42}
    assert load_json_report(tmp_path / "missing.json") == {}
