"""Unit tests for watermark-based live Bronze loader (mocked SocrataClient)."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from urbanflow.config import RetryConfig, SocrataSourceConfig
from urbanflow.ingestion.live_loader import (
    build_watermark_filter,
    init_watermark_from_silver,
    run_live_loader,
)
from urbanflow.ingestion.socrata_client import PageResult


class _FakeClient:
    def __init__(self, pages: list[list[dict[str, Any]]], fail_on_page: int | None = None) -> None:
        self.pages = pages
        self.fail_on_page = fail_on_page
        self.last_where: str | None = None

    def iter_keyset_pages(self, where: str | None = None, **_: Any):
        self.last_where = where
        for idx, recs in enumerate(self.pages, start=1):
            if self.fail_on_page == idx:
                raise RuntimeError("simulated network drop")
            if recs:
                yield PageResult(records=recs, last_id=str(recs[-1][":id"]), page_number=idx)


def _write_fake_silver_delta(table_dir: Path, col_name: str, dt: datetime) -> None:
    table_dir.mkdir(parents=True, exist_ok=True)
    log_dir = table_dir / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.table({col_name: pa.array([dt], type=pa.timestamp("us"))})
    pq.write_table(tbl, table_dir / "part-0.parquet")
    (log_dir / "00000000000000000000.json").write_text(
        json.dumps({"add": {"path": "part-0.parquet"}}) + "\n", encoding="utf-8"
    )


def _src_cfg() -> SocrataSourceConfig:
    return SocrataSourceConfig(
        name="nyc_dot_traffic_speeds",
        domain="data.cityofnewyork.us",
        dataset_id="i4gi-tjb9",
        page_size=5000,
        request_timeout_seconds=30,
        retry=RetryConfig(1, 0.1, 0.1),
    )


def test_build_watermark_filter_fast_and_reconcile() -> None:
    fast_q, mode_f = build_watermark_filter("2026-12-11T18:19:18.262Z")
    assert mode_f == "fast"
    assert fast_q == ":updated_at > '2026-12-11T18:19:18.263Z'"

    rec_q, mode_r = build_watermark_filter("2026-12-11T18:19:18.262Z", reconcile_hours=6.0)
    assert mode_r == "reconcile"
    assert rec_q == ":updated_at >= '2026-12-11T12:19:18.262Z'"


def test_live_loader_initializes_writes_source_updated_at_and_migrates_state(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    bronze_dir = tmp_path / "bronze"
    _write_fake_silver_delta(
        delta_root / "silver" / "traffic_speeds",
        "data_as_of_local",
        datetime(2026, 11, 30, 23, 58, 12),
    )

    init_wm = init_watermark_from_silver("traffic", delta_root)
    assert init_wm == "2026-12-01T04:58:12.000Z"

    recs = [
        {
            "id": "1",
            "link_id": "4616253",
            "speed": "45.0",
            "travel_time": "100",
            "status": "0",
            "data_as_of": "2026-12-01T01:00:00.000",
            ":id": "row-1",
            ":updated_at": "2026-12-01T06:05:00.000Z",
        }
    ]

    # Mid-run failure must NOT write/advance watermark
    failing_client = _FakeClient([recs, recs], fail_on_page=2)
    with pytest.raises(RuntimeError, match="simulated network drop"):
        run_live_loader(
            source="traffic",
            client=failing_client,  # type: ignore[arg-type]
            source_cfg=_src_cfg(),
            bronze_dir=bronze_dir,
            delta_root=delta_root,
            link_ids=["4616253", "4616267"],
        )
    wm_file = bronze_dir / "_watermarks" / "traffic.json"
    assert not wm_file.exists()
    assert "link_id IN ('4616253', '4616267')" in (failing_client.last_where or "")

    # Success advances watermark and writes source_updated_at column
    ok_client = _FakeClient([recs])
    summary = run_live_loader(
        source="traffic",
        client=ok_client,  # type: ignore[arg-type]
        source_cfg=_src_cfg(),
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        link_ids=["4616253", "4616267"],
    )
    assert summary["new_rows"] == 1
    assert summary["watermark_after"] == "2026-12-01T06:05:00.000Z"
    pq_files = list((bronze_dir / "nyc_dot_traffic_speeds").rglob("*.parquet"))
    assert len(pq_files) == 2  # 1 from failed run page 1 + 1 from successful run
    tbl = pq.read_table(pq_files[0])
    assert "source_updated_at" in tbl.column_names
    assert tbl["source_updated_at"].to_pylist() == ["2026-12-01T06:05:00.000Z"]

    # Fast-path immediate re-run (0 rows) keeps watermark unchanged and preserves old keys
    empty_client = _FakeClient([[]])
    summary2 = run_live_loader(
        source="traffic",
        client=empty_client,  # type: ignore[arg-type]
        source_cfg=_src_cfg(),
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        link_ids=["4616253", "4616267"],
    )
    assert ":updated_at > '2026-12-01T06:05:00.001Z'" in (empty_client.last_where or "")
    assert summary2["new_rows"] == 0
    assert summary2["watermark_after"] == "2026-12-01T06:05:00.000Z"

    # Reconcile mode uses >= (wm - N hours) and drops already-present rows before writing Bronze
    new_rec = {**recs[0], ":id": "row-2", "id": "2"}
    rec_client = _FakeClient([recs + [new_rec]])
    rec_summary = run_live_loader(
        source="traffic",
        client=rec_client,  # type: ignore[arg-type]
        source_cfg=_src_cfg(),
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        link_ids=["4616253", "4616267"],
        reconcile_hours=6.0,
    )
    assert ":updated_at >= '2026-12-01T00:05:00.000Z'" in (rec_client.last_where or "")
    assert rec_summary["rescanned_rows"] == 2
    assert rec_summary["already_present_rows"] == 1
    assert rec_summary["new_rows"] == 1
    # Immediate second reconcile with the same rows writes 0 new rows and no new Parquet files
    files_before = len(list((bronze_dir / "nyc_dot_traffic_speeds").rglob("*.parquet")))
    rec_summary2 = run_live_loader(
        source="traffic",
        client=_FakeClient([recs + [new_rec]]),  # type: ignore[arg-type]
        source_cfg=_src_cfg(),
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        link_ids=["4616253", "4616267"],
        reconcile_hours=6.0,
    )
    files_after = len(list((bronze_dir / "nyc_dot_traffic_speeds").rglob("*.parquet")))
    assert rec_summary2["rescanned_rows"] == 2
    assert rec_summary2["already_present_rows"] == 2
    assert rec_summary2["new_rows"] == 0
    assert files_after == files_before


def test_reconcile_crashes_dedups_by_collision_id_and_source_updated_at(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    bronze_dir = tmp_path / "bronze"
    wm_dir = bronze_dir / "_watermarks"
    wm_dir.mkdir(parents=True, exist_ok=True)
    (wm_dir / "crashes.json").write_text(
        json.dumps({"field": ":updated_at", "value": "2026-12-20T10:00:00.000Z"}),
        encoding="utf-8",
    )
    crash_cfg = SocrataSourceConfig(
        name="nyc_crashes",
        domain="data.cityofnewyork.us",
        dataset_id="h9gi-nx95",
        page_size=5000,
        request_timeout_seconds=30,
        retry=RetryConfig(1, 0.1, 0.1),
    )
    c1_v1 = {
        "collision_id": "1001",
        "crash_date": "2026-12-19T00:00:00.000",
        "crash_time": "12:00",
        ":id": "c-1",
        ":updated_at": "2026-12-20T09:00:00.000Z",
    }
    run_live_loader(
        source="crashes",
        client=_FakeClient([[c1_v1]]),  # type: ignore[arg-type]
        source_cfg=crash_cfg,
        bronze_dir=bronze_dir,
        delta_root=delta_root,
    )
    # Reconcile sees identical (1001, 09:00) -> skipped; plus updated (1001, 09:30) -> written!
    c1_v2 = {**c1_v1, ":updated_at": "2026-12-20T09:30:00.000Z"}
    rec_summary = run_live_loader(
        source="crashes",
        client=_FakeClient([[c1_v1, c1_v2]]),  # type: ignore[arg-type]
        source_cfg=crash_cfg,
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        reconcile_hours=6.0,
    )
    assert rec_summary["rescanned_rows"] == 2
    assert rec_summary["already_present_rows"] == 1
    assert rec_summary["new_rows"] == 1
