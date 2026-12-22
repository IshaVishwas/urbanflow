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
from urbanflow.ingestion.live_loader import init_watermark_from_silver, run_live_loader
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


def test_live_loader_initializes_from_silver_filters_links_and_advances_only_on_success(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    bronze_dir = tmp_path / "bronze"
    _write_fake_silver_delta(delta_root / "silver" / "traffic_speeds", "data_as_of_local", datetime(2026, 11, 30, 23, 58, 12))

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

    # Success advances watermark to max(:updated_at)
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
    assert summary["watermark_before"] == "2026-12-01T04:58:12.000Z"
    assert summary["watermark_after"] == "2026-12-01T06:05:00.000Z"
    assert wm_file.exists()

    # Re-run with overlap window still works harmlessly and keeps watermark unchanged if no newer rows
    overlap_client = _FakeClient([recs])
    summary2 = run_live_loader(
        source="traffic",
        client=overlap_client,  # type: ignore[arg-type]
        source_cfg=_src_cfg(),
        bronze_dir=bronze_dir,
        delta_root=delta_root,
        link_ids=["4616253", "4616267"],
        overlap_hours=2.0,
    )
    assert "2026-12-01T04:05:00.000Z" in (overlap_client.last_where or "")
    assert summary2["watermark_after"] == "2026-12-01T06:05:00.000Z"
