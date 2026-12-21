"""Unit tests for Bronze Parquet writer, checkpoints, and interrupted download recovery."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
import pytest
import requests

from urbanflow.config import PilotConfig, RetryConfig, SocrataSourceConfig, UrbanFlowConfig
from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA
from urbanflow.ingestion.historical_loader import HistoricalBronzeLoader
from urbanflow.ingestion.socrata_client import SocrataAPIError, SocrataClient


def _sample_record(row_id: str, link_id: str, ts: str, speed: str = "42.5") -> dict[str, str]:
    return {
        ":id": row_id,
        "id": "184",
        "speed": speed,
        "travel_time": "75",
        "status": "0",
        "data_as_of": ts,
        "link_id": link_id,
        "link_points": "40.8347,-73.8659 40.8301,-73.8507",
        "encoded_poly_line": "_pfxF`}yaMdFsW",
        "encoded_poly_line_lvls": "BB",
        "owner": "NYC_DOT_LIC",
        "transcom_id": link_id,
        "borough": "Bronx",
        "link_name": "CBE E TAYLOR AVENUE - CASTLE HILL AVENUE",
    }


def _test_config(tmp_path: Path) -> UrbanFlowConfig:
    return UrbanFlowConfig(
        source=SocrataSourceConfig(
            name="nyc_dot_traffic_speeds",
            domain="data.cityofnewyork.us",
            dataset_id="i4gi-tjb9",
            page_size=2,
            request_timeout_seconds=10,
            retry=RetryConfig(max_attempts=1, base_backoff_seconds=0.0, max_backoff_seconds=0.0),
        ),
        pilot=PilotConfig(
            link_ids=["4616253", "4616267"],
            start_date="2026-11-01T00:00:00",
            end_date="2026-11-02T00:00:00",
            page_size=2,
            max_rows_per_segment=10,
        ),
        data_dir=tmp_path / "data",
        log_level="INFO",
    )


def _mock_response(status_code: int, body: object) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.text = ""
    resp.headers = {}
    resp.json.return_value = body
    return resp


def test_interrupted_download_recovers_from_checkpoint_without_duplicates(tmp_path: Path) -> None:
    cfg = _test_config(tmp_path)

    # Run 1: link 4616253 fetches page 1 (2 rows), then fails on page 2 with 503
    session1 = MagicMock(spec=requests.Session)
    session1.headers = {}
    session1.get.side_effect = [
        _mock_response(
            200,
            [
                _sample_record("row-0001", "4616253", "2026-11-01T00:05:00.000"),
                _sample_record("row-0002", "4616253", "2026-11-01T00:10:00.000"),
            ],
        ),
        _mock_response(503, None),
    ]

    client1 = SocrataClient(cfg.source, session=session1, sleep_fn=lambda _: None)
    loader1 = HistoricalBronzeLoader(client=client1, cfg=cfg)
    with pytest.raises(SocrataAPIError):
        loader1.run_pilot()

    # Verify Run 1 wrote an interrupted manifest and saved checkpoint at row-0002
    manifests = list((cfg.bronze_dir / "_manifests").glob("manifest_*.json"))
    assert len(manifests) == 1
    m1 = json.loads(manifests[0].read_text(encoding="utf-8"))
    assert m1["status"] == "interrupted_with_error"

    cp_files = list((cfg.bronze_dir / "_checkpoints").glob("*.json"))
    assert len(cp_files) == 1
    cp1 = json.loads(cp_files[0].read_text(encoding="utf-8"))
    assert cp1["last_socrata_id"] == "row-0002"
    assert cp1["completed"] is False

    # Run 2: resumes link 4616253 after row-0002 (1 remaining row) and completes link 4616267
    session2 = MagicMock(spec=requests.Session)
    session2.headers = {}
    session2.get.side_effect = [
        _mock_response(
            200,
            [_sample_record("row-0003", "4616253", "2026-11-01T00:15:00.000")],
        ),
        _mock_response(
            200,
            [_sample_record("row-0010", "4616267", "2026-11-01T00:05:00.000")],
        ),
    ]

    client2 = SocrataClient(cfg.source, session=session2, sleep_fn=lambda _: None)
    loader2 = HistoricalBronzeLoader(client=client2, cfg=cfg)
    m2 = loader2.run_pilot()

    assert m2["status"] == "completed"
    assert m2["segments"]["4616253"]["resumed_from_id"] == "row-0002"
    assert m2["segments"]["4616253"]["cumulative_rows_written"] == 3
    assert m2["segments"]["4616267"]["cumulative_rows_written"] == 1

    # Verify resume query actually passed :id > 'row-0002'
    first_resume_where = session2.get.call_args_list[0].kwargs["params"]["$where"]
    assert ":id > 'row-0002'" in first_resume_where

    # Verify Parquet files match BRONZE_ARROW_SCHEMA and contain zero duplicate socrata_row_ids
    table = pq.read_table(cfg.bronze_dir / cfg.source.name)
    assert table.schema.equals(BRONZE_ARROW_SCHEMA)
    row_ids = table["socrata_row_id"].to_pylist()
    assert sorted(row_ids) == ["row-0001", "row-0002", "row-0003", "row-0010"]

    # Run 3: re-running completed pilot is idempotent (makes 0 API calls)
    session3 = MagicMock(spec=requests.Session)
    session3.headers = {}
    client3 = SocrataClient(cfg.source, session=session3, sleep_fn=lambda _: None)
    loader3 = HistoricalBronzeLoader(client=client3, cfg=cfg)
    m3 = loader3.run_pilot()

    assert session3.get.call_count == 0
    assert m3["total_rows_written_this_batch"] == 0
    assert m3["segments"]["4616253"]["status"] == "skipped_already_completed"
