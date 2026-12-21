"""Integration-style unit tests for SilverTransformer Parquet output, immutability, and reconciliation."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from urbanflow.config import PilotConfig, RetryConfig, SocrataSourceConfig, UrbanFlowConfig
from urbanflow.ingestion.bronze_writer import BronzeParquetWriter
from urbanflow.silver.schemas import SILVER_QUARANTINE_SCHEMA, SILVER_TRAFFIC_SCHEMA
from urbanflow.silver.transformer import SilverTransformer


def _config(tmp_path: Path) -> UrbanFlowConfig:
    return UrbanFlowConfig(
        source=SocrataSourceConfig(
            name="nyc_dot_traffic_speeds",
            domain="data.cityofnewyork.us",
            dataset_id="i4gi-tjb9",
            page_size=100,
            request_timeout_seconds=10,
            retry=RetryConfig(max_attempts=1, base_backoff_seconds=0.0, max_backoff_seconds=0.0),
        ),
        pilot=PilotConfig(
            link_ids=["4616253"],
            start_date="2026-11-01T00:00:00",
            end_date="2026-11-08T00:00:00",
        ),
        data_dir=tmp_path / "data",
        log_level="INFO",
    )


def _snapshot_hashes(directory: Path) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            hashes[str(path.relative_to(directory))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def test_silver_transformer_parquet_immutability_and_reconciliation(tmp_path: Path) -> None:
    cfg = _config(tmp_path)
    writer = BronzeParquetWriter(
        bronze_root=cfg.bronze_dir,
        source_name=cfg.source.name,
        dataset_id=cfg.source.dataset_id,
    )

    sample_records = [
        # Valid row
        {
            ":id": "row-1",
            "id": "184",
            "speed": "32.93",
            "travel_time": "77",
            "status": "0",
            "data_as_of": "2026-11-05T10:00:00.000",
            "link_id": "4616253",
            "link_points": "40.8347,-73.8659 40.8301,-73.8507",
            "encoded_poly_line": "_pfxF`}yaMdFsW",
            "encoded_poly_line_lvls": "BB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E TAYLOR AVENUE - CASTLE HILL AVENUE",
        },
        # Valid row with invalid link_points but valid encoded_poly_line
        {
            ":id": "row-2",
            "id": "215",
            "speed": "45.0",
            "travel_time": "120",
            "status": "0",
            "data_as_of": "2026-11-05T10:05:00.000",
            "link_id": "4616329",
            "link_points": "40.7369,-73.9746 40.7472",  # truncated
            "encoded_poly_line": "slswFpdobMcJ{Fy@_@",
            "encoded_poly_line_lvls": "BBB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616329",
            "borough": "Manhattan",
            "link_name": "FDR N 25th - 63rd St",
        },
        # Quarantined: status -101 with non-zero speed
        {
            ":id": "row-3",
            "id": "300",
            "speed": "10.56",
            "travel_time": "811",
            "status": "-101",
            "data_as_of": "2026-11-05T10:10:00.000",
            "link_id": "4616298",
            "link_points": "40.73,-73.81 40.74,-73.82",
            "encoded_poly_line": None,
            "encoded_poly_line_lvls": None,
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616298",
            "borough": "Queens",
            "link_name": "VWE N",
        },
        # Quarantined: negative speed + nonexistent DST timestamp
        {
            ":id": "row-4",
            "id": "184",
            "speed": "-2.0",
            "travel_time": "50",
            "status": "0",
            "data_as_of": "2025-03-09T02:30:00.000",
            "link_id": "4616253",
            "link_points": "40.8347,-73.8659 40.8301,-73.8507",
            "encoded_poly_line": None,
            "encoded_poly_line_lvls": None,
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E",
        },
    ]

    ts = datetime(2026, 12, 7, 22, 47, 45, tzinfo=timezone.utc)
    writer.write_page(sample_records[:2], link_id="4616253", batch_id="b1", page_seq=1, ingested_at=ts)
    writer.write_page(sample_records[2:], link_id="4616298", batch_id="b1", page_seq=2, ingested_at=ts)

    bronze_before = _snapshot_hashes(cfg.bronze_dir)

    transformer = SilverTransformer(cfg)
    report = transformer.run()

    # 1. Bronze immutability check
    bronze_after = _snapshot_hashes(cfg.bronze_dir)
    assert bronze_before == bronze_after

    # 2. Count reconciliation check
    assert report["counts"]["input_rows"] == 4
    assert report["counts"]["accepted_rows"] == 2
    assert report["counts"]["quarantined_rows"] == 2
    assert report["reconciliation"]["input_equals_accepted_plus_quarantined"] is True
    assert report["reconciliation"]["difference"] == 0

    # 3. Parquet outputs & strict schemas
    silver_table = pq.read_table(cfg.silver_dir / "traffic_speeds")
    quarantine_table = pq.read_table(cfg.silver_dir / "quarantine")
    assert silver_table.schema.equals(SILVER_TRAFFIC_SCHEMA)
    assert quarantine_table.schema.equals(SILVER_QUARANTINE_SCHEMA)
    assert len(silver_table) == 2
    assert len(quarantine_table) == 2

    # Check geometry rescue flags preserved on row-2
    silver_df = silver_table.to_pandas().set_index("socrata_row_id")
    assert bool(silver_df.loc["row-2", "is_link_points_valid"]) is False
    assert bool(silver_df.loc["row-2", "is_encoded_polyline_valid"]) is True
    assert bool(silver_df.loc["row-2", "has_valid_geometry"]) is True

    # Check quarantine rejection reasons
    q_df = quarantine_table.to_pandas().set_index("socrata_row_id")
    assert "untrusted_status_-101" in q_df.loc["row-3", "rejection_reasons"]
    assert "negative_speed" in q_df.loc["row-4", "rejection_reasons"]
    assert "nonexistent_dst_timestamp" in q_df.loc["row-4", "rejection_reasons"]

    # 4. Quality report JSON persisted
    latest_report_path = cfg.silver_dir / "_reports" / "latest_quality_report.json"
    assert latest_report_path.exists()
    persisted = json.loads(latest_report_path.read_text(encoding="utf-8"))
    assert persisted["counts"]["input_rows"] == 4

    # 5. Idempotency: re-running does not double rows
    transformer.run()
    assert len(pq.read_table(cfg.silver_dir / "traffic_speeds")) == 2
    assert len(pq.read_table(cfg.silver_dir / "quarantine")) == 2
