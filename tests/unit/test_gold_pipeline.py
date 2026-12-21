"""End-to-end unit tests for GoldAnalyticsPipeline Parquet schemas, immutability, and reconciliation."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from urbanflow.config import GoldConfig, PilotConfig, RetryConfig, SocrataSourceConfig, UrbanFlowConfig
from urbanflow.gold.pipeline import GoldAnalyticsPipeline
from urbanflow.gold.schemas import (
    GOLD_BOROUGH_PERIOD_METRICS_SCHEMA,
    GOLD_HOURLY_SEGMENT_METRICS_SCHEMA,
    GOLD_OBSERVATION_CONGESTION_SCHEMA,
    GOLD_SEGMENT_BASELINES_SCHEMA,
)
from urbanflow.ingestion.bronze_writer import BronzeParquetWriter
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
            link_ids=["4616253", "4616329"],
            start_date="2026-11-01T00:00:00",
            end_date="2026-11-08T00:00:00",
        ),
        data_dir=tmp_path / "data",
        log_level="INFO",
        gold=GoldConfig(
            min_samples_dow_hour=3,
            min_samples_hour_of_day=3,
            min_samples_link_overall=3,
        ),
    )


def _snapshot_hashes(directory: Path) -> dict[str, str]:
    return {
        str(p.relative_to(directory)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(directory.rglob("*"))
        if p.is_file()
    }


def test_gold_pipeline_schemas_quarantine_exclusion_immutability_and_reconciliation(
    tmp_path: Path,
) -> None:
    cfg = _config(tmp_path)
    writer = BronzeParquetWriter(cfg.bronze_dir, cfg.source.name, cfg.source.dataset_id)

    records = [
        # Prior-week baseline observations on Thursday 08:xx so evaluation is strictly out-of-episode
        {
            ":id": f"row-ref-{i}",
            "id": "184",
            "speed": str(speed),
            "travel_time": "60",
            "status": "0",
            "data_as_of": f"2026-10-29T08:{i*5:02d}:00.000",
            "link_id": "4616253",
            "link_points": "40.8347,-73.8659 40.8301,-73.8507",
            "encoded_poly_line": "_pfxF`}yaMdFsW",
            "encoded_poly_line_lvls": "BB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E",
        }
        for i, speed in enumerate([48.0, 50.0, 52.0, 50.0])
    ] + [
        # Evaluated observation on 2026-11-05 (Thursday) 08:20 at 20.0 mph (60% drop -> severe)
        {
            ":id": "row-ok-4",
            "id": "184",
            "speed": "20.0",
            "travel_time": "60",
            "status": "0",
            "data_as_of": "2026-11-05T08:20:00.000",
            "link_id": "4616253",
            "link_points": "40.8347,-73.8659 40.8301,-73.8507",
            "encoded_poly_line": "_pfxF`}yaMdFsW",
            "encoded_poly_line_lvls": "BB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E",
        }
    ] + [
        # Quarantined -101 row that must NEVER appear in Gold or affect baselines
        {
            ":id": "row-q-1",
            "id": "184",
            "speed": "0",
            "travel_time": "0",
            "status": "-101",
            "data_as_of": "2026-11-05T08:30:00.000",
            "link_id": "4616253",
            "link_points": "40.8347,-73.8659 40.8301,-73.8507",
            "encoded_poly_line": "_pfxF`}yaMdFsW",
            "encoded_poly_line_lvls": "BB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E",
        },
        # Second borough valid sparse link
        {
            ":id": "row-qns-1",
            "id": "215",
            "speed": "35.0",
            "travel_time": "100",
            "status": "0",
            "data_as_of": "2026-11-05T08:00:00.000",
            "link_id": "4616329",
            "link_points": "40.7369,-73.9746 40.7472,-73.9692",
            "encoded_poly_line": "slswFpdobMcJ{Fy@_@",
            "encoded_poly_line_lvls": "BBB",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "4616329",
            "borough": "Manhattan",
            "link_name": "FDR N",
        },
    ]

    ts = datetime(2026, 12, 7, 22, 47, 45, tzinfo=timezone.utc)
    writer.write_page(records, link_id="4616253", batch_id="b1", page_seq=1, ingested_at=ts)

    SilverTransformer(cfg).run()

    bronze_before = _snapshot_hashes(cfg.bronze_dir)
    silver_before = _snapshot_hashes(cfg.silver_dir)

    report = GoldAnalyticsPipeline(cfg).run()

    # 1. Bronze and Silver remain strictly immutable
    assert _snapshot_hashes(cfg.bronze_dir) == bronze_before
    assert _snapshot_hashes(cfg.silver_dir) == silver_before

    # 2. Reconciliation and quarantine exclusion
    assert report["quarantine_excluded"] is True
    assert report["counts"]["silver_input_rows"] == 6
    assert report["counts"]["observation_congestion_rows"] == 6
    assert report["reconciliation"]["silver_input_equals_observation_congestion"] is True

    # 3. Validate all 4 Gold Parquet schemas & contents
    t_base = pq.read_table(cfg.gold_dir / "segment_baselines")
    t_obs = pq.read_table(cfg.gold_dir / "observation_congestion")
    t_hourly = pq.read_table(cfg.gold_dir / "hourly_segment_metrics")
    t_borough = pq.read_table(cfg.gold_dir / "borough_period_metrics")

    assert t_base.schema.equals(GOLD_SEGMENT_BASELINES_SCHEMA)
    assert t_obs.schema.equals(GOLD_OBSERVATION_CONGESTION_SCHEMA)
    assert t_hourly.schema.equals(GOLD_HOURLY_SEGMENT_METRICS_SCHEMA)
    assert t_borough.schema.equals(GOLD_BOROUGH_PERIOD_METRICS_SCHEMA)

    obs_df = t_obs.to_pandas().set_index("socrata_row_id")
    assert "row-q-1" not in obs_df.index
    assert obs_df.loc["row-ok-4", "traffic_condition"] == "severe"
    assert obs_df.loc["row-qns-1", "baseline_tier"] == "insufficient_history"
    assert obs_df.loc["row-qns-1", "traffic_condition"] == "unknown"

    # 4. Report persisted & idempotency verified
    latest_path = cfg.gold_dir / "_reports" / "latest_gold_report.json"
    assert latest_path.exists()
    assert json.loads(latest_path.read_text(encoding="utf-8"))["counts"]["observation_congestion_rows"] == 6

    GoldAnalyticsPipeline(cfg).run()
    assert len(pq.read_table(cfg.gold_dir / "observation_congestion")) == 6
