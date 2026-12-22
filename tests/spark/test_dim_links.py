"""Spark tests for DimLinksJob."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.dim_links_job import DimLinksJob  # noqa: E402
from urbanflow.spark.silver_job import _arrow_schema_to_spark  # noqa: E402


def _silver_geom_row(
    *,
    row_id: str,
    link_id: str,
    ts_local: datetime,
    link_points: str | None,
    encoded_poly_line: str | None,
    has_valid_geometry: bool,
) -> dict[str, Any]:
    return {
        "socrata_row_id": row_id,
        "record_id": 1,
        "link_id": link_id,
        "speed_mph": 30.0,
        "speed_unit": "mph",
        "travel_time_seconds": 60.0,
        "status_code": 0,
        "data_as_of_local": ts_local,
        "data_as_of_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
        "observation_timezone": "America/New_York",
        "utc_offset_minutes": -300,
        "is_dst_ambiguous": False,
        "borough": "Bronx",
        "owner": "NYC_DOT_LIC",
        "transcom_id": link_id,
        "link_name": f"Link {link_id}",
        "link_points": link_points,
        "encoded_poly_line": encoded_poly_line,
        "encoded_poly_line_lvls": "BB",
        "is_link_points_valid": link_points is not None,
        "link_points_error": None,
        "is_encoded_polyline_valid": encoded_poly_line is not None,
        "encoded_polyline_error": None,
        "has_valid_geometry": has_valid_geometry,
        "is_zero_speed": False,
        "is_suspicious": False,
        "suspicious_flags": None,
        "raw_id": "1",
        "raw_speed": "30.0",
        "raw_travel_time": "60.0",
        "raw_status": "0",
        "raw_data_as_of": ts_local.isoformat(),
        "ingested_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
        "bronze_batch_id": "b1",
        "source_dataset_id": "i4gi-tjb9",
        "silver_run_id": "s1",
        "processed_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
    }


@pytest.mark.spark
def test_dim_links_prefers_better_geometry_and_flags_unusable(spark, tmp_path: Path) -> None:
    # Encoded polyline "_pfxF`}yaMdFsW" has 2 valid NYC points: ~(40.83,-73.86) -> ~(40.84,-73.85)
    # Link points with 3 points should beat 2-point encoded_poly_line
    rows = [
        # Link A: encoded_poly_line (2 pts) vs link_points (3 pts) -> picks link_points
        _silver_geom_row(
            row_id="a1",
            link_id="L_LP",
            ts_local=datetime(2026, 11, 5, 10, 0),
            link_points="40.83,-73.86 40.835,-73.855 40.84,-73.85",
            encoded_poly_line="_pfxF`}yaMdFsW",
            has_valid_geometry=True,
        ),
        # Link B: encoded_poly_line (2 pts) vs link_points (2 pts) -> prefers encoded_poly_line
        _silver_geom_row(
            row_id="b1",
            link_id="L_EP",
            ts_local=datetime(2026, 11, 5, 10, 0),
            link_points="40.83,-73.86 40.84,-73.85",
            encoded_poly_line="_pfxF`}yaMdFsW",
            has_valid_geometry=True,
        ),
        # Link B older row (tests 1 row per link + first_seen/last_seen)
        _silver_geom_row(
            row_id="b0",
            link_id="L_EP",
            ts_local=datetime(2026, 11, 1, 8, 0),
            link_points=None,
            encoded_poly_line=None,
            has_valid_geometry=False,
        ),
        # Link C: unusable geometry -> flagged few_points, 0 points
        _silver_geom_row(
            row_id="c1",
            link_id="L_BAD",
            ts_local=datetime(2026, 11, 5, 10, 0),
            link_points="40.83,-73.86",  # only 1 point
            encoded_poly_line=None,
            has_valid_geometry=False,
        ),
    ]

    silver_dir = tmp_path / "delta" / "silver" / "traffic_speeds"
    silver_dir.mkdir(parents=True, exist_ok=True)
    df = spark.createDataFrame(rows, schema=_arrow_schema_to_spark(SILVER_TRAFFIC_SCHEMA))
    df.write.format("delta").mode("overwrite").save(str(silver_dir))

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(
        output_root=tmp_path / "delta",
        shuffle_partitions=4,
        base=base_cfg,
        output_format="delta",
    )
    summary = DimLinksJob(spark_cfg, spark=spark, silver_traffic_dir=silver_dir).run()

    assert summary["link_count"] == 3
    dim_rows = {
        r["link_id"]: r.asDict()
        for r in spark.read.format("delta").load(str(spark_cfg.gold_dir / "dim_links")).collect()
    }
    assert len(dim_rows) == 3
    assert dim_rows["L_LP"]["geometry_source"] == "link_points"
    assert dim_rows["L_LP"]["point_count"] == 3
    assert dim_rows["L_LP"]["geometry_quality_flag"] == "ok"

    assert dim_rows["L_EP"]["geometry_source"] == "encoded_poly_line"
    assert dim_rows["L_EP"]["point_count"] == 2
    assert dim_rows["L_EP"]["first_seen_local"] == datetime(2026, 11, 1, 8, 0)
    assert dim_rows["L_EP"]["last_seen_local"] == datetime(2026, 11, 5, 10, 0)

    assert dim_rows["L_BAD"]["geometry_source"] == "none"
    assert dim_rows["L_BAD"]["point_count"] == 0
    assert dim_rows["L_BAD"]["geometry_quality_flag"] == "few_points"

    geojson = json.loads((spark_cfg.gold_dir / "dim_links.geojson").read_text(encoding="utf-8"))
    assert len(geojson["features"]) == 2
