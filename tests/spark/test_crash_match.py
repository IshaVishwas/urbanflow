"""Spark tests for CrashMatchJob and lenient geometry repair in DimLinksJob."""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.crash_match_job import (  # noqa: E402
    METERS_PER_DEG_LAT,
    METERS_PER_DEG_LON,
    CrashMatchJob,
    IncidentsConfig,
    load_street_aliases,
)
from urbanflow.spark.crash_silver_job import CRASH_UNIFIED_SCHEMA  # noqa: E402
from urbanflow.spark.dim_links_job import (  # noqa: E402
    DIM_LINKS_SCHEMA,
    DimLinksJob,
    repair_encoded_polyline,
    repair_link_points,
)
from urbanflow.spark.silver_job import _arrow_schema_to_spark  # noqa: E402


def _make_dim_link(
    link_id: str,
    link_name: str,
    pts: list[tuple[float, float]],
) -> tuple[Any, ...]:
    lats = [p[0] for p in pts]
    lons = [p[1] for p in pts]
    return (
        link_id,
        link_name,
        "Bronx",
        "NYC_DOT_LIC",
        "link_points",
        len(pts),
        [{"lat": float(la), "lon": float(lo)} for la, lo in pts],
        sum(lats) / len(pts),
        sum(lons) / len(pts),
        min(lats),
        max(lats),
        min(lons),
        max(lons),
        0.5,
        datetime(2026, 9, 1, 0, 0),
        datetime(2026, 11, 30, 23, 55),
        "ok",
    )


def _make_silver_crash(
    collision_id: str,
    lat: float,
    lon: float,
    on_street: str | None = None,
) -> tuple[Any, ...]:
    return (
        collision_id,
        f"row-{collision_id}",
        datetime(2026, 10, 15, 12, 0),
        datetime(2026, 10, 15, 16, 0, tzinfo=timezone.utc),
        "2026-10-15",
        12,
        "2026-10",
        False,
        "Bronx",
        "10462",
        lat,
        lon,
        on_street,
        None,
        None,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        False,
        False,
        None,
        None,
        None,
        None,
        "2026-10-15",
        "12:00",
        datetime(2026, 10, 16, 0, 0, tzinfo=timezone.utc),
        None,
        "b1",
        "h9gi-nx95",
        "s1",
        datetime(2026, 10, 16, 0, 0, tzinfo=timezone.utc),
    )


@pytest.mark.spark
def test_crash_match_geometry_distance_ranking_and_aliases(spark, tmp_path: Path) -> None:
    # Straight east-west link at lat=40.80, from lon=-73.90 to ~500m east
    lat0 = 40.80
    lon0 = -73.90
    lon1 = lon0 + 500.0 / METERS_PER_DEG_LON
    lon_mid = (lon0 + lon1) / 2.0

    # Parallel westbound link 30m north of the first link
    lat_wb = lat0 + 30.0 / METERS_PER_DEG_LAT

    links_rows = [
        _make_dim_link("CBE_E", "CBE E TAYLOR AVE - CASTLE HILL AVE", [(lat0, lon0), (lat0, lon1)]),
        _make_dim_link("CBE_W", "CBE W CASTLE HILL AVE - TAYLOR AVE", [(lat_wb, lon0), (lat_wb, lon1)]),
    ]
    dim_dir = tmp_path / "delta" / "gold" / "dim_links"
    dim_dir.parent.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(links_rows, schema=DIM_LINKS_SCHEMA).write.format("delta").mode("overwrite").save(str(dim_dir))

    crashes_rows = [
        # 1. 100m south of CBE_E middle (130m south of CBE_W) + alias "CROSS BRONX EXPY"
        _make_silver_crash("C_100M", lat0 - 100.0 / METERS_PER_DEG_LAT, lon_mid, "CROSS BRONX EXPY"),
        # 2. Beyond east endpoint by 80m east + 60m north -> endpoint distance = 100m
        _make_silver_crash(
            "C_END",
            lat0 + 60.0 / METERS_PER_DEG_LAT,
            lon1 + 80.0 / METERS_PER_DEG_LON,
            "CROSS BRONX EXPRESSWAY",
        ),
        # 3. 200m south of CBE_E -> not matched at 150m
        _make_silver_crash("C_200M", lat0 - 200.0 / METERS_PER_DEG_LAT, lon_mid, "CROSS BRONX EXPRESSWAY"),
        # 4. Between CBE_E (lat0) and CBE_W (lat0 + 30m): at +10m (10m from CBE_E, 20m from CBE_W) on local street
        _make_silver_crash("C_PAIR", lat0 + 10.0 / METERS_PER_DEG_LAT, lon_mid, "EAST TREMONT AVENUE"),
    ]
    crash_dir = tmp_path / "delta" / "silver" / "crashes"
    crash_dir.parent.mkdir(parents=True, exist_ok=True)
    crash_schema = spark.createDataFrame([], schema=CRASH_UNIFIED_SCHEMA).drop("is_quarantined", "rejection_reasons").schema
    spark.createDataFrame(crashes_rows, schema=crash_schema).write.format("delta").mode("overwrite").save(str(crash_dir))

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(
        output_root=tmp_path / "delta",
        shuffle_partitions=4,
        base=base_cfg,
        output_format="delta",
    )
    aliases = load_street_aliases(Path("configs") / "street_aliases.yaml")
    inc_cfg = IncidentsConfig(
        match_threshold_m=150.0,
        high_confidence_m=50.0,
        sensitivity_thresholds_m=(50.0, 100.0, 150.0, 250.0),
    )

    report = CrashMatchJob(
        spark_cfg=spark_cfg,
        incidents_cfg=inc_cfg,
        aliases=aliases,
        spark=spark,
        crashes_silver_dir=crash_dir,
        dim_links_dir=dim_dir,
    ).run()

    matches = {
        (r["collision_id"], r["link_id"]): r.asDict()
        for r in spark.read.format("delta").load(str(spark_cfg.gold_dir / "crash_link_matches")).collect()
    }

    # C_200M must NOT be matched at 150m
    assert ("C_200M", "CBE_E") not in matches
    assert ("C_200M", "CBE_W") not in matches
    assert report["sensitivity_crashes_matched"]["250m"] == 4
    assert report["sensitivity_crashes_matched"]["150m"] == 3

    # C_100M: 100 +/- 1m from CBE_E, alias matched -> medium confidence
    m100 = matches[("C_100M", "CBE_E")]
    assert math.isclose(m100["distance_m"], 100.0, abs_tol=1.0)
    assert m100["name_match"] is True
    assert m100["match_confidence"] == "medium"

    # C_END: endpoint distance = sqrt(60^2 + 80^2) = 100m from CBE_E
    mend = matches[("C_END", "CBE_E")]
    assert math.isclose(mend["distance_m"], 100.0, abs_tol=1.0)
    assert mend["name_match"] is True

    # C_PAIR: matches both CBE_E (10m, rank 1) and CBE_W (20m, rank 2), local street -> name_match False -> medium
    mp_e = matches[("C_PAIR", "CBE_E")]
    mp_w = matches[("C_PAIR", "CBE_W")]
    assert mp_e["distance_rank"] == 1 and mp_e["is_nearest"] is True
    assert mp_w["distance_rank"] == 2 and mp_w["is_nearest"] is False
    assert mp_e["name_match"] is False and mp_e["match_confidence"] == "medium"


@pytest.mark.spark
def test_dim_links_lenient_geometry_repair(spark, tmp_path: Path) -> None:
    # Unit checks for repair helpers
    lp_repaired = repair_link_points("40.8124306,-73.83621140.81201,-73.836031 40.811,-")
    assert len(lp_repaired) == 2

    ep_repaired = repair_encoded_polyline("_pfxF`}yaMdFsWB")  # trailing junk 'B'
    assert len(ep_repaired) == 2

    # End-to-end DimLinksJob check: valid link unchanged, truncated link rescued
    silver_rows = [
        {
            "socrata_row_id": "v1",
            "record_id": 1,
            "link_id": "VALID_1",
            "speed_mph": 30.0,
            "speed_unit": "mph",
            "travel_time_seconds": 60.0,
            "status_code": 0,
            "data_as_of_local": datetime(2026, 11, 5, 10, 0),
            "data_as_of_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
            "observation_timezone": "America/New_York",
            "utc_offset_minutes": -300,
            "is_dst_ambiguous": False,
            "borough": "Bronx",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "VALID_1",
            "link_name": "CBE E TEST",
            "link_points": "40.83,-73.86 40.84,-73.85",
            "encoded_poly_line": "_pfxF`}yaMdFsW",
            "encoded_poly_line_lvls": "BB",
            "is_link_points_valid": True,
            "link_points_error": None,
            "is_encoded_polyline_valid": True,
            "encoded_polyline_error": None,
            "has_valid_geometry": True,
            "is_zero_speed": False,
            "is_suspicious": False,
            "suspicious_flags": None,
            "raw_id": "1",
            "raw_speed": "30.0",
            "raw_travel_time": "60.0",
            "raw_status": "0",
            "raw_data_as_of": "2026-11-05T10:00:00",
            "ingested_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
            "bronze_batch_id": "b1",
            "source_dataset_id": "i4gi-tjb9",
            "silver_run_id": "s1",
            "processed_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
        },
        {
            "socrata_row_id": "r1",
            "record_id": 2,
            "link_id": "REPAIR_1",
            "speed_mph": 30.0,
            "speed_unit": "mph",
            "travel_time_seconds": 60.0,
            "status_code": 0,
            "data_as_of_local": datetime(2026, 11, 5, 10, 0),
            "data_as_of_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
            "observation_timezone": "America/New_York",
            "utc_offset_minutes": -300,
            "is_dst_ambiguous": False,
            "borough": "Bronx",
            "owner": "NYC_DOT_LIC",
            "transcom_id": "REPAIR_1",
            "link_name": "CBE W TEST",
            "link_points": "40.8124306,-73.836211 40.81201,-73.836031 40.811,-",
            "encoded_poly_line": "_pfxF`}yaMdFsWB",
            "encoded_poly_line_lvls": "BB",
            "is_link_points_valid": False,
            "link_points_error": "malformed",
            "is_encoded_polyline_valid": False,
            "encoded_polyline_error": "truncated",
            "has_valid_geometry": False,
            "is_zero_speed": False,
            "is_suspicious": False,
            "suspicious_flags": None,
            "raw_id": "2",
            "raw_speed": "30.0",
            "raw_travel_time": "60.0",
            "raw_status": "0",
            "raw_data_as_of": "2026-11-05T10:00:00",
            "ingested_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
            "bronze_batch_id": "b1",
            "source_dataset_id": "i4gi-tjb9",
            "silver_run_id": "s1",
            "processed_at_utc": datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
        },
    ]

    silver_dir = tmp_path / "delta" / "silver" / "traffic_speeds"
    silver_dir.parent.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(silver_rows, schema=_arrow_schema_to_spark(SILVER_TRAFFIC_SCHEMA)).write.format("delta").mode("overwrite").save(str(silver_dir))

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(output_root=tmp_path / "delta", shuffle_partitions=4, base=base_cfg, output_format="delta")
    DimLinksJob(spark_cfg, spark=spark, silver_traffic_dir=silver_dir).run()

    dim = {
        r["link_id"]: r.asDict()
        for r in spark.read.format("delta").load(str(spark_cfg.gold_dir / "dim_links")).collect()
    }
    assert dim["VALID_1"]["geometry_quality_flag"] == "ok"
    assert dim["VALID_1"]["geometry_source"] == "encoded_poly_line"
    assert dim["REPAIR_1"]["geometry_quality_flag"] == "repaired"
    assert dim["REPAIR_1"]["geometry_source"] in {"polyline_repaired", "link_points_repaired"}
    assert dim["REPAIR_1"]["point_count"] == 2
