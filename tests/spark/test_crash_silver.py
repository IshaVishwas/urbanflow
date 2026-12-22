"""Spark tests for CrashSilverJob."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.ingestion.crash_loader import (  # noqa: E402
    CRASH_BRONZE_ARROW_SCHEMA,
    CRASH_SOURCE_COLUMNS,
)
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.crash_silver_job import CrashSilverJob  # noqa: E402


def _make_crash_bronze_row(
    *,
    socrata_row_id: str,
    collision_id: str | None = "5001",
    crash_date: str | None = "2026-09-15T00:00:00.000",
    crash_time: str | None = "8:30",
    borough: str | None = "bronx",
    latitude: str | None = "40.84",
    longitude: str | None = "-73.90",
    injured: str | None = "0",
    killed: str | None = "0",
    ingested_at_utc: datetime | None = None,
    batch_id: str = "b1",
) -> dict[str, Any]:
    rec: dict[str, Any] = {col: None for col in CRASH_SOURCE_COLUMNS}
    rec.update(
        {
            "collision_id": collision_id,
            "crash_date": crash_date,
            "crash_time": crash_time,
            "borough": borough,
            "latitude": latitude,
            "longitude": longitude,
            "number_of_persons_injured": injured,
            "number_of_persons_killed": killed,
        }
    )
    return {
        **rec,
        "raw_json": json.dumps(rec),
        "socrata_row_id": socrata_row_id,
        "ingested_at_utc": ingested_at_utc or datetime(2026, 9, 16, 0, 0, tzinfo=timezone.utc),
        "batch_id": batch_id,
        "source_dataset_id": "h9gi-nx95",
    }


@pytest.mark.spark
def test_crash_silver_validation_dst_dedup_and_quarantine(spark, tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 11, 2, 1, 0, tzinfo=timezone.utc)

    rows = [
        # Valid H:MM time with injury
        _make_crash_bronze_row(
            socrata_row_id="r1",
            collision_id="C1",
            crash_date="2026-09-15T00:00:00.000",
            crash_time="8:05",
            borough="staten island",
            injured="2",
            killed="0",
            ingested_at_utc=t0,
        ),
        # Valid HH:MM time in DST fall-back hour (2026-11-01 01:30) with fatality
        _make_crash_bronze_row(
            socrata_row_id="r2",
            collision_id="C2",
            crash_date="2026-11-01T00:00:00.000",
            crash_time="01:30",
            borough="MANHATTAN",
            injured="1",
            killed="1",
            ingested_at_utc=t0,
        ),
        # Duplicate collision_id (later ingested -> quarantined)
        _make_crash_bronze_row(
            socrata_row_id="r3",
            collision_id="C1",
            crash_date="2026-09-15T00:00:00.000",
            crash_time="8:05",
            ingested_at_utc=t1,
            batch_id="b2",
        ),
        # Missing coordinates
        _make_crash_bronze_row(
            socrata_row_id="r4",
            collision_id="C4",
            latitude=None,
            longitude=None,
        ),
        # Zero coordinates (0, 0)
        _make_crash_bronze_row(
            socrata_row_id="r5",
            collision_id="C5",
            latitude="0.0",
            longitude="0.0",
        ),
        # Outside NYC bbox
        _make_crash_bronze_row(
            socrata_row_id="r6",
            collision_id="C6",
            latitude="42.50",
            longitude="-75.00",
        ),
        # Invalid datetime (spring-forward gap 2026-03-08 02:30) + missing collision_id
        _make_crash_bronze_row(
            socrata_row_id="r7",
            collision_id=None,
            crash_date="2026-03-08T00:00:00.000",
            crash_time="2:30",
        ),
    ]

    bronze_dir = tmp_path / "bronze" / "nyc_crashes" / "2026-09"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    cols = {
        f.name: pa.array([r[f.name] for r in rows], type=f.type)
        for f in CRASH_BRONZE_ARROW_SCHEMA
    }
    pq.write_table(pa.Table.from_pydict(cols, schema=CRASH_BRONZE_ARROW_SCHEMA), bronze_dir / "part.parquet")

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(
        output_root=tmp_path / "delta",
        shuffle_partitions=4,
        base=base_cfg,
        output_format="delta",
    )
    report = CrashSilverJob(
        spark_cfg, spark=spark, project_root=tmp_path, crashes_bronze_dir=tmp_path / "bronze" / "nyc_crashes"
    ).run()

    assert report["counts"]["input_rows"] == 7
    assert report["counts"]["accepted_rows"] == 2
    assert report["counts"]["quarantined_rows"] == 5
    assert report["counts"]["dst_ambiguous_accepted_rows"] == 1
    assert report["reconciliation"]["input_equals_accepted_plus_quarantined"] is True

    assert report["rejection_reason_counts"] == {
        "duplicate_collision_id": 1,
        "invalid_datetime": 1,
        "missing_collision_id": 1,
        "missing_coordinates": 1,
        "outside_nyc_bbox": 1,
        "zero_coordinates": 1,
    }

    acc_rows = {
        r["collision_id"]: r.asDict()
        for r in spark.read.format("delta").load(str(spark_cfg.silver_dir / "crashes")).collect()
    }
    assert set(acc_rows.keys()) == {"C1", "C2"}
    assert acc_rows["C1"]["borough"] == "Staten Island"
    assert acc_rows["C1"]["crash_hour"] == 8
    assert acc_rows["C1"]["is_injury"] is True
    assert acc_rows["C1"]["is_fatal"] is False
    assert acc_rows["C1"]["is_dst_ambiguous"] is False
    assert acc_rows["C1"]["crash_datetime_utc"] is not None

    assert acc_rows["C2"]["borough"] == "Manhattan"
    assert acc_rows["C2"]["is_dst_ambiguous"] is True
    assert acc_rows["C2"]["crash_datetime_utc"] is None
    assert acc_rows["C2"]["is_fatal"] is True
