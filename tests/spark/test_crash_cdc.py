"""Spark tests for CrashSilverJob latest-wins CDC, crashes_history, and analysis window."""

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
from urbanflow.ingestion.live_loader import CRASH_LIVE_ARROW_SCHEMA  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.crash_silver_job import CrashSilverJob  # noqa: E402


def _row(
    *,
    socrata_row_id: str,
    collision_id: str,
    crash_date: str = "2026-10-05T00:00:00.000",
    crash_time: str = "10:00",
    injured: str = "0",
    batch_id: str = "b1",
    ingested_at: datetime | None = None,
    source_updated_at: str | None = None,
) -> dict[str, Any]:
    rec: dict[str, Any] = {col: None for col in CRASH_SOURCE_COLUMNS}
    rec.update(
        {
            "collision_id": collision_id,
            "crash_date": crash_date,
            "crash_time": crash_time,
            "borough": "BRONX",
            "latitude": "40.84",
            "longitude": "-73.90",
            "number_of_persons_injured": injured,
            "number_of_persons_killed": "0",
        }
    )
    if source_updated_at is not None:
        rec[":updated_at"] = source_updated_at
    out = {
        **rec,
        "raw_json": json.dumps(rec),
        "socrata_row_id": socrata_row_id,
        "ingested_at_utc": ingested_at or datetime(2026, 10, 6, 0, 0, tzinfo=timezone.utc),
        "batch_id": batch_id,
        "source_dataset_id": "h9gi-nx95",
    }
    if source_updated_at is not None:
        out["source_updated_at"] = source_updated_at
    return out


def _write_pq(rows: list[dict[str, Any]], path: Path, with_upd_col: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = CRASH_LIVE_ARROW_SCHEMA if with_upd_col else CRASH_BRONZE_ARROW_SCHEMA
    cols = {f.name: [r.get(f.name) for r in rows] for f in schema}
    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    pq.write_table(pa.Table.from_arrays(arrays, schema=schema), path)


@pytest.mark.spark
def test_crash_cdc_latest_wins_history_identical_and_analysis_window(spark, tmp_path: Path) -> None:
    bronze_dir = tmp_path / "bronze"
    crashes_bronze = bronze_dir / "nyc_crashes"

    # 1. C100: older version (null source_updated_at -> oldest) vs newer update (injured=2)
    # 2. C200: newer version ingested first vs older source_updated_at arriving later (older ignored -> history)
    # 3. C300: identical republish -> counted as identical_duplicate
    # 4. C400: 2025-05-01 -> out_of_analysis_window (excluded, NOT quarantined)
    _write_pq(
        [
            _row(socrata_row_id="r1", collision_id="C100", injured="0", batch_id="b1", source_updated_at=None),
            _row(socrata_row_id="r2", collision_id="C200", injured="3", batch_id="b1", source_updated_at="2026-10-10T12:00:00.000Z"),
            _row(socrata_row_id="r3", collision_id="C300", injured="1", batch_id="b1", source_updated_at=None),
            _row(socrata_row_id="r4", collision_id="C400", crash_date="2025-05-01T00:00:00.000", batch_id="b1", source_updated_at=None),
        ],
        crashes_bronze / "2026-10" / "part-b1-00001.parquet",
        with_upd_col=False,
    )
    _write_pq(
        [
            _row(socrata_row_id="r1b", collision_id="C100", injured="2", batch_id="b2", source_updated_at="2026-10-12T08:00:00.000Z"),
            _row(socrata_row_id="r2b", collision_id="C200", injured="1", batch_id="b2", source_updated_at="2026-10-08T08:00:00.000Z"),
            _row(socrata_row_id="r3b", collision_id="C300", injured="1", batch_id="b2", source_updated_at="2026-10-12T08:00:00.000Z"),
        ],
        crashes_bronze / "2026-10" / "part-b2-00001.parquet",
        with_upd_col=True,
    )

    base_cfg = replace(load_config(), data_dir=tmp_path)
    spark_cfg = SparkConfig(base=base_cfg, output_root=tmp_path / "delta", shuffle_partitions=4, output_format="delta")
    report = CrashSilverJob(
        spark_cfg, spark=spark, crashes_bronze_dir=crashes_bronze, analysis_start="2026-09-01", cdc_mode=True
    ).run()

    assert report["out_of_analysis_window"] == {"total": 1, "by_year": {"2025": 1}}
    cdc = report["cdc_summary"]
    assert cdc["identical_duplicates"] == 1
    assert cdc["history_rows"] == 2  # C100 old + C200 older
    assert cdc["updated"] == 2
    assert set(cdc["changed_collision_ids"]) == {"C100", "C200"}

    silver = {
        r["collision_id"]: r
        for r in spark.read.format("delta").load(str(spark_cfg.silver_dir / "crashes")).collect()
    }
    assert set(silver.keys()) == {"C100", "C200", "C300"}
    assert silver["C100"]["number_of_persons_injured"] == 2
    assert silver["C200"]["number_of_persons_injured"] == 3  # newer update won!

    hist = spark.read.format("delta").load(str(spark_cfg.silver_dir / "crashes_history")).collect()
    assert len(hist) == 2
