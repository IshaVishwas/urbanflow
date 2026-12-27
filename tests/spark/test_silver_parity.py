"""Parity tests comparing SparkSilverJob against pandas SilverTransformer."""

from __future__ import annotations

import shutil
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA  # noqa: E402
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA  # noqa: E402
from urbanflow.silver.transformer import SilverTransformer  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.silver_job import SparkSilverJob  # noqa: E402


def _read_parquet_dir_rows(
    root_dir: Path,
    columns: list[str],
    hive_partitioned: bool = False,
) -> list[dict[str, Any]]:
    if not root_dir.exists() or not any(root_dir.rglob("*.parquet")):
        return []
    if hive_partitioned:
        partitioning = ds.HivePartitioning(
            pa.schema([pa.field("link_id", pa.string()), pa.field("year", pa.string())])
        )
        table = pq.read_table(root_dir, partitioning=partitioning)
    else:
        table = pq.read_table(root_dir)
    rows = table.select(columns).to_pylist()
    return sorted(rows, key=lambda r: (r["socrata_row_id"], str(r.get("data_as_of_local") or "")))


def _make_bronze_row(
    *,
    record_id: int,
    socrata_row_id: str,
    link_id: str = "4616253",
    data_as_of: str = "2025-11-03T10:00:00.000",
    speed: str = "35.5",
    travel_time: str = "120",
    status: str = "0",
    batch_id: str = "batch_1",
    ingested_at_utc: datetime | None = None,
) -> dict[str, Any]:
    return {
        "id": str(record_id),
        "speed": speed,
        "travel_time": travel_time,
        "status": status,
        "data_as_of": data_as_of,
        "link_id": link_id,
        "link_points": "40.82,-73.91 40.83,-73.90",
        "encoded_poly_line": None,
        "encoded_poly_line_lvls": None,
        "owner": "NYC DOT",
        "transcom_id": "T1",
        "borough": "Bronx",
        "link_name": "Test Link",
        "socrata_row_id": socrata_row_id,
        "ingested_at_utc": ingested_at_utc or datetime(2025, 11, 3, 15, 0, tzinfo=timezone.utc),
        "batch_id": batch_id,
        "source_dataset_id": "i4gi-tjb9",
    }


def _copy_pilot_bronze(src_bronze: Path, dst_bronze: Path, source_name: str, link_ids: list[str]) -> None:
    for lid in link_ids:
        src_link = src_bronze / source_name / lid
        if src_link.exists():
            for p in src_link.rglob("*.parquet"):
                if "source_updated_at" in pq.read_schema(p).names:
                    continue
                rel = p.relative_to(src_link)
                out = dst_bronze / source_name / lid / rel
                out.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(p, out)


@pytest.mark.spark
@pytest.mark.local_data
def test_silver_parity_on_pilot_bronze_copy(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    pandas_data_dir = tmp_path / "pandas_data"
    _copy_pilot_bronze(src_bronze, pandas_data_dir / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    pandas_cfg = replace(base_cfg, data_dir=pandas_data_dir)
    pandas_report = SilverTransformer(pandas_cfg).run()

    spark_data_dir = tmp_path / "spark_data"
    _copy_pilot_bronze(src_bronze, spark_data_dir / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    spark_base_cfg = replace(base_cfg, data_dir=spark_data_dir)
    spark_cfg = SparkConfig(
        output_root=spark_data_dir / "spark",
        shuffle_partitions=8,
        base=spark_base_cfg,
    )
    spark_report = SparkSilverJob(spark_cfg, spark=spark, project_root=tmp_path).run()

    assert spark_report["engine"] == "spark"
    assert spark_report["counts"] == pandas_report["counts"]
    assert spark_report["input_status_breakdown"] == pandas_report["input_status_breakdown"]
    assert spark_report["rejection_reason_counts"] == pandas_report["rejection_reason_counts"]
    assert spark_report["suspicious_flag_counts"] == pandas_report["suspicious_flag_counts"]
    assert spark_report["per_link_summary"] == pandas_report["per_link_summary"]

    compare_cols = [
        name
        for name in SILVER_TRAFFIC_SCHEMA.names
        if name not in {"silver_run_id", "processed_at_utc"}
    ]
    pandas_acc = _read_parquet_dir_rows(pandas_cfg.silver_dir / "traffic_speeds", compare_cols)
    spark_acc = _read_parquet_dir_rows(
        spark_cfg.silver_dir / "traffic_speeds", compare_cols, hive_partitioned=True
    )

    assert [r["socrata_row_id"] for r in spark_acc] == [r["socrata_row_id"] for r in pandas_acc]
    for s_row, p_row in zip(spark_acc, pandas_acc, strict=True):
        for col in compare_cols:
            s_val, p_val = s_row[col], p_row[col]
            if hasattr(s_val, "tzinfo") and hasattr(p_val, "tzinfo"):
                if s_val.tzinfo is None and p_val.tzinfo is not None:
                    s_val = s_val.replace(tzinfo=timezone.utc)
            assert s_val == p_val, (
                f"Mismatch on row {p_row['socrata_row_id']} col {col}: "
                f"spark={s_val!r} vs pandas={p_val!r}"
            )

    pandas_quar = _read_parquet_dir_rows(
        pandas_cfg.silver_dir / "quarantine", ["socrata_row_id"]
    )
    spark_quar = _read_parquet_dir_rows(
        spark_cfg.silver_dir / "quarantine", ["socrata_row_id"], hive_partitioned=True
    )
    assert {r["socrata_row_id"] for r in spark_quar} == {
        r["socrata_row_id"] for r in pandas_quar
    }


@pytest.mark.spark
def test_silver_parity_synthetic_edge_cases(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    t0 = datetime(2025, 11, 3, 15, 0, tzinfo=timezone.utc)
    t1 = datetime(2025, 11, 3, 16, 0, tzinfo=timezone.utc)

    synthetic_rows = [
        # 1. Duplicate socrata_row_id where the first copy is quarantined (status=-101)
        _make_bronze_row(
            record_id=1,
            socrata_row_id="dup_q_1",
            status="-101",
            batch_id="b1",
            ingested_at_utc=t0,
            data_as_of="2025-11-03T08:00:00.000",
        ),
        _make_bronze_row(
            record_id=2,
            socrata_row_id="dup_q_1",
            status="0",
            batch_id="b2",
            ingested_at_utc=t1,
            data_as_of="2025-11-03T08:00:00.000",
        ),
        # 2. Duplicate observation key (unambiguous timestamp, different socrata_row_id)
        _make_bronze_row(
            record_id=3,
            socrata_row_id="obs_1",
            batch_id="b1",
            ingested_at_utc=t0,
            data_as_of="2025-11-03T09:00:00.000",
        ),
        _make_bronze_row(
            record_id=4,
            socrata_row_id="obs_2",
            batch_id="b2",
            ingested_at_utc=t1,
            data_as_of="2025-11-03T09:00:00.000",
        ),
        # 3. Two DST-ambiguous rows at same local time with different speeds (both kept)
        _make_bronze_row(
            record_id=5,
            socrata_row_id="dst_diff_1",
            speed="30.0",
            travel_time="100",
            batch_id="b1",
            ingested_at_utc=t0,
            data_as_of="2025-11-02T01:30:00.000",
        ),
        _make_bronze_row(
            record_id=6,
            socrata_row_id="dst_diff_2",
            speed="42.0",
            travel_time="80",
            batch_id="b2",
            ingested_at_utc=t1,
            data_as_of="2025-11-02T01:30:00.000",
        ),
        # 4. Identical DST-ambiguous pair (second quarantined)
        _make_bronze_row(
            record_id=7,
            socrata_row_id="dst_same_1",
            speed="25.0",
            travel_time="110",
            batch_id="b1",
            ingested_at_utc=t0,
            data_as_of="2025-11-02T01:45:00.000",
        ),
        _make_bronze_row(
            record_id=8,
            socrata_row_id="dst_same_2",
            speed="25.0",
            travel_time="110",
            batch_id="b2",
            ingested_at_utc=t1,
            data_as_of="2025-11-02T01:45:00.000",
        ),
    ]

    bronze_rel = Path("bronze") / base_cfg.source.name / "4616253" / "2025" / "part-syn.parquet"
    for engine_name in ("pandas_data", "spark_data"):
        out_path = tmp_path / engine_name / bronze_rel
        out_path.parent.mkdir(parents=True, exist_ok=True)
        cols = {
            f.name: pa.array([r[f.name] for r in synthetic_rows], type=f.type)
            for f in BRONZE_ARROW_SCHEMA
        }
        pq.write_table(pa.Table.from_pydict(cols, schema=BRONZE_ARROW_SCHEMA), out_path)

    pandas_cfg = replace(base_cfg, data_dir=tmp_path / "pandas_data")
    pandas_report = SilverTransformer(pandas_cfg).run()

    spark_base_cfg = replace(base_cfg, data_dir=tmp_path / "spark_data")
    spark_cfg = SparkConfig(
        output_root=tmp_path / "spark_data" / "spark",
        shuffle_partitions=4,
        base=spark_base_cfg,
    )
    spark_report = SparkSilverJob(spark_cfg, spark=spark, project_root=tmp_path).run()

    assert spark_report["counts"] == pandas_report["counts"]
    assert spark_report["counts"]["accepted_rows"] == 4
    assert spark_report["counts"]["quarantined_rows"] == 4
    assert spark_report["rejection_reason_counts"] == pandas_report["rejection_reason_counts"]

    pandas_acc_ids = {
        r["socrata_row_id"]
        for r in _read_parquet_dir_rows(
            pandas_cfg.silver_dir / "traffic_speeds", ["socrata_row_id"]
        )
    }
    spark_acc_ids = {
        r["socrata_row_id"]
        for r in _read_parquet_dir_rows(
            spark_cfg.silver_dir / "traffic_speeds", ["socrata_row_id"], hive_partitioned=True
        )
    }
    assert spark_acc_ids == pandas_acc_ids == {"obs_1", "dst_diff_1", "dst_diff_2", "dst_same_1"}

    pandas_quar = _read_parquet_dir_rows(
        pandas_cfg.silver_dir / "quarantine", ["socrata_row_id", "rejection_reasons"]
    )
    spark_quar = _read_parquet_dir_rows(
        spark_cfg.silver_dir / "quarantine",
        ["socrata_row_id", "rejection_reasons"],
        hive_partitioned=True,
    )
    assert spark_quar == pandas_quar
