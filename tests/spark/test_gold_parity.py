"""Parity tests comparing SparkGoldJob against pandas GoldAnalyticsPipeline."""

from __future__ import annotations

import shutil
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

from urbanflow.config import GoldConfig, load_config  # noqa: E402
from urbanflow.gold.analytics import evaluate_observations_against_baselines  # noqa: E402
from urbanflow.gold.pipeline import GoldAnalyticsPipeline  # noqa: E402
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA  # noqa: E402
from urbanflow.silver.transformer import SilverTransformer, _rows_to_arrow_table  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.gold_job import SparkGoldJob  # noqa: E402
from urbanflow.spark.silver_job import SparkSilverJob  # noqa: E402


def _silver_row(
    row_id: str,
    link_id: str,
    ts_local: str,
    speed_mph: float,
    borough: str = "Bronx",
    status_code: int = 0,
    is_dst_ambiguous: bool = False,
) -> dict[str, Any]:
    local_dt = datetime.fromisoformat(ts_local)
    return {
        "socrata_row_id": row_id,
        "record_id": 184,
        "link_id": link_id,
        "speed_mph": speed_mph,
        "speed_unit": "mph",
        "travel_time_seconds": 60.0,
        "status_code": status_code,
        "data_as_of_local": local_dt,
        "data_as_of_utc": None
        if is_dst_ambiguous
        else datetime(2026, 11, 5, 15, 0, tzinfo=timezone.utc),
        "observation_timezone": "America/New_York",
        "utc_offset_minutes": None if is_dst_ambiguous else -300,
        "is_dst_ambiguous": is_dst_ambiguous,
        "borough": borough,
        "owner": "NYC_DOT_LIC",
        "transcom_id": link_id,
        "link_name": f"Link {link_id}",
        "link_points": "40.83,-73.86 40.84,-73.85",
        "encoded_poly_line": "_pfxF`}yaMdFsW",
        "encoded_poly_line_lvls": "BB",
        "is_link_points_valid": True,
        "link_points_error": None,
        "is_encoded_polyline_valid": True,
        "encoded_polyline_error": None,
        "has_valid_geometry": True,
        "is_zero_speed": speed_mph == 0.0,
        "is_suspicious": is_dst_ambiguous,
        "suspicious_flags": "dst_ambiguous_timestamp" if is_dst_ambiguous else None,
        "raw_id": "184",
        "raw_speed": str(speed_mph),
        "raw_travel_time": "60",
        "raw_status": str(status_code),
        "raw_data_as_of": ts_local,
        "ingested_at_utc": datetime(2026, 12, 7, 22, 0, tzinfo=timezone.utc),
        "bronze_batch_id": "b1",
        "source_dataset_id": "i4gi-tjb9",
        "silver_run_id": "s1",
        "processed_at_utc": datetime(2026, 12, 8, 11, 0, tzinfo=timezone.utc),
    }


def _read_obs_congestion(root_dir: Path, hive_partitioned: bool = False) -> dict[str, dict[str, Any]]:
    if hive_partitioned:
        partitioning = ds.HivePartitioning(
            pa.schema([pa.field("link_id", pa.string()), pa.field("year", pa.string())])
        )
        table = pq.read_table(root_dir, partitioning=partitioning)
    else:
        table = pq.read_table(root_dir)
    return {r["socrata_row_id"]: r for r in table.to_pylist()}


def _run_both_gold_on_silver_rows(
    spark,
    tmp_path: Path,
    rows: list[dict[str, Any]],
    gold_cfg: GoldConfig,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    silver_dir = tmp_path / "silver" / "traffic_speeds"
    silver_dir.mkdir(parents=True, exist_ok=True)
    table = _rows_to_arrow_table(rows, SILVER_TRAFFIC_SCHEMA)
    pq.write_table(table, silver_dir / "part-0.parquet")

    pandas_obs = evaluate_observations_against_baselines(
        pd.DataFrame(rows), gold_cfg, gold_run_id="p1"
    )
    pandas_by_id = {r["socrata_row_id"]: r for r in pandas_obs}

    base_cfg = replace(load_config(), data_dir=tmp_path, gold=gold_cfg)
    spark_cfg = SparkConfig(output_root=tmp_path / "spark", shuffle_partitions=4, base=base_cfg)
    SparkGoldJob(
        spark_cfg, spark=spark, project_root=tmp_path, silver_input_dir=silver_dir
    ).run()
    spark_by_id = _read_obs_congestion(
        spark_cfg.gold_dir / "observation_congestion", hive_partitioned=True
    )
    return pandas_by_id, spark_by_id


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
def test_gold_parity_end_to_end_on_pilot_bronze(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    # Pipeline A: pandas Silver -> pandas Gold
    pandas_data_dir = tmp_path / "pandas_data"
    _copy_pilot_bronze(src_bronze, pandas_data_dir / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    pandas_cfg = replace(base_cfg, data_dir=pandas_data_dir)
    SilverTransformer(pandas_cfg).run()
    pandas_report = GoldAnalyticsPipeline(pandas_cfg).run()

    # Pipeline B: Spark Silver -> Spark Gold
    spark_data_dir = tmp_path / "spark_data"
    _copy_pilot_bronze(src_bronze, spark_data_dir / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    spark_base_cfg = replace(base_cfg, data_dir=spark_data_dir)
    spark_cfg = SparkConfig(
        output_root=spark_data_dir / "spark",
        shuffle_partitions=8,
        base=spark_base_cfg,
    )
    SparkSilverJob(spark_cfg, spark=spark, project_root=tmp_path).run()
    spark_report = SparkGoldJob(spark_cfg, spark=spark, project_root=tmp_path).run()

    assert spark_report["engine"] == "spark"
    assert spark_report["counts"] == pandas_report["counts"]
    assert spark_report["baseline_tier_breakdown"] == pandas_report["baseline_tier_breakdown"]
    assert spark_report["traffic_condition_breakdown"] == pandas_report["traffic_condition_breakdown"]

    for link_id, p_summary in pandas_report["per_link_summary"].items():
        s_summary = spark_report["per_link_summary"][link_id]
        for key in ("observation_count", "normal", "moderate", "heavy", "severe", "unknown"):
            assert s_summary[key] == p_summary[key]
        assert s_summary["avg_congestion_intensity"] == pytest.approx(
            p_summary["avg_congestion_intensity"], abs=0.01
        )
        assert s_summary["max_congestion_intensity"] == pytest.approx(
            p_summary["max_congestion_intensity"], abs=0.01
        )

    pandas_obs = _read_obs_congestion(pandas_cfg.gold_dir / "observation_congestion")
    spark_obs = _read_obs_congestion(
        spark_cfg.gold_dir / "observation_congestion", hive_partitioned=True
    )
    assert set(spark_obs.keys()) == set(pandas_obs.keys())

    numeric_1e4 = (
        "baseline_speed_mph",
        "baseline_p25_mph",
        "baseline_p75_mph",
        "baseline_iqr_mph",
        "speed_delta_mph",
        "speed_reduction_mph",
        "speed_reduction_pct",
        "iqr_z_drop",
    )
    for row_id, p_row in pandas_obs.items():
        s_row = spark_obs[row_id]
        assert s_row["baseline_tier"] == p_row["baseline_tier"]
        assert s_row["baseline_sample_count"] == p_row["baseline_sample_count"]
        assert s_row["traffic_condition"] == p_row["traffic_condition"]
        for col in numeric_1e4:
            if p_row[col] is None:
                assert s_row[col] is None
            else:
                assert s_row[col] == pytest.approx(p_row[col], abs=1e-4)
        if p_row["congestion_intensity"] is None:
            assert s_row["congestion_intensity"] is None
        else:
            assert s_row["congestion_intensity"] == pytest.approx(
                p_row["congestion_intensity"], abs=0.01
            )


@pytest.mark.spark
def test_gold_parity_self_episode_exclusion_and_insufficient_history(spark, tmp_path: Path) -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    rows = (
        [_silver_row(f"ref-{i}", "4616253", f"2026-10-29T08:{i*5:02d}:00", 50.0) for i in range(5)]
        + [_silver_row(f"inc-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 15.0) for i in range(5)]
        + [
            _silver_row("sparse-1", "9999999", "2026-11-05T10:00:00", 30.0, borough="Queens"),
            _silver_row("sparse-2", "9999999", "2026-11-05T10:05:00", 28.0, borough="Queens"),
        ]
    )
    pandas_by_id, spark_by_id = _run_both_gold_on_silver_rows(spark, tmp_path, rows, cfg)
    for row_id in ("inc-0", "sparse-1"):
        assert spark_by_id[row_id]["baseline_tier"] == pandas_by_id[row_id]["baseline_tier"]
        assert spark_by_id[row_id]["baseline_speed_mph"] == pandas_by_id[row_id]["baseline_speed_mph"]
        assert spark_by_id[row_id]["traffic_condition"] == pandas_by_id[row_id]["traffic_condition"]


@pytest.mark.spark
def test_gold_parity_single_date_dow_hour_falls_back(spark, tmp_path: Path) -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    rows = [_silver_row(f"thu-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 12.0) for i in range(6)] + [
        _silver_row("mon-8", "4616253", "2026-11-02T08:00:00", 48.0),
        _silver_row("tue-8", "4616253", "2026-11-03T08:00:00", 48.0),
        _silver_row("wed-8", "4616253", "2026-11-04T08:00:00", 48.0),
        _silver_row("fri-8", "4616253", "2026-11-06T08:00:00", 48.0),
    ]
    pandas_by_id, spark_by_id = _run_both_gold_on_silver_rows(spark, tmp_path, rows, cfg)
    for i in range(6):
        rid = f"thu-{i}"
        assert spark_by_id[rid]["baseline_tier"] == pandas_by_id[rid]["baseline_tier"] == "link_hour"
        assert spark_by_id[rid]["baseline_speed_mph"] == pandas_by_id[rid]["baseline_speed_mph"] == 48.0
        assert spark_by_id[rid]["traffic_condition"] == pandas_by_id[rid]["traffic_condition"] == "severe"


@pytest.mark.spark
def test_gold_parity_sparse_other_dates(spark, tmp_path: Path) -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=4,
        min_samples_hour_of_day=4,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    rows = [
        _silver_row("prev-1", "4616253", "2026-10-29T08:00:00", 50.0),
        _silver_row("prev-2", "4616253", "2026-10-29T08:05:00", 50.0),
    ] + [_silver_row(f"cur-{i}", "4616253", f"2026-11-05T08:{i*5:02d}:00", 15.0) for i in range(5)]

    pandas_by_id, spark_by_id = _run_both_gold_on_silver_rows(spark, tmp_path, rows, cfg)
    for rid in ("cur-0", "prev-1"):
        assert spark_by_id[rid]["baseline_tier"] == pandas_by_id[rid]["baseline_tier"]
        assert spark_by_id[rid]["baseline_speed_mph"] == pandas_by_id[rid]["baseline_speed_mph"]
        assert spark_by_id[rid]["traffic_condition"] == pandas_by_id[rid]["traffic_condition"]


@pytest.mark.spark
def test_gold_parity_link_overall_prefers_other_dates(spark, tmp_path: Path) -> None:
    cfg = GoldConfig(
        min_samples_dow_hour=5,
        min_samples_hour_of_day=5,
        min_samples_link_overall=3,
        exclude_same_episode_when_multi_date=True,
    )
    rows = [
        _silver_row("d1-1", "4616309", "2026-11-04T09:00:00", 50.0),
        _silver_row("d1-2", "4616309", "2026-11-04T10:00:00", 50.0),
        _silver_row("d1-3", "4616309", "2026-11-04T11:00:00", 50.0),
        _silver_row("d2-14", "4616309", "2026-11-05T14:00:00", 10.0),
        _silver_row("d2-15", "4616309", "2026-11-05T15:00:00", 10.0),
        _silver_row("d2-16", "4616309", "2026-11-05T16:00:00", 10.0),
    ]
    pandas_by_id, spark_by_id = _run_both_gold_on_silver_rows(spark, tmp_path, rows, cfg)
    assert spark_by_id["d2-15"]["baseline_tier"] == pandas_by_id["d2-15"]["baseline_tier"] == "link_overall"
    assert spark_by_id["d2-15"]["baseline_speed_mph"] == pandas_by_id["d2-15"]["baseline_speed_mph"] == 50.0
    assert spark_by_id["d2-15"]["traffic_condition"] == pandas_by_id["d2-15"]["traffic_condition"] == "severe"
