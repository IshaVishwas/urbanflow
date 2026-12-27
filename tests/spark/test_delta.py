"""Delta Lake tests for Spark Silver and Gold pipelines."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from urbanflow.config import load_config  # noqa: E402
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.gold_job import SparkGoldJob  # noqa: E402
from urbanflow.spark.silver_job import SparkSilverJob  # noqa: E402


def _copy_pilot_bronze(src_bronze: Path, dst_bronze: Path, source_name: str, link_ids: list[str]) -> None:
    for lid in link_ids:
        src_link = src_bronze / source_name / lid
        if src_link.exists():
            shutil.copytree(src_link, dst_bronze / source_name / lid)


@pytest.mark.spark
@pytest.mark.local_data
def test_delta_mode_matches_parquet_mode_silver_and_gold(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    # Parquet mode
    pq_data = tmp_path / "pq_data"
    _copy_pilot_bronze(src_bronze, pq_data / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    pq_cfg = SparkConfig(
        output_root=pq_data / "spark",
        shuffle_partitions=8,
        base=replace(base_cfg, data_dir=pq_data),
        output_format="parquet",
    )
    pq_silver = SparkSilverJob(pq_cfg, spark=spark, project_root=tmp_path).run()
    pq_gold = SparkGoldJob(pq_cfg, spark=spark, project_root=tmp_path).run()

    # Delta mode
    dl_data = tmp_path / "dl_data"
    _copy_pilot_bronze(src_bronze, dl_data / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    dl_cfg = SparkConfig(
        output_root=dl_data / "delta",
        shuffle_partitions=8,
        base=replace(base_cfg, data_dir=dl_data),
        output_format="delta",
    )
    dl_silver = SparkSilverJob(dl_cfg, spark=spark, project_root=tmp_path).run()
    dl_gold = SparkGoldJob(dl_cfg, spark=spark, project_root=tmp_path).run()

    assert dl_silver["format"] == "delta"
    assert dl_gold["format"] == "delta"
    assert dl_silver["counts"] == pq_silver["counts"]
    assert dl_silver["rejection_reason_counts"] == pq_silver["rejection_reason_counts"]
    assert dl_silver["suspicious_flag_counts"] == pq_silver["suspicious_flag_counts"]
    assert dl_gold["counts"] == pq_gold["counts"]
    assert dl_gold["baseline_tier_breakdown"] == pq_gold["baseline_tier_breakdown"]
    assert dl_gold["traffic_condition_breakdown"] == pq_gold["traffic_condition_breakdown"]

    compare_cols = [
        name
        for name in SILVER_TRAFFIC_SCHEMA.names
        if name not in {"silver_run_id", "processed_at_utc"}
    ]
    pq_sil_rows = {
        r["socrata_row_id"]: r.asDict()
        for r in spark.read.parquet(str(pq_cfg.silver_dir / "traffic_speeds"))
        .select(*compare_cols)
        .collect()
    }
    dl_sil_rows = {
        r["socrata_row_id"]: r.asDict()
        for r in spark.read.format("delta")
        .load(str(dl_cfg.silver_dir / "traffic_speeds"))
        .select(*compare_cols)
        .collect()
    }
    assert dl_sil_rows == pq_sil_rows

    pq_obs_rows = {
        r["socrata_row_id"]: (r["baseline_tier"], r["baseline_sample_count"], r["traffic_condition"], r["congestion_intensity"])
        for r in spark.read.parquet(str(pq_cfg.gold_dir / "observation_congestion")).collect()
    }
    dl_obs_rows = {
        r["socrata_row_id"]: (r["baseline_tier"], r["baseline_sample_count"], r["traffic_condition"], r["congestion_intensity"])
        for r in spark.read.format("delta").load(str(dl_cfg.gold_dir / "observation_congestion")).collect()
    }
    assert dl_obs_rows == pq_obs_rows


@pytest.mark.spark
@pytest.mark.local_data
def test_delta_history_and_time_travel(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    dl_data = tmp_path / "dl_data"
    _copy_pilot_bronze(src_bronze, dl_data / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids)
    dl_cfg = SparkConfig(
        output_root=dl_data / "delta",
        shuffle_partitions=8,
        base=replace(base_cfg, data_dir=dl_data),
        output_format="delta",
    )

    rep0 = SparkSilverJob(dl_cfg, spark=spark, project_root=tmp_path).run()
    rep1 = SparkSilverJob(dl_cfg, spark=spark, project_root=tmp_path).run()

    assert rep0["delta_versions"]["traffic_speeds"] == 0
    assert rep1["delta_versions"]["traffic_speeds"] == 1
    assert rep0["counts"] == rep1["counts"]

    traffic_path = dl_cfg.silver_dir / "traffic_speeds"
    history = spark.sql(f"DESCRIBE HISTORY delta.`{traffic_path}`").select("version").collect()
    versions = sorted(int(r["version"]) for r in history)
    assert versions == [0, 1]

    v0_df = spark.read.format("delta").option("versionAsOf", 0).load(str(traffic_path))
    cur_df = spark.read.format("delta").load(str(traffic_path))

    assert v0_df.count() == cur_df.count() == rep0["counts"]["accepted_rows"]
    v0_ids = {r["socrata_row_id"] for r in v0_df.select("socrata_row_id").collect()}
    cur_ids = {r["socrata_row_id"] for r in cur_df.select("socrata_row_id").collect()}
    assert v0_ids == cur_ids
