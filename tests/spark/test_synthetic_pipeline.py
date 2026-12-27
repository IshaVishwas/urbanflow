"""CI-safe Spark + Delta pipeline test using synthetic fixtures (no local data/ required)."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from urbanflow.config import load_config
from urbanflow.ingestion.bronze_writer import BronzeParquetWriter
from urbanflow.spark.config import SparkConfig
from urbanflow.spark.gold_job import SparkGoldJob
from urbanflow.spark.silver_job import SparkSilverJob


@pytest.mark.spark
def test_synthetic_dst_fixture_silver_gold_delta(spark, tmp_path: Path) -> None:
    fixture_path = Path(__file__).resolve().parent.parent / "fixtures" / "traffic_sample.json"
    records = json.loads(fixture_path.read_text(encoding="utf-8"))

    base_cfg = replace(load_config(), data_dir=tmp_path / "data")
    writer = BronzeParquetWriter(
        base_cfg.bronze_dir,
        base_cfg.source.name,
        base_cfg.source.dataset_id,
    )
    writer.write_page(
        records,
        link_id="4616247",
        batch_id="20261110T000000Z_fixture",
        page_seq=1,
    )

    spark_cfg = SparkConfig(
        output_root=tmp_path / "delta",
        shuffle_partitions=2,
        base=base_cfg,
        output_format="delta",
    )
    silver_rep = SparkSilverJob(spark_cfg, spark=spark, project_root=tmp_path).run()
    gold_rep = SparkGoldJob(spark_cfg, spark=spark, project_root=tmp_path).run()

    # 8 valid rows (including both DST fall-back 01:30 rows with distinct speed/travel_time) + 1 quarantined (-101)
    assert silver_rep["counts"]["input_rows"] == 9
    assert silver_rep["counts"]["accepted_rows"] == 8
    assert silver_rep["counts"]["quarantined_rows"] == 1
    assert spark.read.format("delta").load(str(spark_cfg.gold_dir / "observation_congestion")).count() == 8
    assert gold_rep["format"] == "delta"
