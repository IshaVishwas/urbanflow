"""Tests for incremental Delta Lake Silver + Gold pipeline."""

from __future__ import annotations

import math
import shutil
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from delta.tables import DeltaTable  # noqa: E402

from urbanflow.config import load_config  # noqa: E402
from urbanflow.spark.config import SparkConfig  # noqa: E402
from urbanflow.spark.gold_job import SparkGoldJob  # noqa: E402
from urbanflow.spark.run_all import _discover_new_batches, run_all  # noqa: E402
from urbanflow.spark.silver_job import SparkSilverJob  # noqa: E402

_IGNORE_COLS = {"silver_run_id", "processed_at_utc", "gold_run_id", "computed_at_utc"}


def _copy_pilot_bronze(
    src_bronze: Path, dst_bronze: Path, source_name: str, link_ids: list[str]
) -> None:
    for lid in link_ids:
        src_link = src_bronze / source_name / lid
        if src_link.exists():
            shutil.copytree(src_link, dst_bronze / source_name / lid)


def _load_keyed(
    spark, table_path: Path, key_cols: tuple[str, ...]
) -> dict[tuple[Any, ...], dict[str, Any]]:
    df = spark.read.format("delta").load(str(table_path))
    out: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in df.collect():
        d = {k: v for k, v in row.asDict().items() if k not in _IGNORE_COLS}
        key = tuple(d[k] for k in key_cols)
        out[key] = d
    return out


_ROUNDED_2_COLS = {"avg_congestion_intensity", "max_congestion_intensity", "congested_share_pct"}
_ROUNDED_4_COLS = {
    "avg_speed_mph",
    "median_speed_mph",
    "avg_travel_time_seconds",
    "avg_baseline_speed_mph",
    "avg_speed_reduction_pct",
}


def _assert_tables_equal(
    spark,
    inc_root: Path,
    full_root: Path,
    rel_path: str,
    key_cols: tuple[str, ...],
) -> None:
    inc_rows = _load_keyed(spark, inc_root / rel_path, key_cols)
    full_rows = _load_keyed(spark, full_root / rel_path, key_cols)
    assert set(inc_rows.keys()) == set(full_rows.keys()), f"Key mismatch in {rel_path}"

    for key, f_row in full_rows.items():
        i_row = inc_rows[key]
        for col, fv in f_row.items():
            iv = i_row[col]
            if isinstance(fv, float) and isinstance(iv, float):
                tol = 0.015 if col in _ROUNDED_2_COLS else (1.5e-4 if col in _ROUNDED_4_COLS else 1e-9)
                assert math.isclose(iv, fv, abs_tol=tol), (
                    f"Float mismatch in {rel_path} key={key} col={col}: {iv} != {fv}"
                )
            else:
                assert iv == fv, f"Value mismatch in {rel_path} key={key} col={col}: {iv!r} != {fv!r}"


def _assert_all_tables_equal(spark, inc_root: Path, full_root: Path) -> None:
    _assert_tables_equal(spark, inc_root, full_root, "silver/traffic_speeds", ("socrata_row_id",))
    _assert_tables_equal(
        spark,
        inc_root,
        full_root,
        "silver/quarantine",
        ("socrata_row_id", "bronze_batch_id", "rejection_reasons"),
    )
    _assert_tables_equal(
        spark,
        inc_root,
        full_root,
        "gold/segment_baselines",
        ("link_id", "baseline_granularity", "day_of_week", "hour_of_day"),
    )
    _assert_tables_equal(
        spark, inc_root, full_root, "gold/observation_congestion", ("socrata_row_id",)
    )
    _assert_tables_equal(
        spark,
        inc_root,
        full_root,
        "gold/hourly_segment_metrics",
        ("link_id", "local_date", "hour_of_day"),
    )
    _assert_tables_equal(
        spark,
        inc_root,
        full_root,
        "gold/borough_period_metrics",
        ("borough", "local_date", "time_period"),
    )


@pytest.mark.spark
@pytest.mark.local_data
def test_incremental_matches_full_refresh_and_is_idempotent(
    spark, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    bronze_data = tmp_path / "bronze_data"
    _copy_pilot_bronze(
        src_bronze, bronze_data / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids
    )
    test_base = replace(base_cfg, data_dir=bronze_data)

    full_cfg = SparkConfig(
        output_root=tmp_path / "delta_full",
        shuffle_partitions=8,
        base=test_base,
        output_format="delta",
    )
    SparkSilverJob(full_cfg, spark=spark).run()
    SparkGoldJob(full_cfg, spark=spark).run()

    inc_cfg = SparkConfig(
        output_root=tmp_path / "delta_inc",
        shuffle_partitions=8,
        base=test_base,
        output_format="delta",
    )
    batch_runs = 0
    while True:
        res = run_all(
            output_format="delta",
            mode="incremental",
            max_batches=1,
            spark_cfg_override=inc_cfg,
            spark=spark,
        )
        if res.get("status") == "no_new_batches":
            break
        batch_runs += 1
        assert batch_runs <= 10

    assert batch_runs >= 3
    _assert_all_tables_equal(spark, inc_cfg.output_root, full_cfg.output_root)

    # Idempotency check: one more incremental run prints "No new Bronze batches" and creates no new versions
    ver_before = {
        tbl: int(
            DeltaTable.forPath(spark, str(inc_cfg.output_root / tbl))
            .history(1)
            .select("version")
            .first()["version"]
        )
        for tbl in (
            "silver/traffic_speeds",
            "silver/quarantine",
            "gold/segment_baselines",
            "gold/observation_congestion",
            "gold/hourly_segment_metrics",
            "gold/borough_period_metrics",
        )
    }
    capsys.readouterr()
    res_again = run_all(
        output_format="delta",
        mode="incremental",
        max_batches=1,
        spark_cfg_override=inc_cfg,
        spark=spark,
    )
    captured = capsys.readouterr().out
    assert res_again.get("status") == "no_new_batches"
    assert "No new Bronze batches" in captured

    for tbl, prev_v in ver_before.items():
        cur_v = int(
            DeltaTable.forPath(spark, str(inc_cfg.output_root / tbl))
            .history(1)
            .select("version")
            .first()["version"]
        )
        assert cur_v == prev_v


@pytest.mark.spark
@pytest.mark.local_data
def test_incremental_crash_safety(spark, tmp_path: Path) -> None:
    base_cfg = load_config()
    src_bronze = base_cfg.bronze_dir
    if not (src_bronze / base_cfg.source.name).exists():
        pytest.skip("Local bronze data not present")

    bronze_data = tmp_path / "bronze_data"
    _copy_pilot_bronze(
        src_bronze, bronze_data / "bronze", base_cfg.source.name, base_cfg.pilot.link_ids
    )
    test_base = replace(base_cfg, data_dir=bronze_data)

    full_cfg = SparkConfig(
        output_root=tmp_path / "delta_full",
        shuffle_partitions=8,
        base=test_base,
        output_format="delta",
    )
    SparkSilverJob(full_cfg, spark=spark).run()
    SparkGoldJob(full_cfg, spark=spark).run()

    inc_cfg = SparkConfig(
        output_root=tmp_path / "delta_crash",
        shuffle_partitions=8,
        base=test_base,
        output_format="delta",
    )
    first_batches = _discover_new_batches(spark, inc_cfg, max_batches=1)
    assert len(first_batches) == 1
    first_batch_id = first_batches[0][0]

    # Simulate crash after Silver MERGE, before Gold and processed_batches write
    SparkSilverJob(inc_cfg, spark=spark).run_incremental([first_batch_id])

    # Recover by running incremental (processes crashed first batch + remaining batches)
    run_all(
        output_format="delta",
        mode="incremental",
        spark_cfg_override=inc_cfg,
        spark=spark,
    )

    _assert_all_tables_equal(spark, inc_cfg.output_root, full_cfg.output_root)
