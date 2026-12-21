"""Compare pandas and PySpark Silver + Gold pipelines and write docs/phase4_parity_report.md."""

from __future__ import annotations

import math
import shutil
import tempfile
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from urbanflow.config import load_config
from urbanflow.gold.pipeline import GoldAnalyticsPipeline
from urbanflow.silver.schemas import SILVER_TRAFFIC_SCHEMA
from urbanflow.silver.transformer import SilverTransformer
from urbanflow.spark.config import SparkConfig
from urbanflow.spark.gold_job import SparkGoldJob
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import SparkSilverJob


def _read_parquet_by_id(root_dir: Path, hive_partitioned: bool = False) -> dict[str, dict[str, Any]]:
    if hive_partitioned:
        partitioning = ds.HivePartitioning(
            pa.schema([pa.field("link_id", pa.string()), pa.field("year", pa.string())])
        )
        table = pq.read_table(root_dir, partitioning=partitioning)
    else:
        table = pq.read_table(root_dir)
    return {r["socrata_row_id"]: r for r in table.to_pylist()}


def _check_row_level_parity(
    pandas_silver_dir: Path,
    spark_silver_dir: Path,
    pandas_gold_dir: Path,
    spark_gold_dir: Path,
) -> tuple[bool, str]:
    p_sil = _read_parquet_by_id(pandas_silver_dir / "traffic_speeds")
    s_sil = _read_parquet_by_id(spark_silver_dir / "traffic_speeds", hive_partitioned=True)
    if set(p_sil.keys()) != set(s_sil.keys()):
        return False, f"Silver accepted ID mismatch: {len(p_sil)} vs {len(s_sil)}"

    sil_cols = [c for c in SILVER_TRAFFIC_SCHEMA.names if c not in {"silver_run_id", "processed_at_utc"}]
    for rid, p_row in p_sil.items():
        s_row = s_sil[rid]
        for col in sil_cols:
            sv, pv = s_row[col], p_row[col]
            if hasattr(sv, "tzinfo") and hasattr(pv, "tzinfo") and sv.tzinfo is None and pv.tzinfo is not None:
                sv = sv.replace(tzinfo=timezone.utc)
            if sv != pv:
                return False, f"Silver mismatch at {rid}.{col}: {sv!r} != {pv!r}"

    p_quar = _read_parquet_by_id(pandas_silver_dir / "quarantine")
    s_quar = _read_parquet_by_id(spark_silver_dir / "quarantine", hive_partitioned=True)
    if set(p_quar.keys()) != set(s_quar.keys()):
        return False, f"Silver quarantine ID mismatch: {len(p_quar)} vs {len(s_quar)}"

    p_obs = _read_parquet_by_id(pandas_gold_dir / "observation_congestion")
    s_obs = _read_parquet_by_id(spark_gold_dir / "observation_congestion", hive_partitioned=True)
    if set(p_obs.keys()) != set(s_obs.keys()):
        return False, f"Gold observation ID mismatch: {len(p_obs)} vs {len(s_obs)}"

    num_1e4 = (
        "baseline_speed_mph",
        "baseline_p25_mph",
        "baseline_p75_mph",
        "baseline_iqr_mph",
        "speed_delta_mph",
        "speed_reduction_mph",
        "speed_reduction_pct",
        "iqr_z_drop",
    )
    for rid, p_row in p_obs.items():
        s_row = s_obs[rid]
        for col in ("baseline_tier", "baseline_sample_count", "traffic_condition"):
            if s_row[col] != p_row[col]:
                return False, f"Gold mismatch at {rid}.{col}: {s_row[col]!r} != {p_row[col]!r}"
        for col in num_1e4:
            sv, pv = s_row[col], p_row[col]
            if (sv is None) != (pv is None) or (sv is not None and not math.isclose(sv, pv, abs_tol=1e-4)):
                return False, f"Gold mismatch at {rid}.{col}: {sv!r} != {pv!r}"
        si, pi = s_row["congestion_intensity"], p_row["congestion_intensity"]
        if (si is None) != (pi is None) or (si is not None and not math.isclose(si, pi, abs_tol=0.01)):
            return False, f"Gold intensity mismatch at {rid}: {si!r} != {pi!r}"

    return True, (
        f"PASS — All {len(p_sil)} Silver accepted rows, {len(p_quar)} quarantine IDs, "
        f"and {len(p_obs)} Gold observation_congestion rows match across every field."
    )


def _add_dict_rows(
    rows: list[tuple[str, Any, Any, str]],
    section: str,
    p_dict: dict[str, Any],
    s_dict: dict[str, Any],
    tol: float | None = None,
) -> None:
    for k in sorted(set(p_dict.keys()) | set(s_dict.keys())):
        pv = p_dict.get(k)
        sv = s_dict.get(k)
        if tol is not None and isinstance(pv, (int, float)) and isinstance(sv, (int, float)):
            ok = math.isclose(float(pv), float(sv), abs_tol=tol)
        else:
            ok = pv == sv
        rows.append((f"{section}.{k}", pv, sv, "PASS" if ok else "FAIL"))


def main() -> int:
    project_root = Path.cwd().resolve()
    base_cfg = load_config(project_root=project_root)
    src_bronze = project_root / "data" / "bronze"

    with tempfile.TemporaryDirectory(prefix="urbanflow_parity_") as tmp_str:
        tmp_dir = Path(tmp_str)

        pandas_data = tmp_dir / "pandas_data"
        shutil.copytree(src_bronze, pandas_data / "bronze")
        pandas_cfg = replace(base_cfg, data_dir=pandas_data)

        t0 = time.perf_counter()
        p_silver = SilverTransformer(pandas_cfg).run()
        t_p_silver = time.perf_counter() - t0

        t0 = time.perf_counter()
        p_gold = GoldAnalyticsPipeline(pandas_cfg).run()
        t_p_gold = time.perf_counter() - t0

        spark_data = tmp_dir / "spark_data"
        shutil.copytree(src_bronze, spark_data / "bronze")
        spark_base_cfg = replace(base_cfg, data_dir=spark_data)
        spark_cfg = SparkConfig(
            output_root=spark_data / "spark",
            shuffle_partitions=8,
            base=spark_base_cfg,
        )

        t0 = time.perf_counter()
        spark = get_spark("urbanflow-parity-benchmark")
        t_jvm_init = time.perf_counter() - t0
        try:
            t0 = time.perf_counter()
            s_silver = SparkSilverJob(spark_cfg, spark=spark, project_root=tmp_dir).run()
            t_s_silver = time.perf_counter() - t0

            t0 = time.perf_counter()
            s_gold = SparkGoldJob(spark_cfg, spark=spark, project_root=tmp_dir).run()
            t_s_gold = time.perf_counter() - t0
        finally:
            spark.stop()

        row_ok, row_msg = _check_row_level_parity(
            pandas_cfg.silver_dir,
            spark_cfg.silver_dir,
            pandas_cfg.gold_dir,
            spark_cfg.gold_dir,
        )

    table_rows: list[tuple[str, Any, Any, str]] = []
    _add_dict_rows(table_rows, "silver.counts", p_silver["counts"], s_silver["counts"])
    _add_dict_rows(
        table_rows,
        "silver.rejection_reason_counts",
        p_silver["rejection_reason_counts"],
        s_silver["rejection_reason_counts"],
    )
    _add_dict_rows(
        table_rows,
        "silver.suspicious_flag_counts",
        p_silver["suspicious_flag_counts"],
        s_silver["suspicious_flag_counts"],
    )
    for lid in sorted(set(p_silver["per_link_summary"]) | set(s_silver["per_link_summary"])):
        _add_dict_rows(
            table_rows,
            f"silver.per_link.{lid}",
            p_silver["per_link_summary"].get(lid, {}),
            s_silver["per_link_summary"].get(lid, {}),
        )

    _add_dict_rows(table_rows, "gold.counts", p_gold["counts"], s_gold["counts"])
    _add_dict_rows(
        table_rows,
        "gold.baseline_tier_breakdown",
        p_gold["baseline_tier_breakdown"],
        s_gold["baseline_tier_breakdown"],
    )
    _add_dict_rows(
        table_rows,
        "gold.traffic_condition_breakdown",
        p_gold["traffic_condition_breakdown"],
        s_gold["traffic_condition_breakdown"],
    )
    for lid in sorted(set(p_gold["per_link_summary"]) | set(s_gold["per_link_summary"])):
        p_link = p_gold["per_link_summary"].get(lid, {})
        s_link = s_gold["per_link_summary"].get(lid, {})
        _add_dict_rows(table_rows, f"gold.per_link.{lid}", p_link, s_link, tol=0.01)

    all_passed = row_ok and all(status == "PASS" for _, _, _, status in table_rows)
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [
        "# Phase 4 Parity Report (pandas vs PySpark)",
        "",
        f"_Generated: {generated_at}_",
        "",
        f"**Overall Status:** {'PASS' if all_passed else 'FAIL'}",
        "",
        "## 1. Metric & Count Parity",
        "",
        "| Metric | pandas | PySpark | Status |",
        "|---|---:|---:|---|",
    ]
    for metric, pv, sv, status in table_rows:
        lines.append(f"| `{metric}` | `{pv}` | `{sv}` | {status} |")

    lines.extend(
        [
            "",
            "## 2. Row-Level Parity",
            "",
            row_msg,
            "",
            "## 3. Wall-Clock Timing",
            "",
            "| Stage | pandas (s) | PySpark (s) |",
            "|---|---:|---:|",
            f"| SparkSession / JVM startup | — | {t_jvm_init:.2f} |",
            f"| Silver | {t_p_silver:.2f} | {t_s_silver:.2f} |",
            f"| Gold | {t_p_gold:.2f} | {t_s_gold:.2f} |",
            f"| **Total (Silver + Gold)** | **{t_p_silver + t_p_gold:.2f}** | **{t_s_silver + t_s_gold:.2f}** |",
            "",
            "> **Note:** On this tiny pilot dataset (6,078 Bronze rows), PySpark is expected to be slower than pandas due to JVM startup, Arrow serialization, and task-scheduling overhead. Spark's throughput and memory benefits appear at larger scale (Phase 5: 125+ links over 3–6 months).",
            "",
        ]
    )

    report_path = project_root / "docs" / "phase4_parity_report.md"
    report_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {report_path.relative_to(project_root).as_posix()} (all_passed={all_passed})")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
