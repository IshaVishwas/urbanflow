"""Gold analytical pipeline: Silver Parquet -> Gold baselines & congestion Parquet datasets."""

from __future__ import annotations

import argparse
import logging
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from urbanflow.config import UrbanFlowConfig, load_config
from urbanflow.gold.analytics import (
    build_borough_period_metrics,
    build_hourly_segment_metrics,
    compute_reference_baselines,
    evaluate_observations_against_baselines,
)
from urbanflow.gold.schemas import (
    GOLD_BOROUGH_PERIOD_METRICS_SCHEMA,
    GOLD_HOURLY_SEGMENT_METRICS_SCHEMA,
    GOLD_OBSERVATION_CONGESTION_SCHEMA,
    GOLD_SEGMENT_BASELINES_SCHEMA,
)
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.silver.transformer import _rows_to_arrow_table, _swap_dataset_dir

LOGGER = logging.getLogger("urbanflow.gold.pipeline")


def _write_custom_partitioned_parquet(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    target_root: Path,
    run_id: str,
    partition_fn: Callable[[dict[str, Any]], tuple[str, ...]],
) -> list[str]:
    target_root.mkdir(parents=True, exist_ok=True)
    if not rows:
        return []

    grouped: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(partition_fn(row), []).append(row)

    written: list[str] = []
    for parts, part_rows in sorted(grouped.items()):
        part_dir = target_root.joinpath(*parts)
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / f"part-{run_id}.parquet"
        table = _rows_to_arrow_table(part_rows, schema)
        pq.write_table(table, out_path, compression="snappy")
        written.append(str(out_path.relative_to(target_root)))
    return written


def _build_gold_report(
    run_id: str,
    executed_at_utc: datetime,
    cfg: UrbanFlowConfig,
    silver_files: list[Path],
    silver_input_rows: int,
    baseline_rows: list[dict[str, Any]],
    obs_rows: list[dict[str, Any]],
    hourly_rows: list[dict[str, Any]],
    borough_rows: list[dict[str, Any]],
    written_files: dict[str, list[str]],
) -> dict[str, Any]:
    tier_counts: dict[str, int] = {}
    condition_counts: dict[str, int] = {}
    dst_ambiguous_count = 0
    for row in obs_rows:
        t = str(row["baseline_tier"])
        c = str(row["traffic_condition"])
        tier_counts[t] = tier_counts.get(t, 0) + 1
        condition_counts[c] = condition_counts.get(c, 0) + 1
        if row["is_dst_ambiguous"]:
            dst_ambiguous_count += 1

    per_link_summary: dict[str, dict[str, Any]] = {}
    for row in obs_rows:
        lid = str(row["link_id"])
        entry = per_link_summary.setdefault(
            lid,
            {
                "observation_count": 0,
                "normal": 0,
                "moderate": 0,
                "heavy": 0,
                "severe": 0,
                "unknown": 0,
                "intensities": [],
            },
        )
        entry["observation_count"] += 1
        cond = str(row["traffic_condition"])
        entry[cond] = entry.get(cond, 0) + 1
        if row["congestion_intensity"] is not None:
            entry["intensities"].append(float(row["congestion_intensity"]))

    for lid, entry in per_link_summary.items():
        vals = entry.pop("intensities")
        entry["avg_congestion_intensity"] = round(sum(vals) / len(vals), 2) if vals else None
        entry["max_congestion_intensity"] = round(max(vals), 2) if vals else None

    return {
        "run_id": run_id,
        "executed_at_utc": executed_at_utc.isoformat(),
        "silver_source_dir": str(cfg.silver_dir / "traffic_speeds"),
        "silver_files_read": len(silver_files),
        "quarantine_excluded": True,
        "gold_config": {
            "min_samples_dow_hour": cfg.gold.min_samples_dow_hour,
            "min_samples_hour_of_day": cfg.gold.min_samples_hour_of_day,
            "min_samples_link_overall": cfg.gold.min_samples_link_overall,
            "exclude_same_episode_when_multi_date": cfg.gold.exclude_same_episode_when_multi_date,
            "congestion_thresholds": {
                "moderate_reduction_pct": cfg.gold.congestion_thresholds.moderate_reduction_pct,
                "heavy_reduction_pct": cfg.gold.congestion_thresholds.heavy_reduction_pct,
                "severe_reduction_pct": cfg.gold.congestion_thresholds.severe_reduction_pct,
            },
        },
        "counts": {
            "silver_input_rows": silver_input_rows,
            "segment_baselines_rows": len(baseline_rows),
            "observation_congestion_rows": len(obs_rows),
            "hourly_segment_metrics_rows": len(hourly_rows),
            "borough_period_metrics_rows": len(borough_rows),
            "dst_ambiguous_observations_preserved": dst_ambiguous_count,
        },
        "reconciliation": {
            "silver_input_equals_observation_congestion": silver_input_rows == len(obs_rows),
            "difference": silver_input_rows - len(obs_rows),
        },
        "baseline_tier_breakdown": dict(sorted(tier_counts.items())),
        "traffic_condition_breakdown": dict(sorted(condition_counts.items())),
        "per_link_summary": dict(sorted(per_link_summary.items())),
        "outputs": written_files,
    }


class GoldAnalyticsPipeline:
    """Reads validated Silver traffic Parquet (read-only) and produces Gold datasets."""

    def __init__(self, cfg: UrbanFlowConfig) -> None:
        self.cfg = cfg
        self.silver_traffic_dir = cfg.silver_dir / "traffic_speeds"
        self.gold_baselines_dir = cfg.gold_dir / "segment_baselines"
        self.gold_observations_dir = cfg.gold_dir / "observation_congestion"
        self.gold_hourly_dir = cfg.gold_dir / "hourly_segment_metrics"
        self.gold_borough_dir = cfg.gold_dir / "borough_period_metrics"
        self.reports_dir = cfg.gold_dir / "_reports"

    def _read_silver_traffic(self) -> tuple[list[Path], pd.DataFrame]:
        if not self.silver_traffic_dir.exists():
            raise FileNotFoundError(
                f"Silver traffic_speeds directory not found: {self.silver_traffic_dir}"
            )
        parquet_files = sorted(self.silver_traffic_dir.rglob("*.parquet"))
        if not parquet_files:
            raise FileNotFoundError(
                f"No Silver Parquet files found in: {self.silver_traffic_dir}"
            )
        combined = pa.concat_tables([pq.read_table(path) for path in parquet_files])
        df = combined.to_pandas()
        # Defensive guard: ensure non-zero status rows never enter Gold even if present
        if "status_code" in df.columns:
            df = df.loc[df["status_code"] == 0].copy()
        LOGGER.info(
            "Read %d validated Silver rows from %d Parquet files in %s",
            len(df),
            len(parquet_files),
            self.silver_traffic_dir,
        )
        return parquet_files, df

    def run(self) -> dict[str, Any]:
        """Compute Gold baselines, observation congestion, hourly and borough rollups."""
        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        silver_files, silver_df = self._read_silver_traffic()
        silver_input_rows = len(silver_df)

        baseline_rows = compute_reference_baselines(
            silver_df=silver_df,
            gold_cfg=self.cfg.gold,
            gold_run_id=run_id,
            computed_at_utc=executed_at,
        )
        obs_rows = evaluate_observations_against_baselines(
            silver_df=silver_df,
            gold_cfg=self.cfg.gold,
            gold_run_id=run_id,
            computed_at_utc=executed_at,
        )
        hourly_rows = build_hourly_segment_metrics(
            obs_rows=obs_rows,
            gold_run_id=run_id,
            computed_at_utc=executed_at,
        )
        borough_rows = build_borough_period_metrics(
            obs_rows=obs_rows,
            gold_run_id=run_id,
            computed_at_utc=executed_at,
        )

        staging_root = self.cfg.gold_dir / f".staging_{run_id}"
        staged_baselines = staging_root / "segment_baselines"
        staged_observations = staging_root / "observation_congestion"
        staged_hourly = staging_root / "hourly_segment_metrics"
        staged_borough = staging_root / "borough_period_metrics"

        try:
            written_files = {
                "segment_baselines": _write_custom_partitioned_parquet(
                    baseline_rows,
                    GOLD_SEGMENT_BASELINES_SCHEMA,
                    staged_baselines,
                    run_id,
                    lambda r: (str(r["link_id"]),),
                ),
                "observation_congestion": _write_custom_partitioned_parquet(
                    obs_rows,
                    GOLD_OBSERVATION_CONGESTION_SCHEMA,
                    staged_observations,
                    run_id,
                    lambda r: (str(r["link_id"]), str(r["data_as_of_local"].year)),
                ),
                "hourly_segment_metrics": _write_custom_partitioned_parquet(
                    hourly_rows,
                    GOLD_HOURLY_SEGMENT_METRICS_SCHEMA,
                    staged_hourly,
                    run_id,
                    lambda r: (str(r["link_id"]), str(r["local_date"])[:4]),
                ),
                "borough_period_metrics": _write_custom_partitioned_parquet(
                    borough_rows,
                    GOLD_BOROUGH_PERIOD_METRICS_SCHEMA,
                    staged_borough,
                    run_id,
                    lambda r: (str(r["borough"]).replace(" ", "_"), str(r["local_date"])[:4]),
                ),
            }

            report = _build_gold_report(
                run_id=run_id,
                executed_at_utc=executed_at,
                cfg=self.cfg,
                silver_files=silver_files,
                silver_input_rows=silver_input_rows,
                baseline_rows=baseline_rows,
                obs_rows=obs_rows,
                hourly_rows=hourly_rows,
                borough_rows=borough_rows,
                written_files=written_files,
            )

            _swap_dataset_dir(staged_baselines, self.gold_baselines_dir)
            _swap_dataset_dir(staged_observations, self.gold_observations_dir)
            _swap_dataset_dir(staged_hourly, self.gold_hourly_dir)
            _swap_dataset_dir(staged_borough, self.gold_borough_dir)
        finally:
            if staging_root.exists():
                shutil.rmtree(staging_root)

        self.reports_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(self.reports_dir / f"gold_report_{run_id}.json", report)
        atomic_write_json(self.reports_dir / "latest_gold_report.json", report)

        LOGGER.info(
            "Gold run %s complete: baselines=%d | observations=%d | hourly=%d | borough=%d",
            run_id,
            len(baseline_rows),
            len(obs_rows),
            len(hourly_rows),
            len(borough_rows),
        )
        return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow Phase 3 Gold analytics pipeline.")
    parser.parse_args(argv)

    cfg = load_config()
    configure_logging(cfg.log_level)
    pipeline = GoldAnalyticsPipeline(cfg)
    pipeline.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
