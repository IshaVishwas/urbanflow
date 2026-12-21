"""Silver layer transformation pipeline: Bronze Parquet -> Validated Silver & Quarantine."""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from urbanflow.config import UrbanFlowConfig, load_config
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.quality.validators import (
    BatchValidationResult,
    validate_and_deduplicate_batch,
)
from urbanflow.silver.schemas import SILVER_QUARANTINE_SCHEMA, SILVER_TRAFFIC_SCHEMA

LOGGER = logging.getLogger("urbanflow.silver.transformer")


def _rows_to_arrow_table(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    """Convert row dicts into a PyArrow Table strictly aligned to target schema."""
    columns: dict[str, pa.Array] = {}
    for field in schema:
        values = [row.get(field.name) for row in rows]
        columns[field.name] = pa.array(values, type=field.type)
    return pa.Table.from_pydict(columns, schema=schema)


def _partition_key_for_row(row: dict[str, Any]) -> tuple[str, str]:
    link_id = str(row.get("link_id") or "unknown").strip() or "unknown"
    local_dt = row.get("data_as_of_local")
    if isinstance(local_dt, datetime):
        year = str(local_dt.year)
    else:
        raw_ts = str(row.get("raw_data_as_of") or "")
        year = raw_ts[:4] if len(raw_ts) >= 4 and raw_ts[:4].isdigit() else "unknown"
    return link_id, year


def _write_partitioned_parquet(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    target_root: Path,
    run_id: str,
) -> list[str]:
    """Write rows partitioned by <link_id>/<year>/part-<run_id>.parquet."""
    target_root.mkdir(parents=True, exist_ok=True)
    if not rows:
        return []

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(_partition_key_for_row(row), []).append(row)

    written_files: list[str] = []
    for (link_id, year), part_rows in sorted(grouped.items()):
        part_dir = target_root / link_id / year
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / f"part-{run_id}.parquet"
        table = _rows_to_arrow_table(part_rows, schema)
        pq.write_table(table, out_path, compression="snappy")
        written_files.append(str(out_path.relative_to(target_root)))

    return written_files


def _swap_dataset_dir(staged_dir: Path, live_dir: Path) -> None:
    """Replace live output directory atomically after staging completes."""
    backup_dir = live_dir.with_name(f".{live_dir.name}.bak_{uuid.uuid4().hex[:6]}")
    if live_dir.exists():
        os.replace(live_dir, backup_dir)
    try:
        os.replace(staged_dir, live_dir)
    except Exception:
        if backup_dir.exists() and not live_dir.exists():
            os.replace(backup_dir, live_dir)
        raise
    if backup_dir.exists():
        shutil.rmtree(backup_dir)


def _build_quality_report(
    run_id: str,
    executed_at_utc: datetime,
    bronze_source_dir: Path,
    bronze_files: list[Path],
    input_rows: int,
    validation: BatchValidationResult,
    silver_files: list[str],
    quarantine_files: list[str],
) -> dict[str, Any]:
    accepted_count = len(validation.accepted_rows)
    quarantined_count = len(validation.quarantined_rows)
    suspicious_count = sum(1 for r in validation.accepted_rows if r["is_suspicious"])
    dst_ambiguous_count = sum(1 for r in validation.accepted_rows if r["is_dst_ambiguous"])
    valid_geom_count = sum(1 for r in validation.accepted_rows if r["has_valid_geometry"])
    valid_lp_count = sum(1 for r in validation.accepted_rows if r["is_link_points_valid"])
    valid_ep_count = sum(1 for r in validation.accepted_rows if r["is_encoded_polyline_valid"])

    per_link: dict[str, dict[str, Any]] = {}
    for row in validation.accepted_rows:
        lid = str(row["link_id"])
        entry = per_link.setdefault(
            lid,
            {
                "accepted_rows": 0,
                "quarantined_rows": 0,
                "suspicious_rows": 0,
                "min_data_as_of_local": None,
                "max_data_as_of_local": None,
            },
        )
        entry["accepted_rows"] += 1
        if row["is_suspicious"]:
            entry["suspicious_rows"] += 1
        ts_str = row["data_as_of_local"].isoformat()
        if entry["min_data_as_of_local"] is None or ts_str < entry["min_data_as_of_local"]:
            entry["min_data_as_of_local"] = ts_str
        if entry["max_data_as_of_local"] is None or ts_str > entry["max_data_as_of_local"]:
            entry["max_data_as_of_local"] = ts_str

    for row in validation.quarantined_rows:
        lid = str(row.get("link_id") or "unknown")
        entry = per_link.setdefault(
            lid,
            {
                "accepted_rows": 0,
                "quarantined_rows": 0,
                "suspicious_rows": 0,
                "min_data_as_of_local": None,
                "max_data_as_of_local": None,
            },
        )
        entry["quarantined_rows"] += 1

    for entry in per_link.values():
        entry["total_rows"] = entry["accepted_rows"] + entry["quarantined_rows"]

    return {
        "run_id": run_id,
        "executed_at_utc": executed_at_utc.isoformat(),
        "bronze_source_dir": str(bronze_source_dir),
        "bronze_files_read": len(bronze_files),
        "counts": {
            "input_rows": input_rows,
            "accepted_rows": accepted_count,
            "quarantined_rows": quarantined_count,
            "suspicious_accepted_rows": suspicious_count,
            "zero_speed_total_identified": validation.zero_speed_total_count,
            "zero_speed_accepted": validation.zero_speed_accepted_count,
            "dst_ambiguous_accepted_rows": dst_ambiguous_count,
        },
        "reconciliation": {
            "input_equals_accepted_plus_quarantined": input_rows == (accepted_count + quarantined_count),
            "difference": input_rows - (accepted_count + quarantined_count),
        },
        "input_status_breakdown": validation.input_status_counts,
        "rejection_reason_counts": dict(sorted(validation.rejection_reason_counts.items())),
        "suspicious_flag_counts": dict(sorted(validation.suspicious_flag_counts.items())),
        "geometry_validity_accepted": {
            "has_valid_geometry": valid_geom_count,
            "link_points_valid": valid_lp_count,
            "encoded_poly_line_valid": valid_ep_count,
        },
        "per_link_summary": dict(sorted(per_link.items())),
        "outputs": {
            "silver_parquet_files": silver_files,
            "quarantine_parquet_files": quarantine_files,
        },
    }


class SilverTransformer:
    """Transforms immutable Bronze Parquet observations into Silver & Quarantine layers."""

    def __init__(self, cfg: UrbanFlowConfig) -> None:
        self.cfg = cfg
        self.bronze_source_dir = cfg.bronze_dir / cfg.source.name
        self.silver_traffic_dir = cfg.silver_dir / "traffic_speeds"
        self.silver_quarantine_dir = cfg.silver_dir / "quarantine"
        self.reports_dir = cfg.silver_dir / "_reports"

    def _read_bronze_records(self) -> tuple[list[Path], list[dict[str, Any]]]:
        """Read all Bronze Parquet files strictly read-only."""
        if not self.bronze_source_dir.exists():
            raise FileNotFoundError(f"Bronze source directory not found: {self.bronze_source_dir}")

        parquet_files = sorted(self.bronze_source_dir.rglob("*.parquet"))
        if not parquet_files:
            raise FileNotFoundError(f"No Bronze Parquet files found in: {self.bronze_source_dir}")

        tables = [pq.read_table(path) for path in parquet_files]
        combined = pa.concat_tables(tables)
        records = combined.to_pylist()
        LOGGER.info(
            "Read %d Bronze rows from %d Parquet files in %s",
            len(records),
            len(parquet_files),
            self.bronze_source_dir,
        )
        return parquet_files, records

    def run(self) -> dict[str, Any]:
        """Execute end-to-end Silver transformation, staging, atomic swap, and reporting."""
        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        bronze_files, raw_records = self._read_bronze_records()
        validation = validate_and_deduplicate_batch(
            raw_records=raw_records,
            silver_run_id=run_id,
            processed_at_utc=executed_at,
        )

        input_rows = len(raw_records)
        accepted_count = len(validation.accepted_rows)
        quarantined_count = len(validation.quarantined_rows)
        if input_rows != accepted_count + quarantined_count:
            raise RuntimeError(
                f"Reconciliation failure: input={input_rows}, "
                f"accepted={accepted_count}, quarantined={quarantined_count}"
            )

        staging_root = self.cfg.silver_dir / f".staging_{run_id}"
        staged_traffic = staging_root / "traffic_speeds"
        staged_quarantine = staging_root / "quarantine"

        try:
            silver_files = _write_partitioned_parquet(
                rows=validation.accepted_rows,
                schema=SILVER_TRAFFIC_SCHEMA,
                target_root=staged_traffic,
                run_id=run_id,
            )
            quarantine_files = _write_partitioned_parquet(
                rows=validation.quarantined_rows,
                schema=SILVER_QUARANTINE_SCHEMA,
                target_root=staged_quarantine,
                run_id=run_id,
            )

            report = _build_quality_report(
                run_id=run_id,
                executed_at_utc=executed_at,
                bronze_source_dir=self.bronze_source_dir,
                bronze_files=bronze_files,
                input_rows=input_rows,
                validation=validation,
                silver_files=silver_files,
                quarantine_files=quarantine_files,
            )

            _swap_dataset_dir(staged_traffic, self.silver_traffic_dir)
            _swap_dataset_dir(staged_quarantine, self.silver_quarantine_dir)
        finally:
            if staging_root.exists():
                shutil.rmtree(staging_root)

        self.reports_dir.mkdir(parents=True, exist_ok=True)
        run_report_path = self.reports_dir / f"quality_report_{run_id}.json"
        latest_report_path = self.reports_dir / "latest_quality_report.json"
        atomic_write_json(run_report_path, report)
        atomic_write_json(latest_report_path, report)

        LOGGER.info(
            "Silver run %s complete: input=%d | accepted=%d | quarantined=%d | suspicious=%d",
            run_id,
            input_rows,
            accepted_count,
            quarantined_count,
            report["counts"]["suspicious_accepted_rows"],
        )
        return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow Phase 2 Silver transformation.")
    parser.parse_args(argv)

    cfg = load_config()
    configure_logging(cfg.log_level)
    transformer = SilverTransformer(cfg)
    transformer.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
