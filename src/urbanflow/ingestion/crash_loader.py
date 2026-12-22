"""Checkpointed monthly Bronze loader for NYC Motor Vehicle Collisions (h9gi-nx95)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from urbanflow.config import RetryConfig, SocrataSourceConfig, load_config
from urbanflow.ingestion.backfill import generate_month_windows
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.ingestion.socrata_client import SocrataClient
from urbanflow.logging_setup import configure_logging

LOGGER = logging.getLogger("urbanflow.ingestion.crash_loader")

CRASH_SOURCE_COLUMNS = [
    "collision_id",
    "crash_date",
    "crash_time",
    "borough",
    "zip_code",
    "latitude",
    "longitude",
    "on_street_name",
    "cross_street_name",
    "off_street_name",
    "number_of_persons_injured",
    "number_of_persons_killed",
    "number_of_pedestrians_injured",
    "number_of_pedestrians_killed",
    "number_of_cyclist_injured",
    "number_of_cyclist_killed",
    "number_of_motorist_injured",
    "number_of_motorist_killed",
    "contributing_factor_vehicle_1",
    "contributing_factor_vehicle_2",
    "vehicle_type_code1",
    "vehicle_type_code2",
]

CRASH_BRONZE_ARROW_SCHEMA = pa.schema(
    [pa.field(col, pa.string()) for col in CRASH_SOURCE_COLUMNS]
    + [
        pa.field("raw_json", pa.string(), nullable=False),
        pa.field("socrata_row_id", pa.string(), nullable=False),
        pa.field("ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("source_dataset_id", pa.string(), nullable=False),
    ]
)


def load_crash_source_config(config_path: Path) -> SocrataSourceConfig:
    """Load SocrataSourceConfig from configs/crashes.yaml."""
    if not config_path.exists():
        raise FileNotFoundError(f"Crash config not found: {config_path}")
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    src = raw["source"]
    retry_raw = src.get("retry", {})
    return SocrataSourceConfig(
        name=str(src["name"]),
        domain=str(src["domain"]),
        dataset_id=str(src["dataset_id"]),
        page_size=int(src.get("page_size", 5000)),
        request_timeout_seconds=int(src.get("request_timeout_seconds", 90)),
        retry=RetryConfig(
            max_attempts=int(retry_raw.get("max_attempts", 6)),
            base_backoff_seconds=float(retry_raw.get("base_backoff_seconds", 2.0)),
            max_backoff_seconds=float(retry_raw.get("max_backoff_seconds", 30.0)),
        ),
    )


def _write_crash_page(
    records: list[dict[str, Any]],
    month_dir: Path,
    batch_id: str,
    page_seq: int,
    dataset_id: str,
    ingested_at: datetime | None = None,
) -> Path:
    """Write one page of raw crash records atomically as Parquet."""
    month_dir.mkdir(parents=True, exist_ok=True)
    target_path = month_dir / f"part-{batch_id}-{page_seq:05d}.parquet"
    tmp_path = month_dir / f".part-{batch_id}-{page_seq:05d}.parquet.tmp"

    ts = ingested_at or datetime.now(timezone.utc)
    cols: dict[str, list[Any]] = {col: [] for col in CRASH_SOURCE_COLUMNS}
    raw_jsons: list[str] = []
    socrata_ids: list[str] = []
    ingested_list: list[datetime] = []
    batch_list: list[str] = []
    dataset_list: list[str] = []

    for rec in records:
        for col in CRASH_SOURCE_COLUMNS:
            val = rec.get(col)
            cols[col].append(str(val) if val is not None else None)
        raw_jsons.append(json.dumps(rec, sort_keys=True, default=str))
        row_id = rec.get(":id")
        socrata_ids.append(str(row_id) if row_id is not None else "")
        ingested_list.append(ts)
        batch_list.append(batch_id)
        dataset_list.append(dataset_id)

    arrays = [pa.array(cols[col], type=pa.string()) for col in CRASH_SOURCE_COLUMNS] + [
        pa.array(raw_jsons, type=pa.string()),
        pa.array(socrata_ids, type=pa.string()),
        pa.array(ingested_list, type=pa.timestamp("us", tz="UTC")),
        pa.array(batch_list, type=pa.string()),
        pa.array(dataset_list, type=pa.string()),
    ]
    table = pa.Table.from_arrays(arrays, schema=CRASH_BRONZE_ARROW_SCHEMA)
    pq.write_table(table, tmp_path, compression="snappy")
    os.replace(tmp_path, target_path)
    return target_path


class CrashBronzeLoader:
    """Checkpointed monthly Bronze loader for NYC crash records."""

    def __init__(
        self,
        client: SocrataClient,
        source_cfg: SocrataSourceConfig,
        crashes_bronze_dir: Path,
    ) -> None:
        self.client = client
        self.source_cfg = source_cfg
        self.crashes_bronze_dir = crashes_bronze_dir
        self.checkpoints_dir = crashes_bronze_dir / "_checkpoints"
        self.manifests_dir = crashes_bronze_dir / "_manifests"
        self.checkpoints_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def _checkpoint_path(self, month_label: str) -> Path:
        return self.checkpoints_dir / f"{self.source_cfg.dataset_id}_{month_label}.json"

    def _load_checkpoint(self, month_label: str, start_ts: str, end_ts: str) -> dict[str, Any]:
        cp_path = self._checkpoint_path(month_label)
        if cp_path.exists():
            return json.loads(cp_path.read_text(encoding="utf-8"))
        return {
            "month": month_label,
            "start_date": start_ts,
            "end_date": end_ts,
            "last_socrata_id": None,
            "pages_written": 0,
            "rows_written": 0,
            "completed": False,
            "updated_at_utc": None,
            "part_files": [],
        }

    def _save_checkpoint(self, month_label: str, cp: dict[str, Any]) -> None:
        cp["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        atomic_write_json(self._checkpoint_path(month_label), cp)

    def run(self, start_month: str, end_month: str, page_size: int | None = None) -> dict[str, Any]:
        """Ingest crash records month-by-month with per-month checkpoints and manifests."""
        windows = generate_month_windows(start_month, end_month)
        effective_page_size = page_size or self.source_cfg.page_size

        started_at = datetime.now(timezone.utc)
        batch_id = f"{started_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        manifest_path = self.manifests_dir / f"manifest_{batch_id}.json"

        manifest: dict[str, Any] = {
            "batch_id": batch_id,
            "source_dataset_id": self.source_cfg.dataset_id,
            "source_name": self.source_cfg.name,
            "started_at_utc": started_at.isoformat(),
            "completed_at_utc": None,
            "status": "running",
            "months": {},
            "total_rows_written_this_batch": 0,
            "total_parquet_files_written_this_batch": 0,
        }
        atomic_write_json(manifest_path, manifest)

        t_all = time.perf_counter()
        try:
            for month_label, start_ts, end_ts in windows:
                t_m = time.perf_counter()
                cp = self._load_checkpoint(month_label, start_ts, end_ts)
                if cp["completed"]:
                    LOGGER.info(
                        "Month %s already completed (%d rows); skipping.",
                        month_label,
                        cp["rows_written"],
                    )
                    manifest["months"][month_label] = {
                        "status": "skipped_already_completed",
                        "rows_written_this_batch": 0,
                        "cumulative_rows_written": cp["rows_written"],
                        "elapsed_seconds": 0.0,
                    }
                    atomic_write_json(manifest_path, manifest)
                    continue

                where_clause = f"crash_date >= '{start_ts}' AND crash_date <= '{end_ts}'"
                month_dir = self.crashes_bronze_dir / month_label
                rows_this_batch = 0
                files_this_batch: list[str] = []

                for page in self.client.iter_keyset_pages(
                    where=where_clause,
                    select="*,:id",
                    page_size=effective_page_size,
                    start_after_id=cp["last_socrata_id"],
                ):
                    next_seq = cp["pages_written"] + 1
                    out_path = _write_crash_page(
                        records=page.records,
                        month_dir=month_dir,
                        batch_id=batch_id,
                        page_seq=next_seq,
                        dataset_id=self.source_cfg.dataset_id,
                    )
                    rel = out_path.relative_to(self.crashes_bronze_dir).as_posix()
                    cp["pages_written"] = next_seq
                    cp["rows_written"] += len(page.records)
                    cp["last_socrata_id"] = page.last_id
                    cp["part_files"].append(rel)
                    self._save_checkpoint(month_label, cp)

                    rows_this_batch += len(page.records)
                    files_this_batch.append(rel)
                    LOGGER.info(
                        "crash month=%s | page=%d | +%d rows (cumulative=%d)",
                        month_label,
                        next_seq,
                        len(page.records),
                        cp["rows_written"],
                    )

                cp["completed"] = True
                self._save_checkpoint(month_label, cp)
                m_elapsed = time.perf_counter() - t_m

                manifest["months"][month_label] = {
                    "status": "completed",
                    "rows_written_this_batch": rows_this_batch,
                    "cumulative_rows_written": cp["rows_written"],
                    "files_written_this_batch": files_this_batch,
                    "elapsed_seconds": round(m_elapsed, 3),
                }
                manifest["total_rows_written_this_batch"] += rows_this_batch
                manifest["total_parquet_files_written_this_batch"] += len(files_this_batch)
                atomic_write_json(manifest_path, manifest)

            manifest["status"] = "completed"
            manifest["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
            manifest["elapsed_seconds"] = round(time.perf_counter() - t_all, 3)
            atomic_write_json(manifest_path, manifest)
        except Exception as exc:
            manifest["status"] = "interrupted_with_error"
            manifest["error"] = f"{type(exc).__name__}: {exc}"
            manifest["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
            atomic_write_json(manifest_path, manifest)
            raise

        total_bytes = sum(p.stat().st_size for p in self.crashes_bronze_dir.rglob("*") if p.is_file())
        manifest["bronze_size_bytes"] = total_bytes
        return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load NYC crash records into Bronze Parquet.")
    parser.add_argument("--start-month", default="2026-09", help="Inclusive start month YYYY-MM.")
    parser.add_argument("--end-month", default="2026-11", help="Inclusive end month YYYY-MM.")
    parser.add_argument("--config", default="configs/crashes.yaml", help="Crash source YAML path.")
    parser.add_argument("--page-size", type=int, default=None, help="Override API page size.")
    parser.add_argument("--status-file", default=None, help="Optional JSON status output path.")
    args = parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    base_cfg = load_config(project_root=project_root)
    configure_logging(base_cfg.log_level)

    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = project_root / config_path
    source_cfg = load_crash_source_config(config_path)
    crashes_bronze_dir = base_cfg.bronze_dir / source_cfg.name

    with SocrataClient(source_cfg, app_token=base_cfg.app_token) as client:
        loader = CrashBronzeLoader(
            client=client,
            source_cfg=source_cfg,
            crashes_bronze_dir=crashes_bronze_dir,
        )
        manifest = loader.run(
            start_month=args.start_month,
            end_month=args.end_month,
            page_size=args.page_size,
        )

    for month, info in manifest["months"].items():
        print(
            f"{month}: status={info['status']} rows_this_batch={info['rows_written_this_batch']} "
            f"cumulative={info['cumulative_rows_written']} ({info['elapsed_seconds']}s)"
        )
    size_mb = manifest["bronze_size_bytes"] / (1024 * 1024)
    print(
        f"Total: {manifest['total_rows_written_this_batch']} rows in {manifest['elapsed_seconds']}s "
        f"| Bronze size: {size_mb:.2f} MB ({manifest['bronze_size_bytes']} bytes)"
    )
    if args.status_file:
        status_payload = {
            "new_rows": int(manifest["total_rows_written_this_batch"]),
            "months": list(manifest["months"].keys()),
            "status": str(manifest["status"]),
        }
        atomic_write_json(Path(args.status_file), status_payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
