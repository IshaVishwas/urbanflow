"""Atomic Bronze Parquet writer, checkpoint store, and batch manifest manager."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger("urbanflow.ingestion.bronze_writer")

RAW_SOURCE_COLUMNS = [
    "id",
    "speed",
    "travel_time",
    "status",
    "data_as_of",
    "link_id",
    "link_points",
    "encoded_poly_line",
    "encoded_poly_line_lvls",
    "owner",
    "transcom_id",
    "borough",
    "link_name",
]

BRONZE_ARROW_SCHEMA = pa.schema(
    [pa.field(col, pa.string()) for col in RAW_SOURCE_COLUMNS]
    + [
        pa.field("socrata_row_id", pa.string(), nullable=False),
        pa.field("ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("source_dataset_id", pa.string(), nullable=False),
    ]
)


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    """Write JSON atomically using a temporary file and os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)


@dataclass
class SegmentCheckpoint:
    """Persistent resume state for one (source, link_id, date_window) extraction."""

    scope_key: str
    link_id: str
    start_date: str
    end_date: str
    last_socrata_id: str | None = None
    pages_written: int = 0
    rows_written: int = 0
    completed: bool = False
    updated_at_utc: str | None = None
    part_files: list[str] = field(default_factory=list)


def make_scope_key(dataset_id: str, link_id: str, start_date: str, end_date: str) -> str:
    """Create a deterministic filesystem-safe key for a segment extraction window."""
    digest = hashlib.sha256(f"{dataset_id}|{link_id}|{start_date}|{end_date}".encode()).hexdigest()[:12]
    return f"{dataset_id}_{link_id}_{digest}"


class CheckpointStore:
    """Manages per-segment ingestion checkpoints on disk."""

    def __init__(self, checkpoint_dir: Path) -> None:
        self.checkpoint_dir = checkpoint_dir
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)

    def _path_for(self, scope_key: str) -> Path:
        return self.checkpoint_dir / f"{scope_key}.json"

    def load(
        self,
        dataset_id: str,
        link_id: str,
        start_date: str,
        end_date: str,
    ) -> SegmentCheckpoint:
        scope_key = make_scope_key(dataset_id, link_id, start_date, end_date)
        path = self._path_for(scope_key)
        if not path.exists():
            return SegmentCheckpoint(
                scope_key=scope_key,
                link_id=link_id,
                start_date=start_date,
                end_date=end_date,
            )
        raw = json.loads(path.read_text(encoding="utf-8"))
        return SegmentCheckpoint(**raw)

    def save(self, checkpoint: SegmentCheckpoint) -> Path:
        checkpoint.updated_at_utc = datetime.now(timezone.utc).isoformat()
        path = self._path_for(checkpoint.scope_key)
        atomic_write_json(path, asdict(checkpoint))
        return path


class BronzeParquetWriter:
    """Writes raw Socrata pages to partitioned Bronze Parquet files with metadata."""

    def __init__(self, bronze_root: Path, source_name: str, dataset_id: str) -> None:
        self.dataset_dir = bronze_root / source_name
        self.dataset_dir.mkdir(parents=True, exist_ok=True)
        self.dataset_id = dataset_id

    @staticmethod
    def _extract_year(data_as_of: str | None) -> str:
        if data_as_of and len(data_as_of) >= 4 and data_as_of[:4].isdigit():
            return data_as_of[:4]
        return "unknown"

    def write_page(
        self,
        records: list[dict[str, Any]],
        link_id: str,
        batch_id: str,
        page_seq: int,
        ingested_at: datetime | None = None,
    ) -> list[Path]:
        """Write a page of raw records partitioned by link_id and year atomically."""
        if not records:
            return []

        ts = ingested_at or datetime.now(timezone.utc)
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in records:
            year = self._extract_year(row.get("data_as_of"))
            grouped.setdefault(year, []).append(row)

        written_paths: list[Path] = []
        for year, year_rows in grouped.items():
            part_dir = self.dataset_dir / link_id / year
            part_dir.mkdir(parents=True, exist_ok=True)
            target_path = part_dir / f"part-{batch_id}-{page_seq:05d}.parquet"
            tmp_path = part_dir / f".part-{batch_id}-{page_seq:05d}.parquet.tmp"

            columns: dict[str, list[Any]] = {col: [] for col in RAW_SOURCE_COLUMNS}
            socrata_ids: list[str] = []
            ingested_list: list[datetime] = []
            batch_list: list[str] = []
            dataset_list: list[str] = []

            for rec in year_rows:
                for col in RAW_SOURCE_COLUMNS:
                    val = rec.get(col)
                    columns[col].append(str(val) if val is not None else None)
                row_id = rec.get(":id")
                socrata_ids.append(str(row_id) if row_id is not None else "")
                ingested_list.append(ts)
                batch_list.append(batch_id)
                dataset_list.append(self.dataset_id)

            arrays = [pa.array(columns[col], type=pa.string()) for col in RAW_SOURCE_COLUMNS] + [
                pa.array(socrata_ids, type=pa.string()),
                pa.array(ingested_list, type=pa.timestamp("us", tz="UTC")),
                pa.array(batch_list, type=pa.string()),
                pa.array(dataset_list, type=pa.string()),
            ]
            table = pa.Table.from_arrays(arrays, schema=BRONZE_ARROW_SCHEMA)
            pq.write_table(table, tmp_path, compression="snappy")
            os.replace(tmp_path, target_path)
            written_paths.append(target_path)

        return written_paths
