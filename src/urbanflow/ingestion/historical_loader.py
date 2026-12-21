"""Checkpointed historical batch loader for the NYC DOT Bronze layer."""

from __future__ import annotations

import argparse
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from urbanflow.config import PilotConfig, UrbanFlowConfig, load_config
from urbanflow.ingestion.bronze_writer import (
    BronzeParquetWriter,
    CheckpointStore,
    atomic_write_json,
)
from urbanflow.ingestion.socrata_client import SocrataClient
from urbanflow.logging_setup import configure_logging

LOGGER = logging.getLogger("urbanflow.ingestion.historical_loader")


def _build_where_clause(link_id: str, start_date: str, end_date: str) -> str:
    escaped_link = link_id.replace("'", "''")
    return (
        f"link_id = '{escaped_link}' "
        f"AND data_as_of >= '{start_date}' "
        f"AND data_as_of <= '{end_date}'"
    )


class HistoricalBronzeLoader:
    """Coordinates checkpointed multi-segment Bronze ingestion with manifests."""

    def __init__(
        self,
        client: SocrataClient,
        cfg: UrbanFlowConfig,
    ) -> None:
        self.client = client
        self.cfg = cfg
        self.writer = BronzeParquetWriter(
            bronze_root=cfg.bronze_dir,
            source_name=cfg.source.name,
            dataset_id=cfg.source.dataset_id,
        )
        self.checkpoints = CheckpointStore(cfg.bronze_dir / "_checkpoints")
        self.manifests_dir = cfg.bronze_dir / "_manifests"
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def run_pilot(
        self,
        pilot: PilotConfig | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        """Run bounded historical ingestion for configured pilot segments."""
        effective_pilot = pilot or self.cfg.pilot
        started_at = datetime.now(timezone.utc)
        batch_id = f"{started_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        manifest_path = self.manifests_dir / f"manifest_{batch_id}.json"

        manifest: dict[str, Any] = {
            "batch_id": batch_id,
            "source_dataset_id": self.cfg.source.dataset_id,
            "source_name": self.cfg.source.name,
            "started_at_utc": started_at.isoformat(),
            "completed_at_utc": None,
            "status": "running",
            "pilot_config": {
                "link_ids": effective_pilot.link_ids,
                "start_date": effective_pilot.start_date,
                "end_date": effective_pilot.end_date,
                "page_size": effective_pilot.page_size,
                "max_rows_per_segment": effective_pilot.max_rows_per_segment,
            },
            "segments": {},
            "total_rows_written_this_batch": 0,
            "total_parquet_files_written_this_batch": 0,
        }
        atomic_write_json(manifest_path, manifest)

        try:
            for link_id in effective_pilot.link_ids:
                seg_summary = self._ingest_segment(
                    link_id=link_id,
                    pilot=effective_pilot,
                    batch_id=batch_id,
                    force=force,
                )
                manifest["segments"][link_id] = seg_summary
                manifest["total_rows_written_this_batch"] += seg_summary["rows_written_this_batch"]
                manifest["total_parquet_files_written_this_batch"] += len(
                    seg_summary["files_written_this_batch"]
                )
                atomic_write_json(manifest_path, manifest)

            manifest["status"] = "completed"
            manifest["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
            atomic_write_json(manifest_path, manifest)
            LOGGER.info(
                "Batch %s completed: %d rows across %d Parquet files.",
                batch_id,
                manifest["total_rows_written_this_batch"],
                manifest["total_parquet_files_written_this_batch"],
            )
            return manifest
        except Exception as exc:
            manifest["status"] = "interrupted_with_error"
            manifest["error"] = f"{type(exc).__name__}: {exc}"
            manifest["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
            atomic_write_json(manifest_path, manifest)
            LOGGER.error("Batch %s interrupted: %s", batch_id, exc)
            raise

    def _ingest_segment(
        self,
        link_id: str,
        pilot: PilotConfig,
        batch_id: str,
        force: bool,
    ) -> dict[str, Any]:
        cp = self.checkpoints.load(
            dataset_id=self.cfg.source.dataset_id,
            link_id=link_id,
            start_date=pilot.start_date,
            end_date=pilot.end_date,
        )

        if cp.completed and not force:
            LOGGER.info(
                "Segment %s already completed (%d rows in checkpoint %s); skipping.",
                link_id,
                cp.rows_written,
                cp.scope_key,
            )
            return {
                "status": "skipped_already_completed",
                "resumed_from_id": cp.last_socrata_id,
                "rows_written_this_batch": 0,
                "cumulative_rows_written": cp.rows_written,
                "files_written_this_batch": [],
            }

        if force:
            cp.last_socrata_id = None
            cp.pages_written = 0
            cp.rows_written = 0
            cp.completed = False
            cp.part_files = []

        resumed_from = cp.last_socrata_id
        remaining_cap: int | None = None
        if pilot.max_rows_per_segment is not None:
            remaining_cap = max(0, pilot.max_rows_per_segment - cp.rows_written)
            if remaining_cap == 0:
                cp.completed = True
                self.checkpoints.save(cp)
                return {
                    "status": "completed_at_cap",
                    "resumed_from_id": resumed_from,
                    "rows_written_this_batch": 0,
                    "cumulative_rows_written": cp.rows_written,
                    "files_written_this_batch": [],
                }

        where_clause = _build_where_clause(link_id, pilot.start_date, pilot.end_date)
        rows_this_batch = 0
        files_this_batch: list[str] = []
        min_ts: str | None = None
        max_ts: str | None = None

        LOGGER.info(
            "Ingesting link_id=%s (%s to %s), resume_after=%s, remaining_cap=%s",
            link_id,
            pilot.start_date,
            pilot.end_date,
            resumed_from,
            remaining_cap,
        )

        for page in self.client.iter_keyset_pages(
            where=where_clause,
            select="*,:id",
            page_size=pilot.page_size,
            start_after_id=cp.last_socrata_id,
            max_rows=remaining_cap,
        ):
            next_seq = cp.pages_written + 1
            written = self.writer.write_page(
                records=page.records,
                link_id=link_id,
                batch_id=batch_id,
                page_seq=next_seq,
            )
            for rec in page.records:
                ts = rec.get("data_as_of")
                if ts:
                    if min_ts is None or ts < min_ts:
                        min_ts = ts
                    if max_ts is None or ts > max_ts:
                        max_ts = ts

            rel_files = [str(p.relative_to(self.cfg.bronze_dir)) for p in written]
            cp.pages_written = next_seq
            cp.rows_written += len(page.records)
            cp.last_socrata_id = page.last_id
            cp.part_files.extend(rel_files)
            self.checkpoints.save(cp)

            rows_this_batch += len(page.records)
            files_this_batch.extend(rel_files)
            LOGGER.info(
                "link_id=%s | page=%d | +%d rows (cumulative=%d)",
                link_id,
                next_seq,
                len(page.records),
                cp.rows_written,
            )

        cp.completed = True
        self.checkpoints.save(cp)

        return {
            "status": "completed",
            "resumed_from_id": resumed_from,
            "last_socrata_id": cp.last_socrata_id,
            "rows_written_this_batch": rows_this_batch,
            "cumulative_rows_written": cp.rows_written,
            "min_data_as_of_this_batch": min_ts,
            "max_data_as_of_this_batch": max_ts,
            "files_written_this_batch": files_this_batch,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow Phase 1 Bronze historical pilot.")
    parser.add_argument("--link-ids", nargs="+", default=None, help="Override configured pilot link IDs.")
    parser.add_argument("--start-date", default=None, help="Override start ISO timestamp.")
    parser.add_argument("--end-date", default=None, help="Override end ISO timestamp.")
    parser.add_argument("--max-rows-per-segment", type=int, default=None, help="Override per-segment row cap.")
    parser.add_argument("--force", action="store_true", help="Ignore existing checkpoints and re-ingest.")
    args = parser.parse_args(argv)

    cfg = load_config()
    configure_logging(cfg.log_level)

    pilot = PilotConfig(
        link_ids=args.link_ids or cfg.pilot.link_ids,
        start_date=args.start_date or cfg.pilot.start_date,
        end_date=args.end_date or cfg.pilot.end_date,
        page_size=cfg.pilot.page_size,
        max_rows_per_segment=(
            args.max_rows_per_segment
            if args.max_rows_per_segment is not None
            else cfg.pilot.max_rows_per_segment
        ),
    )

    with SocrataClient(cfg.source, app_token=cfg.app_token) as client:
        loader = HistoricalBronzeLoader(client=client, cfg=cfg)
        loader.run_pilot(pilot=pilot, force=args.force)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
