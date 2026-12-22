"""Resumable month-by-month Bronze backfill CLI for UrbanFlow.

Note:
    The initial 3-link pilot Bronze files (2026-11-01 to 2026-11-08) overlap the
    November backfill window. Do not delete them: Silver deduplicates deterministically
    by ``socrata_row_id``, so overlapping Bronze pages are handled safely.
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from urbanflow.config import PilotConfig, UrbanFlowConfig, load_config
from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.ingestion.historical_loader import HistoricalBronzeLoader
from urbanflow.ingestion.socrata_client import SocrataClient
from urbanflow.logging_setup import configure_logging

LOGGER = logging.getLogger("urbanflow.ingestion.backfill")


def _parse_year_month(value: str) -> tuple[int, int]:
    parts = value.strip().split("-")
    if len(parts) != 2:
        raise ValueError(f"Expected YYYY-MM month format, got: {value!r}")
    year, month = int(parts[0]), int(parts[1])
    if not (1 <= month <= 12):
        raise ValueError(f"Month out of range 1..12 in {value!r}")
    return year, month


def generate_month_windows(start_month: str, end_month: str) -> list[tuple[str, str, str]]:
    """Generate inclusive, non-overlapping calendar-month windows [start, end]."""
    sy, sm = _parse_year_month(start_month)
    ey, em = _parse_year_month(end_month)
    if (sy, sm) > (ey, em):
        raise ValueError(f"start_month ({start_month}) must be <= end_month ({end_month})")

    windows: list[tuple[str, str, str]] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        last_day = calendar.monthrange(y, m)[1]
        label = f"{y:04d}-{m:02d}"
        start_ts = f"{y:04d}-{m:02d}-01T00:00:00"
        end_ts = f"{y:04d}-{m:02d}-{last_day:02d}T23:59:59.999"
        windows.append((label, start_ts, end_ts))
        if m == 12:
            y += 1
            m = 1
        else:
            m += 1
    return windows


def load_active_links(links_file: Path, limit_links: int | None = None) -> list[str]:
    """Load link IDs from configs/links_active.yaml, optionally capped to first N."""
    if not links_file.exists():
        raise FileNotFoundError(f"Links file not found: {links_file}")
    raw = yaml.safe_load(links_file.read_text(encoding="utf-8")) or {}
    links = [str(entry["link_id"]) for entry in raw.get("links", [])]
    if limit_links is not None:
        if limit_links < 0:
            raise ValueError("--limit-links must be non-negative")
        links = links[:limit_links]
    return links


def _dir_size_bytes(root: Path) -> int:
    if not root.exists():
        return 0
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def _append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")


def run_backfill(
    cfg: UrbanFlowConfig,
    loader: HistoricalBronzeLoader,
    links_file: Path,
    start_month: str,
    end_month: str,
    limit_links: int | None = None,
    page_size: int = 5000,
    project_root: Path | None = None,
) -> list[dict[str, Any]]:
    """Run month-by-month resumable backfill using HistoricalBronzeLoader."""
    root = (project_root or Path.cwd()).resolve()
    link_ids = load_active_links(links_file, limit_links=limit_links)
    windows = generate_month_windows(start_month, end_month)
    log_path = cfg.bronze_dir / "_backfill" / "backfill_log.jsonl"

    try:
        bronze_rel = cfg.bronze_dir.resolve().relative_to(root).as_posix()
    except ValueError:
        bronze_rel = cfg.bronze_dir.resolve().as_posix()

    summaries: list[dict[str, Any]] = []
    for month_label, start_ts, end_ts in windows:
        pilot = PilotConfig(
            link_ids=link_ids,
            start_date=start_ts,
            end_date=end_ts,
            page_size=page_size,
            max_rows_per_segment=None,
        )
        size_before = _dir_size_bytes(cfg.bronze_dir)
        t0 = time.perf_counter()
        manifest = loader.run_pilot(pilot=pilot, force=False)
        elapsed = time.perf_counter() - t0
        size_after = _dir_size_bytes(cfg.bronze_dir)

        rows_written = int(manifest["total_rows_written_this_batch"])
        pages_written = int(manifest["total_parquet_files_written_this_batch"])
        rps = round(rows_written / elapsed, 2) if elapsed > 0 else 0.0

        record = {
            "logged_at_utc": datetime.now(timezone.utc).isoformat(),
            "month": month_label,
            "start_date": start_ts,
            "end_date": end_ts,
            "link_count": len(link_ids),
            "batch_id": manifest["batch_id"],
            "rows_written": rows_written,
            "pages_written": pages_written,
            "elapsed_seconds": round(elapsed, 3),
            "rows_per_second": rps,
            "bronze_dir": bronze_rel,
            "bronze_size_bytes": size_after,
            "bronze_bytes_added": size_after - size_before,
        }
        _append_jsonl(log_path, record)
        LOGGER.info(
            "Backfill %s complete: rows=%d | pages=%d | %.2fs (%.1f rows/s) | bronze_mb=%.2f (+%.2f MB)",
            month_label,
            rows_written,
            pages_written,
            elapsed,
            rps,
            size_after / (1024 * 1024),
            (size_after - size_before) / (1024 * 1024),
        )
        summaries.append(record)

    return summaries


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run resumable monthly Bronze backfill.")
    parser.add_argument(
        "--links-file",
        default="configs/links_active.yaml",
        help="Path to active links YAML (default: configs/links_active.yaml).",
    )
    parser.add_argument("--start-month", default="2026-09", help="Inclusive start month YYYY-MM.")
    parser.add_argument("--end-month", default="2026-11", help="Inclusive end month YYYY-MM.")
    parser.add_argument("--limit-links", type=int, default=None, help="Use only the first N links.")
    parser.add_argument("--page-size", type=int, default=5000, help="Socrata API page size.")
    parser.add_argument("--status-file", default=None, help="Optional JSON status output path.")
    args = parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    cfg = load_config(project_root=project_root)
    configure_logging(cfg.log_level)

    links_path = Path(args.links_file)
    if not links_path.is_absolute():
        links_path = project_root / links_path

    with SocrataClient(cfg.source, app_token=cfg.app_token) as client:
        loader = HistoricalBronzeLoader(client=client, cfg=cfg)
        summaries = run_backfill(
            cfg=cfg,
            loader=loader,
            links_file=links_path,
            start_month=args.start_month,
            end_month=args.end_month,
            limit_links=args.limit_links,
            page_size=args.page_size,
            project_root=project_root,
        )

    if args.status_file:
        status_payload = {
            "new_rows": sum(int(s["rows_written"]) for s in summaries),
            "months": [str(s["month"]) for s in summaries],
            "status": "completed",
        }
        atomic_write_json(Path(args.status_file), status_payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
