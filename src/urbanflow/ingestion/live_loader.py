"""Watermark-based near-real-time Bronze loader for NYC traffic speeds and crashes."""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

from urbanflow.config import SocrataSourceConfig, load_config
from urbanflow.ingestion.backfill import load_active_links
from urbanflow.ingestion.bronze_writer import BronzeParquetWriter, atomic_write_json
from urbanflow.ingestion.crash_loader import _write_crash_page, load_crash_source_config
from urbanflow.ingestion.socrata_client import SocrataClient
from urbanflow.logging_setup import configure_logging

LOGGER = logging.getLogger("urbanflow.ingestion.live_loader")
NY_TZ = ZoneInfo("America/New_York")


def _read_delta_max_local_ts(table_dir: Path, col_name: str) -> datetime | None:
    """Read max(col_name) from active Parquet files in a Delta table without Spark."""
    log_dir = table_dir / "_delta_log"
    if not log_dir.exists():
        return None
    active: set[str] = set()
    for log_file in sorted(log_dir.glob("*.json")):
        for line in log_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            if "add" in entry:
                active.add(entry["add"]["path"])
            elif "remove" in entry:
                active.discard(entry["remove"]["path"])
    max_val: Any = None
    for rel_path in active:
        tbl = pq.read_table(table_dir / rel_path, columns=[col_name])
        if tbl.num_rows == 0:
            continue
        col_max = tbl[col_name].to_pandas().max()
        if col_max is not None and str(col_max) != "NaT":
            dt_val = col_max.to_pydatetime() if hasattr(col_max, "to_pydatetime") else col_max
            if max_val is None or dt_val > max_val:
                max_val = dt_val
    return max_val


def _ny_naive_to_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        aware = dt.replace(tzinfo=NY_TZ)
    else:
        aware = dt.astimezone(NY_TZ)
    return aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _parse_iso_utc(value: str) -> datetime:
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_socrata_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _combine_crash_event_iso(rec: dict[str, Any]) -> str | None:
    cdate = rec.get("crash_date")
    ctime = rec.get("crash_time")
    if not cdate:
        return None
    date_part = str(cdate)[:10]
    if not ctime:
        return f"{date_part}T00:00:00"
    parts = str(ctime).strip().split(":")
    if len(parts) == 2:
        return f"{date_part}T{int(parts[0]):02d}:{int(parts[1]):02d}:00"
    return f"{date_part}T00:00:00"


def _event_ts_to_utc(value: str) -> datetime:
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        return _parse_iso_utc(cleaned)
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=NY_TZ)
    return dt.astimezone(timezone.utc)


def init_watermark_from_silver(source: str, delta_root: Path) -> str:
    """Initialize :updated_at watermark from existing Silver traffic_speeds or crashes."""
    if source == "traffic":
        max_dt = _read_delta_max_local_ts(delta_root / "silver" / "traffic_speeds", "data_as_of_local")
        if max_dt is None:
            raise RuntimeError("Cannot initialize traffic watermark: silver/traffic_speeds is empty or missing.")
        return _ny_naive_to_utc_iso(max_dt)
    if source == "crashes":
        max_dt = _read_delta_max_local_ts(delta_root / "silver" / "crashes", "crash_datetime_local")
        if max_dt is None:
            raise RuntimeError("Cannot initialize crashes watermark: silver/crashes is empty or missing.")
        return _ny_naive_to_utc_iso(max_dt)
    raise ValueError(f"Unknown source: {source!r}")


def run_live_loader(
    source: str,
    client: SocrataClient,
    source_cfg: SocrataSourceConfig,
    bronze_dir: Path,
    delta_root: Path,
    link_ids: list[str] | None = None,
    overlap_hours: float = 0.0,
    page_size: int = 5000,
) -> dict[str, Any]:
    """Fetch rows newer than (watermark - overlap), write Bronze, and advance watermark on success."""
    wm_path = bronze_dir / "_watermarks" / f"{source}.json"
    if wm_path.exists():
        wm_state = json.loads(wm_path.read_text(encoding="utf-8"))
        wm_before = str(wm_state["value"])
    else:
        wm_before = init_watermark_from_silver(source, delta_root)
        print(f"Initialized {source} watermark from Silver: {wm_before}")

    cutoff_dt = _parse_iso_utc(wm_before) - timedelta(hours=overlap_hours)
    cutoff_str = _format_socrata_ts(cutoff_dt)

    if source == "traffic":
        if not link_ids:
            raise ValueError("link_ids must be provided for traffic live_loader")
        quoted_links = ", ".join(f"'{lid.replace(chr(39), chr(39)*2)}'" for lid in link_ids)
        where_clause = f":updated_at > '{cutoff_str}' AND link_id IN ({quoted_links})"
        writer = BronzeParquetWriter(
            bronze_root=bronze_dir,
            source_name=source_cfg.name,
            dataset_id=source_cfg.dataset_id,
        )
    elif source == "crashes":
        where_clause = f":updated_at > '{cutoff_str}'"
        crashes_bronze_dir = bronze_dir / source_cfg.name
    else:
        raise ValueError(f"Unknown source: {source!r}")

    started_at = datetime.now(timezone.utc)
    batch_id = f"{started_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

    t0 = time.perf_counter()
    total_rows = 0
    page_seq = 0
    max_wm_seen: str | None = None
    max_event_seen: str | None = None
    crash_seq_by_month: dict[str, int] = {}

    for page in client.iter_keyset_pages(
        where=where_clause,
        select="*,:id,:updated_at",
        page_size=page_size,
    ):
        page_seq += 1
        if source == "traffic":
            by_link: dict[str, list[dict[str, Any]]] = {}
            for rec in page.records:
                lid = str(rec.get("link_id") or "unknown")
                by_link.setdefault(lid, []).append(rec)
                upd = rec.get(":updated_at")
                if upd and (max_wm_seen is None or str(upd) > max_wm_seen):
                    max_wm_seen = str(upd)
                evt = rec.get("data_as_of")
                if evt and (max_event_seen is None or str(evt) > max_event_seen):
                    max_event_seen = str(evt)
            for lid, recs in by_link.items():
                writer.write_page(
                    records=recs,
                    link_id=lid,
                    batch_id=batch_id,
                    page_seq=page_seq,
                    ingested_at=started_at,
                )
        else:
            by_month: dict[str, list[dict[str, Any]]] = {}
            for rec in page.records:
                cdate = str(rec.get("crash_date") or "")
                month_key = cdate[:7] if len(cdate) >= 7 else "unknown"
                by_month.setdefault(month_key, []).append(rec)
                upd = rec.get(":updated_at")
                if upd and (max_wm_seen is None or str(upd) > max_wm_seen):
                    max_wm_seen = str(upd)
                evt = _combine_crash_event_iso(rec)
                if evt and (max_event_seen is None or evt > max_event_seen):
                    max_event_seen = evt
            for month_key, recs in by_month.items():
                seq = crash_seq_by_month.get(month_key, 0) + 1
                crash_seq_by_month[month_key] = seq
                _write_crash_page(
                    records=recs,
                    month_dir=crashes_bronze_dir / month_key,
                    batch_id=batch_id,
                    page_seq=seq,
                    dataset_id=source_cfg.dataset_id,
                    ingested_at=started_at,
                )
        total_rows += len(page.records)

    api_seconds = round(time.perf_counter() - t0, 3)

    wm_after = wm_before
    if max_wm_seen is not None and _parse_iso_utc(max_wm_seen) > _parse_iso_utc(wm_before):
        wm_after = max_wm_seen

    new_state = {
        "field": ":updated_at",
        "value": wm_after,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "last_batch_id": batch_id,
        "rows_last_run": total_rows,
    }
    atomic_write_json(wm_path, new_state)

    freshness_lag_hours: float | None = None
    if max_event_seen is not None:
        evt_utc = _event_ts_to_utc(max_event_seen)
        freshness_lag_hours = round((datetime.now(timezone.utc) - evt_utc).total_seconds() / 3600.0, 2)

    return {
        "source": source,
        "batch_id": batch_id,
        "new_rows": total_rows,
        "watermark_before": wm_before,
        "watermark_after": wm_after,
        "max_event_time_received": max_event_seen,
        "freshness_lag_hours": freshness_lag_hours,
        "api_seconds": api_seconds,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run watermark-based live Bronze loader.")
    parser.add_argument("--source", required=True, choices=["traffic", "crashes"])
    parser.add_argument("--overlap-hours", type=float, default=0.0, help="Overlap window in hours (default 0 for :updated_at).")
    parser.add_argument("--page-size", type=int, default=5000)
    parser.add_argument("--links-file", default="configs/links_active.yaml")
    parser.add_argument("--status-file", default=None)
    args = parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    cfg = load_config(project_root=project_root)
    configure_logging(cfg.log_level)
    delta_root = cfg.data_dir / "delta"

    if args.source == "traffic":
        source_cfg = cfg.source
        links_path = Path(args.links_file)
        if not links_path.is_absolute():
            links_path = project_root / links_path
        link_ids = load_active_links(links_path)
    else:
        source_cfg = load_crash_source_config(project_root / "configs" / "crashes.yaml")
        link_ids = None

    with SocrataClient(source_cfg, app_token=cfg.app_token) as client:
        summary = run_live_loader(
            source=args.source,
            client=client,
            source_cfg=source_cfg,
            bronze_dir=cfg.bronze_dir,
            delta_root=delta_root,
            link_ids=link_ids,
            overlap_hours=args.overlap_hours,
            page_size=args.page_size,
        )

    if args.status_file:
        atomic_write_json(Path(args.status_file), summary)

    print(
        f"live_loader [{args.source}]: new_rows={summary['new_rows']} | "
        f"wm={summary['watermark_before']} -> {summary['watermark_after']} | "
        f"max_event={summary['max_event_time_received']} | "
        f"lag_h={summary['freshness_lag_hours']} | {summary['api_seconds']}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
