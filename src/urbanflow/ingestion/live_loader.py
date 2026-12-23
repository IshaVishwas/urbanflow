"""Watermark-based near-real-time Bronze loader for NYC traffic speeds and crashes."""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from urbanflow.config import SocrataSourceConfig, load_config
from urbanflow.ingestion.backfill import load_active_links
from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA, atomic_write_json
from urbanflow.ingestion.crash_loader import (
    CRASH_BRONZE_ARROW_SCHEMA,
    CRASH_SOURCE_COLUMNS,
    load_crash_source_config,
)
from urbanflow.ingestion.socrata_client import SocrataClient
from urbanflow.logging_setup import configure_logging

LOGGER = logging.getLogger("urbanflow.ingestion.live_loader")
NY_TZ = ZoneInfo("America/New_York")

TRAFFIC_SOURCE_COLUMNS = [
    f.name
    for f in BRONZE_ARROW_SCHEMA
    if f.name not in ("socrata_row_id", "ingested_at_utc", "batch_id", "source_dataset_id")
]

TRAFFIC_LIVE_ARROW_SCHEMA = pa.schema(
    list(BRONZE_ARROW_SCHEMA) + [pa.field("source_updated_at", pa.string())]
)
CRASH_LIVE_ARROW_SCHEMA = pa.schema(
    list(CRASH_BRONZE_ARROW_SCHEMA) + [pa.field("source_updated_at", pa.string())]
)


def _write_traffic_live_page(
    records: list[dict[str, Any]],
    bronze_root: Path,
    source_name: str,
    link_id: str,
    batch_id: str,
    page_seq: int,
    dataset_id: str,
    ingested_at: datetime,
) -> list[Path]:
    """Write traffic live records partitioned by <link_id>/<year>/ including source_updated_at."""
    by_year: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        raw_ts = str(rec.get("data_as_of") or "")
        year = raw_ts[:4] if len(raw_ts) >= 4 and raw_ts[:4].isdigit() else "unknown"
        by_year.setdefault(year, []).append(rec)

    written: list[Path] = []
    for year, recs in by_year.items():
        target_dir = bronze_root / source_name / link_id / year
        target_dir.mkdir(parents=True, exist_ok=True)
        target_path = target_dir / f"part-{batch_id}-{page_seq:05d}.parquet"
        tmp_path = target_dir / f".part-{batch_id}-{page_seq:05d}.parquet.tmp"

        cols: dict[str, list[Any]] = {c: [] for c in TRAFFIC_SOURCE_COLUMNS}
        socrata_ids, ingested_list, batch_list, ds_list, upd_list = [], [], [], [], []
        for rec in recs:
            for c in TRAFFIC_SOURCE_COLUMNS:
                v = rec.get(c)
                cols[c].append(str(v) if v is not None else None)
            socrata_ids.append(str(rec.get(":id") or ""))
            ingested_list.append(ingested_at)
            batch_list.append(batch_id)
            ds_list.append(dataset_id)
            upd_list.append(str(rec[":updated_at"]) if rec.get(":updated_at") is not None else None)

        arrays = [pa.array(cols[c], type=pa.string()) for c in TRAFFIC_SOURCE_COLUMNS] + [
            pa.array(socrata_ids, type=pa.string()),
            pa.array(ingested_list, type=pa.timestamp("us", tz="UTC")),
            pa.array(batch_list, type=pa.string()),
            pa.array(ds_list, type=pa.string()),
            pa.array(upd_list, type=pa.string()),
        ]
        pq.write_table(pa.Table.from_arrays(arrays, schema=TRAFFIC_LIVE_ARROW_SCHEMA), tmp_path, compression="snappy")
        os.replace(tmp_path, target_path)
        written.append(target_path)
    return written


def _write_crash_live_page(
    records: list[dict[str, Any]],
    month_dir: Path,
    batch_id: str,
    page_seq: int,
    dataset_id: str,
    ingested_at: datetime,
) -> Path:
    """Write crash live records including raw_json and source_updated_at."""
    month_dir.mkdir(parents=True, exist_ok=True)
    target_path = month_dir / f"part-{batch_id}-{page_seq:05d}.parquet"
    tmp_path = month_dir / f".part-{batch_id}-{page_seq:05d}.parquet.tmp"

    cols: dict[str, list[Any]] = {c: [] for c in CRASH_SOURCE_COLUMNS}
    raw_jsons, socrata_ids, ingested_list, batch_list, ds_list, upd_list = [], [], [], [], [], []
    for rec in records:
        for c in CRASH_SOURCE_COLUMNS:
            v = rec.get(c)
            cols[c].append(str(v) if v is not None else None)
        raw_jsons.append(json.dumps(rec, sort_keys=True, default=str))
        socrata_ids.append(str(rec.get(":id") or ""))
        ingested_list.append(ingested_at)
        batch_list.append(batch_id)
        ds_list.append(dataset_id)
        upd_list.append(str(rec[":updated_at"]) if rec.get(":updated_at") is not None else None)

    arrays = [pa.array(cols[c], type=pa.string()) for c in CRASH_SOURCE_COLUMNS] + [
        pa.array(raw_jsons, type=pa.string()),
        pa.array(socrata_ids, type=pa.string()),
        pa.array(ingested_list, type=pa.timestamp("us", tz="UTC")),
        pa.array(batch_list, type=pa.string()),
        pa.array(ds_list, type=pa.string()),
        pa.array(upd_list, type=pa.string()),
    ]
    pq.write_table(pa.Table.from_arrays(arrays, schema=CRASH_LIVE_ARROW_SCHEMA), tmp_path, compression="snappy")
    os.replace(tmp_path, target_path)
    return target_path


def _active_delta_files(table_dir: Path) -> set[str]:
    log_dir = table_dir / "_delta_log"
    if not log_dir.exists():
        return set()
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
    return active


def _load_existing_traffic_ids(bronze_source_dir: Path, delta_root: Path) -> set[str]:
    """Load existing socrata_row_id values from traffic Bronze and Silver/Quarantine."""
    ids: set[str] = set()
    if bronze_source_dir.exists():
        for pq_path in bronze_source_dir.rglob("*.parquet"):
            tbl = pq.read_table(pq_path, columns=["socrata_row_id"])
            for val in tbl["socrata_row_id"].to_pylist():
                if val is not None:
                    ids.add(str(val))
    for sub in ("traffic_speeds", "quarantine"):
        tdir = delta_root / "silver" / sub
        for rel in _active_delta_files(tdir):
            if "socrata_row_id" not in set(pq.read_schema(tdir / rel).names):
                continue
            tbl = pq.read_table(tdir / rel, columns=["socrata_row_id"])
            for val in tbl["socrata_row_id"].to_pylist():
                if val is not None:
                    ids.add(str(val))
    return ids


def _load_existing_crash_keys(
    bronze_source_dir: Path, delta_root: Path
) -> set[tuple[str, str | None]]:
    """Load existing (collision_id, source_updated_at) keys from crash Bronze and Silver."""
    keys: set[tuple[str, str | None]] = set()
    if bronze_source_dir.exists():
        for pq_path in bronze_source_dir.rglob("*.parquet"):
            names = set(pq.read_schema(pq_path).names)
            cols = ["collision_id"]
            if "source_updated_at" in names:
                cols.append("source_updated_at")
            elif "raw_json" in names:
                cols.append("raw_json")
            tbl = pq.read_table(pq_path, columns=cols)
            cids = tbl["collision_id"].to_pylist()
            if "source_updated_at" in names:
                upds = tbl["source_updated_at"].to_pylist()
                for cid, upd in zip(cids, upds):
                    if cid is not None:
                        keys.add((str(cid), str(upd) if upd is not None else None))
            elif "raw_json" in names:
                raws = tbl["raw_json"].to_pylist()
                for cid, rj in zip(cids, raws):
                    if cid is not None:
                        upd = None
                        if rj:
                            try:
                                upd_val = json.loads(rj).get(":updated_at")
                                upd = str(upd_val) if upd_val is not None else None
                            except Exception:
                                upd = None
                        keys.add((str(cid), upd))
            else:
                for cid in cids:
                    if cid is not None:
                        keys.add((str(cid), None))

    crashes_silver = delta_root / "silver" / "crashes"
    for rel in _active_delta_files(crashes_silver):
        names = set(pq.read_schema(crashes_silver / rel).names)
        if "collision_id" not in names:
            continue
        cols = ["collision_id", "source_updated_at"] if "source_updated_at" in names else ["collision_id"]
        tbl = pq.read_table(crashes_silver / rel, columns=cols)
        cids = tbl["collision_id"].to_pylist()
        upds = tbl["source_updated_at"].to_pylist() if "source_updated_at" in names else [None] * len(cids)
        for cid, upd in zip(cids, upds):
            if cid is not None:
                if isinstance(upd, datetime):
                    upd_str: str | None = _format_socrata_ts_ms(upd)
                else:
                    upd_str = str(upd) if upd is not None else None
                keys.add((str(cid), upd_str))
    return keys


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
    aware = dt.replace(tzinfo=NY_TZ) if dt.tzinfo is None else dt.astimezone(NY_TZ)
    return aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _parse_iso_utc(value: str) -> datetime:
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_socrata_ts_ms(dt: datetime) -> str:
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return aware.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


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


def build_watermark_filter(wm_value: str, reconcile_hours: float | None = None) -> tuple[str, str]:
    """Build SoQL :updated_at filter: fast path (> wm + 1ms) or safety-net reconcile (>= wm - N hours)."""
    wm_dt = _parse_iso_utc(wm_value)
    if reconcile_hours is not None and reconcile_hours > 0:
        cutoff = _format_socrata_ts_ms(wm_dt - timedelta(hours=reconcile_hours))
        return f":updated_at >= '{cutoff}'", "reconcile"
    cutoff = _format_socrata_ts_ms(wm_dt + timedelta(milliseconds=1))
    return f":updated_at > '{cutoff}'", "fast"


def run_live_loader(
    source: str,
    client: SocrataClient,
    source_cfg: SocrataSourceConfig,
    bronze_dir: Path,
    delta_root: Path,
    link_ids: list[str] | None = None,
    reconcile_hours: float | None = None,
    page_size: int = 5000,
) -> dict[str, Any]:
    """Fetch rows newer than (watermark + 1ms) or reconcile window, write Bronze with source_updated_at."""
    wm_path = bronze_dir / "_watermarks" / f"{source}.json"
    existing_state: dict[str, Any] = {}
    if wm_path.exists():
        existing_state = json.loads(wm_path.read_text(encoding="utf-8"))
        wm_before = str(existing_state["value"])
    else:
        wm_before = init_watermark_from_silver(source, delta_root)
        print(f"Initialized {source} watermark from Silver: {wm_before}")

    ts_filter, mode_used = build_watermark_filter(wm_before, reconcile_hours=reconcile_hours)

    if source == "traffic":
        if not link_ids:
            raise ValueError("link_ids must be provided for traffic live_loader")
        quoted_links = ", ".join(f"'{lid.replace(chr(39), chr(39)*2)}'" for lid in link_ids)
        where_clause = f"{ts_filter} AND link_id IN ({quoted_links})"
    elif source == "crashes":
        where_clause = ts_filter
        crashes_bronze_dir = bronze_dir / source_cfg.name
    else:
        raise ValueError(f"Unknown source: {source!r}")

    started_at = datetime.now(timezone.utc)
    batch_id = f"{started_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

    existing_traffic_ids: set[str] | None = None
    existing_crash_keys: set[tuple[str, str | None]] | None = None
    if mode_used == "reconcile":
        if source == "traffic":
            existing_traffic_ids = _load_existing_traffic_ids(bronze_dir / source_cfg.name, delta_root)
        else:
            existing_crash_keys = _load_existing_crash_keys(bronze_dir / source_cfg.name, delta_root)

    t0 = time.perf_counter()
    rescanned_rows = 0
    already_present_rows = 0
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
        rescanned_rows += len(page.records)
        if mode_used == "reconcile":
            filtered_records: list[dict[str, Any]] = []
            for rec in page.records:
                if source == "traffic":
                    sid = str(rec.get(":id") or "")
                    assert existing_traffic_ids is not None
                    if sid in existing_traffic_ids:
                        already_present_rows += 1
                        continue
                    existing_traffic_ids.add(sid)
                    filtered_records.append(rec)
                else:
                    cid = str(rec.get("collision_id") or "")
                    upd = str(rec[":updated_at"]) if rec.get(":updated_at") is not None else None
                    assert existing_crash_keys is not None
                    if (cid, upd) in existing_crash_keys:
                        already_present_rows += 1
                        continue
                    existing_crash_keys.add((cid, upd))
                    filtered_records.append(rec)
        else:
            filtered_records = page.records

        for rec in page.records:
            upd = rec.get(":updated_at")
            if upd and (max_wm_seen is None or str(upd) > max_wm_seen):
                max_wm_seen = str(upd)
            evt = rec.get("data_as_of") if source == "traffic" else _combine_crash_event_iso(rec)
            if evt and (max_event_seen is None or evt > max_event_seen):
                max_event_seen = evt

        if not filtered_records:
            continue

        page_seq += 1
        if source == "traffic":
            by_link: dict[str, list[dict[str, Any]]] = {}
            for rec in filtered_records:
                lid = str(rec.get("link_id") or "unknown")
                by_link.setdefault(lid, []).append(rec)
            for lid, recs in by_link.items():
                _write_traffic_live_page(
                    records=recs,
                    bronze_root=bronze_dir,
                    source_name=source_cfg.name,
                    link_id=lid,
                    batch_id=batch_id,
                    page_seq=page_seq,
                    dataset_id=source_cfg.dataset_id,
                    ingested_at=started_at,
                )
        else:
            by_month: dict[str, list[dict[str, Any]]] = {}
            for rec in filtered_records:
                cdate = str(rec.get("crash_date") or "")
                month_key = cdate[:7] if len(cdate) >= 7 else "unknown"
                by_month.setdefault(month_key, []).append(rec)
            for month_key, recs in by_month.items():
                seq = crash_seq_by_month.get(month_key, 0) + 1
                crash_seq_by_month[month_key] = seq
                _write_crash_live_page(
                    records=recs,
                    month_dir=crashes_bronze_dir / month_key,
                    batch_id=batch_id,
                    page_seq=seq,
                    dataset_id=source_cfg.dataset_id,
                    ingested_at=started_at,
                )
        total_rows += len(filtered_records)

    api_seconds = round(time.perf_counter() - t0, 3)

    wm_after = wm_before
    if max_wm_seen is not None and _parse_iso_utc(max_wm_seen) > _parse_iso_utc(wm_before):
        wm_after = max_wm_seen

    new_state = {
        **existing_state,
        "field": ":updated_at",
        "value": wm_after,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "last_batch_id": batch_id,
        "rows_last_run": total_rows,
        "last_mode": mode_used,
    }
    atomic_write_json(wm_path, new_state)

    freshness_lag_hours: float | None = None
    if max_event_seen is not None:
        evt_utc = _event_ts_to_utc(max_event_seen)
        freshness_lag_hours = round((datetime.now(timezone.utc) - evt_utc).total_seconds() / 3600.0, 2)

    return {
        "source": source,
        "mode": mode_used,
        "batch_id": batch_id,
        "rescanned_rows": rescanned_rows,
        "already_present_rows": already_present_rows,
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
    parser.add_argument(
        "--reconcile-hours",
        type=float,
        default=None,
        help="Optional safety-net lookback hours using >= (e.g. 6 for daily reconciliation).",
    )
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
            reconcile_hours=args.reconcile_hours,
            page_size=args.page_size,
        )

    if args.status_file:
        atomic_write_json(Path(args.status_file), summary)

    print(
        f"live_loader [{args.source}/{summary['mode']}]: "
        f"rescanned_rows={summary['rescanned_rows']} | "
        f"already_present_rows={summary['already_present_rows']} | "
        f"new_rows={summary['new_rows']} | "
        f"wm={summary['watermark_before']} -> {summary['watermark_after']} | "
        f"max_event={summary['max_event_time_received']} | "
        f"lag_h={summary['freshness_lag_hours']} | {summary['api_seconds']}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
