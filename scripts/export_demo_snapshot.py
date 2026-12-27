"""Export a compact, read-only demo snapshot from data/delta into demo_data/."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from deltalake import DeltaTable

_WIN_PATH_RE = re.compile(r"[A-Za-z]:\\[^\s\"']+")
_APP_PATH_RE = re.compile(r"/app/data/[^\s\"']+")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _sanitize_obj(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _sanitize_obj(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_obj(v) for v in obj]
    if isinstance(obj, str):
        s = _WIN_PATH_RE.sub("<redacted>", obj)
        s = _APP_PATH_RE.sub(lambda m: m.group(0).replace("/app/", ""), s)
        return s
    return obj


def _load_snapshots(root: Path) -> dict[str, dict[str, Any]]:
    cfg_path = root / "configs" / "incidents.yaml"
    if not cfg_path.exists():
        return {}
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    return dict(raw.get("incidents", raw).get("snapshots") or {})


def export_snapshot(root: Path, out_dir: Path) -> dict[str, Any]:
    """Export minimal dashboard tables and reports to out_dir and write MANIFEST.json."""
    snaps = _load_snapshots(root)
    delta_root = root / "data" / "delta"
    tables_dir = out_dir / "tables"
    reports_dir = out_dir / "reports"
    tables_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    table_specs: list[tuple[str, Path, int | None, list[str] | None, list[tuple[str, str]] | None]] = [
        (
            "observation_congestion",
            delta_root / "gold" / "observation_congestion",
            None,
            [
                "link_id",
                "data_as_of_local",
                "local_date",
                "day_of_week",
                "hour_of_day",
                "speed_mph",
                "baseline_speed_mph",
                "speed_reduction_pct",
                "traffic_condition",
            ],
            [("link_id", "ascending"), ("data_as_of_local", "ascending")],
        ),
        (
            "observation_scores_causal",
            delta_root / "gold" / "live" / "observation_scores_causal",
            None,
            ["link_id", "data_as_of_local", "baseline_speed_mph"],
            [("link_id", "ascending"), ("data_as_of_local", "ascending")],
        ),
        (
            "quarantine",
            delta_root / "silver" / "quarantine",
            None,
            ["rejection_reasons"],
            None,
        ),
        (
            "crashes",
            delta_root / "silver" / "crashes",
            int(snaps.get("crashes", {}).get("version", 1)),
            ["collision_id", "crash_datetime_local"],
            [("crash_datetime_local", "ascending")],
        ),
        (
            "crashes_quarantine",
            delta_root / "silver" / "crashes_quarantine",
            None,
            ["collision_id", "rejection_reasons"],
            None,
        ),
        (
            "dim_links",
            delta_root / "gold" / "dim_links",
            int(snaps.get("dim_links", {}).get("version", 2)),
            ["link_id", "link_name", "borough", "points"],
            [("link_id", "ascending")],
        ),
        (
            "incident_impacts",
            delta_root / "gold" / "incident_impacts",
            None,
            [
                "collision_id",
                "link_id",
                "link_name",
                "borough",
                "crash_datetime_local",
                "on_street_name",
                "impact_detected_primary",
                "impact_onset_min_primary",
                "peak_drop_pct",
                "recovery_min_primary",
                "avg_extra_travel_seconds",
                "pre_median_ratio",
            ],
            [("link_id", "ascending"), ("crash_datetime_local", "descending")],
        ),
        (
            "crash_link_matches",
            delta_root / "gold" / "crash_link_matches",
            int(snaps.get("crash_link_matches", {}).get("version", 1)),
            ["collision_id", "latitude", "longitude"],
            [("collision_id", "ascending")],
        ),
        (
            "current_congestion",
            delta_root / "gold" / "live" / "current_congestion",
            None,
            None,
            [("link_id", "ascending")],
        ),
        (
            "recent_crashes",
            delta_root / "gold" / "live" / "recent_crashes",
            None,
            None,
            None,
        ),
        (
            "source_freshness",
            delta_root / "gold" / "live" / "source_freshness",
            None,
            None,
            [("checked_at_utc", "descending")],
        ),
    ]

    manifest_files: list[dict[str, Any]] = []
    for name, src_path, ver, cols, sort_by in table_specs:
        dt = DeltaTable(str(src_path), version=ver)
        tbl = dt.to_pyarrow_table(columns=cols)
        if sort_by:
            tbl = tbl.sort_by(sort_by)
        out_file = tables_dir / f"{name}.parquet"
        pq.write_table(
            tbl,
            out_file,
            compression="zstd",
            compression_level=9,
            use_dictionary=True,
            row_group_size=100_000,
        )
        manifest_files.append(
            {
                "path": f"tables/{name}.parquet",
                "source_table": str(src_path.relative_to(delta_root).as_posix()),
                "pinned_version": ver if ver is not None else int(dt.version()),
                "row_count": int(tbl.num_rows),
                "size_bytes": int(out_file.stat().st_size),
                "sha256": _sha256(out_file),
            }
        )

    # Export causal live baselines (link_dow_hour, link_hour, link_overall) from observation_scores_causal
    causal_dt = DeltaTable(str(delta_root / "gold" / "live" / "observation_scores_causal"))
    causal_pdf = causal_dt.to_pyarrow_table(
        columns=[
            "link_id",
            "local_date",
            "day_of_week",
            "hour_of_day",
            "baseline_tier",
            "baseline_speed_mph",
            "baseline_iqr_mph",
        ]
    ).to_pandas()
    causal_pdf = causal_pdf[causal_pdf["baseline_tier"] != "insufficient_history"].sort_values("local_date")
    b_frames = []
    for tier in ("link_dow_hour", "link_hour", "link_overall"):
        sub = causal_pdf[causal_pdf["baseline_tier"] == tier]
        if sub.empty:
            continue
        if tier == "link_dow_hour":
            gcols = ["link_id", "day_of_week", "hour_of_day"]
        elif tier == "link_hour":
            gcols = ["link_id", "hour_of_day"]
        else:
            gcols = ["link_id"]
        latest_b = sub.drop_duplicates(subset=gcols, keep="last").copy()
        if tier != "link_dow_hour":
            latest_b["day_of_week"] = -1
        if tier == "link_overall":
            latest_b["hour_of_day"] = -1
        b_frames.append(
            latest_b[["link_id", "baseline_tier", "day_of_week", "hour_of_day", "baseline_speed_mph", "baseline_iqr_mph"]]
        )
    import pandas as pd

    live_baselines_df = pd.concat(b_frames, ignore_index=True) if b_frames else pd.DataFrame()
    lb_tbl = pa.Table.from_pandas(live_baselines_df, preserve_index=False)
    lb_out = tables_dir / "live_baselines.parquet"
    pq.write_table(lb_tbl, lb_out, compression="zstd", compression_level=9, use_dictionary=True)
    manifest_files.append(
        {
            "path": "tables/live_baselines.parquet",
            "source_table": "gold/live/observation_scores_causal",
            "pinned_version": int(causal_dt.version()),
            "row_count": int(lb_tbl.num_rows),
            "size_bytes": int(lb_out.stat().st_size),
            "sha256": _sha256(lb_out),
        }
    )

    report_sources = [
        ("incident_impact_report.json", delta_root / "gold" / "_reports" / "incident_impact_report.json"),
        ("current_congestion_report.json", delta_root / "gold" / "live" / "_reports" / "current_congestion_report.json"),
        ("crash_quality_report.json", delta_root / "silver" / "_reports" / "crash_quality_report.json"),
    ]
    for dest_name, src_file in report_sources:
        if src_file.exists():
            payload = _sanitize_obj(json.loads(src_file.read_text(encoding="utf-8")))
            out_file = reports_dir / dest_name
            out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            manifest_files.append(
                {
                    "path": f"reports/{dest_name}",
                    "source_table": str(src_file.relative_to(delta_root).as_posix()),
                    "pinned_version": None,
                    "row_count": None,
                    "size_bytes": int(out_file.stat().st_size),
                    "sha256": _sha256(out_file),
                }
            )

    # Export Airflow runs summary (up to 25 most recent)
    runs_dir = root / "data" / "_runs"
    runs_out: list[dict[str, Any]] = []
    if runs_dir.exists():
        dirs = sorted(
            [d for d in runs_dir.iterdir() if d.is_dir()],
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[:25]
        for d in dirs:
            tasks: dict[str, Any] = {}
            has_gates = False
            for f in sorted(d.glob("*.json")):
                try:
                    tasks[f.stem] = _sanitize_obj(json.loads(f.read_text(encoding="utf-8")))
                    if f.stem.startswith("gate_"):
                        has_gates = True
                except Exception:
                    pass
            if has_gates:
                run_kind = "urbanflow_pipeline"
            elif any(k.startswith("live_") for k in tasks):
                run_kind = "urbanflow_live"
            elif any(k.startswith("reconcile_") for k in tasks):
                run_kind = "urbanflow_reconcile"
            else:
                run_kind = "other"
            runs_out.append({"run_id": d.name, "run_kind": run_kind, "has_gates": has_gates, "tasks": tasks})
    runs_file = reports_dir / "airflow_runs.json"
    runs_file.write_text(json.dumps(runs_out, indent=2), encoding="utf-8")
    manifest_files.append(
        {
            "path": "reports/airflow_runs.json",
            "source_table": "_runs",
            "pinned_version": None,
            "row_count": len(runs_out),
            "size_bytes": int(runs_file.stat().st_size),
            "sha256": _sha256(runs_file),
        }
    )

    # Last alert
    alerts_path = root / "airflow" / "alerts" / "alerts.jsonl"
    last_alert: dict[str, Any] = {}
    if alerts_path.exists():
        lines = [ln.strip() for ln in alerts_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if lines:
            last_alert = _sanitize_obj(json.loads(lines[-1]))
    alert_file = reports_dir / "last_alert.json"
    alert_file.write_text(json.dumps(last_alert, indent=2), encoding="utf-8")
    manifest_files.append(
        {
            "path": "reports/last_alert.json",
            "source_table": "airflow/alerts/alerts.jsonl",
            "pinned_version": None,
            "row_count": 1 if last_alert else 0,
            "size_bytes": int(alert_file.stat().st_size),
            "sha256": _sha256(alert_file),
        }
    )

    # Pinned snapshots config
    snaps_file = reports_dir / "pinned_snapshots.json"
    snaps_file.write_text(json.dumps(snaps, indent=2), encoding="utf-8")
    manifest_files.append(
        {
            "path": "reports/pinned_snapshots.json",
            "source_table": "configs/incidents.yaml",
            "pinned_version": None,
            "row_count": len(snaps),
            "size_bytes": int(snaps_file.stat().st_size),
            "sha256": _sha256(snaps_file),
        }
    )

    total_bytes = sum(f["size_bytes"] for f in manifest_files)
    max_file_bytes = max((f["size_bytes"] for f in manifest_files), default=0)
    manifest = {
        "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
        "max_file_mb": round(max_file_bytes / (1024 * 1024), 2),
        "files": manifest_files,
    }
    (out_dir / "MANIFEST.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    out_dir = root / "demo_data"
    manifest = export_snapshot(root, out_dir)
    print(f"Exported {len(manifest['files'])} files to {out_dir}")
    print(f"Total size: {manifest['total_mb']} MB (max file: {manifest['max_file_mb']} MB)")
    for entry in manifest["files"]:
        mb = entry["size_bytes"] / (1024 * 1024)
        rows = f"{entry['row_count']:,} rows" if entry["row_count"] is not None else "JSON"
        print(f"  - {entry['path']}: {rows} | {mb:.2f} MB")


if __name__ == "__main__":
    main()
