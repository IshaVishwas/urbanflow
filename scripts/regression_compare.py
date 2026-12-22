"""Snapshot Delta row counts + reports and compare before/after regression runs."""

from __future__ import annotations

import argparse
import json
import math
import shutil
from pathlib import Path
from typing import Any

from urbanflow.spark.session import get_spark

DELTA_ROOT = Path("data/delta")
REGRESSION_ROOT = Path("data/_regression")

IGNORE_KEYS = {
    "executed_at_utc",
    "generated_at_utc",
    "elapsed_seconds",
    "silver_elapsed_seconds",
    "gold_elapsed_seconds",
    "silver_run_id",
    "gold_run_id",
    "processed_at_utc",
    "run_id",
    "delta_versions",
    "delta_version",
    "outputs",
    "silver_files_read",
}


def _discover_delta_tables(root: Path) -> list[Path]:
    tables: list[Path] = []
    for log_dir in sorted(root.rglob("_delta_log")):
        if log_dir.is_dir():
            tables.append(log_dir.parent)
    return tables


def take_snapshot(name: str) -> None:
    snap_dir = REGRESSION_ROOT / name
    if snap_dir.exists():
        shutil.rmtree(snap_dir)
    snap_dir.mkdir(parents=True, exist_ok=True)

    for layer in ("silver", "gold"):
        src_reports = DELTA_ROOT / layer / "_reports"
        if src_reports.exists():
            shutil.copytree(src_reports, snap_dir / f"{layer}_reports")

    spark = get_spark(f"urbanflow-regression-snapshot-{name}", delta=True)
    try:
        counts: dict[str, int] = {}
        for tbl in _discover_delta_tables(DELTA_ROOT):
            rel = tbl.relative_to(DELTA_ROOT).as_posix()
            counts[rel] = int(spark.read.format("delta").load(str(tbl)).count())
    finally:
        spark.stop()

    (snap_dir / "row_counts.json").write_text(
        json.dumps(counts, indent=2, sort_keys=True), encoding="utf-8"
    )
    print(f"Saved snapshot '{name}' with {len(counts)} Delta tables to {snap_dir.as_posix()}")
    for rel, cnt in counts.items():
        print(f"  {rel}: {cnt:,}")


def _compare_values(
    before: Any,
    after: Any,
    path: str,
    diffs: list[str],
) -> None:
    if isinstance(before, dict) and isinstance(after, dict):
        all_keys = sorted(set(before.keys()) | set(after.keys()))
        for k in all_keys:
            if k in IGNORE_KEYS:
                continue
            if k not in before or k not in after:
                diffs.append(f"{path}.{k}: missing key")
                continue
            _compare_values(before[k], after[k], f"{path}.{k}", diffs)
        return

    if isinstance(before, list) and isinstance(after, list):
        if len(before) != len(after):
            diffs.append(f"{path}: list len {len(before)} != {len(after)}")
            return
        for idx, (b_item, a_item) in enumerate(zip(before, after)):
            _compare_values(b_item, a_item, f"{path}[{idx}]", diffs)
        return

    if isinstance(before, bool) or isinstance(after, bool):
        if before != after:
            diffs.append(f"{path}: {before} != {after}")
        return

    if isinstance(before, (int, float)) and isinstance(after, (int, float)):
        is_ci = "ci_95" in path.lower()
        tol = 0.05 if is_ci else 1e-6
        if isinstance(before, int) and isinstance(after, int):
            if before != after:
                diffs.append(f"{path}: {before} != {after}")
        elif not math.isclose(float(before), float(after), rel_tol=0.0, abs_tol=tol):
            diffs.append(f"{path}: {before} != {after} (tol={tol})")
        return

    if before != after:
        # Ignore timestamp-bearing report filenames inside path strings
        if isinstance(before, str) and isinstance(after, str) and "_report_" in before and "_report_" in after:
            return
        diffs.append(f"{path}: {before!r} != {after!r}")


def compare_snapshots(before_name: str = "before", after_name: str = "after") -> int:
    before_dir = REGRESSION_ROOT / before_name
    after_dir = REGRESSION_ROOT / after_name

    b_counts = json.loads((before_dir / "row_counts.json").read_text(encoding="utf-8"))
    a_counts = json.loads((after_dir / "row_counts.json").read_text(encoding="utf-8"))

    rows: list[tuple[str, str, str]] = []
    all_ok = True

    for tbl in sorted(set(b_counts.keys()) | set(a_counts.keys())):
        bc = b_counts.get(tbl)
        ac = a_counts.get(tbl)
        ok = bc is not None and ac is not None and bc == ac
        if not ok:
            all_ok = False
        rows.append((f"table:{tbl}", f"{bc} vs {ac}", "PASS" if ok else "FAIL"))

    report_files = [
        ("silver_reports/latest_quality_report.json", "report:silver_quality"),
        ("silver_reports/crash_quality_report.json", "report:crash_quality"),
        ("gold_reports/latest_gold_report.json", "report:gold_metrics"),
        ("gold_reports/crash_match_report.json", "report:crash_match"),
        ("gold_reports/incident_impact_report.json", "report:incident_impact"),
    ]
    for rel, label in report_files:
        bp = before_dir / rel
        ap = after_dir / rel
        if not bp.exists() or not ap.exists():
            all_ok = False
            rows.append((label, "missing file", "FAIL"))
            continue
        b_data = json.loads(bp.read_text(encoding="utf-8"))
        a_data = json.loads(ap.read_text(encoding="utf-8"))
        diffs: list[str] = []
        _compare_values(b_data, a_data, label, diffs)
        ok = len(diffs) == 0
        if not ok:
            all_ok = False
        detail = "exact match" if ok else f"{len(diffs)} diff(s): {diffs[0]}"
        rows.append((label, detail, "PASS" if ok else "FAIL"))

    print("\n| Check | Detail | Status |")
    print("|---|---|---|")
    for name, detail, status in rows:
        print(f"| {name} | {detail} | {status} |")

    return 0 if all_ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Regression snapshot and comparison.")
    parser.add_argument("--snapshot", default=None)
    parser.add_argument("--compare", action="store_true")
    parser.add_argument("--before", default="before")
    parser.add_argument("--after", default="after")
    args = parser.parse_args(argv)

    if args.snapshot:
        take_snapshot(args.snapshot)
    if args.compare:
        return compare_snapshots(args.before, args.after)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
