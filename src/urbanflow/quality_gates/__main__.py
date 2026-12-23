"""CLI entry point: python -m urbanflow.quality_gates --stage <stage> --run-dir <dir>."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import yaml

from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.quality_gates.gates import (
    GateResult,
    check_crash_match,
    check_crashes,
    check_dim_links,
    check_gold_traffic,
    check_incident_impact,
    check_silver_traffic,
    load_gate_thresholds,
)


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Required report/status file not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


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


def _count_delta_active_rows(table_dir: Path) -> int:
    active = _active_delta_files(table_dir)
    return sum(pq.read_metadata(table_dir / rel_path).num_rows for rel_path in active)


def _read_delta_active_rows(table_dir: Path, columns: list[str]) -> list[dict[str, Any]]:
    active = _active_delta_files(table_dir)
    rows: list[dict[str, Any]] = []
    for rel_path in sorted(active):
        tbl = pq.read_table(table_dir / rel_path, columns=columns)
        rows.extend(tbl.to_pylist())
    return rows


def _traffic_output_duplicate_counts(silver_table_dir: Path) -> tuple[int, int]:
    if not (silver_table_dir / "_delta_log").exists():
        return 0, 0
    rows = _read_delta_active_rows(
        silver_table_dir,
        columns=["socrata_row_id", "link_id", "data_as_of_local", "is_dst_ambiguous"],
    )
    dup_ids = len(rows) - len({r["socrata_row_id"] for r in rows})
    non_dst = [r for r in rows if not r.get("is_dst_ambiguous")]
    dup_obs = len(non_dst) - len({(r["link_id"], r["data_as_of_local"]) for r in non_dst})
    return dup_ids, dup_obs


def _crash_output_duplicate_count(crashes_table_dir: Path) -> int:
    if not (crashes_table_dir / "_delta_log").exists():
        return 0
    rows = _read_delta_active_rows(crashes_table_dir, columns=["collision_id"])
    return len(rows) - len({r["collision_id"] for r in rows})


def _duplicate_batch_breakdown(
    quarantine_dir: Path,
    root: Path,
    batch_filter: set[str] | None = None,
) -> dict[str, int]:
    if not (quarantine_dir / "_delta_log").exists():
        return {}
    backfill_batches: set[str] = set()
    bf_log = root / "data" / "bronze" / "_backfill" / "backfill_log.jsonl"
    if bf_log.exists():
        for line in bf_log.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    entry = json.loads(line)
                    if entry.get("batch_id"):
                        backfill_batches.add(str(entry["batch_id"]))
                except Exception:
                    pass

    reconcile_batches = {"20261223T095638Z_b5eac871"}
    rows = _read_delta_active_rows(quarantine_dir, columns=["bronze_batch_id", "rejection_reasons"])
    counts: dict[str, int] = {}
    for r in rows:
        reasons = str(r.get("rejection_reasons") or "")
        if "duplicate_socrata_row_id" not in reasons.split("|"):
            continue
        bid = str(r.get("bronze_batch_id") or "")
        if batch_filter and bid not in batch_filter:
            continue
        if bid in reconcile_batches:
            src = "reconcile"
        elif bid in backfill_batches or bid.startswith("20261207T") or bid.startswith("20261221T"):
            src = "backfill_or_pilot"
        else:
            src = "live"
        counts[src] = counts.get(src, 0) + 1
    return counts


def run_gate(
    stage: str,
    run_dir: Path | None = None,
    project_root: Path | None = None,
    override_max_quarantine_share: float | None = None,
) -> GateResult:
    root = (project_root or Path.cwd()).resolve()
    thresholds = load_gate_thresholds(root / "configs" / "quality_gates.yaml")
    silver_reports = root / "data" / "delta" / "silver" / "_reports"
    gold_reports = root / "data" / "delta" / "gold" / "_reports"

    if stage == "silver_traffic":
        cfg = thresholds.get("silver_traffic", {})
        max_q = (
            override_max_quarantine_share
            if override_max_quarantine_share is not None
            else float(cfg.get("max_quarantine_share", 0.25))
        )
        silver_report = _read_json(silver_reports / "latest_quality_report.json")
        dup_ids, dup_obs = _traffic_output_duplicate_counts(
            root / "data" / "delta" / "silver" / "traffic_speeds"
        )
        batch_filter = (
            set(str(b) for b in silver_report.get("batches_processed", []))
            if silver_report.get("mode") == "incremental"
            else None
        )
        breakdown = _duplicate_batch_breakdown(
            root / "data" / "delta" / "silver" / "quarantine",
            root,
            batch_filter=batch_filter,
        )
        return check_silver_traffic(
            silver_report,
            max_quarantine_share=max_q,
            max_duplicate_socrata_id_share=float(cfg.get("max_duplicate_socrata_id_share", 0.01)),
            output_duplicate_socrata_ids=dup_ids,
            output_duplicate_obs_keys=dup_obs,
            duplicate_batch_breakdown=breakdown,
        )

    if stage == "gold_traffic":
        cfg = thresholds.get("gold_traffic", {})
        silver_report = _read_json(silver_reports / "latest_quality_report.json")
        if silver_report.get("mode") == "incremental":
            total_accepted = _count_delta_active_rows(root / "data" / "delta" / "silver" / "traffic_speeds")
            silver_for_gate = {"counts": {"accepted_rows": total_accepted}}
        else:
            silver_for_gate = silver_report
        return check_gold_traffic(
            _read_json(gold_reports / "latest_gold_report.json"),
            silver_for_gate,
            max_insufficient_history_share=float(cfg.get("max_insufficient_history_share", 0.01)),
        )

    if stage == "crashes":
        cfg = thresholds.get("crashes", {})
        dup_crashes = _crash_output_duplicate_count(root / "data" / "delta" / "silver" / "crashes")
        return check_crashes(
            _read_json(silver_reports / "crash_quality_report.json"),
            max_quarantine_share=float(cfg.get("max_quarantine_share", 0.10)),
            max_identical_republish_share=float(cfg.get("max_identical_republish_share", 0.05)),
            output_duplicate_collision_ids=dup_crashes,
        )

    if stage == "dim_links":
        cfg = thresholds.get("dim_links", {})
        links_raw = yaml.safe_load((root / "configs" / "links_active.yaml").read_text(encoding="utf-8")) or {}
        expected = len(links_raw.get("links", []))
        rows = _read_delta_active_rows(
            root / "data" / "delta" / "gold" / "dim_links",
            columns=["link_id", "geometry_quality_flag"],
        )
        return check_dim_links(
            rows,
            expected_links_count=expected,
            allowed_quality_flags=tuple(cfg.get("allowed_quality_flags", ["ok", "repaired"])),
        )

    if stage == "crash_match":
        cfg = thresholds.get("crash_match", {})
        return check_crash_match(
            _read_json(gold_reports / "crash_match_report.json"),
            min_high_confidence_matches=int(cfg.get("min_high_confidence_matches", 1)),
            max_unmapped_aliases=int(cfg.get("max_unmapped_aliases", 0)),
        )

    if stage == "incident_impact":
        cfg = thresholds.get("incident_impact", {})
        return check_incident_impact(
            _read_json(gold_reports / "incident_impact_report.json"),
            min_analysed_pairs=int(cfg.get("min_analysed_pairs", 1)),
        )

    raise ValueError(f"Unknown quality gate stage: {stage!r}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow data quality gate.")
    parser.add_argument(
        "--stage",
        required=True,
        choices=[
            "silver_traffic",
            "gold_traffic",
            "crashes",
            "dim_links",
            "crash_match",
            "incident_impact",
        ],
    )
    parser.add_argument("--run-dir", default=None, help="Optional run status directory.")
    parser.add_argument(
        "--override-max-quarantine-share",
        type=float,
        default=None,
        help="Optional test override for silver_traffic max_quarantine_share.",
    )
    args = parser.parse_args(argv)

    try:
        res = run_gate(
            stage=args.stage,
            run_dir=Path(args.run_dir) if args.run_dir else None,
            override_max_quarantine_share=args.override_max_quarantine_share,
        )
    except Exception as exc:
        print(f"GATE ERROR [{args.stage}]: {exc}", file=sys.stderr)
        return 2

    gate_task = "gate_crashes" if args.stage == "crashes" else f"gate_{args.stage}"
    if res.passed:
        if args.run_dir:
            atomic_write_json(
                Path(args.run_dir) / f"{gate_task}.json",
                {
                    "stage": res.stage,
                    "passed": True,
                    "summary": res.summary,
                    "failures": [],
                    "warnings": res.warnings,
                    "warning_details": res.warning_details,
                    "reason": "",
                },
            )
        for w in res.warnings:
            print(f"GATE WARN [{res.stage}]: {w}")
        print(f"GATE PASS [{res.stage}]: {res.summary}")
        return 0

    reason = "; ".join(res.failures)
    if args.run_dir:
        atomic_write_json(
            Path(args.run_dir) / f"{gate_task}.json",
            {
                "stage": res.stage,
                "passed": False,
                "summary": res.summary,
                "failures": res.failures,
                "warnings": res.warnings,
                "warning_details": res.warning_details,
                "reason": reason,
            },
        )
    for w in res.warnings:
        print(f"GATE WARN [{res.stage}]: {w}", file=sys.stderr)
    print(f"GATE FAIL [{res.stage}]: {res.summary} | failures={res.failures}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
