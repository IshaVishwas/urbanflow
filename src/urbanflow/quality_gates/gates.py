"""Pure data-quality gate functions for each UrbanFlow stage."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class GateResult:
    stage: str
    passed: bool
    failures: list[str]
    summary: str
    warnings: list[str] = field(default_factory=list)
    warning_details: dict[str, Any] = field(default_factory=dict)


def load_gate_thresholds(config_path: Path) -> dict[str, Any]:
    """Load quality gate thresholds from configs/quality_gates.yaml."""
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    return dict(raw.get("quality_gates", raw))


def check_silver_traffic(
    silver_report: dict[str, Any],
    max_quarantine_share: float = 0.25,
    max_duplicate_socrata_id_share: float = 0.01,
    output_duplicate_socrata_ids: int = 0,
    output_duplicate_obs_keys: int = 0,
    duplicate_batch_breakdown: dict[str, int] | None = None,
) -> GateResult:
    failures: list[str] = []
    warnings: list[str] = []
    warning_details: dict[str, Any] = {}

    counts = silver_report.get("counts", {})
    recon = silver_report.get("reconciliation", {})
    reasons = silver_report.get("rejection_reason_counts", {})

    if not recon.get("input_equals_accepted_plus_quarantined", False):
        failures.append("reconciliation failed: input != accepted + quarantined")

    input_rows = int(counts.get("input_rows", 0))
    accepted_rows = int(counts.get("accepted_rows", 0))
    quarantined_rows = int(counts.get("quarantined_rows", 0))
    dup_id_rows = int(reasons.get("duplicate_socrata_row_id", 0))
    non_dup_input = max(0, input_rows - dup_id_rows)
    non_dup_quarantined = max(0, quarantined_rows - dup_id_rows)

    if non_dup_input > 0 and accepted_rows <= 0:
        failures.append(f"accepted_rows must be > 0 when non-duplicate input > 0 (got {accepted_rows})")

    if output_duplicate_socrata_ids > 0:
        failures.append(
            f"silver traffic_speeds output contains {output_duplicate_socrata_ids} duplicate socrata_row_id rows"
        )
    if output_duplicate_obs_keys > 0:
        failures.append(
            f"silver traffic_speeds output contains {output_duplicate_obs_keys} duplicate (link_id, data_as_of_local) rows"
        )

    q_share = (non_dup_quarantined / non_dup_input) if non_dup_input > 0 else 0.0
    if non_dup_input > 0 and q_share > max_quarantine_share:
        failures.append(
            f"quarantine_share {q_share:.4f} exceeds max {max_quarantine_share:.4f}"
        )

    # Soft rule: high input duplicate_socrata_row_id share warns only, never fails.
    dup_share = (dup_id_rows / input_rows) if input_rows > 0 else 0.0
    if dup_share > max_duplicate_socrata_id_share:
        msg = (
            f"input duplicate_socrata_row_id share {dup_share:.4f} "
            f"({dup_id_rows}/{input_rows}) exceeds soft threshold {max_duplicate_socrata_id_share:.4f}"
        )
        if duplicate_batch_breakdown:
            msg += f" | breakdown={duplicate_batch_breakdown}"
            warning_details["duplicate_socrata_row_id_by_source"] = duplicate_batch_breakdown
        warning_details["duplicate_socrata_row_id_share"] = round(dup_share, 6)
        warnings.append(msg)

    summary = (
        f"silver_traffic: input={input_rows}, accepted={accepted_rows}, "
        f"quarantine_share={q_share:.4f}, input_dup_id_share={dup_share:.4f}, "
        f"out_dup_ids={output_duplicate_socrata_ids}, out_dup_obs={output_duplicate_obs_keys}"
    )
    return GateResult(
        stage="silver_traffic",
        passed=not failures,
        failures=failures,
        summary=summary,
        warnings=warnings,
        warning_details=warning_details,
    )


def check_gold_traffic(
    gold_report: dict[str, Any],
    silver_report: dict[str, Any],
    max_insufficient_history_share: float = 0.01,
) -> GateResult:
    failures: list[str] = []
    gold_counts = gold_report.get("counts", {})
    silver_counts = silver_report.get("counts", {})
    tiers = gold_report.get("baseline_tier_breakdown", {})

    obs_rows = int(gold_counts.get("observation_congestion_rows", 0))
    silver_accepted = int(silver_counts.get("accepted_rows", 0))
    if obs_rows != silver_accepted:
        failures.append(
            f"observation_congestion_rows ({obs_rows}) != silver accepted_rows ({silver_accepted})"
        )

    insuff = int(tiers.get("insufficient_history", 0))
    insuff_share = (insuff / obs_rows) if obs_rows > 0 else 1.0
    if insuff_share > max_insufficient_history_share:
        failures.append(
            f"insufficient_history share {insuff_share:.4f} exceeds max {max_insufficient_history_share:.4f}"
        )

    summary = (
        f"gold_traffic: obs_rows={obs_rows}, silver_accepted={silver_accepted}, "
        f"insufficient_history_share={insuff_share:.4f}"
    )
    return GateResult(stage="gold_traffic", passed=not failures, failures=failures, summary=summary)


def check_crashes(
    crash_report: dict[str, Any],
    max_quarantine_share: float = 0.10,
    max_identical_republish_share: float = 0.05,
    output_duplicate_collision_ids: int = 0,
) -> GateResult:
    failures: list[str] = []
    warnings: list[str] = []
    warning_details: dict[str, Any] = {}

    counts = crash_report.get("counts", {})
    recon = crash_report.get("reconciliation", {})
    reasons = crash_report.get("rejection_reason_counts", {})

    if not recon.get("input_equals_accepted_plus_quarantined", False):
        failures.append("crash reconciliation failed: input != accepted + quarantined")

    if output_duplicate_collision_ids > 0:
        failures.append(
            f"crash silver output contains {output_duplicate_collision_ids} duplicate collision_id rows"
        )

    input_rows = int(counts.get("input_rows", 0))
    quarantined_rows = int(counts.get("quarantined_rows", 0))
    identical_dups = int(counts.get("identical_duplicates", reasons.get("duplicate_collision_id", 0)))
    non_dup_input = max(0, input_rows - identical_dups)
    non_dup_quarantined = max(0, quarantined_rows - identical_dups)

    q_share = (non_dup_quarantined / non_dup_input) if non_dup_input > 0 else 0.0
    if non_dup_input > 0 and q_share > max_quarantine_share:
        failures.append(
            f"crash quarantine_share {q_share:.4f} exceeds max {max_quarantine_share:.4f}"
        )

    dup_share = (identical_dups / input_rows) if input_rows > 0 else 0.0
    if dup_share > max_identical_republish_share:
        warnings.append(
            f"identical crash republish share {dup_share:.4f} "
            f"({identical_dups}/{input_rows}) exceeds soft threshold {max_identical_republish_share:.4f}"
        )
        warning_details["identical_republish_share"] = round(dup_share, 6)

    summary = (
        f"crashes: input={input_rows}, quarantined={quarantined_rows}, "
        f"share={q_share:.4f}, identical_dup_share={dup_share:.4f}, "
        f"out_dup_ids={output_duplicate_collision_ids}"
    )
    return GateResult(
        stage="crashes",
        passed=not failures,
        failures=failures,
        summary=summary,
        warnings=warnings,
        warning_details=warning_details,
    )


def check_dim_links(
    dim_links_rows: list[dict[str, Any]],
    expected_links_count: int,
    allowed_quality_flags: tuple[str, ...] = ("ok", "repaired"),
) -> GateResult:
    failures: list[str] = []
    actual_count = len(dim_links_rows)
    if actual_count != expected_links_count:
        failures.append(
            f"dim_links count ({actual_count}) != expected active links ({expected_links_count})"
        )

    bad_links = [
        f"{r.get('link_id')}:{r.get('geometry_quality_flag')}"
        for r in dim_links_rows
        if r.get("geometry_quality_flag") not in allowed_quality_flags
    ]
    if bad_links:
        failures.append(f"links with disallowed quality flags: {', '.join(bad_links[:5])}")

    summary = f"dim_links: count={actual_count}/{expected_links_count}, bad={len(bad_links)}"
    return GateResult(stage="dim_links", passed=not failures, failures=failures, summary=summary)


def check_crash_match(
    match_report: dict[str, Any],
    min_high_confidence_matches: int = 1,
    max_unmapped_aliases: int = 0,
) -> GateResult:
    failures: list[str] = []
    by_conf = match_report.get("matches_by_confidence", {})
    high_cnt = int(by_conf.get("high", 0))
    unmapped = match_report.get("unmapped_aliases", [])

    if high_cnt < min_high_confidence_matches:
        failures.append(
            f"high-confidence matches ({high_cnt}) < min ({min_high_confidence_matches})"
        )
    if len(unmapped) > max_unmapped_aliases:
        failures.append(f"unmapped_aliases count ({len(unmapped)}) > max ({max_unmapped_aliases})")

    summary = f"crash_match: high={high_cnt}, unmapped_aliases={len(unmapped)}"
    return GateResult(stage="crash_match", passed=not failures, failures=failures, summary=summary)


def check_incident_impact(
    impact_report: dict[str, Any],
    min_analysed_pairs: int = 1,
) -> GateResult:
    failures: list[str] = []
    funnel = impact_report.get("funnel", {})
    primary = impact_report.get("primary", {})

    analysed = int(funnel.get("analysed_pairs", 0))
    if analysed < min_analysed_pairs:
        failures.append(f"analysed_pairs ({analysed}) < min ({min_analysed_pairs})")

    ci = primary.get("lift_ci_95_pp")
    if not isinstance(ci, list) or len(ci) != 2 or any(v is None for v in ci):
        failures.append(f"primary lift_ci_95_pp missing or invalid: {ci!r}")

    summary = f"incident_impact: analysed_pairs={analysed}, lift_ci_95_pp={ci}"
    return GateResult(stage="incident_impact", passed=not failures, failures=failures, summary=summary)
