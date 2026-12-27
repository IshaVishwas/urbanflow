"""Unit tests for pure data-quality gate functions."""

from __future__ import annotations

from urbanflow.quality_gates.gates import (
    check_crash_match,
    check_crashes,
    check_dim_links,
    check_gold_traffic,
    check_incident_impact,
    check_silver_traffic,
)


def test_silver_traffic_gate_pass_and_fail() -> None:
    good = {
        "counts": {"input_rows": 1000, "accepted_rows": 840, "quarantined_rows": 160},
        "reconciliation": {"input_equals_accepted_plus_quarantined": True},
        "rejection_reason_counts": {"duplicate_socrata_row_id": 5},
    }
    assert check_silver_traffic(good).passed is True

    bad_recon = {**good, "reconciliation": {"input_equals_accepted_plus_quarantined": False}}
    assert check_silver_traffic(bad_recon).passed is False

    bad_q = {
        **good,
        "counts": {"input_rows": 1000, "accepted_rows": 700, "quarantined_rows": 300},
    }
    assert check_silver_traffic(bad_q).passed is False

    high_dup = {**good, "rejection_reason_counts": {"duplicate_socrata_row_id": 25}}
    res_warn = check_silver_traffic(
        high_dup, duplicate_batch_breakdown={"live": 20, "reconcile": 5}
    )
    assert res_warn.passed is True
    assert len(res_warn.warnings) == 1
    assert "exceeds soft threshold" in res_warn.warnings[0]
    assert res_warn.warning_details["duplicate_socrata_row_id_by_source"] == {"live": 20, "reconcile": 5}

    out_dup_id = check_silver_traffic(good, output_duplicate_socrata_ids=2)
    assert out_dup_id.passed is False
    assert "duplicate socrata_row_id" in out_dup_id.failures[0]

    out_dup_obs = check_silver_traffic(good, output_duplicate_obs_keys=1)
    assert out_dup_obs.passed is False
    assert "duplicate (link_id, data_as_of_local)" in out_dup_obs.failures[0]


def test_gold_traffic_gate_pass_and_fail() -> None:
    silver = {"counts": {"accepted_rows": 1000}}
    good_gold = {
        "counts": {"observation_congestion_rows": 1000},
        "baseline_tier_breakdown": {"link_dow_hour": 995, "insufficient_history": 5},
    }
    assert check_gold_traffic(good_gold, silver).passed is True

    mismatch = {**good_gold, "counts": {"observation_congestion_rows": 999}}
    assert check_gold_traffic(mismatch, silver).passed is False

    high_insuff = {
        **good_gold,
        "baseline_tier_breakdown": {"link_dow_hour": 950, "insufficient_history": 50},
    }
    assert check_gold_traffic(high_insuff, silver).passed is False


def test_crashes_gate_pass_and_fail() -> None:
    good = {
        "counts": {"input_rows": 1000, "quarantined_rows": 30},
        "reconciliation": {"input_equals_accepted_plus_quarantined": True},
    }
    assert check_crashes(good).passed is True

    bad_q = {
        "counts": {"input_rows": 1000, "quarantined_rows": 150},
        "reconciliation": {"input_equals_accepted_plus_quarantined": True},
    }
    assert check_crashes(bad_q).passed is False

    out_dup = check_crashes(good, output_duplicate_collision_ids=3)
    assert out_dup.passed is False
    assert "duplicate collision_id" in out_dup.failures[0]

    high_repub = {
        "counts": {"input_rows": 1000, "quarantined_rows": 80, "identical_duplicates": 70},
        "reconciliation": {"input_equals_accepted_plus_quarantined": True},
    }
    res_c_warn = check_crashes(high_repub)
    assert res_c_warn.passed is True
    assert len(res_c_warn.warnings) == 1


def test_dim_links_gate_pass_and_fail() -> None:
    rows = [
        {"link_id": "1", "geometry_quality_flag": "ok"},
        {"link_id": "2", "geometry_quality_flag": "repaired"},
    ]
    assert check_dim_links(rows, expected_links_count=2).passed is True
    assert check_dim_links(rows, expected_links_count=3).passed is False

    bad_flag = [
        {"link_id": "1", "geometry_quality_flag": "ok"},
        {"link_id": "2", "geometry_quality_flag": "few_points"},
    ]
    assert check_dim_links(bad_flag, expected_links_count=2).passed is False


def test_crash_match_gate_pass_and_fail() -> None:
    good = {"matches_by_confidence": {"high": 10, "medium": 5}, "unmapped_aliases": []}
    assert check_crash_match(good).passed is True

    no_high = {"matches_by_confidence": {"high": 0, "medium": 5}, "unmapped_aliases": []}
    assert check_crash_match(no_high).passed is False

    unmapped = {"matches_by_confidence": {"high": 10}, "unmapped_aliases": ["XYZ"]}
    assert check_crash_match(unmapped).passed is False


def test_incident_impact_gate_pass_and_fail() -> None:
    good = {"funnel": {"analysed_pairs": 100}, "primary": {"lift_ci_95_pp": [5.0, 9.0]}}
    assert check_incident_impact(good).passed is True

    zero_pairs = {"funnel": {"analysed_pairs": 0}, "primary": {"lift_ci_95_pp": [5.0, 9.0]}}
    assert check_incident_impact(zero_pairs).passed is False

    no_ci = {"funnel": {"analysed_pairs": 100}, "primary": {"lift_ci_95_pp": None}}
    assert check_incident_impact(no_ci).passed is False


def test_gate_cli_writes_failure_reason_to_run_dir(tmp_path) -> None:
    import json

    from urbanflow.quality_gates.__main__ import main as gate_main

    (tmp_path / "configs").mkdir()
    (tmp_path / "configs" / "quality_gates.yaml").write_text(
        "quality_gates:\n  silver_traffic:\n    max_quarantine_share: 0.25\n",
        encoding="utf-8",
    )
    reports = tmp_path / "data" / "delta" / "silver" / "_reports"
    reports.mkdir(parents=True)
    (reports / "latest_quality_report.json").write_text(
        json.dumps(
            {
                "counts": {"input_rows": 100, "accepted_rows": 80, "quarantined_rows": 20},
                "reconciliation": {"input_equals_accepted_plus_quarantined": True},
                "rejection_reason_counts": {},
            }
        ),
        encoding="utf-8",
    )
    run_dir = tmp_path / "run_1"
    import os
    old_cwd = os.getcwd()
    try:
        os.chdir(tmp_path)
        rc = gate_main(
            ["--stage", "silver_traffic", "--run-dir", str(run_dir), "--override-max-quarantine-share", "0.01"]
        )
    finally:
        os.chdir(old_cwd)

    assert rc == 1
    out = json.loads((run_dir / "gate_silver_traffic.json").read_text(encoding="utf-8"))
    assert out["passed"] is False
    assert "quarantine_share 0.2000 exceeds max 0.0100" in out["reason"]
