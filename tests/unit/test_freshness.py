"""Unit tests for pure freshness classification and change-only alerting."""

from __future__ import annotations

from urbanflow.monitoring.freshness import (
    FreshnessThresholds,
    classify_freshness,
    evaluate_freshness_alert,
)


def test_classify_freshness_boundaries() -> None:
    t = FreshnessThresholds(fresh_max_minutes=30.0, delayed_max_hours=6.0)
    assert classify_freshness(0.0, t) == "fresh"
    assert classify_freshness(30.0, t) == "fresh"
    assert classify_freshness(30.1, t) == "delayed"
    assert classify_freshness(360.0, t) == "delayed"
    assert classify_freshness(360.1, t) == "stale"
    assert classify_freshness(None, t) == "stale"


def test_evaluate_freshness_alert_only_on_change_and_recovery() -> None:
    # Initial fresh -> no alert
    assert evaluate_freshness_alert("traffic", "fresh", None, 0.1, "2026-12-23T00:00:00Z") is None

    # Initial stale -> alert once
    a1 = evaluate_freshness_alert("traffic", "stale", None, 260.0, "2026-12-23T00:00:00Z")
    assert a1 is not None
    assert a1["type"] == "freshness"
    assert a1["transition"] == "init -> stale"
    assert a1["is_recovery"] is False

    # Repeat stale -> NO alert
    assert evaluate_freshness_alert("traffic", "stale", "stale", 260.5, "2026-12-23T00:30:00Z") is None

    # Degradation fresh -> delayed -> alert
    a2 = evaluate_freshness_alert("crashes", "delayed", "fresh", 2.0, "2026-12-23T01:00:00Z")
    assert a2 is not None
    assert a2["transition"] == "fresh -> delayed"
    assert a2["is_recovery"] is False

    # Recovery stale -> fresh -> recovery notice
    a3 = evaluate_freshness_alert("traffic", "fresh", "stale", 0.2, "2026-12-23T01:30:00Z")
    assert a3 is not None
    assert a3["transition"] == "stale -> fresh"
    assert a3["is_recovery"] is True
