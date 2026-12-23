"""Pure freshness classification and change-only alerting logic."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class FreshnessThresholds:
    """Thresholds for classifying source/link freshness."""

    fresh_max_minutes: float = 30.0
    delayed_max_hours: float = 6.0


def load_live_config(path: Path) -> tuple[FreshnessThresholds, int]:
    """Load FreshnessThresholds and recent_crashes_window_hours from configs/live.yaml."""
    if not path.exists():
        return FreshnessThresholds(), 48
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    live = raw.get("live", raw)
    fr = live.get("freshness", {})
    thresholds = FreshnessThresholds(
        fresh_max_minutes=float(fr.get("fresh_max_minutes", 30.0)),
        delayed_max_hours=float(fr.get("delayed_max_hours", 6.0)),
    )
    window_h = int(live.get("recent_crashes_window_hours", 48))
    return thresholds, window_h


def classify_freshness(
    lag_minutes: float | None,
    thresholds: FreshnessThresholds = FreshnessThresholds(),
) -> str:
    """Classify lag in minutes into fresh / delayed / stale."""
    if lag_minutes is None:
        return "stale"
    if lag_minutes <= thresholds.fresh_max_minutes:
        return "fresh"
    if lag_minutes <= thresholds.delayed_max_hours * 60.0:
        return "delayed"
    return "stale"


def evaluate_freshness_alert(
    source: str,
    new_status: str,
    prev_status: str | None,
    lag_hours: float | None,
    checked_at_utc: str,
) -> dict[str, Any] | None:
    """Emit an alert dict ONLY on a status change (or initial non-fresh status)."""
    if prev_status is None:
        if new_status == "fresh":
            return None
        return {
            "type": "freshness",
            "source": source,
            "previous_status": None,
            "status": new_status,
            "transition": f"init -> {new_status}",
            "is_recovery": False,
            "lag_hours": lag_hours,
            "timestamp": checked_at_utc,
        }

    if new_status == prev_status:
        return None

    return {
        "type": "freshness",
        "source": source,
        "previous_status": prev_status,
        "status": new_status,
        "transition": f"{prev_status} -> {new_status}",
        "is_recovery": new_status == "fresh",
        "lag_hours": lag_hours,
        "timestamp": checked_at_utc,
    }
