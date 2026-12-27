"""Parity tests verifying identical dashboard numbers between local Delta mode and demo Parquet mode."""

from __future__ import annotations

import os
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Iterator

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from urbanflow_dash.data import (
    build_coverage_matrix,
    compute_road_headline_and_best_hours,
    delta_path,
    get_data_mode,
    load_replay_slot_df,
    read_delta_table,
    summarize_coverage_onset,
)

_PAGES = [
    "dashboard/pages/0_Overview.py",
    "dashboard/pages/1_Live_Map.py",
    "dashboard/pages/2_Road_Explorer.py",
    "dashboard/pages/3_Crash_Impact.py",
    "dashboard/pages/4_Pipeline_Health.py",
    "dashboard/pages/5_About_and_Method.py",
]


@contextmanager
def _data_mode(mode: str) -> Iterator[None]:
    prev = os.environ.get("URBANFLOW_DATA_MODE")
    os.environ["URBANFLOW_DATA_MODE"] = mode
    try:
        yield
    finally:
        if prev is None:
            os.environ.pop("URBANFLOW_DATA_MODE", None)
        else:
            os.environ["URBANFLOW_DATA_MODE"] = prev


def _render_snapshot(root: Path, mode: str) -> dict[str, dict[str, object]]:
    out: dict[str, dict[str, object]] = {}
    with _data_mode(mode):
        assert get_data_mode(root) == mode
        for p in _PAGES:
            at = AppTest.from_file(str(root / p), default_timeout=30)
            at.run()
            assert not at.exception, f"{p} ({mode}) failed: {at.exception}"
            out[p] = {
                "metrics": [(m.label, m.value) for m in at.metric],
                "captions": [c.value for c in at.caption],
                "infos": [i.value for i in at.info],
                "markdown": [m.value for m in at.markdown],
                "sidebar_captions": [c.value for c in at.sidebar.caption],
            }
    return out


def test_demo_mode_headline_numbers_and_note() -> None:
    """CI-safe test: verify all 6 pages render in demo mode with exact headline numbers."""
    root = Path(__file__).resolve().parent.parent.parent
    if not (root / "demo_data" / "tables" / "observation_congestion.parquet").exists():
        pytest.skip("demo_data/ not present")

    snap = _render_snapshot(root, "demo")

    ov = snap["dashboard/pages/0_Overview.py"]
    ov_metrics = dict(ov["metrics"])
    assert ov_metrics["Speed readings"] == "1.80M"
    assert ov_metrics["Expressway segments"] == "84"
    assert ov_metrics["Crashes analysed"] == "1,316"
    ov_text = " ".join(ov["markdown"] + ov["captions"])
    assert "19.82%" in ov_text
    assert "12.23%" in ov_text
    assert "+7.60" in ov_text
    assert "2,235" in ov_text
    assert "21,242" in ov_text
    assert "2.04M" in ov_text
    assert any("Demo snapshot of NYC Open Data, as of 11 Dec 2026" in c for c in ov["sidebar_captions"])

    ph = snap["dashboard/pages/4_Pipeline_Health.py"]
    ph_metrics = dict(ph["metrics"])
    assert ph_metrics["Readings accepted (through 11 Dec)"] == "84.4%"
    assert any("74 segments started on 1 Sep and 8 on 2 Sep; 2 West Shore segments started on 3 Nov" in inf for inf in ph["infos"])

    with _data_mode("demo"):
        replay = load_replay_slot_df(root, datetime(2026, 11, 13, 8, 0))
        vc = replay["traffic_condition"].str.lower().value_counts().to_dict()
        assert sum(int(vc.get(c, 0)) for c in ("normal", "moderate", "heavy", "severe")) == len(replay)
        assert len(replay) >= 80


@pytest.mark.local_data
def test_local_vs_demo_full_parity() -> None:
    """Compare every page's metrics, info banners, replay counts, and road hours between local and demo."""
    root = Path(__file__).resolve().parent.parent.parent
    if not (root / "data" / "delta" / "gold" / "observation_congestion" / "_delta_log").exists():
        pytest.skip("Local data/delta not mounted")

    local_snap = _render_snapshot(root, "local")
    demo_snap = _render_snapshot(root, "demo")

    for p in _PAGES:
        assert local_snap[p]["metrics"] == demo_snap[p]["metrics"], f"Metric mismatch on {p}"
        assert local_snap[p]["infos"] == demo_snap[p]["infos"], f"Info mismatch on {p}"

    # Verify identical replay slot counts (13 Nov 08:00) and Bruckner/Belt Friday best-worst hours
    with _data_mode("local"):
        rep_l = load_replay_slot_df(root, datetime(2026, 11, 13, 8, 0))["traffic_condition"].value_counts().to_dict()
        cov_l = summarize_coverage_onset(build_coverage_matrix(root))
        br_l = compute_road_headline_and_best_hours(
            read_delta_table(
                delta_path(root, "gold", "observation_congestion"),
                columns=["day_of_week", "hour_of_day", "traffic_condition"],
                filters=[("link_id", "=", "4616247")],
            ),
            4,
        )[0]
        belt_l = compute_road_headline_and_best_hours(
            read_delta_table(
                delta_path(root, "gold", "observation_congestion"),
                columns=["day_of_week", "hour_of_day", "traffic_condition"],
                filters=[("link_id", "=", "4616355")],
            ),
            4,
        )[0]

    with _data_mode("demo"):
        rep_d = load_replay_slot_df(root, datetime(2026, 11, 13, 8, 0))["traffic_condition"].value_counts().to_dict()
        cov_d = summarize_coverage_onset(build_coverage_matrix(root))
        br_d = compute_road_headline_and_best_hours(
            read_delta_table(
                delta_path(root, "gold", "observation_congestion"),
                columns=["day_of_week", "hour_of_day", "traffic_condition"],
                filters=[("link_id", "=", "4616247")],
            ),
            4,
        )[0]
        belt_d = compute_road_headline_and_best_hours(
            read_delta_table(
                delta_path(root, "gold", "observation_congestion"),
                columns=["day_of_week", "hour_of_day", "traffic_condition"],
                filters=[("link_id", "=", "4616355")],
            ),
            4,
        )[0]

    assert rep_l == rep_d
    assert cov_l == cov_d
    assert br_l == br_d
    assert belt_l == belt_d
