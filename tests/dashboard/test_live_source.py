"""Tests for live Socrata fetching, Silver validation reuse, causal scoring parity, and snapshot fallback."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import requests

from urbanflow_dash.data import (
    delta_path,
    load_dim_links_pinned,
    load_live_baselines,
    read_delta_table,
)
from urbanflow_dash.live_source import (
    evaluate_live_status,
    fetch_live_crashes_raw,
    fetch_live_traffic_raw,
    filter_crashes_near_monitored_roads,
    score_live_observations,
    validate_live_traffic,
)

NY_TZ = ZoneInfo("America/New_York")


@pytest.mark.local_data
def test_live_scoring_matches_current_congestion_exact() -> None:
    root = Path(__file__).resolve().parent.parent.parent
    if not (root / "data" / "delta" / "gold" / "live" / "current_congestion" / "_delta_log").exists():
        pytest.skip("Local current_congestion Delta table not mounted")

    cc = read_delta_table(delta_path(root, "gold", "live", "current_congestion")).sort_values("link_id").reset_index(drop=True)
    dim_df, _ = load_dim_links_pinned(root)
    baselines_df = load_live_baselines(root)

    valid_in = cc[["link_id", "link_name", "borough", "data_as_of_local", "speed_mph"]].copy()
    valid_in["socrata_row_id"] = cc["link_id"].astype(str)

    scored = score_live_observations(valid_in, baselines_df, dim_df).sort_values("link_id").reset_index(drop=True)

    assert len(scored) == len(cc)
    for col in ("baseline_tier", "traffic_condition"):
        assert scored[col].tolist() == cc[col].tolist(), f"Mismatch in {col}"
    for col in ("baseline_speed_mph", "speed_reduction_pct", "congestion_intensity"):
        pd.testing.assert_series_equal(scored[col], cc[col], check_names=False, rtol=1e-4, atol=1e-2)


def test_live_fetch_fresh_delayed_stale_and_timeout(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parent.parent.parent
    baselines_df = load_live_baselines(root)
    if baselines_df.empty:
        pytest.skip("demo_data/tables/live_baselines.parquet not present")
    dim_df, _ = load_dim_links_pinned(root)
    snap_curr = pd.DataFrame([{"link_id": "4616247", "traffic_condition": "normal", "age_minutes": 9999.0}])
    snap_crash = pd.DataFrame()

    now_utc = datetime(2026, 12, 27, 17, 0, tzinfo=timezone.utc)
    now_ny = now_utc.astimezone(NY_TZ).replace(tzinfo=None)

    def _raw_row(minutes_ago: int, status: str = "0") -> dict[str, str]:
        ts = (now_ny - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%S.000")
        return {
            "id": "999001",
            "link_id": "4616247",
            "data_as_of": ts,
            "speed": "35.0",
            "travel_time": "140",
            "status": status,
            "link_points": "40.828,-73.849 40.831,-73.845",
            "borough": "Bronx",
            "link_name": "BE N Castle Hill Avenue - Griswold Ave",
        }

    # 1. Fresh (< 1h)
    valid_fresh = validate_live_traffic([_raw_row(15, "0"), _raw_row(15, "-101")], root, now_utc=now_utc)
    assert len(valid_fresh) == 1  # -101 rejected by validate_single_record
    scored_fresh = score_live_observations(valid_fresh, baselines_df, dim_df, now_utc=now_utc)
    res_fresh = evaluate_live_status(scored_fresh, snap_curr, snap_crash, pd.DataFrame())
    assert res_fresh["using_live"] is True
    assert res_fresh["is_stale"] is False
    assert res_fresh["pill_text"].startswith("Live · updated ")
    assert res_fresh["pill_text"].endswith(" ET")

    # 2. Delayed (1h .. 6h)
    valid_del = validate_live_traffic([_raw_row(120, "0")], root, now_utc=now_utc)
    scored_del = score_live_observations(valid_del, baselines_df, dim_df, now_utc=now_utc)
    res_del = evaluate_live_status(scored_del, snap_curr, snap_crash, pd.DataFrame())
    assert res_del["using_live"] is True
    assert res_del["is_stale"] is True
    assert res_del["pill_text"].startswith("Delayed · updated ")

    # 3. Stale (> 6h) -> fallback to snapshot
    valid_stale = validate_live_traffic([_raw_row(400, "0")], root, now_utc=now_utc)
    scored_stale = score_live_observations(valid_stale, baselines_df, dim_df, now_utc=now_utc)
    res_stale = evaluate_live_status(scored_stale, snap_curr, snap_crash, pd.DataFrame())
    assert res_stale["using_live"] is False
    assert res_stale["is_stale"] is True
    assert res_stale["pill_text"] == "Traffic feed paused since 11 Dec"
    assert res_stale["curr_df"] is snap_curr

    # 4. Timeout / network error -> silent empty list & fallback
    with patch("urbanflow_dash.live_source.requests.get", side_effect=requests.Timeout("timed out")):
        rows = fetch_live_traffic_raw(["4616247"], now_utc=now_utc)
    assert rows == []
    res_err = evaluate_live_status(pd.DataFrame(), snap_curr, snap_crash, pd.DataFrame())
    assert res_err["using_live"] is False
    assert res_err["pill_text"] == "Traffic feed paused since 11 Dec"

    # 5. Mocked HTTP 200 JSON response works end-to-end
    mock_resp = MagicMock()
    mock_resp.json.return_value = [_raw_row(10, "0")]
    mock_resp.raise_for_status.return_value = None
    with patch("urbanflow_dash.live_source.requests.get", return_value=mock_resp):
        rows2 = fetch_live_traffic_raw(["4616247"], now_utc=now_utc)
    assert len(rows2) == 1


def test_new_york_timezone_across_summer_and_winter_and_validator_fallback() -> None:
    import json

    root = Path(__file__).resolve().parent.parent.parent
    baselines_df = load_live_baselines(root)
    dim_df, _ = load_dim_links_pinned(root)

    # Summer (EDT = UTC-4): 16:00 UTC -> 12:00 EDT; cutoff -6h -> 06:00 EDT
    summer_utc = datetime(2026, 7, 15, 16, 0, tzinfo=timezone.utc)
    # Winter (EST = UTC-5): 17:00 UTC -> 12:00 EST; cutoff -6h -> 06:00 EST
    winter_utc = datetime(2026, 12, 27, 17, 0, tzinfo=timezone.utc)

    for now_utc, expected_cutoff in [
        (summer_utc, "2026-07-15T06:00:00"),
        (winter_utc, "2026-12-27T06:00:00"),
    ]:
        mock_resp = MagicMock()
        mock_resp.json.return_value = []
        mock_resp.raise_for_status.return_value = None
        with patch("urbanflow_dash.live_source.requests.get", return_value=mock_resp) as m_get:
            fetch_live_traffic_raw(["4616247"], now_utc=now_utc)
        where_clause = m_get.call_args.kwargs["params"]["$where"]
        assert expected_cutoff in where_clause

        obs_ny = (now_utc.astimezone(NY_TZ) - timedelta(minutes=25)).replace(tzinfo=None)
        df_in = pd.DataFrame(
            [
                {
                    "socrata_row_id": "1",
                    "link_id": "4616247",
                    "link_name": "BE N",
                    "borough": "Bronx",
                    "data_as_of_local": obs_ny,
                    "speed_mph": 40.0,
                }
            ]
        )
        scored = score_live_observations(df_in, baselines_df, dim_df, now_utc=now_utc)
        assert scored.iloc[0]["age_minutes"] == pytest.approx(25.0, abs=0.01)
        assert scored.iloc[0]["freshness_status"] == "fresh"

    # Real validate_single_record vs pure-Python fallback parity on tests/fixtures/traffic_sample.json (incl. DST)
    fixture_rows = json.loads((root / "tests" / "fixtures" / "traffic_sample.json").read_text(encoding="utf-8"))
    real_df = validate_live_traffic(fixture_rows, root, force_fallback=False)
    fb_df = validate_live_traffic(fixture_rows, root, force_fallback=True)
    assert len(real_df) == 8
    assert real_df["socrata_row_id"].tolist() == fb_df["socrata_row_id"].tolist()
    assert real_df["data_as_of_local"].tolist() == fb_df["data_as_of_local"].tolist()
    assert real_df["speed_mph"].tolist() == fb_df["speed_mph"].tolist()


def test_crash_pagination_road_filter_and_snapshot_time_alignment() -> None:
    root = Path(__file__).resolve().parent.parent.parent
    dim_df, _ = load_dim_links_pinned(root)

    # 1. Crash pagination fetches >1 page when len == page_size
    page1 = [{"collision_id": str(i)} for i in range(2)]
    page2 = [{"collision_id": "3"}]
    with patch("urbanflow_dash.live_source.requests.get") as m_get:
        r1, r2 = MagicMock(), MagicMock()
        r1.json.return_value = page1
        r2.json.return_value = page2
        m_get.side_effect = [r1, r2]
        rows = fetch_live_crashes_raw(page_size=2, max_pages=5)
    assert len(rows) == 3

    # 2. Road-proximity filter keeps on-corridor crash (40.828, -73.849) and drops far-away crash
    crashes_in = pd.DataFrame(
        [
            {"collision_id": "near", "latitude": 40.828, "longitude": -73.849, "crash_datetime_local": datetime(2026, 12, 24, 12, 0)},
            {"collision_id": "far", "latitude": 40.500, "longitude": -74.250, "crash_datetime_local": datetime(2026, 12, 24, 12, 0)},
        ]
    )
    near_df = filter_crashes_near_monitored_roads(crashes_in, dim_df, match_threshold_m=150.0)
    assert near_df["collision_id"].tolist() == ["near"]

    # 3. Snapshot fallback must return snapshot crashes, NEVER live Dec 22-24 crashes
    snap_curr = pd.DataFrame([{"link_id": "4616247", "data_as_of_local": datetime(2026, 12, 11, 13, 13), "age_minutes": 9999.0}])
    snap_crashes = pd.DataFrame([{"collision_id": "snap-1", "crash_datetime_local": datetime(2026, 12, 11, 10, 0)}])
    res_snap = evaluate_live_status(pd.DataFrame(), snap_curr, snap_crashes, near_df)
    assert res_snap["using_live"] is False
    assert res_snap["crash_df"]["collision_id"].tolist() == ["snap-1"]


def test_live_map_stale_traffic_crash_toggle_off_and_honest_caption(monkeypatch: pytest.MonkeyPatch) -> None:
    from streamlit.testing.v1 import AppTest

    root = Path(__file__).resolve().parent.parent.parent
    if not (root / "demo_data" / "tables" / "recent_crashes.parquet").exists():
        pytest.skip("demo_data/ not present")

    monkeypatch.setenv("URBANFLOW_DATA_MODE", "demo")
    monkeypatch.setenv("URBANFLOW_PROJECT_ROOT", str(root))

    # Mock stale/empty traffic response + fresh crash response
    with patch("urbanflow_dash.live_source.fetch_live_traffic_raw", return_value=[]):
        at = AppTest.from_file(str(root / "dashboard" / "pages" / "1_Live_Map.py"), default_timeout=30).run()
    assert not at.exception
    assert len(at.checkbox) == 1
    cb = at.checkbox[0]
    assert cb.value is False
    assert "22–23 Dec" in cb.label
    caps = " ".join(c.value for c in at.caption)
    assert "11 Dec" in caps
    assert "22–23 Dec" in caps
    assert "Crash dots are not from the same time as the road colours." in caps
