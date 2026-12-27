"""Tests for the Spark-free dashboard data access layer, content invariants, and UI smoke checks."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from urbanflow_dash.data import (
    build_coverage_matrix,
    build_crash_drilldown,
    compute_road_headline_and_best_hours,
    count_delta_rows,
    delta_path,
    delta_table_exists,
    friendly_road_name,
    load_crash_quarantine_unique,
    load_dim_links_pinned,
    load_json_report,
    load_published_unique_crashes,
    load_replay_slot_df,
    load_sep_nov_crashes_count,
    load_sep_nov_traffic_count,
    read_delta_table,
    search_segments,
    summarize_coverage_onset,
)


def test_filtered_reads_pinned_versions_and_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deltalake = pytest.importorskip("deltalake")
    monkeypatch.delenv("URBANFLOW_DATA_MODE", raising=False)
    table_dir = tmp_path / "data" / "delta" / "gold" / "dim_links"
    df_v0 = pd.DataFrame(
        [
            {"link_id": "L1", "link_name": "Link 1", "point_count": 10},
            {"link_id": "L2", "link_name": "Link 2", "point_count": 20},
        ]
    )
    deltalake.write_deltalake(str(table_dir), df_v0, mode="overwrite")

    df_v1 = pd.DataFrame(
        [
            {"link_id": "L1", "link_name": "Link 1", "point_count": 5},
            {"link_id": "L2", "link_name": "Link 2", "point_count": 8},
            {"link_id": "L3", "link_name": "Link 3", "point_count": 12},
        ]
    )
    deltalake.write_deltalake(str(table_dir), df_v1, mode="overwrite")

    latest = read_delta_table(table_dir)
    assert len(latest) == 3
    assert count_delta_rows(table_dir) == 3

    v0 = read_delta_table(table_dir, version=0)
    assert len(v0) == 2
    assert set(v0["link_id"]) == {"L1", "L2"}
    assert count_delta_rows(table_dir, version=0) == 2

    filtered = read_delta_table(table_dir, columns=["link_id", "point_count"], filters=[("link_id", "=", "L2")], version=0)
    assert list(filtered.columns) == ["link_id", "point_count"]
    assert filtered.iloc[0]["point_count"] == 20

    (tmp_path / "configs").mkdir(parents=True, exist_ok=True)
    (tmp_path / "configs" / "incidents.yaml").write_text(
        "incidents:\n  snapshots:\n    dim_links:\n      version: 0\n",
        encoding="utf-8",
    )
    pinned_df, ver = load_dim_links_pinned(tmp_path)
    assert ver == 0
    assert len(pinned_df) == 2

    rep_path = tmp_path / "report.json"
    rep_path.write_text(json.dumps({"ok": True, "count": 42}), encoding="utf-8")
    assert load_json_report(rep_path) == {"ok": True, "count": 42}
    assert load_json_report(tmp_path / "missing.json") == {}


@pytest.mark.local_data
def test_real_data_content_invariants() -> None:
    root = Path(__file__).resolve().parent.parent.parent
    if not (root / "data" / "delta" / "gold" / "observation_congestion" / "_delta_log").exists():
        pytest.skip("Real Delta tables not mounted")

    # 1. Replay slot returns >= 80 links for November weekday 08:00, with more rush-hour congestion than 03:00
    df_08 = load_replay_slot_df(root, datetime(2026, 11, 13, 8, 0))
    df_03 = load_replay_slot_df(root, datetime(2026, 11, 13, 3, 0))
    assert len(df_08) >= 80
    assert len(df_03) >= 50
    cong_08 = df_08["traffic_condition"].isin(["moderate", "heavy", "severe"]).sum()
    cong_03 = df_03["traffic_condition"].isin(["moderate", "heavy", "severe"]).sum()
    assert cong_08 >= cong_03

    # Summary counts add up to matched segments
    vc = df_08["traffic_condition"].str.lower().value_counts().to_dict()
    assert sum(int(vc.get(c, 0)) for c in ("normal", "moderate", "heavy", "severe")) == len(df_08)

    # 2. Drill-down series is sorted, 1 line per link, and placebo median stays in 0..1.5 on a daytime crash
    imp_df = read_delta_table(
        delta_path(root, "gold", "incident_impacts"),
        columns=["collision_id", "link_id", "crash_datetime_local"],
    )
    day_crash = imp_df[pd.to_datetime(imp_df["crash_datetime_local"]).dt.hour.between(10, 16)].iloc[0]
    obs_df = read_delta_table(
        delta_path(root, "gold", "observation_congestion"),
        columns=["data_as_of_local", "speed_mph", "baseline_speed_mph", "day_of_week", "hour_of_day", "traffic_condition"],
        filters=[("link_id", "=", str(day_crash["link_id"]))],
    )
    win, plac_med = build_crash_drilldown(obs_df, pd.Timestamp(day_crash["crash_datetime_local"]))
    assert not win.empty
    assert win["rel_min"].is_monotonic_increasing
    assert win["data_as_of_local"].is_unique
    assert not plac_med.empty
    assert (plac_med["speed_ratio"] >= 0.0).all() and (plac_med["speed_ratio"] <= 1.5).all()

    # 3. Road Explorer search ("Bruckner"), 24-hour "Best time to drive", and all 84 friendly names
    dim_df, _ = load_dim_links_pinned(root)
    assert len(dim_df) == 84
    lower_abbrs = {
        "be", "bqe", "cbe", "gow", "mde", "hrp", "bwb", "brp", "vwe", "lie",
        "cip", "cve", "tnb", "sie", "wse", "fdr", "gwb", "nyst", "ssp", "gcp",
        "jfk", "nb", "sb", "eb", "wb", "u/lvl", "l/lvl",
    }
    for _, row in dim_df.iterrows():
        fn = friendly_road_name(str(row["link_name"]), str(row["borough"]))
        assert isinstance(fn, str) and len(fn) > 0
        assert not re.search(r"\b\d{7}\b", fn), f"7-digit ID leaked in {fn}"
        assert " - " not in fn, f"Raw dash separator in {fn}"
        assert "· -" not in fn, f"Stray bullet-dash in {fn}"
        tokens = [t.strip("()·→,") for t in fn.split()]
        for tok in tokens:
            assert tok not in lower_abbrs, f"Lowercase abbreviation '{tok}' in {fn}"
    segs_with_fn = dim_df[["link_id", "link_name", "borough"]].copy()
    segs_with_fn["friendly_name"] = [friendly_road_name(ln, b) for ln, b in zip(segs_with_fn["link_name"], segs_with_fn["borough"])]
    fdr_hits = search_segments(segs_with_fn, "FDR")
    assert not fdr_hits.empty and fdr_hits.iloc[0]["friendly_name"].startswith("FDR Dr")
    bqe_hits = search_segments(segs_with_fn, "BQE")
    assert not bqe_hits.empty and bqe_hits.iloc[0]["friendly_name"].startswith("Brooklyn-Queens Expwy")
    bruckner = search_segments(segs_with_fn, "Bruckner")
    assert not bruckner.empty and bruckner.iloc[0]["friendly_name"].startswith("Bruckner Expwy")
    headline, best_24 = compute_road_headline_and_best_hours(obs_df, weekday_idx=4)
    assert "Congested" in headline
    assert "On Fridays:" in headline
    assert len(best_24) == 24
    assert best_24["hour_of_day"].tolist() == list(range(24))
    best_lbl = best_24.loc[best_24["status"] == "best", "hour_label"].iloc[0]
    worst_lbl = best_24.loc[best_24["status"] == "worst", "hour_label"].iloc[0]
    assert f"best {best_lbl}–" in headline
    assert f"worst {worst_lbl}–" in headline

    # 3b. Unique crashes analysed in published incident_impacts & pinned Sep-Nov counts
    assert load_published_unique_crashes(root) == 1316
    assert load_sep_nov_crashes_count(root) == 21242
    assert load_sep_nov_traffic_count(root) == 1802565

    # 4. Coverage matrix has 84 categorical rows, 2026-10-12 is all 0 ("No data"), and onset insight matches
    cov_piv = build_coverage_matrix(root)
    assert len(cov_piv) == 84
    assert "2026-10-12" in cov_piv.columns
    assert (cov_piv["2026-10-12"] == 0).all()
    assert all(isinstance(idx, str) and len(idx) > 0 and not re.search(r"\b\d{7}\b", idx) for idx in cov_piv.index)
    onset_text = summarize_coverage_onset(cov_piv)
    assert "74" in onset_text
    assert "8" in onset_text
    assert "2" in onset_text
    assert "12 Oct" in onset_text
    raw_obs = read_delta_table(
        delta_path(root, "gold", "observation_congestion"),
        columns=["link_id", "local_date"],
    )
    first_dates = raw_obs.groupby("link_id")["local_date"].min().value_counts()
    assert int(first_dates.get("2026-09-01", 0)) == 74
    assert int(first_dates.get("2026-09-02", 0)) == 8
    assert int(first_dates.get("2026-11-03", 0)) == 2
    assert int((raw_obs["local_date"] == "2026-10-12").sum()) == 0

    # 5. Crash quarantine summary matches crash_quality_report.json in-window quarantined_rows
    cq = load_crash_quarantine_unique(root)
    raw_rep = load_json_report(delta_path(root, "silver", "_reports", "crash_quality_report.json"))
    assert cq["quarantined_rows"] == int(raw_rep["counts"]["quarantined_rows"])
    assert "Re-published copy" in cq["unique_reasons"]


def test_brand_assets_and_all_pages_render_cleanly() -> None:
    from streamlit.testing.v1 import AppTest

    root = Path(__file__).resolve().parent.parent.parent
    assert (root / "dashboard" / "assets" / "logo.svg").exists()
    assert (root / "dashboard" / "assets" / "icon.svg").exists()

    if not delta_table_exists(delta_path(root, "gold", "observation_congestion")):
        pytest.skip("No local or demo data present")

    pages = [
        ("dashboard/pages/0_Overview.py", "UrbanFlow"),
        ("dashboard/pages/1_Live_Map.py", "Live Expressway Map"),
        ("dashboard/pages/2_Road_Explorer.py", "Road Explorer"),
        ("dashboard/pages/3_Crash_Impact.py", "Crash Impact Analysis"),
        ("dashboard/pages/4_Pipeline_Health.py", "Pipeline Health"),
        ("dashboard/pages/5_About_and_Method.py", "About UrbanFlow"),
    ]
    for path, expected_title in pages:
        at = AppTest.from_file(str(root / path), default_timeout=30)
        at.run()
        assert not at.exception, f"{path} failed: {at.exception}"
        assert any(expected_title in t.value for t in at.title)
        # Check no raw dataset IDs, "undefined", literal None/nan, or "placebo" in main-view markdown
        for md in at.markdown:
            txt = md.value
            assert "i4gi-tjb9" not in txt and "h9gi-nx95" not in txt
            assert "undefined" not in txt.lower()
            assert " nan " not in txt.lower() and ">None<" not in txt
            if "5_About_and_Method.py" not in path:
                assert "placebo" not in txt.lower(), f"Found 'placebo' in main view of {path}: {txt}"
        for cap in at.caption:
            assert "placebo" not in cap.value.lower(), f"Found 'placebo' in caption of {path}: {cap.value}"
        if "3_Crash_Impact.py" in path:
            cap_text = " ".join(c.value for c in at.caption)
            assert "+7.60" in cap_text
            assert "+8.39" in cap_text
            assert "Figures may not add up exactly due to rounding." in cap_text
        if "4_Pipeline_Health.py" in path:
            assert any(m.label == "Last full pipeline run (batch)" for m in at.metric)
            last_run_cap = next((c.value for c in at.caption if "last live check:" in c.value), "")
            assert "ET" in last_run_cap
            live_part = last_run_cap.split("last live check:", 1)[1].strip()
            # Selectbox options for live-ingest runs must match the newest live check in ET
            sb_opts = at.selectbox[0].options if at.selectbox else []
            assert sb_opts and live_part == sb_opts[0]
        # Sidebar brand block rendered
        assert any("NYC traffic & crash impact" in c.value for c in at.sidebar.caption)
