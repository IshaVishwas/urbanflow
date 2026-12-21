"""Focused unit tests for quality validation, status rules, DST handling, and deduplication."""

from __future__ import annotations

from datetime import datetime, timezone

from urbanflow.quality.validators import (
    normalize_borough,
    parse_ny_timestamp,
    validate_and_deduplicate_batch,
    validate_single_record,
)


def _base_bronze_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": "184",
        "speed": "32.93",
        "travel_time": "77",
        "status": "0",
        "data_as_of": "2026-11-05T10:15:00.000",
        "link_id": "4616253",
        "link_points": "40.8347204,-73.86593 40.8301105,-73.850731",
        "encoded_poly_line": "_pfxF`}yaMdFsWfDmPpH}^lEgT",
        "encoded_poly_line_lvls": "BBBBB",
        "owner": "NYC_DOT_LIC",
        "transcom_id": "4616253",
        "borough": "Bronx",
        "link_name": "CBE E TAYLOR AVENUE - CASTLE HILL AVENUE",
        "socrata_row_id": "row-0001",
        "ingested_at_utc": datetime(2026, 12, 7, 22, 0, tzinfo=timezone.utc),
        "batch_id": "batch-1",
        "source_dataset_id": "i4gi-tjb9",
    }
    row.update(overrides)
    return row


def test_numeric_conversion_and_standardization() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    outcome = validate_single_record(
        _base_bronze_row(borough="Staten island", id=" 184 ", link_id=" 4616253 "),
        silver_run_id="run-1",
        processed_at_utc=now,
    )
    assert outcome.is_quarantined is False
    assert outcome.silver_row is not None
    s = outcome.silver_row
    assert isinstance(s["record_id"], int) and s["record_id"] == 184
    assert isinstance(s["speed_mph"], float) and s["speed_mph"] == 32.93
    assert s["speed_unit"] == "mph"
    assert isinstance(s["travel_time_seconds"], float) and s["travel_time_seconds"] == 77.0
    assert isinstance(s["status_code"], int) and s["status_code"] == 0
    assert s["link_id"] == "4616253"
    assert s["borough"] == "Staten Island"
    assert s["raw_speed"] == "32.93"
    assert s["raw_data_as_of"] == "2026-11-05T10:15:00.000"
    assert s["has_valid_geometry"] is True


def test_invalid_and_missing_values_quarantined_with_clear_reasons() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    bad = _base_bronze_row(
        id="abc",
        speed="NaN",
        travel_time="",
        status=None,
        link_id="  ",
        data_as_of="not-a-timestamp",
    )
    outcome = validate_single_record(bad, silver_run_id="run-1", processed_at_utc=now)
    assert outcome.is_quarantined is True
    assert outcome.quarantine_row is not None
    reasons = outcome.quarantine_row["rejection_reasons"].split("|")
    assert "missing_link_id" in reasons
    assert "invalid_id" in reasons
    assert "missing_status" in reasons
    assert "invalid_numeric_speed" in reasons
    assert "missing_travel_time" in reasons
    assert "invalid_timestamp_format" in reasons


def test_status_handling_never_assumes_negative_101_is_zero_speed() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    # Non-zero speed with status -101 (observed in Phase 1 & Bronze!)
    out_nonzero = validate_single_record(
        _base_bronze_row(status="-101", speed="10.56", travel_time="811"),
        silver_run_id="run-1",
        processed_at_utc=now,
    )
    assert out_nonzero.is_quarantined is True
    assert out_nonzero.quarantine_row is not None
    assert out_nonzero.quarantine_row["speed_mph"] == 10.56
    assert out_nonzero.quarantine_row["status_code"] == -101
    assert "untrusted_status_-101" in out_nonzero.quarantine_row["rejection_reasons"]

    # Zero speed & zero travel_time with status -101
    out_zero = validate_single_record(
        _base_bronze_row(status="-101", speed="0", travel_time="0"),
        silver_run_id="run-1",
        processed_at_utc=now,
    )
    assert out_zero.is_quarantined is True
    assert out_zero.quarantine_row is not None
    reasons = out_zero.quarantine_row["rejection_reasons"].split("|")
    assert "untrusted_status_-101" in reasons
    assert "zero_speed_and_travel_time" in reasons


def test_speed_and_travel_time_validation_and_suspicious_flags() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    neg_speed = validate_single_record(_base_bronze_row(speed="-5.0"), "run-1", now)
    assert neg_speed.is_quarantined is True
    assert "negative_speed" in neg_speed.quarantine_row["rejection_reasons"]  # type: ignore[index]

    neg_tt = validate_single_record(_base_bronze_row(travel_time="-10"), "run-1", now)
    assert neg_tt.is_quarantined is True
    assert "negative_travel_time" in neg_tt.quarantine_row["rejection_reasons"]  # type: ignore[index]

    zero_both = validate_single_record(_base_bronze_row(speed="0", travel_time="0"), "run-1", now)
    assert zero_both.is_quarantined is True
    assert "zero_speed_and_travel_time" in zero_both.quarantine_row["rejection_reasons"]  # type: ignore[index]

    zero_speed_pos_tt = validate_single_record(_base_bronze_row(speed="0", travel_time="60"), "run-1", now)
    assert zero_speed_pos_tt.is_quarantined is False
    assert zero_speed_pos_tt.silver_row is not None
    assert zero_speed_pos_tt.silver_row["is_zero_speed"] is True
    assert zero_speed_pos_tt.silver_row["is_suspicious"] is True
    assert "zero_speed" in zero_speed_pos_tt.silver_row["suspicious_flags"]

    extreme_speed = validate_single_record(_base_bronze_row(speed="85.5", travel_time="40"), "run-1", now)
    assert extreme_speed.is_quarantined is False
    assert extreme_speed.silver_row is not None
    assert extreme_speed.silver_row["is_suspicious"] is True
    assert "extreme_high_speed" in extreme_speed.silver_row["suspicious_flags"]


def test_timestamp_america_new_york_and_dst_handling() -> None:
    # EDT (summer/early fall): UTC-4 (-240 mins)
    edt = parse_ny_timestamp("2026-07-15T12:00:00.000")
    assert edt.is_valid is True
    assert edt.is_dst_ambiguous is False
    assert edt.utc_offset_minutes == -240
    assert edt.utc_dt == datetime(2026, 7, 15, 16, 0, tzinfo=timezone.utc)

    # EST (winter): UTC-5 (-300 mins)
    est = parse_ny_timestamp("2026-11-05T12:00:00.000")
    assert est.is_valid is True
    assert est.is_dst_ambiguous is False
    assert est.utc_offset_minutes == -300
    assert est.utc_dt == datetime(2026, 11, 5, 17, 0, tzinfo=timezone.utc)

    # Spring Forward non-existent hour (2025-03-09 02:30:00)
    spring_gap = parse_ny_timestamp("2025-03-09T02:30:00.000")
    assert spring_gap.is_valid is False
    assert spring_gap.error_reason == "nonexistent_dst_timestamp"

    # Fall Back ambiguous hour (2025-11-02 01:30:00): MUST NOT invent UTC offset
    fall_ambig = parse_ny_timestamp("2025-11-02T01:30:00.000")
    assert fall_ambig.is_valid is True
    assert fall_ambig.is_dst_ambiguous is True
    assert fall_ambig.local_dt == datetime(2025, 11, 2, 1, 30, 0)
    assert fall_ambig.utc_dt is None
    assert fall_ambig.utc_offset_minutes is None

    # Corrupt historical date observed in Phase 1 (1930-12-09)
    ancient = parse_ny_timestamp("1930-12-09T14:40:47.000")
    assert ancient.is_valid is False
    assert ancient.error_reason == "out_of_range_timestamp"


def test_duplicate_detection_and_dst_fall_back_preservation() -> None:
    rows = [
        # Duplicate socrata_row_id
        _base_bronze_row(socrata_row_id="row-dup-id", data_as_of="2026-11-05T10:00:00.000"),
        _base_bronze_row(socrata_row_id="row-dup-id", data_as_of="2026-11-05T10:05:00.000"),
        # Duplicate unambiguous (link_id, data_as_of) across different socrata_row_ids
        _base_bronze_row(socrata_row_id="row-k1", data_as_of="2026-11-05T11:00:00.000"),
        _base_bronze_row(socrata_row_id="row-k2", data_as_of="2026-11-05T11:00:00.000"),
        # Two distinct observations during ambiguous DST fall-back 01:30 (EDT vs EST)
        _base_bronze_row(socrata_row_id="row-dst-1", data_as_of="2025-11-02T01:30:00.000", speed="45.0"),
        _base_bronze_row(socrata_row_id="row-dst-2", data_as_of="2025-11-02T01:30:00.000", speed="51.0"),
    ]
    res = validate_and_deduplicate_batch(rows, silver_run_id="run-dup")

    assert len(res.accepted_rows) + len(res.quarantined_rows) == len(rows)
    assert len(res.accepted_rows) == 4
    assert len(res.quarantined_rows) == 2
    assert res.rejection_reason_counts == {
        "duplicate_socrata_row_id": 1,
        "duplicate_observation_key": 1,
    }
    accepted_ids = {r["socrata_row_id"] for r in res.accepted_rows}
    assert {"row-dst-1", "row-dst-2"}.issubset(accepted_ids)
    assert normalize_borough("Staten island") == "Staten Island"
