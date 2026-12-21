"""Validation, standardization, DST timezone handling, and deduplication rules."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from urbanflow.quality.geometry import GeometryFlags, evaluate_geometry_flags

NY_TZ = ZoneInfo("America/New_York")
TRUSTED_STATUS_CODE = 0
EXTREME_SPEED_MPH_THRESHOLD = 80.0
MIN_VALID_YEAR = 2010
MAX_VALID_YEAR = 2035


@dataclass(frozen=True)
class ParsedTimestamp:
    """Result of parsing and validating a naive America/New_York timestamp."""

    is_valid: bool
    local_dt: datetime | None
    utc_dt: datetime | None
    utc_offset_minutes: int | None
    is_dst_ambiguous: bool
    error_reason: str | None = None


@dataclass
class ValidationOutcome:
    """Validated Silver record or Quarantine record produced from one Bronze row."""

    is_quarantined: bool
    rejection_reasons: list[str]
    suspicious_flags: list[str]
    silver_row: dict[str, Any] | None
    quarantine_row: dict[str, Any] | None
    parsed_status_raw: str | None
    is_zero_speed: bool = False


def _clean_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    text = str(value).strip()
    return text if text else None


def _parse_finite_float(value: Any) -> tuple[float | None, str | None]:
    text = _clean_str(value)
    if text is None:
        return None, "missing"
    try:
        num = float(text)
    except ValueError:
        return None, "invalid_numeric"
    if not math.isfinite(num):
        return None, "non_finite"
    return num, None


def _parse_int(value: Any) -> tuple[int | None, str | None]:
    text = _clean_str(value)
    if text is None:
        return None, "missing"
    try:
        return int(text), None
    except ValueError:
        return None, "invalid_integer"


def normalize_borough(raw_borough: str | None) -> str | None:
    """Normalize inconsistent NYC borough casing (e.g. 'Staten island' -> 'Staten Island')."""
    text = _clean_str(raw_borough)
    if text is None:
        return None
    return " ".join(part.capitalize() for part in text.split())


def parse_ny_timestamp(raw_ts: Any) -> ParsedTimestamp:
    """Parse raw data_as_of as America/New_York without inventing offsets on ambiguous DST."""
    text = _clean_str(raw_ts)
    if text is None:
        return ParsedTimestamp(False, None, None, None, False, "missing_timestamp")

    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return ParsedTimestamp(False, None, None, None, False, "invalid_timestamp_format")

    if dt.tzinfo is not None:
        # Standardize explicit timezone input into America/New_York if ever encountered
        dt_ny = dt.astimezone(NY_TZ)
        local_naive = dt_ny.replace(tzinfo=None)
        offset_delta = dt_ny.utcoffset()
        offset_mins = int(offset_delta.total_seconds() // 60) if offset_delta is not None else None
        if not (MIN_VALID_YEAR <= local_naive.year <= MAX_VALID_YEAR):
            return ParsedTimestamp(False, None, None, None, False, "out_of_range_timestamp")
        return ParsedTimestamp(
            is_valid=True,
            local_dt=local_naive,
            utc_dt=dt_ny.astimezone(timezone.utc),
            utc_offset_minutes=offset_mins,
            is_dst_ambiguous=False,
        )

    if not (MIN_VALID_YEAR <= dt.year <= MAX_VALID_YEAR):
        return ParsedTimestamp(False, None, None, None, False, "out_of_range_timestamp")

    # Detect non-existent Spring Forward gap wall time (e.g. 2025-03-09 02:30:00)
    dt0 = dt.replace(tzinfo=NY_TZ, fold=0)
    roundtrip = dt0.astimezone(timezone.utc).astimezone(NY_TZ).replace(tzinfo=None)
    if roundtrip != dt:
        return ParsedTimestamp(False, None, None, None, False, "nonexistent_dst_timestamp")

    # Detect ambiguous Fall Back repeated hour (e.g. 2025-11-02 01:30:00)
    dt1 = dt.replace(tzinfo=NY_TZ, fold=1)
    if dt0.utcoffset() != dt1.utcoffset():
        return ParsedTimestamp(
            is_valid=True,
            local_dt=dt,
            utc_dt=None,  # Never invent -04:00 vs -05:00 for ambiguous DST timestamps
            utc_offset_minutes=None,
            is_dst_ambiguous=True,
        )

    offset_delta = dt0.utcoffset()
    offset_mins = int(offset_delta.total_seconds() // 60) if offset_delta is not None else None
    return ParsedTimestamp(
        is_valid=True,
        local_dt=dt,
        utc_dt=dt0.astimezone(timezone.utc),
        utc_offset_minutes=offset_mins,
        is_dst_ambiguous=False,
    )


def validate_single_record(
    raw: dict[str, Any],
    silver_run_id: str,
    processed_at_utc: datetime,
) -> ValidationOutcome:
    """Validate and standardize a single Bronze record into Silver or Quarantine shape."""
    rejection_reasons: list[str] = []
    suspicious_flags: list[str] = []

    raw_id = _clean_str(raw.get("id"))
    raw_speed = _clean_str(raw.get("speed"))
    raw_travel_time = _clean_str(raw.get("travel_time"))
    raw_status = _clean_str(raw.get("status"))
    raw_data_as_of = _clean_str(raw.get("data_as_of"))
    raw_link_id = _clean_str(raw.get("link_id"))

    socrata_row_id = _clean_str(raw.get("socrata_row_id")) or ""
    batch_id = _clean_str(raw.get("batch_id")) or ""
    source_dataset_id = _clean_str(raw.get("source_dataset_id")) or ""
    ingested_at_utc = raw.get("ingested_at_utc")

    link_points = _clean_str(raw.get("link_points"))
    encoded_poly_line = _clean_str(raw.get("encoded_poly_line"))
    encoded_poly_line_lvls = _clean_str(raw.get("encoded_poly_line_lvls"))
    owner = _clean_str(raw.get("owner"))
    transcom_id = _clean_str(raw.get("transcom_id"))
    borough = normalize_borough(raw.get("borough"))
    link_name = _clean_str(raw.get("link_name"))

    # 1. Required identifiers
    if raw_link_id is None:
        rejection_reasons.append("missing_link_id")

    record_id, id_err = _parse_int(raw_id)
    if id_err == "missing":
        rejection_reasons.append("missing_id")
    elif id_err is not None:
        rejection_reasons.append("invalid_id")

    # 2. Status code validation (trusted status = 0; do not infer speed from -101)
    status_code, status_err = _parse_int(raw_status)
    if status_err == "missing":
        rejection_reasons.append("missing_status")
    elif status_err is not None:
        rejection_reasons.append("invalid_status")
    elif status_code != TRUSTED_STATUS_CODE:
        rejection_reasons.append(f"untrusted_status_{status_code}")

    # 3. Numeric speed (mph) and travel_time (seconds)
    speed_mph, speed_err = _parse_finite_float(raw_speed)
    if speed_err == "missing":
        rejection_reasons.append("missing_speed")
    elif speed_err is not None:
        rejection_reasons.append("invalid_numeric_speed")
    elif speed_mph is not None and speed_mph < 0:
        rejection_reasons.append("negative_speed")

    travel_time_s, tt_err = _parse_finite_float(raw_travel_time)
    if tt_err == "missing":
        rejection_reasons.append("missing_travel_time")
    elif tt_err is not None:
        rejection_reasons.append("invalid_numeric_travel_time")
    elif travel_time_s is not None and travel_time_s < 0:
        rejection_reasons.append("negative_travel_time")

    is_zero_speed = speed_mph is not None and speed_mph == 0.0
    is_zero_travel_time = travel_time_s is not None and travel_time_s == 0.0

    if is_zero_speed and is_zero_travel_time:
        rejection_reasons.append("zero_speed_and_travel_time")
    elif is_zero_speed:
        suspicious_flags.append("zero_speed")

    if not is_zero_speed and is_zero_travel_time:
        suspicious_flags.append("zero_travel_time")

    if speed_mph is not None and speed_mph > EXTREME_SPEED_MPH_THRESHOLD:
        suspicious_flags.append("extreme_high_speed")

    # 4. Timestamp & America/New_York DST validation
    ts_parsed = parse_ny_timestamp(raw_data_as_of)
    if not ts_parsed.is_valid:
        rejection_reasons.append(ts_parsed.error_reason or "invalid_timestamp")
    elif ts_parsed.is_dst_ambiguous:
        suspicious_flags.append("dst_ambiguous_timestamp")

    # 5. Basic geometry validity flags (preserve both geometry representations)
    geom: GeometryFlags = evaluate_geometry_flags(link_points, encoded_poly_line)
    if not geom.has_valid_geometry:
        suspicious_flags.append("geometry_invalid")

    common_raw_fields = {
        "socrata_row_id": socrata_row_id,
        "raw_id": raw_id,
        "link_id": raw_link_id,
        "raw_speed": raw_speed,
        "raw_travel_time": raw_travel_time,
        "raw_status": raw_status,
        "raw_data_as_of": raw_data_as_of,
        "link_points": link_points,
        "encoded_poly_line": encoded_poly_line,
        "encoded_poly_line_lvls": encoded_poly_line_lvls,
        "owner": owner,
        "transcom_id": transcom_id,
        "borough": borough,
        "link_name": link_name,
        "ingested_at_utc": ingested_at_utc,
        "bronze_batch_id": batch_id,
        "source_dataset_id": source_dataset_id,
        "silver_run_id": silver_run_id,
        "processed_at_utc": processed_at_utc,
    }

    if rejection_reasons:
        return ValidationOutcome(
            is_quarantined=True,
            rejection_reasons=rejection_reasons,
            suspicious_flags=suspicious_flags,
            silver_row=None,
            quarantine_row={
                **common_raw_fields,
                "speed_mph": speed_mph,
                "travel_time_seconds": travel_time_s,
                "status_code": status_code,
                "data_as_of_local": ts_parsed.local_dt,
                "rejection_reasons": "|".join(rejection_reasons),
                "suspicious_flags": "|".join(suspicious_flags) if suspicious_flags else None,
            },
            parsed_status_raw=raw_status,
            is_zero_speed=is_zero_speed,
        )

    assert ts_parsed.local_dt is not None
    assert record_id is not None
    assert status_code is not None
    assert speed_mph is not None
    assert travel_time_s is not None
    assert raw_link_id is not None

    return ValidationOutcome(
        is_quarantined=False,
        rejection_reasons=[],
        suspicious_flags=suspicious_flags,
        silver_row={
            **common_raw_fields,
            "record_id": record_id,
            "speed_mph": speed_mph,
            "speed_unit": "mph",
            "travel_time_seconds": travel_time_s,
            "status_code": status_code,
            "data_as_of_local": ts_parsed.local_dt,
            "data_as_of_utc": ts_parsed.utc_dt,
            "observation_timezone": "America/New_York",
            "utc_offset_minutes": ts_parsed.utc_offset_minutes,
            "is_dst_ambiguous": ts_parsed.is_dst_ambiguous,
            "is_link_points_valid": geom.is_link_points_valid,
            "link_points_error": geom.link_points_error,
            "is_encoded_polyline_valid": geom.is_encoded_polyline_valid,
            "encoded_polyline_error": geom.encoded_polyline_error,
            "has_valid_geometry": geom.has_valid_geometry,
            "is_zero_speed": is_zero_speed,
            "is_suspicious": len(suspicious_flags) > 0,
            "suspicious_flags": "|".join(suspicious_flags) if suspicious_flags else None,
        },
        quarantine_row=None,
        parsed_status_raw=raw_status,
        is_zero_speed=is_zero_speed,
    )


@dataclass
class BatchValidationResult:
    """Aggregated Silver and Quarantine records with full reconciliation counts."""

    accepted_rows: list[dict[str, Any]] = field(default_factory=list)
    quarantined_rows: list[dict[str, Any]] = field(default_factory=list)
    rejection_reason_counts: dict[str, int] = field(default_factory=dict)
    suspicious_flag_counts: dict[str, int] = field(default_factory=dict)
    input_status_counts: dict[str, int] = field(default_factory=dict)
    zero_speed_total_count: int = 0
    zero_speed_accepted_count: int = 0


def _move_to_quarantine(
    silver_row: dict[str, Any],
    reason: str,
) -> dict[str, Any]:
    """Convert an accepted Silver row into a Quarantine row upon duplicate detection."""
    return {
        "socrata_row_id": silver_row["socrata_row_id"],
        "raw_id": silver_row["raw_id"],
        "link_id": silver_row["link_id"],
        "raw_speed": silver_row["raw_speed"],
        "raw_travel_time": silver_row["raw_travel_time"],
        "raw_status": silver_row["raw_status"],
        "raw_data_as_of": silver_row["raw_data_as_of"],
        "link_points": silver_row["link_points"],
        "encoded_poly_line": silver_row["encoded_poly_line"],
        "encoded_poly_line_lvls": silver_row["encoded_poly_line_lvls"],
        "owner": silver_row["owner"],
        "transcom_id": silver_row["transcom_id"],
        "borough": silver_row["borough"],
        "link_name": silver_row["link_name"],
        "ingested_at_utc": silver_row["ingested_at_utc"],
        "bronze_batch_id": silver_row["bronze_batch_id"],
        "source_dataset_id": silver_row["source_dataset_id"],
        "silver_run_id": silver_row["silver_run_id"],
        "processed_at_utc": silver_row["processed_at_utc"],
        "speed_mph": silver_row["speed_mph"],
        "travel_time_seconds": silver_row["travel_time_seconds"],
        "status_code": silver_row["status_code"],
        "data_as_of_local": silver_row["data_as_of_local"],
        "rejection_reasons": reason,
        "suspicious_flags": silver_row["suspicious_flags"],
    }


def validate_and_deduplicate_batch(
    raw_records: list[dict[str, Any]],
    silver_run_id: str,
    processed_at_utc: datetime | None = None,
) -> BatchValidationResult:
    """Validate all Bronze records and deterministically quarantine duplicates."""
    now = processed_at_utc or datetime.now(timezone.utc)
    result = BatchValidationResult()

    # Deterministic ordering before deduplication (ingested_at_utc, batch_id, socrata_row_id)
    ordered_records = sorted(
        raw_records,
        key=lambda r: (
            str(r.get("ingested_at_utc") or ""),
            str(r.get("batch_id") or ""),
            str(r.get("socrata_row_id") or ""),
            str(r.get("link_id") or ""),
            str(r.get("data_as_of") or ""),
        ),
    )

    seen_socrata_ids: set[str] = set()
    seen_obs_keys: set[tuple[str, datetime]] = set()
    seen_ambiguous_payloads: set[tuple[str, datetime, float, float]] = set()

    for raw in ordered_records:
        outcome = validate_single_record(raw, silver_run_id=silver_run_id, processed_at_utc=now)
        status_label = outcome.parsed_status_raw if outcome.parsed_status_raw is not None else "<MISSING>"
        result.input_status_counts[status_label] = result.input_status_counts.get(status_label, 0) + 1
        if outcome.is_zero_speed:
            result.zero_speed_total_count += 1

        # Deduplicate socrata_row_id across all records
        row_id = _clean_str(raw.get("socrata_row_id"))
        if row_id and row_id in seen_socrata_ids:
            q_row = (
                outcome.quarantine_row
                if outcome.is_quarantined and outcome.quarantine_row is not None
                else _move_to_quarantine(outcome.silver_row, "duplicate_socrata_row_id")  # type: ignore[arg-type]
            )
            if outcome.is_quarantined:
                existing = str(q_row["rejection_reasons"])
                if "duplicate_socrata_row_id" not in existing:
                    q_row["rejection_reasons"] = f"{existing}|duplicate_socrata_row_id"
                reasons = q_row["rejection_reasons"].split("|")
            else:
                reasons = ["duplicate_socrata_row_id"]

            for r_code in reasons:
                result.rejection_reason_counts[r_code] = result.rejection_reason_counts.get(r_code, 0) + 1
            result.quarantined_rows.append(q_row)
            continue

        if row_id:
            seen_socrata_ids.add(row_id)

        if outcome.is_quarantined:
            assert outcome.quarantine_row is not None
            for r_code in outcome.rejection_reasons:
                result.rejection_reason_counts[r_code] = result.rejection_reason_counts.get(r_code, 0) + 1
            result.quarantined_rows.append(outcome.quarantine_row)
            continue

        assert outcome.silver_row is not None
        s_row = outcome.silver_row
        obs_key = (s_row["link_id"], s_row["data_as_of_local"])

        # For unambiguous timestamps, enforce (link_id, data_as_of_local) uniqueness.
        # For ambiguous DST fall-back hour, preserve distinct observations 1h apart and
        # only quarantine exact payload duplicates.
        is_dup_key = False
        if not s_row["is_dst_ambiguous"]:
            if obs_key in seen_obs_keys:
                is_dup_key = True
            else:
                seen_obs_keys.add(obs_key)
        else:
            ambig_key = (
                s_row["link_id"],
                s_row["data_as_of_local"],
                s_row["speed_mph"],
                s_row["travel_time_seconds"],
            )
            if ambig_key in seen_ambiguous_payloads:
                is_dup_key = True
            else:
                seen_ambiguous_payloads.add(ambig_key)

        if is_dup_key:
            q_row = _move_to_quarantine(s_row, "duplicate_observation_key")
            result.rejection_reason_counts["duplicate_observation_key"] = (
                result.rejection_reason_counts.get("duplicate_observation_key", 0) + 1
            )
            result.quarantined_rows.append(q_row)
            continue

        for flag in outcome.suspicious_flags:
            result.suspicious_flag_counts[flag] = result.suspicious_flag_counts.get(flag, 0) + 1
        if outcome.is_zero_speed:
            result.zero_speed_accepted_count += 1
        result.accepted_rows.append(s_row)

    return result
