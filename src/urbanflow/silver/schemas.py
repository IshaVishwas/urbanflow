"""PyArrow schemas for UrbanFlow Silver validated and quarantine Parquet datasets."""

from __future__ import annotations

import pyarrow as pa

SILVER_TRAFFIC_SCHEMA = pa.schema(
    [
        # Standardized & typed business attributes
        pa.field("socrata_row_id", pa.string(), nullable=False),
        pa.field("record_id", pa.int64(), nullable=False),
        pa.field("link_id", pa.string(), nullable=False),
        pa.field("speed_mph", pa.float64(), nullable=False),
        pa.field("speed_unit", pa.string(), nullable=False),
        pa.field("travel_time_seconds", pa.float64(), nullable=False),
        pa.field("status_code", pa.int32(), nullable=False),
        # America/New_York & nullable UTC timestamps (null UTC on ambiguous DST)
        pa.field("data_as_of_local", pa.timestamp("us"), nullable=False),
        pa.field("data_as_of_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("observation_timezone", pa.string(), nullable=False),
        pa.field("utc_offset_minutes", pa.int32(), nullable=True),
        pa.field("is_dst_ambiguous", pa.bool_(), nullable=False),
        # Standardized metadata & geometry representations
        pa.field("borough", pa.string(), nullable=True),
        pa.field("owner", pa.string(), nullable=True),
        pa.field("transcom_id", pa.string(), nullable=True),
        pa.field("link_name", pa.string(), nullable=True),
        pa.field("link_points", pa.string(), nullable=True),
        pa.field("encoded_poly_line", pa.string(), nullable=True),
        pa.field("encoded_poly_line_lvls", pa.string(), nullable=True),
        # Geometry & quality flags
        pa.field("is_link_points_valid", pa.bool_(), nullable=False),
        pa.field("link_points_error", pa.string(), nullable=True),
        pa.field("is_encoded_polyline_valid", pa.bool_(), nullable=False),
        pa.field("encoded_polyline_error", pa.string(), nullable=True),
        pa.field("has_valid_geometry", pa.bool_(), nullable=False),
        pa.field("is_zero_speed", pa.bool_(), nullable=False),
        pa.field("is_suspicious", pa.bool_(), nullable=False),
        pa.field("suspicious_flags", pa.string(), nullable=True),
        # Preserved raw fields & lineage metadata
        pa.field("raw_id", pa.string(), nullable=True),
        pa.field("raw_speed", pa.string(), nullable=True),
        pa.field("raw_travel_time", pa.string(), nullable=True),
        pa.field("raw_status", pa.string(), nullable=True),
        pa.field("raw_data_as_of", pa.string(), nullable=True),
        pa.field("ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("bronze_batch_id", pa.string(), nullable=False),
        pa.field("source_dataset_id", pa.string(), nullable=False),
        pa.field("silver_run_id", pa.string(), nullable=False),
        pa.field("processed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

SILVER_QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("socrata_row_id", pa.string(), nullable=False),
        pa.field("raw_id", pa.string(), nullable=True),
        pa.field("link_id", pa.string(), nullable=True),
        pa.field("raw_speed", pa.string(), nullable=True),
        pa.field("raw_travel_time", pa.string(), nullable=True),
        pa.field("raw_status", pa.string(), nullable=True),
        pa.field("raw_data_as_of", pa.string(), nullable=True),
        pa.field("speed_mph", pa.float64(), nullable=True),
        pa.field("travel_time_seconds", pa.float64(), nullable=True),
        pa.field("status_code", pa.int32(), nullable=True),
        pa.field("data_as_of_local", pa.timestamp("us"), nullable=True),
        pa.field("borough", pa.string(), nullable=True),
        pa.field("owner", pa.string(), nullable=True),
        pa.field("transcom_id", pa.string(), nullable=True),
        pa.field("link_name", pa.string(), nullable=True),
        pa.field("link_points", pa.string(), nullable=True),
        pa.field("encoded_poly_line", pa.string(), nullable=True),
        pa.field("encoded_poly_line_lvls", pa.string(), nullable=True),
        pa.field("rejection_reasons", pa.string(), nullable=False),
        pa.field("suspicious_flags", pa.string(), nullable=True),
        pa.field("ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("bronze_batch_id", pa.string(), nullable=False),
        pa.field("source_dataset_id", pa.string(), nullable=False),
        pa.field("silver_run_id", pa.string(), nullable=False),
        pa.field("processed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
