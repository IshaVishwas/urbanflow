"""PyArrow schemas for UrbanFlow Gold analytical Parquet datasets."""

from __future__ import annotations

import pyarrow as pa

GOLD_SEGMENT_BASELINES_SCHEMA = pa.schema(
    [
        pa.field("link_id", pa.string(), nullable=False),
        pa.field("borough", pa.string(), nullable=True),
        pa.field("link_name", pa.string(), nullable=True),
        pa.field("baseline_granularity", pa.string(), nullable=False),
        pa.field("day_of_week", pa.int32(), nullable=True),
        pa.field("hour_of_day", pa.int32(), nullable=True),
        pa.field("sample_count", pa.int64(), nullable=False),
        pa.field("distinct_dates_count", pa.int64(), nullable=False),
        pa.field("baseline_median_mph", pa.float64(), nullable=False),
        pa.field("baseline_mean_mph", pa.float64(), nullable=False),
        pa.field("baseline_std_mph", pa.float64(), nullable=False),
        pa.field("baseline_p25_mph", pa.float64(), nullable=False),
        pa.field("baseline_p75_mph", pa.float64(), nullable=False),
        pa.field("baseline_iqr_mph", pa.float64(), nullable=False),
        pa.field("min_speed_mph", pa.float64(), nullable=False),
        pa.field("max_speed_mph", pa.float64(), nullable=False),
        pa.field("meets_min_sample_threshold", pa.bool_(), nullable=False),
        pa.field("speed_unit", pa.string(), nullable=False),
        pa.field("gold_run_id", pa.string(), nullable=False),
        pa.field("computed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

GOLD_OBSERVATION_CONGESTION_SCHEMA = pa.schema(
    [
        pa.field("socrata_row_id", pa.string(), nullable=False),
        pa.field("link_id", pa.string(), nullable=False),
        pa.field("borough", pa.string(), nullable=True),
        pa.field("link_name", pa.string(), nullable=True),
        pa.field("data_as_of_local", pa.timestamp("us"), nullable=False),
        pa.field("data_as_of_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("observation_timezone", pa.string(), nullable=False),
        pa.field("is_dst_ambiguous", pa.bool_(), nullable=False),
        pa.field("local_date", pa.string(), nullable=False),
        pa.field("day_of_week", pa.int32(), nullable=False),
        pa.field("hour_of_day", pa.int32(), nullable=False),
        pa.field("time_period", pa.string(), nullable=False),
        pa.field("speed_mph", pa.float64(), nullable=False),
        pa.field("travel_time_seconds", pa.float64(), nullable=False),
        pa.field("speed_unit", pa.string(), nullable=False),
        pa.field("is_suspicious", pa.bool_(), nullable=False),
        pa.field("suspicious_flags", pa.string(), nullable=True),
        pa.field("baseline_tier", pa.string(), nullable=False),
        pa.field("baseline_sample_count", pa.int64(), nullable=False),
        pa.field("baseline_speed_mph", pa.float64(), nullable=True),
        pa.field("baseline_p25_mph", pa.float64(), nullable=True),
        pa.field("baseline_p75_mph", pa.float64(), nullable=True),
        pa.field("baseline_iqr_mph", pa.float64(), nullable=True),
        pa.field("speed_delta_mph", pa.float64(), nullable=True),
        pa.field("speed_reduction_mph", pa.float64(), nullable=True),
        pa.field("speed_reduction_pct", pa.float64(), nullable=True),
        pa.field("iqr_z_drop", pa.float64(), nullable=True),
        pa.field("congestion_intensity", pa.float64(), nullable=True),
        pa.field("traffic_condition", pa.string(), nullable=False),
        pa.field("gold_run_id", pa.string(), nullable=False),
        pa.field("computed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

GOLD_HOURLY_SEGMENT_METRICS_SCHEMA = pa.schema(
    [
        pa.field("link_id", pa.string(), nullable=False),
        pa.field("borough", pa.string(), nullable=True),
        pa.field("link_name", pa.string(), nullable=True),
        pa.field("local_date", pa.string(), nullable=False),
        pa.field("day_of_week", pa.int32(), nullable=False),
        pa.field("hour_of_day", pa.int32(), nullable=False),
        pa.field("time_period", pa.string(), nullable=False),
        pa.field("observation_count", pa.int64(), nullable=False),
        pa.field("dst_ambiguous_obs_count", pa.int64(), nullable=False),
        pa.field("avg_speed_mph", pa.float64(), nullable=False),
        pa.field("median_speed_mph", pa.float64(), nullable=False),
        pa.field("min_speed_mph", pa.float64(), nullable=False),
        pa.field("max_speed_mph", pa.float64(), nullable=False),
        pa.field("avg_travel_time_seconds", pa.float64(), nullable=False),
        pa.field("avg_baseline_speed_mph", pa.float64(), nullable=True),
        pa.field("avg_speed_reduction_pct", pa.float64(), nullable=True),
        pa.field("avg_congestion_intensity", pa.float64(), nullable=True),
        pa.field("max_congestion_intensity", pa.float64(), nullable=True),
        pa.field("normal_count", pa.int64(), nullable=False),
        pa.field("moderate_count", pa.int64(), nullable=False),
        pa.field("heavy_count", pa.int64(), nullable=False),
        pa.field("severe_count", pa.int64(), nullable=False),
        pa.field("unknown_count", pa.int64(), nullable=False),
        pa.field("dominant_condition", pa.string(), nullable=False),
        pa.field("speed_unit", pa.string(), nullable=False),
        pa.field("gold_run_id", pa.string(), nullable=False),
        pa.field("computed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

GOLD_BOROUGH_PERIOD_METRICS_SCHEMA = pa.schema(
    [
        pa.field("borough", pa.string(), nullable=False),
        pa.field("local_date", pa.string(), nullable=False),
        pa.field("day_of_week", pa.int32(), nullable=False),
        pa.field("time_period", pa.string(), nullable=False),
        pa.field("distinct_links_count", pa.int64(), nullable=False),
        pa.field("observation_count", pa.int64(), nullable=False),
        pa.field("dst_ambiguous_obs_count", pa.int64(), nullable=False),
        pa.field("avg_speed_mph", pa.float64(), nullable=False),
        pa.field("median_speed_mph", pa.float64(), nullable=False),
        pa.field("avg_speed_reduction_pct", pa.float64(), nullable=True),
        pa.field("avg_congestion_intensity", pa.float64(), nullable=True),
        pa.field("normal_obs_count", pa.int64(), nullable=False),
        pa.field("moderate_obs_count", pa.int64(), nullable=False),
        pa.field("heavy_obs_count", pa.int64(), nullable=False),
        pa.field("severe_obs_count", pa.int64(), nullable=False),
        pa.field("unknown_obs_count", pa.int64(), nullable=False),
        pa.field("congested_obs_count", pa.int64(), nullable=False),
        pa.field("congested_share_pct", pa.float64(), nullable=False),
        pa.field("speed_unit", pa.string(), nullable=False),
        pa.field("gold_run_id", pa.string(), nullable=False),
        pa.field("computed_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
