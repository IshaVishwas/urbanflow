# Phase 4 Parity Report (pandas vs PySpark)

_Generated: 2026-12-21 15:03:55 UTC_

**Overall Status:** PASS

## 1. Metric & Count Parity

| Metric | pandas | PySpark | Status |
|---|---:|---:|---|
| `silver.counts.accepted_rows` | `4659` | `4659` | PASS |
| `silver.counts.dst_ambiguous_accepted_rows` | `44` | `44` | PASS |
| `silver.counts.input_rows` | `6078` | `6078` | PASS |
| `silver.counts.quarantined_rows` | `1419` | `1419` | PASS |
| `silver.counts.suspicious_accepted_rows` | `46` | `46` | PASS |
| `silver.counts.zero_speed_accepted` | `0` | `0` | PASS |
| `silver.counts.zero_speed_total_identified` | `1032` | `1032` | PASS |
| `silver.rejection_reason_counts.negative_travel_time` | `1` | `1` | PASS |
| `silver.rejection_reason_counts.untrusted_status_-101` | `1419` | `1419` | PASS |
| `silver.rejection_reason_counts.zero_speed_and_travel_time` | `1031` | `1031` | PASS |
| `silver.suspicious_flag_counts.dst_ambiguous_timestamp` | `44` | `44` | PASS |
| `silver.suspicious_flag_counts.extreme_high_speed` | `2` | `2` | PASS |
| `silver.per_link.4616253.accepted_rows` | `1973` | `1973` | PASS |
| `silver.per_link.4616253.max_data_as_of_local` | `2026-11-07T23:57:10` | `2026-11-07T23:57:10` | PASS |
| `silver.per_link.4616253.min_data_as_of_local` | `2026-11-01T00:03:09` | `2026-11-01T00:03:09` | PASS |
| `silver.per_link.4616253.quarantined_rows` | `53` | `53` | PASS |
| `silver.per_link.4616253.suspicious_rows` | `22` | `22` | PASS |
| `silver.per_link.4616253.total_rows` | `2026` | `2026` | PASS |
| `silver.per_link.4616267.accepted_rows` | `1970` | `1970` | PASS |
| `silver.per_link.4616267.max_data_as_of_local` | `2026-11-07T23:57:10` | `2026-11-07T23:57:10` | PASS |
| `silver.per_link.4616267.min_data_as_of_local` | `2026-11-01T00:03:09` | `2026-11-01T00:03:09` | PASS |
| `silver.per_link.4616267.quarantined_rows` | `56` | `56` | PASS |
| `silver.per_link.4616267.suspicious_rows` | `22` | `22` | PASS |
| `silver.per_link.4616267.total_rows` | `2026` | `2026` | PASS |
| `silver.per_link.4616309.accepted_rows` | `716` | `716` | PASS |
| `silver.per_link.4616309.max_data_as_of_local` | `2026-11-07T22:12:10` | `2026-11-07T22:12:10` | PASS |
| `silver.per_link.4616309.min_data_as_of_local` | `2026-11-01T00:38:09` | `2026-11-01T00:38:09` | PASS |
| `silver.per_link.4616309.quarantined_rows` | `1310` | `1310` | PASS |
| `silver.per_link.4616309.suspicious_rows` | `2` | `2` | PASS |
| `silver.per_link.4616309.total_rows` | `2026` | `2026` | PASS |
| `gold.counts.borough_period_metrics_rows` | `35` | `35` | PASS |
| `gold.counts.dst_ambiguous_observations_preserved` | `44` | `44` | PASS |
| `gold.counts.hourly_segment_metrics_rows` | `415` | `415` | PASS |
| `gold.counts.observation_congestion_rows` | `4659` | `4659` | PASS |
| `gold.counts.segment_baselines_rows` | `485` | `485` | PASS |
| `gold.counts.silver_input_rows` | `4659` | `4659` | PASS |
| `gold.baseline_tier_breakdown.link_hour` | `4639` | `4639` | PASS |
| `gold.baseline_tier_breakdown.link_overall` | `20` | `20` | PASS |
| `gold.traffic_condition_breakdown.heavy` | `393` | `393` | PASS |
| `gold.traffic_condition_breakdown.moderate` | `553` | `553` | PASS |
| `gold.traffic_condition_breakdown.normal` | `3558` | `3558` | PASS |
| `gold.traffic_condition_breakdown.severe` | `155` | `155` | PASS |
| `gold.per_link.4616253.avg_congestion_intensity` | `11.03` | `11.03` | PASS |
| `gold.per_link.4616253.heavy` | `117` | `117` | PASS |
| `gold.per_link.4616253.max_congestion_intensity` | `86.01` | `86.01` | PASS |
| `gold.per_link.4616253.moderate` | `143` | `143` | PASS |
| `gold.per_link.4616253.normal` | `1676` | `1676` | PASS |
| `gold.per_link.4616253.observation_count` | `1973` | `1973` | PASS |
| `gold.per_link.4616253.severe` | `37` | `37` | PASS |
| `gold.per_link.4616253.unknown` | `0` | `0` | PASS |
| `gold.per_link.4616267.avg_congestion_intensity` | `13.44` | `13.44` | PASS |
| `gold.per_link.4616267.heavy` | `196` | `196` | PASS |
| `gold.per_link.4616267.max_congestion_intensity` | `84.97` | `84.97` | PASS |
| `gold.per_link.4616267.moderate` | `294` | `294` | PASS |
| `gold.per_link.4616267.normal` | `1399` | `1399` | PASS |
| `gold.per_link.4616267.observation_count` | `1970` | `1970` | PASS |
| `gold.per_link.4616267.severe` | `81` | `81` | PASS |
| `gold.per_link.4616267.unknown` | `0` | `0` | PASS |
| `gold.per_link.4616309.avg_congestion_intensity` | `14.46` | `14.46` | PASS |
| `gold.per_link.4616309.heavy` | `80` | `80` | PASS |
| `gold.per_link.4616309.max_congestion_intensity` | `73.95` | `73.95` | PASS |
| `gold.per_link.4616309.moderate` | `116` | `116` | PASS |
| `gold.per_link.4616309.normal` | `483` | `483` | PASS |
| `gold.per_link.4616309.observation_count` | `716` | `716` | PASS |
| `gold.per_link.4616309.severe` | `37` | `37` | PASS |
| `gold.per_link.4616309.unknown` | `0` | `0` | PASS |

## 2. Row-Level Parity

PASS — All 4659 Silver accepted rows, 1419 quarantine IDs, and 4659 Gold observation_congestion rows match across every field.

## 3. Wall-Clock Timing

| Stage | pandas (s) | PySpark (s) |
|---|---:|---:|
| SparkSession / JVM startup | — | 5.06 |
| Silver | 0.35 | 15.07 |
| Gold | 1.78 | 13.75 |
| **Total (Silver + Gold)** | **2.13** | **28.82** |

> **Note:** On this tiny pilot dataset (6,078 Bronze rows), PySpark is expected to be slower than pandas due to JVM startup, Arrow serialization, and task-scheduling overhead. Spark's throughput and memory benefits appear at larger scale (Phase 5: 125+ links over 3–6 months).
