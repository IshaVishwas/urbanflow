# UrbanFlow Data Dictionary — NYC DOT Traffic Speeds (`i4gi-tjb9`)

This document records empirical findings verified directly against `https://data.cityofnewyork.us/resource/i4gi-tjb9.json` and `https://data.cityofnewyork.us/api/views/i4gi-tjb9.json` via `urbanflow.ingestion.profiler`.

## 1. Dataset Overview

| Attribute | Verified Observation |
| --- | --- |
| Dataset ID | `i4gi-tjb9` |
| Official Name | `DOT Traffic Speeds` (NYC Department of Transportation) |
| Live `count(*)` | `114,561,549` rows (observed `2026-12-08`) |
| Socrata `cachedContents` snapshot | `104,074,901` rows (`0` nulls reported across all 13 columns) |
| Oldest `data_as_of` | `1930-12-09T14:40:47.000` (`link_id=4362251`, corrupt historical outlier; also `2014–2015` sparse rows) |
| Newest `data_as_of` | `2026-12-07T10:43:15.000` (earlier probe) / `2026-12-07T06:13:12.000` (later probe) |
| Active links (`2026-12-06` 24h window) | `125` distinct `link_id`s, top active links reporting `288` rows/day (~5-minute cadence) |

## 2. Schema & Types

In Socrata's SoQL schema, only `data_as_of` is typed as `calendar_date`; numeric-looking columns (`speed`, `travel_time`, `status`, `id`, `link_id`) are stored as `text`.

| Field | Socrata Type | Meaning & Verified Observations |
| --- | --- | --- |
| `:id` | `string` (system) | Internal Socrata row ID (e.g. `row-e4uh-6bbh.iszf`). Suitable and verified for stable `:id > '<cursor>'` keyset pagination. |
| `id` | `text` | Segment/feed identifier (`1`..`453`), **not** unique per observation row. |
| `link_id` | `text` | Road segment identifier (e.g. `4616253`). |
| `data_as_of` | `calendar_date` | Naive ISO-8601 timestamp in **`America/New_York` (EST/EDT)** local time. Proven via DST checks: `2025-03-09` had `0` rows in hour `02` (`1,452` in hours `00, 01, 03, 04, 05`); `2025-11-02` had `2,468` rows in hour `01` vs `1,488` in surrounding hours. |
| `speed` | `text` (float) | Average link speed in **miles per hour (mph)**. Proven across `1,280` valid observations: median `reported_speed / (geom_miles / (travel_time_s / 3600))` = **`0.982`** (vs `0.610–0.611` for km/h). |
| `travel_time` | `text` (int/float) | Link travel time in **seconds**. |
| `status` | `text` | Feed/sensor status code. In `cachedContents`: `"0"` (`83,540,334` = 80.27%) and `"-101"` (`20,534,567` = 19.73%). In Nov 2026: `"0"` (`680,872`) and `"-101"` (`399,470`). `status = "-101"` typically has `speed=0, travel_time=0`, **but can also carry non-zero values** (e.g. `link_id=4616298` with `speed="10.56", travel_time="811"`). **Rule:** never treat `status != "0"` as valid traffic or congestion. |
| `link_points` | `text` | Space-delimited `lat,lon` pairs. Frequently truncated (~255 chars) or missing delimiters (`40.8124306,-73.83621140.81201,-73.836031`). Valid in only `74 / 125` (59.2%) recent links sampled. |
| `encoded_poly_line` | `text` | Google Encoded Polyline. Valid in `106 / 125` (84.8%) links sampled and rescues `47` links where `link_points` is malformed. `link_points` rescues `15` links where `encoded_poly_line` is out-of-NYC-bounds or has a trailing orphan character (e.g. `4616253` ends with orphan `B`). |
| `encoded_poly_line_lvls` | `text` | Polyline zoom levels (e.g. `BBBBBBB`). |
| `owner` | `text` | Reporting agency (`NYC_DOT_LIC`, `MTA Bridges & Tunnels`, `PA-GWBridge`, etc.; includes case variance `PA -Lincoln Tunnel` vs `PA - LINCOLN TUNNEL`). |
| `transcom_id` | `text` | TRANSCOM segment ID (mirrors `link_id` in inspected samples). |
| `borough` | `text` | NYC borough (`Queens`, `Staten Island`, `Manhattan`, `Bronx`, `Brooklyn`, plus `406,745` rows as lowercase `"Staten island"`). |
| `link_name` | `text` | Human-readable corridor & cross-street description. |

## 3. Uniqueness & Deduplication Findings

- Bounded `(link_id, data_as_of)` grouping checks for `2026-11-01`–`2026-11-08` and the DST fall-back hour (`2025-11-02T01:00:00`–`01:59:59`) returned `0` duplicate pairs in those windows.
- Full-history duplicate scan for `link_id='4616253'` timed out at 45s on Socrata.
- **Silver-layer recommendation:** Keep `:id` (`socrata_row_id`) in Bronze as the immutable source row key, and verify `(link_id, data_as_of)` uniqueness locally on ingested Parquet partitions before finalizing Silver deduplication keys (and account for DST fall-back `01:00` local-time ambiguity when converting to UTC).
