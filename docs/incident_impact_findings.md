# Phase 6: NYC Crash Incident Impact Findings (Sep–Nov 2026)

_Generated: 2026-12-22T14:16:32.216819+00:00 | Runtime: 110.68s_

## 1. Key Result: Crash vs. Placebo Impact Rate

Across **2,235** analysed crash-segment pairs, **936** (**41.88%**) showed a sustained speed drop, compared with **33.19%** across **14,298** same-link, same-weekday, same-clock-time placebo windows (a **+8.69 percentage point** lift over baseline traffic variability).

## 2. Analysis Funnel

| Stage | Pairs |
|---|---:|
| Matched pairs (`crash_link_matches`) | 3,928 |
| In scope (`high`/`medium` confidence & in traffic coverage) | 2,703 |
| Excluded: DST-ambiguous crash timestamp | 3 |
| Excluded: insufficient pre/post observations | 465 |
| **Analysed pairs** | **2,235** |
| Pre-congested (flagged, still measured) | 221 |

## 3. Severity & Recovery (Impacted Crashes Only)

Of the **936** impacted crash-segment pairs, **495** recovered within the 120-minute post-window.

| Metric | Median (p50) | p90 |
|---|---:|---:|
| Peak speed drop (%) | 53.61 | 81.22 |
| Recovery time (min, among recovered) | 63.07 | 99.05 |
| Avg extra travel time per trip (s) | 102.91 | 475.1 |

## 4. Breakdowns

### By Time Period

| time_period | Analysed | Impacted | Crash Rate (%) | Placebo Rate (%) | Median Peak Drop (%, Impacted) |
|---|---:|---:|---:|---:|---:|
| midday | 573 | 228 | 39.79 | 35.52 | 53.39 |
| pm_peak | 505 | 212 | 41.98 | 33.1 | 48.1 |
| am_peak | 403 | 201 | 49.88 | 40.02 | 53.59 |
| evening | 381 | 148 | 38.85 | 29.32 | 57.56 |
| overnight | 373 | 147 | 39.41 | 28.42 | 58.76 |

### By Injury vs. Non-Injury

| severity | Analysed | Impacted | Crash Rate (%) | Placebo Rate (%) | Median Peak Drop (%, Impacted) |
|---|---:|---:|---:|---:|---:|
| non_injury | 1,138 | 456 | 40.07 | 33.87 | 53.12 |
| injury | 1,097 | 480 | 43.76 | 33.2 | 54.75 |

### By Match Confidence

| match_confidence | Analysed | Impacted | Crash Rate (%) | Placebo Rate (%) | Median Peak Drop (%, Impacted) |
|---|---:|---:|---:|---:|---:|
| high | 1,258 | 548 | 43.56 | 33.28 | 56.79 |
| medium | 977 | 388 | 39.71 | 33.88 | 50.01 |

### By Borough

| borough | Analysed | Impacted | Crash Rate (%) | Placebo Rate (%) | Median Peak Drop (%, Impacted) |
|---|---:|---:|---:|---:|---:|
| Queens | 637 | 276 | 43.33 | 36.76 | 52.26 |
| Brooklyn | 622 | 254 | 40.84 | 31.15 | 53.34 |
| Bronx | 516 | 193 | 37.4 | 29.57 | 52.94 |
| Unknown | 222 | 102 | 45.95 | 35.09 | 53.67 |
| Manhattan | 158 | 87 | 55.06 | 46.37 | 73.25 |
| Staten Island | 80 | 24 | 30.0 | 22.07 | 62.38 |

## 5. Direction-Pair Analysis (Crashes Matched to 2+ Links)

Among **688** crashes analysed on 2 or more links (typically opposite directions of an expressway), **267** (**38.8%**) showed an impact on **only one** link, **184** on **multiple** links, and **237** on **neither**.

## 6. Top 10 Most Disruptive Crashes

| Crash Time (Local) | Streets | Segment | Peak Drop (%) | Recovery (min) | Extra Travel (s) |
|---|---|---|---:|---:|---:|
| 2026-10-16T02:18:00 | FDR DRIVE | FDR N 25th - 63rd St | 96.98 | 50.05 | 399.18 |
| 2026-11-13T04:48:00 | BRUCKNER BLVD & MANOR AVE | BE S CASTLE HILL AVENUE - STRATFORD AVENUE | 95.57 | 75.05 | 235.52 |
| 2026-09-23T05:30:00 | BROOKLYN QUEENS EXPRESSWAY | BQE S - GOW S ALTANTIC AVENUE - 9TH STREET | 94.61 | 78.07 | 394.17 |
| 2026-09-27T17:00:00 | WEST SHORE EXPRESSWAY | WSE S SOUTH AVENUE - VICTORY BOULEVARD | 93.88 | 108.05 | 229.93 |
| 2026-10-21T22:52:00 | CROSS BRONX EXPY RAMP | CBE W MORRIS AVE - GWB W AMSTERDAM AVE (L/LVL) | 93.66 | Not recovered | 597.91 |
| 2026-11-16T23:37:00 | ATLANTIC AVE & BROOKLYN QUEENS EXPY | BQE N Atlantic Ave - BKN Bridge Manhattan Side | 93.0 | Not recovered | 668.31 |
| 2026-11-27T17:09:00 | WEST SHORE EXPRESSWAY | WSE N VICTORY BLVD - SOUTH AVENUE | 92.15 | 64.1 | 203.21 |
| 2026-11-18T18:18:00 | STATEN ISLAND EXPRESSWAY | SIE W WOOLEY AVENUE - RICHMOND AVENUE | 91.75 | Not recovered | 560.56 |
| 2026-11-16T14:51:00 | WEST SHORE EXPRESSWAY | WSE N VICTORY BLVD - SOUTH AVENUE | 91.49 | 77.05 | 152.88 |
| 2026-09-18T08:40:00 | FDR DRIVE | FDR N 25th - 63rd St | 91.44 | Not recovered | 1147.18 |

## 7. Limitations

- **Approximate crash timestamps**: NYPD collision timestamps are recorded to the minute and frequently rounded (e.g., to `:00` or `:30`), introducing slight uncertainty around exact onset.
- **Unknown travel direction**: NYPD crash records do not specify direction of travel, so a crash near a divided highway matches both directions; the direction-pair analysis helps separate single-direction impacts from rubbernecking or shared-corridor congestion.
- **Confounding congestion**: Weather, construction, and downstream bottlenecks can also trigger speed drops; the placebo comparison controls for recurring time-of-week congestion, not one-off non-crash events.
- **Non-causal historical baselines**: Phase 4 baselines use all other dates in the 3-month window (including later dates), which is appropriate for retrospective evaluation rather than real-time scoring.
- **October 12, 2026 feed outage**: NYC DOT traffic speeds had a complete 1-day outage on `2026-10-12` (and partial drops on `10-11` and `10-13`), causing crashes in that window to fall into `insufficient_data`.
