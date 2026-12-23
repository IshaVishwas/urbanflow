# Phase 6: NYC Crash Incident Impact Findings (Sep–Nov 2026)

_Generated: 2026-12-23T16:28:58.382178+00:00 | Runtime: 486.89s | Analysis window (pinned): `2026-09-01 00:00:00` to `2026-11-30 23:59:59` (America/New_York)_

## 1. Headline Result (Primary Specification)

Under the primary rule (3+ consecutive low readings within -10 to +30 minutes), **19.82%** of crash windows (443 / 2,235) triggered a sustained speed drop compared with **12.23%** of placebo windows (1,748 / 14,298), a lift of **+7.6 percentage points** (95% cluster-bootstrap CI: **5.78 to 9.33 pp**; risk ratio **1.621**), corresponding to an estimated **169.9** crash-attributable congestion events (95% CI: 129.2 to 208.5). Note that crash windows also show a smaller pre-crash difference (30.25% vs 26.47%, +3.78 pp in -60 to 0 min), so a clean-start check is reported below.

This provides strong evidence consistent with crashes causing an early-onset increase in highway congestion above normal time-of-week variability.

## 2. Method

- **Detection Rule**: For each `(collision_id, link_id)` pair (`high` or `medium` spatial confidence, inside traffic coverage, excluding DST-ambiguous crashes), we compute `speed_ratio = speed_mph / baseline_speed_mph` from `-60` to `+120` minutes. The primary rule flags an impact when at least **3 consecutive 5-minute readings (>= 15 min)** fall at or below `min(0.80, pre_median_ratio - 0.15)` starting between **-10 and +30 minutes** of the reported crash time. Three readings filter out 1–2 reading blips, and the -10 to +30 min window captures queues forming soon after a crash while allowing for rounded or slightly late-reported NYPD timestamps.
- **Placebo Design**: Each analysed crash-link pair is compared against up to 8 placebo windows on the same link, weekday, and clock time in other weeks, excluding any placebo window within ±3 hours of any matched crash. Subgroup tables compare each subgroup only against the placebo windows paired with that subgroup's crashes.
- **Cluster Bootstrap**: Because multiple crashes and placebo windows on the same road link share traffic patterns, we resample the 84 `link_id` clusters with replacement (1,000 resamples, seed 42) to compute 95% confidence intervals.

## 3. Sensitivity Grid (9 Specifications)

| Rule | Crash Rate (%) | Placebo Rate (%) | Lift (pp) | 95% Cluster CI (pp) | Risk Ratio | Naive z |
|---|---:|---:|---:|---|---:|---:|
| consecutive=2, onset_max=none *(v1)* | 41.88 | 33.19 | +8.69 | [6.68, 10.62] | 1.262 | 8.05 |
| consecutive=2, onset_max=+30m | 25.5 | 17.03 | +8.47 | [6.51, 10.47] | 1.498 | 9.66 |
| consecutive=2, onset_max=+45m | 30.56 | 21.06 | +9.50 | [7.37, 11.42] | 1.451 | 10.03 |
| consecutive=3, onset_max=none | 34.14 | 25.62 | +8.52 | [6.52, 10.42] | 1.333 | 8.46 |
| consecutive=3, onset_max=+30m **(Primary)** | 19.82 | 12.23 | +7.60 | [5.78, 9.33] | 1.621 | 9.85 |
| consecutive=3, onset_max=+45m | 24.38 | 15.59 | +8.80 | [6.74, 10.51] | 1.564 | 10.35 |
| consecutive=4, onset_max=none | 29.49 | 20.8 | +8.69 | [6.59, 10.7] | 1.418 | 9.22 |
| consecutive=4, onset_max=+30m | 17.09 | 9.64 | +7.45 | [5.84, 9.13] | 1.772 | 10.61 |
| consecutive=4, onset_max=+45m | 21.03 | 12.47 | +8.56 | [6.8, 10.19] | 1.686 | 10.97 |

The positive lift holds across all 9 specifications, with the primary rule removing noisy late-window triggers and tightening the risk ratio.

## 4. Falsification & Sanity Checks

### a. Onset Timing Histogram (Unrestricted v1 Rule, 0 to 120 min)

| Onset Bin (min) | Crash Count | Crash Share (%) | Placebo Count | Placebo Share (%) |
|---|---:|---:|---:|---:|
| [0, 10) | 268 | 28.63 | 1176 | 24.78 |
| [10, 20) | 145 | 15.49 | 512 | 10.79 |
| [20, 30) | 115 | 12.29 | 479 | 10.09 |
| [30, 40) | 82 | 8.76 | 409 | 8.62 |
| [40, 50) | 61 | 6.52 | 385 | 8.11 |
| [50, 60) | 52 | 5.56 | 313 | 6.6 |
| [60, 70) | 46 | 4.91 | 323 | 6.81 |
| [70, 80) | 39 | 4.17 | 298 | 6.28 |
| [80, 90) | 40 | 4.27 | 242 | 5.1 |
| [90, 100) | 37 | 3.95 | 255 | 5.37 |
| [100, 110) | 33 | 3.53 | 216 | 4.55 |
| [110, 120] | 18 | 1.92 | 137 | 2.89 |

_Note: The unrestricted v1 rule starts searching at 0 minutes (after the crash time). Crash impacts cluster in the first 0–30 minutes, whereas placebo triggers are spread more evenly across the 120-minute window._

### b. Pre-Crash Window Check (-60 to 0 min)

Crash windows show a higher pre-window drop rate (30.25% vs 26.47%, +3.78 pp, 95% CI [1.64, 5.72]), which likely reflects late-recorded crash timestamps or pre-existing congestion contributing to crashes (reverse causality).

### c. Clean-Start Analysis (Excluding Windows with Pre-Window Impact)

| Group | Crash Rate (%) | Crash N | Placebo Rate (%) | Placebo N | Lift (pp) | 95% Cluster CI (pp) | Risk Ratio |
|---|---:|---:|---:|---:|---:|---|---:|
| Clean-start (`pre_window_impact = false`) | 17.51 | 1,559 | 9.12 | 10,514 | +8.39 | [6.5, 10.43] | 1.92 |

_Even after excluding both crash and placebo windows that already had a pre-window speed drop, the lift remains clearly positive (**+8.39 pp**, 95% CI [6.5, 10.43], RR **1.92**), showing the post-crash slowdown is not merely pre-existing congestion._

### d. Dose-Response (Primary Spec, Paired Subgroups)

| Subgroup | Crash Rate (%) | Placebo Rate (%) | Lift (pp) | 95% Cluster CI (pp) |
|---|---:|---:|---:|---|
| Injury crashes | 21.24 | 12.0 | +9.24 | [6.29, 12.23] |
| Non-injury crashes | 18.45 | 12.44 | +6.01 | [4.1, 8.12] |
| High confidence matches | 21.38 | 11.92 | +9.46 | [7.1, 11.8] |
| Medium confidence matches | 17.81 | 12.62 | +5.19 | [2.28, 7.89] |

_Point estimates are higher for injury crashes and `high` confidence matches, consistent with a physical causal effect. However, injury vs non-injury 95% CIs overlap (no statistically significant difference) and high vs medium confidence 95% CIs overlap (no statistically significant difference)._

### e. Breakdowns by Time Period and Borough (Paired Subgroups)

| Time Period | Crash N | Crash Rate (%) | Placebo Rate (%) | Lift (pp) | 95% Cluster CI (pp) |
|---|---:|---:|---:|---:|---|
| overnight | 373 | 18.23 | 8.65 | +9.58 | [4.83, 14.21] |
| am_peak | 403 | 22.83 | 15.33 | +7.50 | [3.24, 11.87] |
| midday | 573 | 18.5 | 13.44 | +5.06 | [2.04, 8.06] |
| pm_peak | 505 | 19.8 | 12.02 | +7.78 | [3.98, 11.7] |
| evening | 381 | 20.21 | 10.94 | +9.27 | [4.78, 14.15] |

| Borough | Crash N | Crash Rate (%) | Placebo Rate (%) | Lift (pp) | 95% Cluster CI (pp) |
|---|---:|---:|---:|---:|---|
| Bronx | 516 | 18.41 | 11.34 | +7.07 | [3.99, 10.44] |
| Brooklyn | 622 | 19.94 | 10.52 | +9.41 | [7.53, 10.72] |
| Manhattan | 158 | 29.75 | 18.68 | +11.07 | [3.73, 17.63] |
| Queens | 637 | 18.37 | 14.47 | +3.90 | [-0.08, 6.71] |
| Staten Island | 80 | 16.25 | 5.24 | +11.01 | [6.23, 21.25] |
| Unknown | 222 | 21.17 | 10.64 | +10.53 | [1.67, 21.73] |

### f. Continuous Peak Speed Drop

Median `peak_drop_pct` across all analysed windows is **29.64%** for crashes vs **21.41%** for placebo windows; the median paired `excess_peak_drop_pct` is **+3.49 pp** (95% cluster CI: 2.28 to 5.33 pp).

## 5. Recovery & Extra Travel Time (Impacted Crashes, Primary Spec)

Of the **443** impacted crash-segment pairs, **271** recovered within 120 minutes.

| Metric | Median (p50) | p90 |
|---|---:|---:|
| Peak speed drop (%) | 61.04 | 84.52 |
| Recovery time (min, among recovered) | 59.05 | 92.18 |
| Avg extra travel time per trip (s) | 149.15 | 521.99 |

## 6. Direction-Pair Analysis (Primary Spec)

Among **688** crashes analysed on 2 or more links, **186** (**27.0%**) showed an impact on **only one** link, **68** on **multiple** links, and **434** on **neither**.

## 7. Top 10 Most Disruptive Crashes (Primary Spec)

| Crash Time (Local) | Streets | Segment | Peak Drop (%) | Recovery (min) | Extra Travel (s) |
|---|---|---|---:|---:|---:|
| 2026-11-13T04:48:00 | BRUCKNER BLVD & MANOR AVE | BE S CASTLE HILL AVENUE - STRATFORD AVENUE | 95.57 | 75.05 | 235.52 |
| 2026-09-23T05:30:00 | BROOKLYN QUEENS EXPRESSWAY | BQE S - GOW S ALTANTIC AVENUE - 9TH STREET | 94.61 | 78.07 | 394.17 |
| 2026-09-27T17:00:00 | WEST SHORE EXPRESSWAY | WSE S SOUTH AVENUE - VICTORY BOULEVARD | 93.88 | 108.05 | 229.93 |
| 2026-11-16T23:37:00 | ATLANTIC AVE & BROOKLYN QUEENS EXPY | BQE N Atlantic Ave - BKN Bridge Manhattan Side | 93.0 | Not recovered | 668.31 |
| 2026-11-27T17:09:00 | WEST SHORE EXPRESSWAY | WSE N VICTORY BLVD - SOUTH AVENUE | 92.15 | 64.1 | 203.21 |
| 2026-11-18T18:18:00 | STATEN ISLAND EXPRESSWAY | SIE W WOOLEY AVENUE - RICHMOND AVENUE | 91.75 | Not recovered | 560.56 |
| 2026-11-16T14:51:00 | WEST SHORE EXPRESSWAY | WSE N VICTORY BLVD - SOUTH AVENUE | 91.49 | 77.05 | 152.88 |
| 2026-09-18T08:40:00 | FDR DRIVE | FDR N 25th - 63rd St | 91.44 | Not recovered | 1147.18 |
| 2026-10-03T08:31:00 | STATEN ISLAND EXPRESSWAY | SIE W WOOLEY AVENUE - RICHMOND AVENUE | 91.06 | Not recovered | 578.22 |
| 2026-11-05T20:04:00 | MANHATTAN BR UPPER | FDR N Catherine Slip - 25th St | 90.5 | Not recovered | 600.79 |

_Note: Overnight extreme drops often reflect full or multi-lane closures for police crash investigation rather than peak-hour queue buildup._

## 8. Version 1 (Broad Rule)

Version 1 (`consecutive=2, onset_max=None`) flagged **41.88%** of crash windows vs **33.19%** of placebo windows (**+8.69 pp**, 95% CI [6.68, 10.62]; risk ratio 1.262). It was refined because 2 consecutive readings anywhere in +0..+120 min flagged one-third of normal placebo windows and attributed unrelated late drops to crashes.

## 9. Reproducibility (Pinned Input Snapshots)

The published primary result uses pinned Delta Lake versions (`configs/incidents.yaml`) and restricts both crash and placebo windows to `2026-09-01 00:00:00` through `2026-11-30 23:59:59` (`America/New_York`):

| Input Table | Pinned Version |
|---|---:|
| `gold/observation_congestion` | v1 |
| `gold/crash_link_matches` | v1 |
| `gold/dim_links` | v2 |
| `silver/crashes` | v1 |

```bash
docker compose run --rm spark python -m urbanflow.spark.incident_impact_job --write-docs
```

## 10. Robustness: Causal (Past-Only) Baselines

Running the identical primary specification and Sep–Nov 2026 placebo window bounds against `data/delta/gold/live/observation_scores_causal` (`--baseline causal`, strictly past baselines) yields **19.21%** of crash windows vs **12.07%** of placebo windows — a lift of **+7.14 pp** (95% cluster CI: **5.25 to 9.12 pp**; risk ratio **1.591**; 2,421 analysed crash pairs and 15,434 placebo windows, with 582 excluded as `insufficient_data` due to early-September cold-start history). This causal result cannot change when new traffic data arrives later because each observation's baseline uses only strictly prior dates (`local_date < current_date`) and `observation_scores_causal` only appends new observations without rewriting historical scores.

## 11. Updated Data (Through 2026-12-11)

Re-running against the latest unpinned non-causal tables (`observation_congestion` v8, `crash_link_matches` v6, `dim_links` v5, `crashes` v6) with the same Sep–Nov window and placebo bounds gives **20.20%** vs **12.18%** (**+8.03 pp**, 95% cluster CI **6.08 to 9.97 pp**, risk ratio **1.659**, 2,460 analysed pairs, 15,638 placebo windows).

Decomposing the `+281` extra Sep–Nov matched pairs (`3,928` → `4,209`; `+303` eligible pairs) shows **0** came from the 2 new Sep–Nov crashes (`crashes` v1 → v6) and **100%** (`+281` total / `+303` eligible) came from **geometry drift in `dim_links`** (`27` of `84` links changed `encoded_poly_line` points between `v2` and `v5` because `dim_links_job` takes the latest observation's geometry and December rows carried different shapes).

## 12. Limitations

- **Approximate crash timestamps**: NYPD collision timestamps are recorded to the minute and frequently rounded (e.g., to `:00` or `:30`), introducing slight uncertainty around exact onset.
- **Unknown travel direction**: NYPD crash records do not specify direction of travel, so a crash near a divided highway matches both directions.
- **Confounding congestion**: Weather, construction, and downstream bottlenecks can also trigger speed drops; the placebo comparison controls for recurring time-of-week congestion, not one-off non-crash events.
- **Non-causal historical baselines**: Phase 4 baselines use all other dates in the 3-month window (including later dates).
- **October 12, 2026 feed outage**: NYC DOT traffic speeds had a complete 1-day outage on `2026-10-12` (and partial drops on `10-11` and `10-13`), causing crashes in that window to fall into `insufficient_data`.
- **Clustered placebo correlation**: Placebo windows on the same link are not independent across weeks; we use a link-clustered bootstrap to account for within-link correlation.
- **Threshold choice**: Thresholds were chosen by domain reasoning rather than data-mined; the 9-spec sensitivity grid shows the positive lift is robust across parameter choices.
