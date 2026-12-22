# Causal Baselines Validation (Phase 8)

_Generated: 2026-12-22T18:13:23.919297+00:00_

## 2026-11 Causal vs Non-Causal Comparison

- **Compared observations (`2026-11`):** 665,662
- **Condition agreement:** **95.65%**
- **Median absolute baseline difference:** **0.62 mph**

### Confusion Matrix (`2026-11`)

| Non-Causal | Causal | Count |
|---|---|---:|
| heavy | heavy | 24,590 |
| heavy | moderate | 3,578 |
| heavy | normal | 707 |
| heavy | severe | 1,998 |
| heavy | unknown | 3 |
| moderate | heavy | 3,801 |
| moderate | moderate | 40,056 |
| moderate | normal | 7,992 |
| moderate | severe | 355 |
| moderate | unknown | 9 |
| normal | heavy | 1,011 |
| normal | moderate | 7,044 |
| normal | normal | 554,083 |
| normal | severe | 93 |
| normal | unknown | 696 |
| severe | heavy | 1,351 |
| severe | moderate | 148 |
| severe | normal | 155 |
| severe | severe | 17,956 |
| severe | unknown | 36 |

## Cold-Start `insufficient_history` Share by Week (Sep–Nov 2026)

| Week Starting | Total Rows | Insufficient History | Share (%) |
|---|---:|---:|---:|
| 2026-08-31 | 101,658 | 22,731 | 22.36% |
| 2026-09-07 | 133,983 | 53 | 0.04% |
| 2026-09-14 | 129,294 | 74 | 0.06% |
| 2026-09-21 | 127,436 | 106 | 0.08% |
| 2026-09-28 | 133,946 | 5 | 0.0% |
| 2026-10-05 | 130,273 | 38 | 0.03% |
| 2026-10-12 | 107,672 | 0 | 0.0% |
| 2026-10-19 | 144,169 | 2,099 | 1.46% |
| 2026-10-26 | 150,388 | 74 | 0.05% |
| 2026-11-02 | 148,855 | 614 | 0.41% |
| 2026-11-09 | 155,776 | 1 | 0.0% |
| 2026-11-16 | 158,502 | 128 | 0.08% |
| 2026-11-23 | 158,337 | 0 | 0.0% |
| 2026-11-30 | 22,276 | 1 | 0.0% |
