"""Read-only Silver data coverage report for Sep-Nov 2026 (writes docs/data_coverage_sep_nov_2026.md)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median

from pyspark.sql import functions as F

from urbanflow.spark.config import load_spark_config
from urbanflow.spark.session import get_spark

START_DATE = date(2026, 9, 1)
END_DATE = date(2026, 11, 30)
DST_FALLBACK_DATE = "2026-11-01"


def _all_dates(start: date, end: date) -> list[str]:
    days: list[str] = []
    cur = start
    while cur <= end:
        days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _expected_for_date(date_str: str) -> int:
    return 300 if date_str == DST_FALLBACK_DATE else 288


def main() -> int:
    project_root = Path.cwd().resolve()
    spark_cfg = load_spark_config(project_root=project_root)
    silver_dir = spark_cfg.silver_dir / "traffic_speeds"

    spark = get_spark("urbanflow-coverage-report")
    try:
        df = spark.read.parquet(str(silver_dir)).withColumn(
            "local_date", F.date_format(F.col("data_as_of_local"), "yyyy-MM-dd")
        )

        link_meta_rows = (
            df.groupBy("link_id")
            .agg(
                F.max("borough").alias("borough"),
                F.max("link_name").alias("link_name"),
            )
            .collect()
        )
        link_meta = {
            str(r["link_id"]): (r["borough"] or "Unknown", r["link_name"] or "")
            for r in link_meta_rows
        }

        counts_rows = (
            df.groupBy("link_id", "local_date")
            .agg(F.count("*").cast("long").alias("row_count"))
            .collect()
        )
    finally:
        spark.stop()

    all_dates = _all_dates(START_DATE, END_DATE)
    link_ids = sorted(link_meta.keys())
    counts_map: dict[tuple[str, str], int] = {
        (str(r["link_id"]), str(r["local_date"])): int(r["row_count"]) for r in counts_rows
    }

    # Monthly totals
    monthly_totals: dict[str, int] = {"2026-09": 0, "2026-10": 0, "2026-11": 0}
    for (lid, d_str), cnt in counts_map.items():
        month = d_str[:7]
        if month in monthly_totals:
            monthly_totals[month] += cnt

    # Daily median coverage across all active links
    low_days_by_month: dict[str, list[tuple[str, float, int]]] = {
        "2026-09": [],
        "2026-10": [],
        "2026-11": [],
    }
    for d_str in all_dates:
        exp = _expected_for_date(d_str)
        pcts = [min(100.0, (counts_map.get((lid, d_str), 0) / exp) * 100.0) for lid in link_ids]
        med_pct = median(pcts) if pcts else 0.0
        if med_pct < 80.0:
            day_total = sum(counts_map.get((lid, d_str), 0) for lid in link_ids)
            low_days_by_month[d_str[:7]].append((d_str, med_pct, day_total))

    # Worst 10 links overall
    total_expected_per_link = sum(_expected_for_date(d) for d in all_dates)
    link_coverage: list[tuple[float, str, str, str, int]] = []
    for lid in link_ids:
        total_acc = sum(counts_map.get((lid, d), 0) for d in all_dates)
        cov_pct = (total_acc / total_expected_per_link) * 100.0
        borough, name = link_meta[lid]
        link_coverage.append((cov_pct, lid, borough, name, total_acc))
    link_coverage.sort(key=lambda x: x[0])
    worst_10 = link_coverage[:10]

    oct_low = low_days_by_month["2026-10"]
    if oct_low:
        oct_dates_str = ", ".join(f"{d} ({pct:.1f}%)" for d, pct, _ in oct_low)
        oct_finding = (
            f"October does have {len(oct_low)} low-coverage day(s) below 80% median coverage: "
            f"{oct_dates_str}."
        )
    else:
        oct_finding = "October has no days below 80% median coverage."

    sep_low_cnt = len(low_days_by_month["2026-09"])
    nov_low_cnt = len(low_days_by_month["2026-11"])
    total_all = sum(monthly_totals.values())
    summary_para = (
        f"Across the {len(link_ids)} active links from September 1 to November 30, 2026, "
        f"Spark Silver accepted {total_all:,} observations ({monthly_totals['2026-09']:,} in September, "
        f"{monthly_totals['2026-10']:,} in October, and {monthly_totals['2026-11']:,} in November). "
        f"{oct_finding} "
        f"September had {sep_low_cnt} day(s) and November had {nov_low_cnt} day(s) below 80% median coverage. "
        f"Overall link-level completeness is high, with even the lowest-ranked active link ({worst_10[0][1]}) "
        f"recording {worst_10[0][0]:.2f}% of expected 5-minute observations."
    )

    lines = [
        "# Sep–Nov 2026 Silver Data Coverage Report",
        "",
        f"_Generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')} | Active links: {len(link_ids)} | Expected rows/link: {total_expected_per_link:,}_",
        "",
        "## 1. Summary",
        "",
        summary_para,
        "",
        "## 2. Total Accepted Rows per Month",
        "",
        "| Month | Accepted Rows |",
        "|---|---:|",
        f"| 2026-09 | {monthly_totals['2026-09']:,} |",
        f"| 2026-10 | {monthly_totals['2026-10']:,} |",
        f"| 2026-11 | {monthly_totals['2026-11']:,} |",
        f"| **Total** | **{total_all:,}** |",
        "",
        "## 3. Days with Median Link Coverage < 80%",
        "",
    ]

    for month in ("2026-09", "2026-10", "2026-11"):
        lines.append(f"### {month}")
        low_days = low_days_by_month[month]
        if not low_days:
            lines.append("None — all days had median coverage >= 80%.")
        else:
            lines.append("| Date | Median Coverage (%) | Total Accepted Rows |")
            lines.append("|---|---:|---:|")
            for d_str, med_pct, day_total in low_days:
                lines.append(f"| {d_str} | {med_pct:.2f}% | {day_total:,} |")
        lines.append("")

    lines.extend(
        [
            "## 4. Worst 10 Links by Overall Coverage",
            "",
            "| Rank | link_id | Borough | Link Name | Accepted Rows | Expected Rows | Coverage (%) |",
            "|---:|---|---|---|---:|---:|---:|",
        ]
    )
    for idx, (cov_pct, lid, borough, name, total_acc) in enumerate(worst_10, start=1):
        lines.append(
            f"| {idx} | `{lid}` | {borough} | {name} | {total_acc:,} | {total_expected_per_link:,} | {cov_pct:.2f}% |"
        )
    lines.append("")

    out_path = project_root / "docs" / "data_coverage_sep_nov_2026.md"
    out_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out_path.relative_to(project_root).as_posix()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
