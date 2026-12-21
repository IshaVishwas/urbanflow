"""Dataset profiler for verifying NYC DOT i4gi-tjb9 schema, volume, and quality."""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import replace
from pathlib import Path
from typing import Any

from urbanflow.config import load_config
from urbanflow.ingestion.socrata_client import SocrataAPIError, SocrataClient
from urbanflow.logging_setup import configure_logging
from urbanflow.quality.geometry import (
    GeometryCheck,
    decode_encoded_polyline,
    haversine_miles,
    parse_link_points,
)

LOGGER = logging.getLogger("urbanflow.ingestion.profiler")


class DatasetProfiler:
    """Runs targeted verification queries against Socrata dataset i4gi-tjb9."""

    def __init__(self, client: SocrataClient) -> None:
        self.client = client

    def _safe_query(self, label: str, params: dict[str, Any]) -> dict[str, Any]:
        """Run a SoQL query with logging and graceful error capture."""
        LOGGER.info("Running profiler query: %s", label)
        try:
            rows = self.client.query(params)
            LOGGER.info("Completed profiler query: %s (%d rows)", label, len(rows))
            return {"ok": True, "rows": rows}
        except SocrataAPIError as exc:
            LOGGER.warning("Profiler query '%s' failed: %s", label, exc)
            return {"ok": False, "error": str(exc), "status_code": exc.status_code}

    def profile_metadata(self) -> dict[str, Any]:
        """Extract dataset-level documentation, column descriptions, and Socrata cached stats."""
        LOGGER.info("Fetching Socrata view metadata...")
        meta = self.client.fetch_view_metadata()
        columns = []
        for col in meta.get("columns", []):
            cached = col.get("cachedContents") or {}
            columns.append(
                {
                    "field_name": col.get("fieldName"),
                    "name": col.get("name"),
                    "data_type": col.get("dataTypeName"),
                    "description": col.get("description"),
                    "cached_non_null": cached.get("non_null"),
                    "cached_null": cached.get("null"),
                    "cached_cardinality": cached.get("cardinality"),
                    "cached_smallest": cached.get("smallest"),
                    "cached_largest": cached.get("largest"),
                    "cached_top": cached.get("top", [])[:10],
                }
            )
        return {
            "id": meta.get("id"),
            "name": meta.get("name"),
            "description": meta.get("description"),
            "attribution": meta.get("attribution"),
            "rows_updated_at": meta.get("rowsUpdatedAt"),
            "view_last_modified": meta.get("viewLastModified"),
            "metadata_custom": meta.get("metadata", {}).get("custom_fields"),
            "columns": columns,
        }

    def profile_volume_and_segments(self, include_yearly: bool = False) -> dict[str, Any]:
        """Profile overall row counts, date bounds, active links, and optional yearly breakdown."""
        total_rows = self._safe_query("total_row_count", {"$select": "count(*) as total_rows"})
        oldest = self._safe_query(
            "oldest_observation",
            {"$select": "data_as_of, link_id", "$order": "data_as_of ASC", "$limit": 1},
        )
        newest = self._safe_query(
            "newest_observation",
            {"$select": "data_as_of, link_id", "$order": "data_as_of DESC", "$limit": 1},
        )
        pre_2014 = self._safe_query(
            "pre_2014_count",
            {
                "$select": "count(*) as row_count",
                "$where": "data_as_of < '2014-01-01T00:00:00'",
            },
        )

        yearly_counts: list[dict[str, Any]] = []
        if include_yearly:
            for year in range(2014, 2027):
                res = self._safe_query(
                    f"year_count_{year}",
                    {
                        "$select": "count(*) as row_count",
                        "$where": (
                            f"data_as_of between '{year}-01-01T00:00:00' "
                            f"and '{year}-12-31T23:59:59.999'"
                        ),
                    },
                )
                count_val: Any = (
                    int(res["rows"][0]["row_count"])
                    if res["ok"] and res["rows"]
                    else res.get("error")
                )
                yearly_counts.append({"year": year, "row_count": count_val})

        # Active link roster in a bounded 24-hour window (fast index range scan)
        active_links_day = self._safe_query(
            "active_links_2026_12_06",
            {
                "$select": "link_id, borough, owner, link_name, count(*) as row_count",
                "$where": (
                    "data_as_of between '2026-12-06T00:00:00' and '2026-12-06T23:59:59'"
                ),
                "$group": "link_id, borough, owner, link_name",
                "$order": "row_count DESC",
                "$limit": 1000,
            },
        )
        return {
            "total_rows": total_rows,
            "oldest_observation": oldest,
            "newest_observation": newest,
            "pre_2014_count": pre_2014,
            "by_year": yearly_counts if include_yearly else "skipped (use --include-yearly)",
            "active_links_2026_12_06": {
                "ok": active_links_day["ok"],
                "distinct_link_count": len(active_links_day.get("rows", [])),
                "sample_links": active_links_day.get("rows", [])[:15],
                "error": active_links_day.get("error"),
            },
        }

    def profile_status_and_nulls(self) -> dict[str, Any]:
        """Profile status code distributions in a bounded window (speed/travel_time are text)."""
        # Group by status without numeric aggregate on text columns
        status_nov2026 = self._safe_query(
            "status_distribution_nov2026",
            {
                "$select": "status, count(*) as row_count",
                "$where": "data_as_of between '2026-11-01T00:00:00' and '2026-11-30T23:59:59'",
                "$group": "status",
                "$order": "row_count DESC",
            },
        )
        # Pull sample rows for any non-zero status to inspect speed & travel_time directly
        nonzero_status_sample = self._safe_query(
            "nonzero_status_sample",
            {
                "$select": "link_id, data_as_of, status, speed, travel_time, borough, link_name",
                "$where": "status != '0' AND data_as_of >= '2026-12-01T00:00:00'",
                "$order": "data_as_of DESC",
                "$limit": 20,
            },
        )
        return {
            "status_distribution_nov2026": status_nov2026,
            "nonzero_status_sample": nonzero_status_sample,
        }

    def profile_pagination_and_uniqueness(self) -> dict[str, Any]:
        """Verify :id format/pagination stability and test (link_id, data_as_of) uniqueness."""
        page1 = self._safe_query(
            "system_id_page1",
            {
                "$select": ":id, id, link_id, data_as_of",
                "$order": ":id ASC",
                "$limit": 5,
            },
        )
        page2_check: dict[str, Any] = {"tested": False}
        if page1["ok"] and page1["rows"]:
            sample_id = page1["rows"][-1].get(":id")
            if sample_id is not None:
                cursor_expr = (
                    f":id > {sample_id}"
                    if isinstance(sample_id, (int, float))
                    else f":id > '{sample_id}'"
                )
                p2 = self._safe_query(
                    "system_id_page2",
                    {
                        "$select": ":id, id, link_id, data_as_of",
                        "$where": cursor_expr,
                        "$order": ":id ASC",
                        "$limit": 5,
                    },
                )
                p1_ids = {str(r.get(":id")) for r in page1["rows"]}
                p2_ids = {str(r.get(":id")) for r in p2.get("rows", [])} if p2["ok"] else set()
                page2_check = {
                    "tested": True,
                    "cursor_used": cursor_expr,
                    "sample_id_type": type(sample_id).__name__,
                    "sample_id_value": sample_id,
                    "page2_ok": p2["ok"],
                    "page2_rows": p2.get("rows", []),
                    "disjoint_pages": len(p1_ids & p2_ids) == 0 and len(p2_ids) > 0,
                    "error": p2.get("error"),
                }

        # Check (link_id, data_as_of) duplicates during normal week vs DST fall-back hour
        dup_recent_window = self._safe_query(
            "duplicates_recent_nov2026",
            {
                "$select": "link_id, data_as_of, count(*) as cnt",
                "$where": "data_as_of between '2026-11-01T00:00:00' and '2026-11-08T00:00:00'",
                "$group": "link_id, data_as_of",
                "$having": "cnt > 1",
                "$order": "cnt DESC",
                "$limit": 10,
            },
        )
        dup_dst_fallback = self._safe_query(
            "duplicates_dst_fallback_2025_11_02",
            {
                "$select": "link_id, data_as_of, count(*) as cnt",
                "$where": "data_as_of between '2025-11-02T01:00:00' and '2025-11-02T01:59:59'",
                "$group": "link_id, data_as_of",
                "$having": "cnt > 1",
                "$order": "cnt DESC",
                "$limit": 10,
            },
        )
        return {
            "system_id_page1": page1,
            "system_id_pagination_check": page2_check,
            "duplicates_recent_window": dup_recent_window,
            "duplicates_dst_fallback_2025_11_02": dup_dst_fallback,
        }

    def profile_timezone_and_freshness(self) -> dict[str, Any]:
        """Test DST transitions for timezone evidence and inspect latest records."""
        latest = self._safe_query(
            "latest_records",
            {
                "$select": "link_id, data_as_of, speed, travel_time, status",
                "$order": "data_as_of DESC",
                "$limit": 5,
            },
        )
        spring_dst = self._safe_query(
            "dst_spring_forward_2025_03_09",
            {
                "$select": "date_extract_hh(data_as_of) as hour, count(*) as row_count",
                "$where": (
                    "data_as_of between '2025-03-09T00:00:00' and '2025-03-09T05:59:59'"
                ),
                "$group": "hour",
                "$order": "hour ASC",
            },
        )
        fall_dst = self._safe_query(
            "dst_fall_back_2025_11_02",
            {
                "$select": "date_extract_hh(data_as_of) as hour, count(*) as row_count",
                "$where": (
                    "data_as_of between '2025-11-02T00:00:00' and '2025-11-02T04:59:59'"
                ),
                "$group": "hour",
                "$order": "hour ASC",
            },
        )
        return {
            "latest_records": latest,
            "dst_spring_forward_2025_03_09": spring_dst,
            "dst_fall_back_2025_11_02": fall_dst,
        }

    def profile_geometry_and_speed_units(self) -> dict[str, Any]:
        """Compare link_points vs encoded_poly_line reliability and verify speed units."""
        sample_res = self._safe_query(
            "bounded_sample_for_geometry_and_speed",
            {
                "$select": (
                    "link_id, borough, link_name, speed, travel_time, status, "
                    "data_as_of, link_points, encoded_poly_line"
                ),
                "$where": (
                    "data_as_of between '2026-12-07T06:00:00' and '2026-12-07T11:00:00'"
                ),
                "$order": ":id ASC",
                "$limit": 2000,
            },
        )
        if not sample_res["ok"]:
            return sample_res

        rows = sample_res["rows"]
        by_link: dict[str, dict[str, Any]] = {}
        for row in rows:
            lid = str(row.get("link_id") or "")
            if lid and lid not in by_link:
                by_link[lid] = row

        lp_valid = 0
        lp_errors: dict[str, int] = {}
        ep_valid = 0
        ep_errors: dict[str, int] = {}
        ep_rescues_lp = 0
        lp_rescues_ep = 0
        bad_examples: list[dict[str, Any]] = []

        for lid, row in by_link.items():
            lp_chk = parse_link_points(row.get("link_points"))
            ep_chk = decode_encoded_polyline(row.get("encoded_poly_line"))

            if lp_chk.is_valid:
                lp_valid += 1
            else:
                reason = (lp_chk.error_reason or "unknown").split(":")[0].split("(")[0]
                lp_errors[reason] = lp_errors.get(reason, 0) + 1
                if len(bad_examples) < 5:
                    bad_examples.append(
                        {
                            "link_id": lid,
                            "link_name": row.get("link_name"),
                            "lp_error": lp_chk.error_reason,
                            "lp_tail": str(row.get("link_points") or "")[-80:],
                            "ep_valid": ep_chk.is_valid,
                            "ep_point_count": len(ep_chk.points),
                            "ep_error": ep_chk.error_reason,
                        }
                    )

            if ep_chk.is_valid:
                ep_valid += 1
            else:
                reason = (ep_chk.error_reason or "unknown").split(":")[0].split("(")[0]
                ep_errors[reason] = ep_errors.get(reason, 0) + 1

            if not lp_chk.is_valid and ep_chk.is_valid:
                ep_rescues_lp += 1
            if lp_chk.is_valid and not ep_chk.is_valid:
                lp_rescues_ep += 1

        mph_ratios: list[float] = []
        kmh_ratios: list[float] = []
        unit_samples: list[dict[str, Any]] = []

        for row in rows:
            if str(row.get("status")) != "0":
                continue
            try:
                speed = float(row.get("speed") or 0)
                tt = float(row.get("travel_time") or 0)
            except ValueError:
                continue
            if speed <= 0 or tt <= 0:
                continue

            ep_chk = decode_encoded_polyline(row.get("encoded_poly_line"))
            geom_chk = ep_chk if ep_chk.is_valid else parse_link_points(row.get("link_points"))
            if not geom_chk.is_valid:
                continue

            dist_mi = haversine_miles(geom_chk.points)
            if dist_mi < 0.05:
                continue
            dist_km = dist_mi * 1.609344
            implied_mph = dist_mi / (tt / 3600.0)
            implied_kmh = dist_km / (tt / 3600.0)

            mph_ratios.append(speed / implied_mph)
            kmh_ratios.append(speed / implied_kmh)

            if len(unit_samples) < 5:
                unit_samples.append(
                    {
                        "link_id": row.get("link_id"),
                        "link_name": row.get("link_name"),
                        "reported_speed": speed,
                        "travel_time_s": tt,
                        "geom_miles": round(dist_mi, 3),
                        "implied_mph": round(implied_mph, 2),
                        "implied_kmh": round(implied_kmh, 2),
                    }
                )

        mph_ratios.sort()
        kmh_ratios.sort()
        median_mph_ratio = mph_ratios[len(mph_ratios) // 2] if mph_ratios else None
        median_kmh_ratio = kmh_ratios[len(kmh_ratios) // 2] if kmh_ratios else None

        return {
            "sample_rows_analyzed": len(rows),
            "distinct_links_in_sample": len(by_link),
            "link_points_valid_count": lp_valid,
            "link_points_error_breakdown": lp_errors,
            "encoded_poly_line_valid_count": ep_valid,
            "encoded_poly_line_error_breakdown": ep_errors,
            "encoded_poly_line_rescues_malformed_link_points": ep_rescues_lp,
            "link_points_rescues_malformed_encoded_poly_line": lp_rescues_ep,
            "malformed_examples": bad_examples,
            "speed_unit_verification": {
                "valid_observations_checked": len(mph_ratios),
                "median_ratio_reported_over_implied_mph": (
                    round(median_mph_ratio, 4) if median_mph_ratio is not None else None
                ),
                "median_ratio_reported_over_implied_kmh": (
                    round(median_kmh_ratio, 4) if median_kmh_ratio is not None else None
                ),
                "samples": unit_samples,
            },
        }

    def run_full_profile(
        self,
        out_path: Path | None = None,
        include_yearly: bool = False,
    ) -> dict[str, Any]:
        """Execute all verification queries, persisting progress after each section."""
        LOGGER.info("Starting dataset profile for %s", self.client.source.dataset_id)
        report: dict[str, Any] = {}

        sections = [
            ("metadata", self.profile_metadata),
            ("status_and_nulls", self.profile_status_and_nulls),
            ("pagination_and_uniqueness", self.profile_pagination_and_uniqueness),
            ("timezone_and_freshness", self.profile_timezone_and_freshness),
            ("geometry_and_speed_units", self.profile_geometry_and_speed_units),
            ("volume_and_segments", lambda: self.profile_volume_and_segments(include_yearly=include_yearly)),
        ]
        for name, fn in sections:
            report[name] = fn()
            if out_path is not None:
                out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
                LOGGER.info("Updated profile report after section '%s'", name)
        return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Profile NYC DOT Socrata dataset i4gi-tjb9.")
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Optional path to save JSON profile report (defaults to <data_dir>/i4gi_tjb9_profile_report.json).",
    )
    parser.add_argument(
        "--include-yearly",
        action="store_true",
        help="Also run full-dataset per-year count queries (slow on 114M+ rows).",
    )
    args = parser.parse_args(argv)

    cfg = load_config()
    configure_logging(cfg.log_level)

    profiler_source = replace(
        cfg.source,
        request_timeout_seconds=60,
        retry=replace(cfg.source.retry, max_attempts=2, base_backoff_seconds=2.0),
    )

    out_path = args.out or (cfg.data_dir / "i4gi_tjb9_profile_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    with SocrataClient(profiler_source, app_token=cfg.app_token) as client:
        profiler = DatasetProfiler(client)
        profiler.run_full_profile(out_path=out_path, include_yearly=args.include_yearly)

    LOGGER.info("Saved full dataset profile report to %s", out_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
