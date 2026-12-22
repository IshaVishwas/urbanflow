"""PySpark road-segment geometry dimension job -> Delta table + GeoJSON."""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from typing import Any

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
)

from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.quality.geometry import (
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LON_MAX,
    NYC_LON_MIN,
    decode_encoded_polyline,
    haversine_miles,
    parse_link_points,
)
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.dim_links_job")

SHORT_LINE_THRESHOLD_MILES = 0.05

DIM_LINKS_SCHEMA = StructType(
    [
        StructField("link_id", StringType(), nullable=False),
        StructField("link_name", StringType(), nullable=True),
        StructField("borough", StringType(), nullable=True),
        StructField("owner", StringType(), nullable=True),
        StructField("geometry_source", StringType(), nullable=False),
        StructField("point_count", IntegerType(), nullable=False),
        StructField(
            "points",
            ArrayType(
                StructType(
                    [
                        StructField("lat", DoubleType(), nullable=False),
                        StructField("lon", DoubleType(), nullable=False),
                    ]
                )
            ),
            nullable=False,
        ),
        StructField("centroid_lat", DoubleType(), nullable=True),
        StructField("centroid_lon", DoubleType(), nullable=True),
        StructField("min_lat", DoubleType(), nullable=True),
        StructField("max_lat", DoubleType(), nullable=True),
        StructField("min_lon", DoubleType(), nullable=True),
        StructField("max_lon", DoubleType(), nullable=True),
        StructField("length_miles", DoubleType(), nullable=False),
        StructField("first_seen_local", TimestampNTZType(), nullable=False),
        StructField("last_seen_local", TimestampNTZType(), nullable=False),
        StructField("geometry_quality_flag", StringType(), nullable=False),
    ]
)


def _in_nyc_bbox(lat: float, lon: float) -> bool:
    return NYC_LAT_MIN <= lat <= NYC_LAT_MAX and NYC_LON_MIN <= lon <= NYC_LON_MAX


def repair_link_points(raw_points: str | None) -> list[tuple[float, float]]:
    """Parse complete lat,lon pairs, split unambiguous glued pairs, and drop trailing fragments."""
    if not raw_points or not isinstance(raw_points, str):
        return []
    points: list[tuple[float, float]] = []
    for token in raw_points.strip().split():
        parts = token.split(",")
        if len(parts) == 2:
            try:
                lat, lon = float(parts[0]), float(parts[1])
            except ValueError:
                continue
            if _in_nyc_bbox(lat, lon):
                points.append((lat, lon))
        elif len(parts) == 3:
            try:
                lat1, lon2 = float(parts[0]), float(parts[2])
            except ValueError:
                continue
            if not (NYC_LAT_MIN <= lat1 <= NYC_LAT_MAX and NYC_LON_MIN <= lon2 <= NYC_LON_MAX):
                continue
            mid = parts[1]
            valid_splits: list[tuple[float, float]] = []
            for k in range(1, len(mid)):
                try:
                    lon1, lat2 = float(mid[:k]), float(mid[k:])
                except ValueError:
                    continue
                if _in_nyc_bbox(lat1, lon1) and _in_nyc_bbox(lat2, lon2):
                    valid_splits.append((lon1, lat2))
            if len(valid_splits) == 1:
                lon1, lat2 = valid_splits[0]
                points.append((lat1, lon1))
                points.append((lat2, lon2))
    return points if len(points) >= 2 else []


def repair_encoded_polyline(encoded: str | None) -> list[tuple[float, float]]:
    """Retry polyline decoding after dropping 1, 2, or 3 trailing characters."""
    if not encoded or not isinstance(encoded, str):
        return []
    chk = decode_encoded_polyline(encoded)
    if chk.is_valid:
        return chk.points
    for trim in (1, 2, 3):
        if len(encoded) > trim:
            chk = decode_encoded_polyline(encoded[:-trim])
            if chk.is_valid:
                return chk.points
    return []


def choose_best_geometry(
    link_points: str | None,
    encoded_poly_line: str | None,
) -> tuple[str, list[tuple[float, float]]]:
    """Decode both representations and prefer encoded_poly_line when valid with >= points."""
    ep = decode_encoded_polyline(encoded_poly_line)
    lp = parse_link_points(link_points)

    if ep.is_valid and (not lp.is_valid or len(ep.points) >= len(lp.points)):
        return "encoded_poly_line", ep.points
    if lp.is_valid:
        return "link_points", lp.points
    return "none", []


class DimLinksJob:
    """Build one-row-per-link road-segment geometry dimension from Silver traffic_speeds."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        spark: SparkSession | None = None,
        silver_traffic_dir: Path | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self._external_spark = spark
        self.silver_traffic_dir = silver_traffic_dir or (spark_cfg.silver_dir / "traffic_speeds")
        self.dim_links_dir = spark_cfg.gold_dir / "dim_links"
        self.geojson_path = spark_cfg.gold_dir / "dim_links.geojson"

    def run(self) -> dict[str, Any]:
        if not self.silver_traffic_dir.exists():
            raise FileNotFoundError(
                f"Silver traffic_speeds directory not found: {self.silver_traffic_dir}"
            )

        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-dim-links", delta=True)

        try:
            silver_df = spark.read.format("delta").load(str(self.silver_traffic_dir))

            seen_df = silver_df.groupBy("link_id").agg(
                F.min("data_as_of_local").alias("first_seen_local"),
                F.max("data_as_of_local").alias("last_seen_local"),
            )

            # Pick the most recent Silver row with valid geometry (fallback to most recent overall)
            cand_win = Window.partitionBy("link_id").orderBy(
                F.col("has_valid_geometry").desc(),
                F.col("data_as_of_local").desc(),
                F.col("socrata_row_id").desc(),
            )
            candidates = (
                silver_df.withColumn("_rn", F.row_number().over(cand_win))
                .filter(F.col("_rn") == 1)
                .select(
                    "link_id",
                    "link_name",
                    "borough",
                    "owner",
                    "link_points",
                    "encoded_poly_line",
                )
                .join(seen_df, on="link_id", how="inner")
                .orderBy("link_id")
                .collect()
            )

            # First pass: decode standard geometry per link
            decoded_by_link: dict[str, tuple[str, list[tuple[float, float]], bool]] = {}
            unusable_links: list[str] = []
            for r in candidates:
                lid = str(r["link_id"])
                geom_src, pts = choose_best_geometry(r["link_points"], r["encoded_poly_line"])
                decoded_by_link[lid] = (geom_src, pts, False)
                if len(pts) < 2:
                    unusable_links.append(lid)

            # Lenient repair pass ONLY for links without a valid geometry
            if unusable_links:
                repair_rows = (
                    silver_df.filter(F.col("link_id").isin(unusable_links))
                    .select("link_id", "link_points", "encoded_poly_line")
                    .distinct()
                    .collect()
                )
                best_repaired: dict[str, tuple[str, list[tuple[float, float]]]] = {}
                for rr in repair_rows:
                    lid = str(rr["link_id"])
                    ep_pts = repair_encoded_polyline(rr["encoded_poly_line"])
                    lp_pts = repair_link_points(rr["link_points"])
                    if len(ep_pts) >= 2 and len(ep_pts) >= len(lp_pts):
                        cand = ("polyline_repaired", ep_pts)
                    elif len(lp_pts) >= 2:
                        cand = ("link_points_repaired", lp_pts)
                    else:
                        continue
                    prev = best_repaired.get(lid)
                    if prev is None or len(cand[1]) > len(prev[1]):
                        best_repaired[lid] = cand
                for lid, (src, pts) in best_repaired.items():
                    decoded_by_link[lid] = (src, pts, True)

            dim_rows: list[tuple[Any, ...]] = []
            geojson_features: list[dict[str, Any]] = []
            source_counts: dict[str, int] = {}
            flag_counts: dict[str, int] = {}
            lengths: list[float] = []
            point_summary: list[tuple[int, str, str]] = []

            for r in candidates:
                lid = str(r["link_id"])
                geom_src, pts, was_repaired = decoded_by_link[lid]
                pt_count = len(pts)

                if pt_count >= 2:
                    lats = [p[0] for p in pts]
                    lons = [p[1] for p in pts]
                    c_lat = sum(lats) / pt_count
                    c_lon = sum(lons) / pt_count
                    min_lat, max_lat = min(lats), max(lats)
                    min_lon, max_lon = min(lons), max(lons)
                    length_mi = round(haversine_miles(pts), 4)
                    if was_repaired:
                        flag = "repaired"
                    elif length_mi < SHORT_LINE_THRESHOLD_MILES:
                        flag = "short_line"
                    else:
                        flag = "ok"
                    geojson_features.append(
                        {
                            "type": "Feature",
                            "properties": {
                                "link_id": lid,
                                "link_name": r["link_name"],
                            },
                            "geometry": {
                                "type": "LineString",
                                "coordinates": [[lon, lat] for lat, lon in pts],
                            },
                        }
                    )
                else:
                    c_lat = c_lon = min_lat = max_lat = min_lon = max_lon = None
                    length_mi = 0.0
                    flag = "few_points"

                source_counts[geom_src] = source_counts.get(geom_src, 0) + 1
                flag_counts[flag] = flag_counts.get(flag, 0) + 1
                lengths.append(length_mi)
                point_summary.append((pt_count, str(r["link_id"]), str(r["link_name"] or "")))

                pts_structs = [{"lat": float(lat), "lon": float(lon)} for lat, lon in pts]
                dim_rows.append(
                    (
                        str(r["link_id"]),
                        r["link_name"],
                        r["borough"],
                        r["owner"],
                        geom_src,
                        pt_count,
                        pts_structs,
                        c_lat,
                        c_lon,
                        min_lat,
                        max_lat,
                        min_lon,
                        max_lon,
                        float(length_mi),
                        r["first_seen_local"],
                        r["last_seen_local"],
                        flag,
                    )
                )

            dim_df = spark.createDataFrame(dim_rows, schema=DIM_LINKS_SCHEMA)
            self.dim_links_dir.mkdir(parents=True, exist_ok=True)
            (
                dim_df.coalesce(1)
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(self.dim_links_dir))
            )

            geojson_payload = {
                "type": "FeatureCollection",
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "features": geojson_features,
            }
            atomic_write_json(self.geojson_path, geojson_payload)

            point_summary.sort(key=lambda x: (x[0], x[1]))
            summary = {
                "link_count": len(dim_rows),
                "geometry_source_counts": dict(sorted(source_counts.items())),
                "quality_flag_counts": dict(sorted(flag_counts.items())),
                "length_miles": {
                    "min": min(lengths) if lengths else 0.0,
                    "median": round(median(lengths), 4) if lengths else 0.0,
                    "max": max(lengths) if lengths else 0.0,
                },
                "fewest_points_5": [
                    {"link_id": lid, "point_count": cnt, "link_name": name}
                    for cnt, lid, name in point_summary[:5]
                ],
            }
            LOGGER.info("dim_links complete: %d links written to %s", len(dim_rows), self.dim_links_dir)
            return summary
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build UrbanFlow dim_links Delta table and GeoJSON.")
    parser.parse_args(argv)

    spark_cfg = load_spark_config(output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    summary = DimLinksJob(spark_cfg).run()

    print(f"dim_links count: {summary['link_count']}")
    print(f"geometry_source counts: {summary['geometry_source_counts']}")
    print(f"quality_flag counts: {summary['quality_flag_counts']}")
    print(f"length_miles (min/median/max): {summary['length_miles']}")
    print("5 links with fewest points:")
    for item in summary["fewest_points_5"]:
        print(f"  {item['link_id']}: {item['point_count']} pts ({item['link_name']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
