"""PySpark spatial matching job: Silver crashes x dim_links -> crash_link_matches."""

from __future__ import annotations

import argparse
import logging
import math
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.crash_match_job")

# Local planar projection centered on NYC (40.70, -73.95); error < 0.3% at city scale.
NYC_PROJ_LAT0 = 40.70
NYC_PROJ_LON0 = -73.95
METERS_PER_DEG_LAT = 110574.0
METERS_PER_DEG_LON = math.cos(math.radians(NYC_PROJ_LAT0)) * 111320.0


@dataclass(frozen=True)
class IncidentsConfig:
    """Spatial matching thresholds."""

    match_threshold_m: float = 150.0
    high_confidence_m: float = 50.0
    sensitivity_thresholds_m: tuple[float, ...] = (50.0, 100.0, 150.0, 250.0)


def load_incidents_config(path: Path) -> IncidentsConfig:
    if not path.exists():
        return IncidentsConfig()
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    inc = raw.get("incidents", raw)
    return IncidentsConfig(
        match_threshold_m=float(inc.get("match_threshold_m", 150.0)),
        high_confidence_m=float(inc.get("high_confidence_m", 50.0)),
        sensitivity_thresholds_m=tuple(
            float(x) for x in inc.get("sensitivity_thresholds_m", [50.0, 100.0, 150.0, 250.0])
        ),
    )


def load_street_aliases(path: Path) -> dict[str, list[str]]:
    if not path.exists():
        return {}
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    aliases_raw = raw.get("aliases", {})
    return {
        str(k).upper(): [str(v).upper() for v in vals]
        for k, vals in aliases_raw.items()
    }


def _normalize_text(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9 ]", " ", text.upper())).strip()


def resolve_link_aliases(
    link_name: str | None,
    aliases: dict[str, list[str]],
) -> list[str]:
    """Return normalized street-name fragments matching abbreviations in link_name."""
    if not link_name:
        return []
    upper_name = link_name.upper()
    norm_name = _normalize_text(link_name)
    fragments: list[str] = []
    for key, frags in aliases.items():
        norm_key = _normalize_text(key)
        # Match multi-word aliases anywhere or single-token abbreviations on word boundaries
        if " " in norm_key:
            matched = norm_key in norm_name
        else:
            matched = bool(re.search(rf"(?<![A-Z0-9]){re.escape(key)}(?![A-Z0-9])", upper_name))
        if matched:
            for f in frags:
                nf = _normalize_text(f)
                if nf and nf not in fragments:
                    fragments.append(nf)
    return fragments


def _norm_street_col(col_name: str) -> Column:
    return F.trim(
        F.regexp_replace(
            F.regexp_replace(F.upper(F.coalesce(F.col(col_name), F.lit(""))), r"[^A-Z0-9 ]", " "),
            r"\s+",
            " ",
        )
    )


def _street_matches_expr(col_name: str) -> Column:
    norm_col = _norm_street_col(col_name)
    return (norm_col != F.lit("")) & F.exists(
        F.col("alias_fragments"), lambda frag: norm_col.contains(frag)
    )


def _enrich_matched_pairs(
    ranked_pairs: DataFrame,
    crashes_proj: DataFrame,
    links_df: DataFrame,
    alias_df: DataFrame,
    incidents_cfg: IncidentsConfig,
) -> DataFrame:
    link_info = links_df.select(
        F.col("link_id"),
        F.col("link_name"),
        F.col("borough").alias("link_borough"),
        F.col("first_seen_local"),
        F.col("last_seen_local"),
    ).join(alias_df, on="link_id", how="left")

    return (
        ranked_pairs.join(crashes_proj, on="collision_id", how="inner")
        .join(link_info, on="link_id", how="inner")
        .withColumn("_m_on", _street_matches_expr("on_street_name"))
        .withColumn("_m_cross", _street_matches_expr("cross_street_name"))
        .withColumn("_m_off", _street_matches_expr("off_street_name"))
        .withColumn("name_match", F.col("_m_on") | F.col("_m_cross") | F.col("_m_off"))
        .withColumn(
            "matched_street",
            F.when(F.col("_m_on"), F.col("on_street_name"))
            .when(F.col("_m_cross"), F.col("cross_street_name"))
            .when(F.col("_m_off"), F.col("off_street_name"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "match_confidence",
            F.when(
                F.col("name_match") & (F.col("distance_m") <= F.lit(incidents_cfg.high_confidence_m)),
                F.lit("high"),
            )
            .when(
                F.col("name_match") | (F.col("distance_m") <= F.lit(incidents_cfg.high_confidence_m)),
                F.lit("medium"),
            )
            .otherwise(F.lit("low")),
        )
        .withColumn(
            "in_traffic_coverage",
            F.col("crash_datetime_local").between(
                F.col("first_seen_local"), F.col("last_seen_local")
            ),
        )
        .withColumn("distance_m", F.bround(F.col("distance_m"), 2))
        .select(
            "collision_id",
            "link_id",
            "link_name",
            "link_borough",
            "distance_m",
            "distance_rank",
            "is_nearest",
            "name_match",
            "matched_street",
            "match_confidence",
            "in_traffic_coverage",
            "crash_datetime_local",
            "crash_date_local",
            "crash_hour",
            "is_dst_ambiguous",
            "borough",
            "on_street_name",
            "cross_street_name",
            "persons_injured",
            "persons_killed",
            "is_injury",
            "is_fatal",
            "latitude",
            "longitude",
        )
    )


def match_crashes_to_links(
    spark: SparkSession,
    crashes_df: DataFrame,
    links_df: DataFrame,
    incidents_cfg: IncidentsConfig,
    aliases: dict[str, list[str]],
) -> DataFrame:
    """Reusable spatial crash-to-segment matcher for any subset of Silver crashes."""
    link_meta_rows = links_df.select("link_id", "link_name").collect()
    alias_rows = [
        (str(r["link_id"]), resolve_link_aliases(r["link_name"], aliases))
        for r in link_meta_rows
    ]
    alias_df = spark.createDataFrame(
        alias_rows,
        schema="link_id STRING, alias_fragments ARRAY<STRING>",
    )

    thresh = incidents_cfg.match_threshold_m
    dlat = thresh / METERS_PER_DEG_LAT
    dlon = thresh / METERS_PER_DEG_LON

    segments_df = (
        links_df.select(
            F.col("link_id"),
            F.col("min_lat"),
            F.col("max_lat"),
            F.col("min_lon"),
            F.col("max_lon"),
            F.explode(
                F.arrays_zip(
                    F.slice(F.col("points"), 1, F.size("points") - 1),
                    F.slice(F.col("points"), 2, F.size("points") - 1),
                )
            ).alias("_seg"),
        )
        .select(
            F.col("link_id"),
            F.col("min_lat"),
            F.col("max_lat"),
            F.col("min_lon"),
            F.col("max_lon"),
            ((F.col("_seg.0.lon") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("ax"),
            ((F.col("_seg.0.lat") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("ay"),
            ((F.col("_seg.1.lon") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("bx"),
            ((F.col("_seg.1.lat") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("by"),
        )
    )

    crashes_proj = crashes_df.select(
        "collision_id",
        "crash_datetime_local",
        "crash_date_local",
        "crash_hour",
        "is_dst_ambiguous",
        "borough",
        "on_street_name",
        "cross_street_name",
        "off_street_name",
        F.coalesce(F.col("number_of_persons_injured"), F.lit(0)).alias("persons_injured"),
        F.coalesce(F.col("number_of_persons_killed"), F.lit(0)).alias("persons_killed"),
        "is_injury",
        "is_fatal",
        "latitude",
        "longitude",
        ((F.col("longitude") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("px"),
        ((F.col("latitude") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("py"),
    )

    dx = F.col("bx") - F.col("ax")
    dy = F.col("by") - F.col("ay")
    len_sq = dx * dx + dy * dy
    t_param = F.when(len_sq == F.lit(0.0), F.lit(0.0)).otherwise(
        F.least(
            F.lit(1.0),
            F.greatest(
                F.lit(0.0),
                ((F.col("px") - F.col("ax")) * dx + (F.col("py") - F.col("ay")) * dy) / len_sq,
            ),
        )
    )
    cx = F.col("ax") + t_param * dx
    cy = F.col("ay") + t_param * dy
    seg_dist = F.sqrt((F.col("px") - cx) * (F.col("px") - cx) + (F.col("py") - cy) * (F.col("py") - cy))

    matched_pairs = (
        crashes_proj.join(
            segments_df,
            on=(
                (F.col("latitude") >= F.col("min_lat") - F.lit(dlat))
                & (F.col("latitude") <= F.col("max_lat") + F.lit(dlat))
                & (F.col("longitude") >= F.col("min_lon") - F.lit(dlon))
                & (F.col("longitude") <= F.col("max_lon") + F.lit(dlon))
            ),
            how="inner",
        )
        .withColumn("_seg_dist", seg_dist)
        .groupBy("collision_id", "link_id")
        .agg(F.min("_seg_dist").alias("distance_m"))
        .filter(F.col("distance_m") <= F.lit(thresh))
    )

    rank_win = Window.partitionBy("collision_id").orderBy(
        F.col("distance_m").asc(), F.col("link_id").asc()
    )
    ranked_pairs = matched_pairs.withColumn("distance_rank", F.row_number().over(rank_win)).withColumn(
        "is_nearest", F.col("distance_rank") == F.lit(1)
    )
    return _enrich_matched_pairs(ranked_pairs, crashes_proj, links_df, alias_df, incidents_cfg)


class CrashMatchJob:
    """Match accepted Silver crashes to dim_links road segments."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        incidents_cfg: IncidentsConfig,
        aliases: dict[str, list[str]],
        spark: SparkSession | None = None,
        crashes_silver_dir: Path | None = None,
        dim_links_dir: Path | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.incidents_cfg = incidents_cfg
        self.aliases = aliases
        self._external_spark = spark
        self.crashes_silver_dir = crashes_silver_dir or (spark_cfg.silver_dir / "crashes")
        self.dim_links_dir = dim_links_dir or (spark_cfg.gold_dir / "dim_links")
        self.matches_dir = spark_cfg.gold_dir / "crash_link_matches"
        self.geojson_path = spark_cfg.gold_dir / "crash_link_matches.geojson"
        self.reports_dir = spark_cfg.gold_dir / "_reports"

    def run(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-crash-match", delta=True)

        try:
            crashes_df = spark.read.format("delta").load(str(self.crashes_silver_dir)).cache()
            links_df = (
                spark.read.format("delta")
                .load(str(self.dim_links_dir))
                .filter(F.col("point_count") >= 2)
                .cache()
            )

            total_crashes = crashes_df.count()

            # Build per-link alias fragments on the driver (at most ~84 rows)
            link_meta_rows = links_df.select("link_id", "link_name").collect()
            alias_rows: list[tuple[str, list[str]]] = []
            unmapped_links: list[str] = []
            for r in link_meta_rows:
                lid = str(r["link_id"])
                lname = r["link_name"]
                frags = resolve_link_aliases(lname, self.aliases)
                if not frags:
                    unmapped_links.append(f"{lid}: {lname}")
                alias_rows.append((lid, frags))

            alias_df = spark.createDataFrame(
                alias_rows,
                schema="link_id STRING, alias_fragments ARRAY<STRING>",
            )

            max_thresh = max(
                self.incidents_cfg.match_threshold_m,
                *self.incidents_cfg.sensitivity_thresholds_m,
            )
            dlat = max_thresh / METERS_PER_DEG_LAT
            dlon = max_thresh / METERS_PER_DEG_LON

            # Explode each usable link's points into consecutive segments
            segments_df = (
                links_df.select(
                    F.col("link_id"),
                    F.col("min_lat"),
                    F.col("max_lat"),
                    F.col("min_lon"),
                    F.col("max_lon"),
                    F.explode(
                        F.arrays_zip(
                            F.slice(F.col("points"), 1, F.size("points") - 1),
                            F.slice(F.col("points"), 2, F.size("points") - 1),
                        )
                    ).alias("_seg"),
                )
                .select(
                    F.col("link_id"),
                    F.col("min_lat"),
                    F.col("max_lat"),
                    F.col("min_lon"),
                    F.col("max_lon"),
                    ((F.col("_seg.0.lon") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("ax"),
                    ((F.col("_seg.0.lat") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("ay"),
                    ((F.col("_seg.1.lon") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("bx"),
                    ((F.col("_seg.1.lat") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("by"),
                )
            )

            crashes_proj = crashes_df.select(
                "collision_id",
                "crash_datetime_local",
                "crash_date_local",
                "crash_hour",
                "is_dst_ambiguous",
                "borough",
                "on_street_name",
                "cross_street_name",
                "off_street_name",
                F.coalesce(F.col("number_of_persons_injured"), F.lit(0)).alias("persons_injured"),
                F.coalesce(F.col("number_of_persons_killed"), F.lit(0)).alias("persons_killed"),
                "is_injury",
                "is_fatal",
                "latitude",
                "longitude",
                ((F.col("longitude") - F.lit(NYC_PROJ_LON0)) * F.lit(METERS_PER_DEG_LON)).alias("px"),
                ((F.col("latitude") - F.lit(NYC_PROJ_LAT0)) * F.lit(METERS_PER_DEG_LAT)).alias("py"),
            )

            # Bbox pre-filter + exact point-to-segment distance
            dx = F.col("bx") - F.col("ax")
            dy = F.col("by") - F.col("ay")
            len_sq = dx * dx + dy * dy
            t_param = F.when(len_sq == F.lit(0.0), F.lit(0.0)).otherwise(
                F.least(
                    F.lit(1.0),
                    F.greatest(
                        F.lit(0.0),
                        ((F.col("px") - F.col("ax")) * dx + (F.col("py") - F.col("ay")) * dy) / len_sq,
                    ),
                )
            )
            cx = F.col("ax") + t_param * dx
            cy = F.col("ay") + t_param * dy
            seg_dist = F.sqrt((F.col("px") - cx) * (F.col("px") - cx) + (F.col("py") - cy) * (F.col("py") - cy))

            min_dist_df = (
                crashes_proj.join(
                    segments_df,
                    on=(
                        (F.col("latitude") >= F.col("min_lat") - F.lit(dlat))
                        & (F.col("latitude") <= F.col("max_lat") + F.lit(dlat))
                        & (F.col("longitude") >= F.col("min_lon") - F.lit(dlon))
                        & (F.col("longitude") <= F.col("max_lon") + F.lit(dlon))
                    ),
                    how="inner",
                )
                .withColumn("_seg_dist", seg_dist)
                .groupBy("collision_id", "link_id")
                .agg(F.min("_seg_dist").alias("distance_m"))
                .filter(F.col("distance_m") <= F.lit(max_thresh))
                .cache()
            )

            sensitivity = {}
            for thresh in self.incidents_cfg.sensitivity_thresholds_m:
                c_cnt = (
                    min_dist_df.filter(F.col("distance_m") <= F.lit(thresh))
                    .select("collision_id")
                    .distinct()
                    .count()
                )
                sensitivity[f"{int(thresh)}m"] = int(c_cnt)

            # Restrict to configured match_threshold_m
            matched_pairs = min_dist_df.filter(
                F.col("distance_m") <= F.lit(self.incidents_cfg.match_threshold_m)
            )

            rank_win = Window.partitionBy("collision_id").orderBy(
                F.col("distance_m").asc(), F.col("link_id").asc()
            )
            ranked_pairs = matched_pairs.withColumn("distance_rank", F.row_number().over(rank_win)).withColumn(
                "is_nearest", F.col("distance_rank") == F.lit(1)
            )

            link_info = links_df.select(
                F.col("link_id"),
                F.col("link_name"),
                F.col("borough").alias("link_borough"),
                F.col("first_seen_local"),
                F.col("last_seen_local"),
            ).join(alias_df, on="link_id", how="left")

            enriched = (
                ranked_pairs.join(crashes_proj, on="collision_id", how="inner")
                .join(link_info, on="link_id", how="inner")
                .withColumn("_m_on", _street_matches_expr("on_street_name"))
                .withColumn("_m_cross", _street_matches_expr("cross_street_name"))
                .withColumn("_m_off", _street_matches_expr("off_street_name"))
                .withColumn("name_match", F.col("_m_on") | F.col("_m_cross") | F.col("_m_off"))
                .withColumn(
                    "matched_street",
                    F.when(F.col("_m_on"), F.col("on_street_name"))
                    .when(F.col("_m_cross"), F.col("cross_street_name"))
                    .when(F.col("_m_off"), F.col("off_street_name"))
                    .otherwise(F.lit(None).cast("string")),
                )
                .withColumn(
                    "match_confidence",
                    F.when(
                        F.col("name_match") & (F.col("distance_m") <= F.lit(self.incidents_cfg.high_confidence_m)),
                        F.lit("high"),
                    )
                    .when(
                        F.col("name_match") | (F.col("distance_m") <= F.lit(self.incidents_cfg.high_confidence_m)),
                        F.lit("medium"),
                    )
                    .otherwise(F.lit("low")),
                )
                .withColumn(
                    "in_traffic_coverage",
                    F.col("crash_datetime_local").between(
                        F.col("first_seen_local"), F.col("last_seen_local")
                    ),
                )
                .withColumn("distance_m", F.bround(F.col("distance_m"), 2))
                .select(
                    "collision_id",
                    "link_id",
                    "link_name",
                    "link_borough",
                    "distance_m",
                    "distance_rank",
                    "is_nearest",
                    "name_match",
                    "matched_street",
                    "match_confidence",
                    "in_traffic_coverage",
                    "crash_datetime_local",
                    "crash_date_local",
                    "crash_hour",
                    "is_dst_ambiguous",
                    "borough",
                    "on_street_name",
                    "cross_street_name",
                    "persons_injured",
                    "persons_killed",
                    "is_injury",
                    "is_fatal",
                    "latitude",
                    "longitude",
                )
                .cache()
            )

            total_matches = enriched.count()
            self.matches_dir.mkdir(parents=True, exist_ok=True)
            (
                enriched.repartition("link_id")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("link_id")
                .save(str(self.matches_dir))
            )

            crashes_with_match = enriched.select("collision_id").distinct().count()
            conf_rows = enriched.groupBy("match_confidence").count().collect()
            matches_by_conf = dict(
                sorted((str(r["match_confidence"]), int(r["count"])) for r in conf_rows)
            )
            pct_row = enriched.agg(
                F.percentile("distance_m", F.lit(0.1)).alias("p10"),
                F.percentile("distance_m", F.lit(0.5)).alias("p50"),
                F.percentile("distance_m", F.lit(0.9)).alias("p90"),
            ).first()

            mult_rows = (
                enriched.groupBy("collision_id")
                .count()
                .withColumn(
                    "bucket",
                    F.when(F.col("count") == 1, F.lit("1"))
                    .when(F.col("count") == 2, F.lit("2"))
                    .otherwise(F.lit("3+")),
                )
                .groupBy("bucket")
                .count()
                .collect()
            )
            multiplicity = dict(sorted((str(r["bucket"]), int(r["count"])) for r in mult_rows))

            top15_rows = (
                enriched.filter(F.col("match_confidence").isin(["high", "medium"]))
                .groupBy("link_id", "link_name")
                .count()
                .orderBy(F.col("count").desc(), F.col("link_id").asc())
                .limit(15)
                .collect()
            )
            top15 = [
                {
                    "link_id": str(r["link_id"]),
                    "link_name": r["link_name"],
                    "high_medium_matches": int(r["count"]),
                }
                for r in top15_rows
            ]

            # GeoJSON of high + medium matches
            hm_rows = (
                enriched.filter(F.col("match_confidence").isin(["high", "medium"]))
                .select("collision_id", "link_id", "match_confidence", "distance_m", "latitude", "longitude")
                .collect()
            )
            geojson_features = [
                {
                    "type": "Feature",
                    "properties": {
                        "collision_id": str(r["collision_id"]),
                        "link_id": str(r["link_id"]),
                        "confidence": str(r["match_confidence"]),
                        "distance_m": float(r["distance_m"]),
                    },
                    "geometry": {
                        "type": "Point",
                        "coordinates": [float(r["longitude"]), float(r["latitude"])],
                    },
                }
                for r in hm_rows
            ]
            atomic_write_json(
                self.geojson_path,
                {
                    "type": "FeatureCollection",
                    "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                    "features": geojson_features,
                },
            )

            elapsed = time.perf_counter() - t0
            report = {
                "engine": "spark",
                "format": "delta",
                "executed_at_utc": datetime.now(timezone.utc).isoformat(),
                "elapsed_seconds": round(elapsed, 2),
                "total_crashes": int(total_crashes),
                "crashes_with_at_least_1_match": int(crashes_with_match),
                "total_match_rows": int(total_matches),
                "matches_by_confidence": matches_by_conf,
                "distance_percentiles_m": {
                    "p10": round(float(pct_row["p10"]), 2) if pct_row["p10"] is not None else None,
                    "p50": round(float(pct_row["p50"]), 2) if pct_row["p50"] is not None else None,
                    "p90": round(float(pct_row["p90"]), 2) if pct_row["p90"] is not None else None,
                },
                "crashes_by_matched_link_count": multiplicity,
                "top_15_links_high_medium": top15,
                "sensitivity_crashes_matched": sensitivity,
                "unmapped_aliases": unmapped_links,
            }
            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / "crash_match_report.json", report)
            LOGGER.info(
                "Crash match complete in %.2fs: %d/%d crashes matched (%d pairs)",
                elapsed,
                crashes_with_match,
                total_crashes,
                total_matches,
            )
            return report
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Match NYC crashes to dim_links road segments.")
    parser.parse_args(argv)

    project_root = Path.cwd().resolve()
    spark_cfg = load_spark_config(project_root=project_root, output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    inc_cfg = load_incidents_config(project_root / "configs" / "incidents.yaml")
    aliases = load_street_aliases(project_root / "configs" / "street_aliases.yaml")

    job = CrashMatchJob(spark_cfg=spark_cfg, incidents_cfg=inc_cfg, aliases=aliases)
    job.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
