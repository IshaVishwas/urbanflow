"""PySpark Silver transformation job for NYC Motor Vehicle Collisions."""

from __future__ import annotations

import argparse
import logging
import math
import uuid
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from urbanflow.ingestion.bronze_writer import atomic_write_json
from urbanflow.ingestion.crash_loader import CRASH_BRONZE_ARROW_SCHEMA
from urbanflow.logging_setup import configure_logging
from urbanflow.quality.geometry import (
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LON_MAX,
    NYC_LON_MIN,
)
from urbanflow.quality.validators import normalize_borough, parse_ny_timestamp
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark
from urbanflow.spark.silver_job import _arrow_schema_to_spark, _sanitize_scalar, _to_posix_path

LOGGER = logging.getLogger("urbanflow.spark.crash_silver_job")

CRASH_UNIFIED_SCHEMA = StructType(
    [
        StructField("collision_id", StringType(), nullable=True),
        StructField("socrata_row_id", StringType(), nullable=False),
        StructField("crash_datetime_local", TimestampNTZType(), nullable=True),
        StructField("crash_datetime_utc", TimestampType(), nullable=True),
        StructField("crash_date_local", StringType(), nullable=True),
        StructField("crash_hour", IntegerType(), nullable=True),
        StructField("crash_month", StringType(), nullable=False),
        StructField("is_dst_ambiguous", BooleanType(), nullable=False),
        StructField("borough", StringType(), nullable=True),
        StructField("zip_code", StringType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("on_street_name", StringType(), nullable=True),
        StructField("cross_street_name", StringType(), nullable=True),
        StructField("off_street_name", StringType(), nullable=True),
        StructField("number_of_persons_injured", IntegerType(), nullable=True),
        StructField("number_of_persons_killed", IntegerType(), nullable=True),
        StructField("number_of_pedestrians_injured", IntegerType(), nullable=True),
        StructField("number_of_pedestrians_killed", IntegerType(), nullable=True),
        StructField("number_of_cyclist_injured", IntegerType(), nullable=True),
        StructField("number_of_cyclist_killed", IntegerType(), nullable=True),
        StructField("number_of_motorist_injured", IntegerType(), nullable=True),
        StructField("number_of_motorist_killed", IntegerType(), nullable=True),
        StructField("is_injury", BooleanType(), nullable=False),
        StructField("is_fatal", BooleanType(), nullable=False),
        StructField("contributing_factor_vehicle_1", StringType(), nullable=True),
        StructField("contributing_factor_vehicle_2", StringType(), nullable=True),
        StructField("vehicle_type_code1", StringType(), nullable=True),
        StructField("vehicle_type_code2", StringType(), nullable=True),
        StructField("raw_crash_date", StringType(), nullable=True),
        StructField("raw_crash_time", StringType(), nullable=True),
        StructField("ingested_at_utc", TimestampType(), nullable=True),
        StructField("source_updated_at", TimestampType(), nullable=True),
        StructField("bronze_batch_id", StringType(), nullable=False),
        StructField("source_dataset_id", StringType(), nullable=False),
        StructField("silver_run_id", StringType(), nullable=False),
        StructField("processed_at_utc", TimestampType(), nullable=False),
        StructField("is_quarantined", BooleanType(), nullable=False),
        StructField("rejection_reasons", StringType(), nullable=True),
    ]
)

_COUNT_COL_NAMES = [
    "number_of_persons_injured",
    "number_of_persons_killed",
    "number_of_pedestrians_injured",
    "number_of_pedestrians_killed",
    "number_of_cyclist_injured",
    "number_of_cyclist_killed",
    "number_of_motorist_injured",
    "number_of_motorist_killed",
]

_INT32_COLS = {"crash_hour", *_COUNT_COL_NAMES}
_FLOAT64_COLS = {"latitude", "longitude"}
_BOOL_COLS = {"is_dst_ambiguous", "is_injury", "is_fatal", "is_quarantined"}
_TS_UTC_COLS = {"crash_datetime_utc", "ingested_at_utc", "processed_at_utc", "source_updated_at"}
_TS_NTZ_COLS = {"crash_datetime_local"}

_COMMON_DROP_COLS = {"is_quarantined", "rejection_reasons"}

_RELEVANT_CHANGE_COLS = [
    "crash_datetime_local",
    "latitude",
    "longitude",
    "on_street_name",
    "cross_street_name",
    "off_street_name",
    "number_of_persons_injured",
    "number_of_persons_killed",
]

_CONTENT_HASH_COLS = [
    "crash_datetime_local",
    "borough",
    "zip_code",
    "latitude",
    "longitude",
    "on_street_name",
    "cross_street_name",
    "off_street_name",
    "number_of_persons_injured",
    "number_of_persons_killed",
    "number_of_pedestrians_injured",
    "number_of_pedestrians_killed",
    "number_of_cyclist_injured",
    "number_of_cyclist_killed",
    "number_of_motorist_injured",
    "number_of_motorist_killed",
    "contributing_factor_vehicle_1",
    "contributing_factor_vehicle_2",
    "vehicle_type_code1",
    "vehicle_type_code2",
]


def load_crash_analysis_start(config_path: Path) -> str:
    """Load analysis_start YYYY-MM-DD from configs/crashes.yaml (default 1900-01-01 if absent)."""
    if not config_path.exists():
        return "1900-01-01"
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    return str(raw.get("analysis_start", "2026-09-01"))


def _clean_text(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    text = str(val).strip()
    return text if text else None


def _parse_int_opt(val: Any) -> int | None:
    text = _clean_text(val)
    if text is None:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _parse_float_opt(val: Any) -> float | None:
    text = _clean_text(val)
    if text is None:
        return None
    try:
        num = float(text)
    except ValueError:
        return None
    return num if math.isfinite(num) else None


def _combine_crash_datetime(raw_date: str | None, raw_time: str | None) -> tuple[str | None, Any]:
    if not raw_date or not raw_time:
        return None, None
    date_part = raw_date[:10]
    parts = raw_time.split(":")
    if len(parts) != 2:
        return None, None
    try:
        hh = int(parts[0])
        mm = int(parts[1])
    except ValueError:
        return None, None
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None, None
    iso_str = f"{date_part}T{hh:02d}:{mm:02d}:00"
    parsed = parse_ny_timestamp(iso_str)
    return date_part, parsed


def _validate_crash_partition(
    iterator: Iterator[pd.DataFrame],
    silver_run_id: str,
    processed_at_utc: datetime,
) -> Iterator[pd.DataFrame]:
    for pdf in iterator:
        if pdf.empty:
            continue
        out_rows: list[dict[str, Any]] = []
        for raw_row in pdf.to_dict(orient="records"):
            row = {k: _sanitize_scalar(v) for k, v in raw_row.items()}
            reasons: list[str] = []

            collision_id = _clean_text(row.get("collision_id"))
            if collision_id is None:
                reasons.append("missing_collision_id")

            raw_date = _clean_text(row.get("crash_date"))
            raw_time = _clean_text(row.get("crash_time"))
            date_part, parsed_ts = _combine_crash_datetime(raw_date, raw_time)
            if parsed_ts is None or not parsed_ts.is_valid:
                reasons.append("invalid_datetime")
                local_dt = None
                utc_dt = None
                is_dst_ambig = False
                crash_date_local = date_part if date_part and len(date_part) == 10 else None
                crash_hour = None
            else:
                local_dt = parsed_ts.local_dt
                utc_dt = parsed_ts.utc_dt
                is_dst_ambig = parsed_ts.is_dst_ambiguous
                crash_date_local = local_dt.strftime("%Y-%m-%d")
                crash_hour = int(local_dt.hour)

            if crash_date_local and len(crash_date_local) >= 7:
                crash_month = crash_date_local[:7]
            elif raw_date and len(raw_date) >= 7 and raw_date[4] == "-":
                crash_month = raw_date[:7]
            else:
                crash_month = "unknown"

            lat = _parse_float_opt(row.get("latitude"))
            lon = _parse_float_opt(row.get("longitude"))
            if lat is None or lon is None:
                reasons.append("missing_coordinates")
            elif lat == 0.0 and lon == 0.0:
                reasons.append("zero_coordinates")
            elif not (NYC_LAT_MIN <= lat <= NYC_LAT_MAX and NYC_LON_MIN <= lon <= NYC_LON_MAX):
                reasons.append("outside_nyc_bbox")

            counts = {col: _parse_int_opt(row.get(col)) for col in _COUNT_COL_NAMES}
            injured = counts["number_of_persons_injured"] or 0
            killed = counts["number_of_persons_killed"] or 0

            out_rows.append(
                {
                    "collision_id": collision_id,
                    "socrata_row_id": _clean_text(row.get("socrata_row_id")) or "",
                    "crash_datetime_local": local_dt,
                    "crash_datetime_utc": utc_dt,
                    "crash_date_local": crash_date_local,
                    "crash_hour": crash_hour,
                    "crash_month": crash_month,
                    "is_dst_ambiguous": is_dst_ambig,
                    "borough": normalize_borough(row.get("borough")),
                    "zip_code": _clean_text(row.get("zip_code")),
                    "latitude": lat,
                    "longitude": lon,
                    "on_street_name": _clean_text(row.get("on_street_name")),
                    "cross_street_name": _clean_text(row.get("cross_street_name")),
                    "off_street_name": _clean_text(row.get("off_street_name")),
                    **counts,
                    "is_injury": injured > 0,
                    "is_fatal": killed > 0,
                    "contributing_factor_vehicle_1": _clean_text(
                        row.get("contributing_factor_vehicle_1")
                    ),
                    "contributing_factor_vehicle_2": _clean_text(
                        row.get("contributing_factor_vehicle_2")
                    ),
                    "vehicle_type_code1": _clean_text(row.get("vehicle_type_code1")),
                    "vehicle_type_code2": _clean_text(row.get("vehicle_type_code2")),
                    "raw_crash_date": raw_date,
                    "raw_crash_time": raw_time,
                    "ingested_at_utc": row.get("ingested_at_utc"),
                    "source_updated_at": row.get("effective_source_updated_at"),
                    "bronze_batch_id": _clean_text(row.get("batch_id")) or "",
                    "source_dataset_id": _clean_text(row.get("source_dataset_id")) or "",
                    "silver_run_id": silver_run_id,
                    "processed_at_utc": processed_at_utc,
                    "is_quarantined": len(reasons) > 0,
                    "rejection_reasons": "|".join(reasons) if reasons else None,
                }
            )

        data: dict[str, Any] = {}
        for field in CRASH_UNIFIED_SCHEMA.fields:
            name = field.name
            vals = [r[name] for r in out_rows]
            if name in _INT32_COLS:
                data[name] = pd.Series(vals, dtype="Int32")
            elif name in _FLOAT64_COLS:
                data[name] = pd.Series(vals, dtype="Float64")
            elif name in _BOOL_COLS:
                data[name] = pd.Series(vals, dtype="boolean")
            elif name in _TS_UTC_COLS:
                data[name] = pd.to_datetime(vals, utc=True)
            elif name in _TS_NTZ_COLS:
                data[name] = pd.to_datetime(vals)
            else:
                data[name] = pd.Series(vals, dtype="object")
        yield pd.DataFrame(data)


def _deduplicate_crashes(df: DataFrame) -> DataFrame:
    """Keep earliest ingested row per non-empty collision_id; quarantine later duplicates."""
    has_cid = F.col("collision_id").isNotNull() & (F.col("collision_id") != F.lit(""))
    w = Window.partitionBy("collision_id").orderBy(
        F.col("ingested_at_utc").asc_nulls_first(),
        F.col("bronze_batch_id").asc(),
        F.col("socrata_row_id").asc(),
    )
    ranked = df.withColumn("_rn", F.when(has_cid, F.row_number().over(w)).otherwise(F.lit(1)))
    is_dup = F.col("_rn") > F.lit(1)
    already_dup = F.array_contains(
        F.split(F.coalesce(F.col("rejection_reasons"), F.lit("")), r"\|"),
        "duplicate_collision_id",
    )
    return (
        ranked.withColumn(
            "rejection_reasons",
            F.when(
                is_dup & F.col("is_quarantined"),
                F.when(already_dup, F.col("rejection_reasons")).otherwise(
                    F.concat_ws("|", F.col("rejection_reasons"), F.lit("duplicate_collision_id"))
                ),
            )
            .when(is_dup & ~F.col("is_quarantined"), F.lit("duplicate_collision_id"))
            .otherwise(F.col("rejection_reasons")),
        )
        .withColumn("is_quarantined", F.col("is_quarantined") | is_dup)
        .drop("_rn")
    )


def _with_content_hash(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "content_hash",
        F.sha2(
            F.concat_ws(
                "||",
                *[F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in _CONTENT_HASH_COLS],
            ),
            256,
        ),
    )


def _deduplicate_crashes_cdc(
    df: DataFrame,
    executed_at: datetime,
) -> tuple[DataFrame, DataFrame]:
    """Latest-version-wins per collision_id; identical copies -> duplicate_collision_id; older versions -> history."""
    hashed = _with_content_hash(df)
    has_cid = F.col("collision_id").isNotNull() & (F.col("collision_id") != F.lit(""))
    w = Window.partitionBy("collision_id").orderBy(
        F.col("source_updated_at").desc_nulls_last(),
        F.col("ingested_at_utc").desc_nulls_last(),
        F.col("bronze_batch_id").desc(),
        F.col("socrata_row_id").desc(),
    )
    ranked = (
        hashed.withColumn("_rn", F.when(has_cid, F.row_number().over(w)).otherwise(F.lit(1)))
        .withColumn("_winner_hash", F.first("content_hash").over(w))
        .withColumn("_winner_batch", F.first("bronze_batch_id").over(w))
    )

    is_superseded = has_cid & (F.col("_rn") > F.lit(1)) & (F.col("content_hash") != F.col("_winner_hash"))
    is_identical_dup = has_cid & (F.col("_rn") > F.lit(1)) & (F.col("content_hash") == F.col("_winner_hash"))

    history_df = (
        ranked.filter(is_superseded)
        .withColumn("superseded_at", F.lit(executed_at).cast("timestamp"))
        .withColumn("superseded_by_batch", F.col("_winner_batch"))
        .drop("_rn", "_winner_hash", "_winner_batch")
    )

    already_dup = F.array_contains(
        F.split(F.coalesce(F.col("rejection_reasons"), F.lit("")), r"\|"),
        "duplicate_collision_id",
    )
    active_df = (
        ranked.filter(~is_superseded)
        .withColumn(
            "rejection_reasons",
            F.when(
                is_identical_dup & F.col("is_quarantined"),
                F.when(already_dup, F.col("rejection_reasons")).otherwise(
                    F.concat_ws("|", F.col("rejection_reasons"), F.lit("duplicate_collision_id"))
                ),
            )
            .when(is_identical_dup & ~F.col("is_quarantined"), F.lit("duplicate_collision_id"))
            .otherwise(F.col("rejection_reasons")),
        )
        .withColumn("is_quarantined", F.col("is_quarantined") | is_identical_dup)
        .withColumn("_is_identical_dup", is_identical_dup)
        .drop("_rn", "_winner_hash", "_winner_batch")
    )
    return active_df, history_df


class CrashSilverJob:
    """PySpark Silver job for NYC crashes -> Delta tables + quality report."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        spark: SparkSession | None = None,
        project_root: Path | None = None,
        crashes_bronze_dir: Path | None = None,
        analysis_start: str | None = None,
        cdc_mode: bool = False,
    ) -> None:
        self.spark_cfg = spark_cfg
        self._external_spark = spark
        self.project_root = (project_root or Path.cwd()).resolve()
        self.crashes_bronze_dir = crashes_bronze_dir or (spark_cfg.base.bronze_dir / "nyc_crashes")
        self.crashes_silver_dir = spark_cfg.silver_dir / "crashes"
        self.crashes_quarantine_dir = spark_cfg.silver_dir / "crashes_quarantine"
        self.crashes_history_dir = spark_cfg.silver_dir / "crashes_history"
        self.reports_dir = spark_cfg.silver_dir / "_reports"
        self.analysis_start = (
            analysis_start
            if analysis_start is not None
            else load_crash_analysis_start(self.project_root / "configs" / "crashes.yaml")
        )
        self.cdc_mode = cdc_mode

    def run(self, status_file: Path | None = None) -> dict[str, Any]:
        if not self.crashes_bronze_dir.exists():
            raise FileNotFoundError(f"Crash Bronze directory not found: {self.crashes_bronze_dir}")
        bronze_files = sorted(self.crashes_bronze_dir.rglob("*.parquet"))
        if not bronze_files:
            raise FileNotFoundError(f"No crash Bronze Parquet files in: {self.crashes_bronze_dir}")

        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-crash-silver", delta=True)

        try:
            raw_bronze = (
                spark.read.option("mergeSchema", "true")
                .option("recursiveFileLookup", "true")
                .parquet(str(self.crashes_bronze_dir))
            )
            if "source_updated_at" not in raw_bronze.columns:
                raw_bronze = raw_bronze.withColumn("source_updated_at", F.lit(None).cast("string"))

            bronze_with_upd = raw_bronze.withColumn(
                "effective_source_updated_at",
                F.to_timestamp(
                    F.coalesce(
                        F.col("source_updated_at"),
                        F.get_json_object(F.col("raw_json"), "$[':updated_at']"),
                    )
                ),
            )

            # Analysis window filter: exclude valid crashes older than analysis_start (never quarantine them)
            date_prefix = F.substring(F.col("crash_date"), 1, 10)
            is_out_of_window = (
                F.col("crash_date").isNotNull()
                & (F.length(date_prefix) == 10)
                & (date_prefix < F.lit(self.analysis_start))
            )
            out_window_df = bronze_with_upd.filter(is_out_of_window)
            out_year_rows = (
                out_window_df.withColumn("_yr", F.substring(F.col("crash_date"), 1, 4))
                .groupBy("_yr")
                .count()
                .collect()
            )
            out_of_window_by_year = {str(r["_yr"]): int(r["count"]) for r in sorted(out_year_rows, key=lambda x: str(x["_yr"]))}
            out_of_window_total = sum(out_of_window_by_year.values())

            in_window_df = bronze_with_upd.filter(~is_out_of_window)
            expected_cols = [f.name for f in CRASH_BRONZE_ARROW_SCHEMA] + ["effective_source_updated_at"]
            in_window_df = in_window_df.select(*expected_cols)

            validated = in_window_df.mapInPandas(
                lambda it: _validate_crash_partition(it, run_id, executed_at),
                schema=CRASH_UNIFIED_SCHEMA,
            )

            cdc_summary: dict[str, Any] | None = None
            history_count = 0
            if self.cdc_mode:
                deduped, history_df = _deduplicate_crashes_cdc(validated, executed_at)
                deduped = deduped.cache()
                history_df = history_df.cache()
                history_count = history_df.count()
                identical_dups = int(deduped.filter(F.col("_is_identical_dup")).count())
                deduped_clean = deduped.drop("_is_identical_dup")
            else:
                deduped_clean = _deduplicate_crashes(validated).cache()
                history_df = None
                identical_dups = 0

            accepted_cols = [
                f.name for f in CRASH_UNIFIED_SCHEMA.fields if f.name not in _COMMON_DROP_COLS
            ] + (["content_hash"] if self.cdc_mode else [])
            quarantine_cols = [
                f.name for f in CRASH_UNIFIED_SCHEMA.fields if f.name != "is_quarantined"
            ] + (["content_hash"] if self.cdc_mode else [])

            accepted_df = deduped_clean.filter(~F.col("is_quarantined")).select(*accepted_cols).cache()
            quarantined_df = deduped_clean.filter(F.col("is_quarantined")).select(*quarantine_cols).cache()

            input_rows = deduped_clean.count()
            accepted_count = accepted_df.count()
            quarantined_count = quarantined_df.count()
            if input_rows != accepted_count + quarantined_count:
                raise RuntimeError(
                    f"Crash reconciliation failure: input={input_rows}, "
                    f"accepted={accepted_count}, quarantined={quarantined_count}"
                )

            try:
                changed_collision_ids: list[str] = []
                changed_fields: dict[str, int] = {}
                updated_count = 0
                if self.cdc_mode and history_df is not None:
                    # Compare latest winners against superseded history rows to identify updated collision_ids & fields
                    hist_latest_win = Window.partitionBy("collision_id").orderBy(
                        F.col("source_updated_at").desc_nulls_last(),
                        F.col("ingested_at_utc").desc_nulls_last(),
                    )
                    prev_versions = (
                        history_df.withColumn("_hrn", F.row_number().over(hist_latest_win))
                        .filter(F.col("_hrn") == 1)
                        .alias("old")
                    )
                    joined_changes = accepted_df.alias("new").join(prev_versions, on="collision_id", how="inner")
                    for col_name in _RELEVANT_CHANGE_COLS:
                        cnt = int(
                            joined_changes.filter(
                                ~F.col(f"new.{col_name}").eqNullSafe(F.col(f"old.{col_name}"))
                            ).count()
                        )
                        if cnt > 0:
                            changed_fields[col_name] = cnt

                    any_rel_diff = F.lit(False)
                    for col_name in _RELEVANT_CHANGE_COLS:
                        any_rel_diff = any_rel_diff | (~F.col(f"new.{col_name}").eqNullSafe(F.col(f"old.{col_name}")))
                    changed_collision_ids = sorted(
                        str(r["collision_id"])
                        for r in joined_changes.filter(any_rel_diff).select("collision_id").distinct().collect()
                    )
                    updated_count = int(joined_changes.count())

                    self.crashes_history_dir.mkdir(parents=True, exist_ok=True)
                    (
                        history_df.repartition("crash_month")
                        .write.format("delta")
                        .mode("overwrite")
                        .option("overwriteSchema", "true")
                        .partitionBy("crash_month")
                        .save(str(self.crashes_history_dir))
                    )
                    cdc_summary = {
                        "inserted": accepted_count - updated_count,
                        "updated": updated_count,
                        "identical_duplicates": identical_dups,
                        "history_rows": history_count,
                        "changed_fields": changed_fields,
                        "changed_collision_ids": changed_collision_ids,
                    }

                self.crashes_silver_dir.mkdir(parents=True, exist_ok=True)
                (
                    accepted_df.repartition("crash_month")
                    .write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .partitionBy("crash_month")
                    .save(str(self.crashes_silver_dir))
                )
                crashes_ver = int(
                    spark.sql(f"DESCRIBE HISTORY delta.`{self.crashes_silver_dir}` LIMIT 1")
                    .select("version")
                    .first()["version"]
                )

                self.crashes_quarantine_dir.mkdir(parents=True, exist_ok=True)
                (
                    quarantined_df.repartition("crash_month")
                    .write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .partitionBy("crash_month")
                    .save(str(self.crashes_quarantine_dir))
                )
                quar_ver = int(
                    spark.sql(f"DESCRIBE HISTORY delta.`{self.crashes_quarantine_dir}` LIMIT 1")
                    .select("version")
                    .first()["version"]
                )

                reason_rows = (
                    quarantined_df.select(
                        F.explode(F.split(F.col("rejection_reasons"), r"\|")).alias("reason")
                    )
                    .groupBy("reason")
                    .count()
                    .collect()
                )
                reason_counts = dict(sorted((str(r["reason"]), int(r["count"])) for r in reason_rows))

                month_acc = {
                    str(r["crash_month"]): int(r["count"])
                    for r in accepted_df.groupBy("crash_month").count().collect()
                }
                month_quar = {
                    str(r["crash_month"]): int(r["count"])
                    for r in quarantined_df.groupBy("crash_month").count().collect()
                }
                per_month = {
                    m: {
                        "accepted": month_acc.get(m, 0),
                        "quarantined": month_quar.get(m, 0),
                        "total": month_acc.get(m, 0) + month_quar.get(m, 0),
                    }
                    for m in sorted(set(month_acc) | set(month_quar))
                }

                borough_acc = {
                    str(r["b"]): int(r["count"])
                    for r in accepted_df.withColumn("b", F.coalesce(F.col("borough"), F.lit("Unknown")))
                    .groupBy("b")
                    .count()
                    .collect()
                }
                borough_quar = {
                    str(r["b"]): int(r["count"])
                    for r in quarantined_df.withColumn("b", F.coalesce(F.col("borough"), F.lit("Unknown")))
                    .groupBy("b")
                    .count()
                    .collect()
                }
                per_borough = {
                    b: {
                        "accepted": borough_acc.get(b, 0),
                        "quarantined": borough_quar.get(b, 0),
                        "total": borough_acc.get(b, 0) + borough_quar.get(b, 0),
                    }
                    for b in sorted(set(borough_acc) | set(borough_quar))
                }

                dst_ambig = int(accepted_df.filter(F.col("is_dst_ambiguous")).count())
                injury_cnt = int(accepted_df.filter(F.col("is_injury")).count())
                fatal_cnt = int(accepted_df.filter(F.col("is_fatal")).count())
            finally:
                deduped_clean.unpersist()
                accepted_df.unpersist()
                quarantined_df.unpersist()
                if history_df is not None:
                    history_df.unpersist()

            report = {
                "engine": "spark",
                "format": "delta",
                "cdc_mode": self.cdc_mode,
                "analysis_start": self.analysis_start,
                "run_id": run_id,
                "executed_at_utc": executed_at.isoformat(),
                "bronze_source_dir": _to_posix_path(self.crashes_bronze_dir, self.project_root),
                "bronze_files_read": len(bronze_files),
                "out_of_analysis_window": {
                    "total": out_of_window_total,
                    "by_year": out_of_window_by_year,
                },
                "counts": {
                    "input_rows": input_rows,
                    "accepted_rows": accepted_count,
                    "quarantined_rows": quarantined_count,
                    "dst_ambiguous_accepted_rows": dst_ambig,
                    "injury_crashes_accepted": injury_cnt,
                    "fatal_crashes_accepted": fatal_cnt,
                },
                "reconciliation": {
                    "input_equals_accepted_plus_quarantined": input_rows
                    == (accepted_count + quarantined_count),
                    "difference": input_rows - (accepted_count + quarantined_count),
                },
                "rejection_reason_counts": reason_counts,
                "per_month": per_month,
                "per_borough": per_borough,
                "delta_versions": {
                    "crashes": crashes_ver,
                    "crashes_quarantine": quar_ver,
                },
            }
            if cdc_summary is not None:
                report["cdc_summary"] = cdc_summary

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / "crash_quality_report.json", report)
            if status_file is not None:
                atomic_write_json(
                    status_file,
                    {
                        "run_id": run_id,
                        "cdc_mode": self.cdc_mode,
                        "out_of_analysis_window": report["out_of_analysis_window"],
                        "counts": report["counts"],
                        "cdc_summary": cdc_summary,
                    },
                )
            LOGGER.info(
                "Crash Silver complete: input=%d | accepted=%d | quarantined=%d | out_of_window=%d",
                input_rows,
                accepted_count,
                quarantined_count,
                out_of_window_total,
            )
            return report
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark Crash Silver job.")
    parser.add_argument("--cdc", action="store_true", default=False, help="Enable latest-wins CDC mode with crashes_history.")
    parser.add_argument("--status-file", default=None, help="Optional JSON status output path.")
    args = parser.parse_args(argv)

    spark_cfg = load_spark_config(output_format="delta")
    configure_logging(spark_cfg.base.log_level)
    job = CrashSilverJob(spark_cfg, cdc_mode=args.cdc)
    res = job.run(status_file=Path(args.status_file) if args.status_file else None)
    if args.cdc and "cdc_summary" in res:
        c = res["cdc_summary"]
        print(
            f"Crash CDC: inserted={c['inserted']} updated={c['updated']} "
            f"identical_dups={c['identical_duplicates']} history={c['history_rows']} "
            f"out_of_window={res['out_of_analysis_window']['total']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
