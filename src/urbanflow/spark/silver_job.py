"""PySpark Silver layer transformation job: Bronze Parquet -> Silver & Quarantine."""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import uuid
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from urbanflow.ingestion.bronze_writer import BRONZE_ARROW_SCHEMA, atomic_write_json
from urbanflow.logging_setup import configure_logging
from urbanflow.quality.validators import validate_single_record
from urbanflow.silver.schemas import SILVER_QUARANTINE_SCHEMA, SILVER_TRAFFIC_SCHEMA
from urbanflow.spark.config import SparkConfig, load_spark_config
from urbanflow.spark.session import get_spark

LOGGER = logging.getLogger("urbanflow.spark.silver_job")


def _arrow_type_to_spark(arrow_type: pa.DataType) -> DataType:
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return StringType()
    if pa.types.is_int64(arrow_type):
        return LongType()
    if pa.types.is_int32(arrow_type):
        return IntegerType()
    if pa.types.is_float64(arrow_type):
        return DoubleType()
    if pa.types.is_boolean(arrow_type):
        return BooleanType()
    if pa.types.is_timestamp(arrow_type):
        return TimestampType() if arrow_type.tz is not None else TimestampNTZType()
    raise TypeError(f"Unsupported Arrow type for Spark conversion: {arrow_type}")


def _arrow_schema_to_spark(arrow_schema: pa.Schema) -> StructType:
    return StructType(
        [
            StructField(field.name, _arrow_type_to_spark(field.type), nullable=field.nullable)
            for field in arrow_schema
        ]
    )


def _build_unified_validation_schema() -> StructType:
    """Unified schema emitting all Silver + Quarantine fields plus validation state."""
    silver_fields = _arrow_schema_to_spark(SILVER_TRAFFIC_SCHEMA).fields
    return StructType(
        [StructField(f.name, f.dataType, nullable=True) for f in silver_fields]
        + [
            StructField("is_quarantined", BooleanType(), nullable=False),
            StructField("rejection_reasons", StringType(), nullable=True),
        ]
    )


UNIFIED_VALIDATION_SCHEMA = _build_unified_validation_schema()

_INT64_COLS = {"record_id"}
_INT32_COLS = {"status_code", "utc_offset_minutes"}
_FLOAT64_COLS = {"speed_mph", "travel_time_seconds"}
_BOOL_COLS = {
    "is_dst_ambiguous",
    "is_link_points_valid",
    "is_encoded_polyline_valid",
    "has_valid_geometry",
    "is_zero_speed",
    "is_suspicious",
    "is_quarantined",
}
_TS_UTC_COLS = {"data_as_of_utc", "ingested_at_utc", "processed_at_utc"}
_TS_NTZ_COLS = {"data_as_of_local"}


def _sanitize_scalar(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, pd.Timestamp):
        if pd.isna(value):
            return None
        return value.to_pydatetime()
    if value is pd.NaT:
        return None
    if isinstance(value, float) and pd.isna(value):
        return None
    return value


def _records_to_typed_dataframe(
    rows: list[dict[str, Any]],
    schema: StructType,
) -> pd.DataFrame:
    """Convert validated dicts into a pandas DataFrame matching UNIFIED_VALIDATION_SCHEMA."""
    data: dict[str, Any] = {}
    for field in schema.fields:
        name = field.name
        vals = [row.get(name) for row in rows]
        if name in _INT64_COLS:
            data[name] = pd.Series(vals, dtype="Int64")
        elif name in _INT32_COLS:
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
    return pd.DataFrame(data)


def _validate_partition_iter(
    iterator: Iterator[pd.DataFrame],
    silver_run_id: str,
    processed_at_utc: datetime,
) -> Iterator[pd.DataFrame]:
    """Validate Bronze batches row-by-row using urbanflow.quality.validators."""
    col_names = [f.name for f in UNIFIED_VALIDATION_SCHEMA.fields]
    for pdf in iterator:
        if pdf.empty:
            continue
        out_rows: list[dict[str, Any]] = []
        raw_dicts = pdf.to_dict(orient="records")
        for raw_row in raw_dicts:
            cleaned_raw = {k: _sanitize_scalar(v) for k, v in raw_row.items()}
            outcome = validate_single_record(
                cleaned_raw,
                silver_run_id=silver_run_id,
                processed_at_utc=processed_at_utc,
            )
            payload = (
                dict(outcome.quarantine_row)
                if outcome.is_quarantined and outcome.quarantine_row is not None
                else dict(outcome.silver_row)  # type: ignore[arg-type]
            )
            unified = {name: payload.get(name) for name in col_names}
            unified["is_quarantined"] = outcome.is_quarantined
            unified["rejection_reasons"] = (
                "|".join(outcome.rejection_reasons) if outcome.rejection_reasons else None
            )
            unified["is_zero_speed"] = outcome.is_zero_speed
            unified["raw_status"] = outcome.parsed_status_raw
            out_rows.append(unified)

        yield _records_to_typed_dataframe(out_rows, UNIFIED_VALIDATION_SCHEMA)


def _swap_dataset_dir(staged_dir: Path, live_dir: Path) -> None:
    """Replace live output directory atomically after staging completes."""
    live_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir = live_dir.with_name(f".{live_dir.name}.bak_{uuid.uuid4().hex[:6]}")
    if live_dir.exists():
        os.replace(live_dir, backup_dir)
    try:
        os.replace(staged_dir, live_dir)
    except Exception:
        if backup_dir.exists() and not live_dir.exists():
            os.replace(backup_dir, live_dir)
        raise
    if backup_dir.exists():
        shutil.rmtree(backup_dir)


def _project_to_arrow_schema(df: DataFrame, arrow_schema: pa.Schema) -> DataFrame:
    """Select and cast columns to match the target PyArrow schema."""
    exprs = [
        F.col(field.name).cast(_arrow_type_to_spark(field.type)).alias(field.name)
        for field in arrow_schema
    ]
    return df.select(*exprs)


def _deduplicate_validated_df(validated_df: DataFrame) -> DataFrame:
    """Reproduce validate_and_deduplicate_batch deterministic dedup using Spark windows."""
    order_cols = [
        F.col("ingested_at_utc").asc_nulls_first(),
        F.coalesce(F.col("bronze_batch_id"), F.lit("")).asc(),
        F.coalesce(F.col("socrata_row_id"), F.lit("")).asc(),
        F.coalesce(F.col("link_id"), F.lit("")).asc(),
        F.coalesce(F.col("raw_data_as_of"), F.lit("")).asc(),
    ]

    # Step 3b: Deduplicate non-empty socrata_row_id across all records
    has_row_id = F.col("socrata_row_id").isNotNull() & (F.col("socrata_row_id") != F.lit(""))
    id_window = Window.partitionBy("socrata_row_id").orderBy(*order_cols)
    with_id_rank = validated_df.withColumn(
        "_id_rank",
        F.when(has_row_id, F.row_number().over(id_window)).otherwise(F.lit(1)),
    )

    is_dup_id = F.col("_id_rank") > F.lit(1)
    already_has_dup_id = F.array_contains(
        F.split(F.coalesce(F.col("rejection_reasons"), F.lit("")), r"\|"),
        "duplicate_socrata_row_id",
    )
    after_id_dedup = (
        with_id_rank.withColumn(
            "rejection_reasons",
            F.when(
                is_dup_id & F.col("is_quarantined"),
                F.when(already_has_dup_id, F.col("rejection_reasons")).otherwise(
                    F.concat_ws("|", F.col("rejection_reasons"), F.lit("duplicate_socrata_row_id"))
                ),
            )
            .when(is_dup_id & ~F.col("is_quarantined"), F.lit("duplicate_socrata_row_id"))
            .otherwise(F.col("rejection_reasons")),
        )
        .withColumn("is_quarantined", F.col("is_quarantined") | is_dup_id)
        .drop("_id_rank")
    )

    # Step 3c: Deduplicate observation key among rows still accepted after (3b)
    obs_window = Window.partitionBy(
        "is_quarantined",
        "link_id",
        "data_as_of_local",
        F.when(F.col("is_dst_ambiguous"), F.col("speed_mph")),
        F.when(F.col("is_dst_ambiguous"), F.col("travel_time_seconds")),
    ).orderBy(*order_cols)

    with_obs_rank = after_id_dedup.withColumn(
        "_obs_rank",
        F.when(~F.col("is_quarantined"), F.row_number().over(obs_window)).otherwise(F.lit(1)),
    )
    is_dup_obs = (~F.col("is_quarantined")) & (F.col("_obs_rank") > F.lit(1))

    return (
        with_obs_rank.withColumn(
            "rejection_reasons",
            F.when(is_dup_obs, F.lit("duplicate_observation_key")).otherwise(
                F.col("rejection_reasons")
            ),
        )
        .withColumn("is_quarantined", F.col("is_quarantined") | is_dup_obs)
        .drop("_obs_rank")
    )


def _write_hive_partitioned_parquet(df: DataFrame, target_root: Path) -> list[str]:
    """Write DataFrame Hive-partitioned by link_id and year, returning relative POSIX paths."""
    target_root.mkdir(parents=True, exist_ok=True)
    with_year = df.withColumn(
        "year",
        F.coalesce(F.year(F.col("data_as_of_local")).cast("string"), F.lit("unknown")),
    ).repartition("link_id", "year")
    with_year.write.mode("overwrite").partitionBy("link_id", "year").parquet(str(target_root))
    return sorted(p.relative_to(target_root).as_posix() for p in target_root.rglob("*.parquet"))


def _write_delta_table(
    spark: SparkSession,
    df: DataFrame,
    target_root: Path,
) -> tuple[list[str], int]:
    """Write DataFrame as a Delta table partitioned by link_id and year and return (files, version)."""
    target_root.mkdir(parents=True, exist_ok=True)
    with_year = df.withColumn(
        "year",
        F.coalesce(F.year(F.col("data_as_of_local")).cast("string"), F.lit("unknown")),
    ).repartition("link_id", "year")
    (
        with_year.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("link_id", "year")
        .save(str(target_root))
    )
    version_row = spark.sql(f"DESCRIBE HISTORY delta.`{target_root}` LIMIT 1").select("version").first()
    version = int(version_row["version"]) if version_row is not None else 0
    files = sorted(
        p.relative_to(target_root).as_posix()
        for p in target_root.rglob("*.parquet")
        if "_delta_log" not in p.parts
    )
    return files, version


def _to_posix_path(path: Path, root: Path) -> str:
    resolved_path = path.resolve()
    resolved_root = root.resolve()
    try:
        return resolved_path.relative_to(resolved_root).as_posix()
    except ValueError:
        return resolved_path.as_posix()


class SparkSilverJob:
    """PySpark Silver transformation job with parity against pandas SilverTransformer."""

    def __init__(
        self,
        spark_cfg: SparkConfig,
        spark: SparkSession | None = None,
        project_root: Path | None = None,
        output_format: str | None = None,
    ) -> None:
        self.spark_cfg = spark_cfg
        self.cfg = spark_cfg.base
        self._external_spark = spark
        self.output_format = (output_format or spark_cfg.output_format).lower()
        self.project_root = (project_root or Path.cwd()).resolve()
        self.bronze_source_dir = self.cfg.bronze_dir / self.cfg.source.name
        self.silver_traffic_dir = self.spark_cfg.silver_dir / "traffic_speeds"
        self.silver_quarantine_dir = self.spark_cfg.silver_dir / "quarantine"
        self.reports_dir = self.spark_cfg.silver_dir / "_reports"

    def _build_quality_report(
        self,
        run_id: str,
        executed_at_utc: datetime,
        bronze_files: list[Path],
        deduped_df: DataFrame,
        accepted_df: DataFrame,
        quarantined_df: DataFrame,
        input_rows: int,
        accepted_count: int,
        quarantined_count: int,
        silver_files: list[str],
        quarantine_files: list[str],
        delta_versions: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        acc_agg = accepted_df.agg(
            F.sum(F.when(F.col("is_suspicious"), 1).otherwise(0)).alias("suspicious"),
            F.sum(F.when(F.col("is_zero_speed"), 1).otherwise(0)).alias("zero_speed_acc"),
            F.sum(F.when(F.col("is_dst_ambiguous"), 1).otherwise(0)).alias("dst_ambig"),
            F.sum(F.when(F.col("has_valid_geometry"), 1).otherwise(0)).alias("valid_geom"),
            F.sum(F.when(F.col("is_link_points_valid"), 1).otherwise(0)).alias("valid_lp"),
            F.sum(F.when(F.col("is_encoded_polyline_valid"), 1).otherwise(0)).alias("valid_ep"),
        ).first()

        zero_speed_total = (
            deduped_df.filter(F.col("is_zero_speed")).count()
        )

        status_rows = (
            deduped_df.withColumn(
                "_status_label", F.coalesce(F.col("raw_status"), F.lit("<MISSING>"))
            )
            .groupBy("_status_label")
            .count()
            .collect()
        )
        input_status_breakdown = {row["_status_label"]: int(row["count"]) for row in status_rows}

        reason_rows = (
            quarantined_df.select(
                F.explode(F.split(F.col("rejection_reasons"), r"\|")).alias("reason")
            )
            .groupBy("reason")
            .count()
            .collect()
        )
        rejection_reason_counts = dict(
            sorted((row["reason"], int(row["count"])) for row in reason_rows)
        )

        flag_rows = (
            accepted_df.filter(F.col("suspicious_flags").isNotNull())
            .select(F.explode(F.split(F.col("suspicious_flags"), r"\|")).alias("flag"))
            .groupBy("flag")
            .count()
            .collect()
        )
        suspicious_flag_counts = dict(
            sorted((row["flag"], int(row["count"])) for row in flag_rows)
        )

        acc_link_rows = (
            accepted_df.groupBy("link_id")
            .agg(
                F.count("*").alias("accepted_rows"),
                F.sum(F.when(F.col("is_suspicious"), 1).otherwise(0)).alias("suspicious_rows"),
                F.min("data_as_of_local").alias("min_ts"),
                F.max("data_as_of_local").alias("max_ts"),
            )
            .collect()
        )
        quar_link_rows = (
            quarantined_df.withColumn(
                "_link_key", F.coalesce(F.col("link_id"), F.lit("unknown"))
            )
            .groupBy("_link_key")
            .agg(F.count("*").alias("quarantined_rows"))
            .collect()
        )

        per_link: dict[str, dict[str, Any]] = {}
        for row in acc_link_rows:
            lid = str(row["link_id"])
            per_link[lid] = {
                "accepted_rows": int(row["accepted_rows"]),
                "quarantined_rows": 0,
                "suspicious_rows": int(row["suspicious_rows"] or 0),
                "min_data_as_of_local": row["min_ts"].isoformat() if row["min_ts"] else None,
                "max_data_as_of_local": row["max_ts"].isoformat() if row["max_ts"] else None,
            }
        for row in quar_link_rows:
            lid = str(row["_link_key"])
            entry = per_link.setdefault(
                lid,
                {
                    "accepted_rows": 0,
                    "quarantined_rows": 0,
                    "suspicious_rows": 0,
                    "min_data_as_of_local": None,
                    "max_data_as_of_local": None,
                },
            )
            entry["quarantined_rows"] = int(row["quarantined_rows"])

        for entry in per_link.values():
            entry["total_rows"] = entry["accepted_rows"] + entry["quarantined_rows"]

        report = {
            "engine": "spark",
            "format": self.output_format,
            "run_id": run_id,
            "executed_at_utc": executed_at_utc.isoformat(),
            "bronze_source_dir": _to_posix_path(self.bronze_source_dir, self.project_root),
            "bronze_files_read": len(bronze_files),
            "counts": {
                "input_rows": input_rows,
                "accepted_rows": accepted_count,
                "quarantined_rows": quarantined_count,
                "suspicious_accepted_rows": int(acc_agg["suspicious"] or 0),
                "zero_speed_total_identified": int(zero_speed_total),
                "zero_speed_accepted": int(acc_agg["zero_speed_acc"] or 0),
                "dst_ambiguous_accepted_rows": int(acc_agg["dst_ambig"] or 0),
            },
            "reconciliation": {
                "input_equals_accepted_plus_quarantined": input_rows
                == (accepted_count + quarantined_count),
                "difference": input_rows - (accepted_count + quarantined_count),
            },
            "input_status_breakdown": input_status_breakdown,
            "rejection_reason_counts": rejection_reason_counts,
            "suspicious_flag_counts": suspicious_flag_counts,
            "geometry_validity_accepted": {
                "has_valid_geometry": int(acc_agg["valid_geom"] or 0),
                "link_points_valid": int(acc_agg["valid_lp"] or 0),
                "encoded_poly_line_valid": int(acc_agg["valid_ep"] or 0),
            },
            "per_link_summary": dict(sorted(per_link.items())),
            "outputs": {
                "silver_parquet_files": silver_files,
                "quarantine_parquet_files": quarantine_files,
            },
        }
        if delta_versions is not None:
            report["delta_versions"] = delta_versions
        return report

    def _cross_run_dedup(
        self,
        spark: SparkSession,
        deduped_df: DataFrame,
        batch_ids: list[str],
    ) -> DataFrame:
        """Deduplicate new batch rows against existing Silver (existing rows win)."""
        has_traffic = DeltaTable.isDeltaTable(spark, str(self.silver_traffic_dir))
        has_quarantine = DeltaTable.isDeltaTable(spark, str(self.silver_quarantine_dir))

        if not has_traffic and not has_quarantine:
            return deduped_df

        # Crash safety: ignore any rows left over from a previous failed attempt of these batches
        existing_traffic = (
            spark.read.format("delta")
            .load(str(self.silver_traffic_dir))
            .filter(~F.col("bronze_batch_id").isin(batch_ids))
            if has_traffic
            else None
        )
        existing_quarantine = (
            spark.read.format("delta")
            .load(str(self.silver_quarantine_dir))
            .filter(~F.col("bronze_batch_id").isin(batch_ids))
            if has_quarantine
            else None
        )

        # 1. Cross-run socrata_row_id check across existing traffic_speeds and quarantine
        id_dfs = []
        if existing_traffic is not None:
            id_dfs.append(existing_traffic.select("socrata_row_id"))
        if existing_quarantine is not None:
            id_dfs.append(existing_quarantine.select("socrata_row_id"))

        if id_dfs:
            existing_ids = id_dfs[0]
            for d in id_dfs[1:]:
                existing_ids = existing_ids.unionByName(d)
            existing_ids = (
                existing_ids.filter(
                    F.col("socrata_row_id").isNotNull() & (F.col("socrata_row_id") != F.lit(""))
                )
                .distinct()
                .withColumn("_exists_id", F.lit(True))
            )
            df = deduped_df.join(existing_ids, on="socrata_row_id", how="left")
            dup_id = F.coalesce(F.col("_exists_id"), F.lit(False))
            already_has_dup_id = F.array_contains(
                F.split(F.coalesce(F.col("rejection_reasons"), F.lit("")), r"\|"),
                "duplicate_socrata_row_id",
            )
            df = (
                df.withColumn(
                    "rejection_reasons",
                    F.when(
                        dup_id & F.col("is_quarantined"),
                        F.when(already_has_dup_id, F.col("rejection_reasons")).otherwise(
                            F.concat_ws(
                                "|", F.col("rejection_reasons"), F.lit("duplicate_socrata_row_id")
                            )
                        ),
                    )
                    .when(dup_id & ~F.col("is_quarantined"), F.lit("duplicate_socrata_row_id"))
                    .otherwise(F.col("rejection_reasons")),
                )
                .withColumn("is_quarantined", F.col("is_quarantined") | dup_id)
                .drop("_exists_id")
            )
        else:
            df = deduped_df

        # 2. Cross-run observation key check against existing accepted traffic_speeds
        if existing_traffic is not None:
            unambig_keys = (
                existing_traffic.filter(~F.col("is_dst_ambiguous"))
                .select("link_id", "data_as_of_local")
                .distinct()
                .withColumn("_exists_obs", F.lit(True))
            )
            ambig_keys = (
                existing_traffic.filter(F.col("is_dst_ambiguous"))
                .select("link_id", "data_as_of_local", "speed_mph", "travel_time_seconds")
                .distinct()
                .withColumn("_exists_ambig", F.lit(True))
            )
            df = df.join(unambig_keys, on=["link_id", "data_as_of_local"], how="left").join(
                ambig_keys,
                on=["link_id", "data_as_of_local", "speed_mph", "travel_time_seconds"],
                how="left",
            )
            dup_obs = (~F.col("is_quarantined")) & (
                (
                    (~F.col("is_dst_ambiguous"))
                    & F.coalesce(F.col("_exists_obs"), F.lit(False))
                )
                | (
                    F.col("is_dst_ambiguous")
                    & F.coalesce(F.col("_exists_ambig"), F.lit(False))
                )
            )
            df = (
                df.withColumn(
                    "rejection_reasons",
                    F.when(dup_obs, F.lit("duplicate_observation_key")).otherwise(
                        F.col("rejection_reasons")
                    ),
                )
                .withColumn("is_quarantined", F.col("is_quarantined") | dup_obs)
                .drop("_exists_obs", "_exists_ambig")
            )

        return df

    def run_incremental(self, batch_ids: list[str]) -> dict[str, Any]:
        """Process only specified Bronze batch_ids and MERGE into Silver Delta tables."""
        if not batch_ids:
            raise ValueError("batch_ids must not be empty for run_incremental")
        if not self.bronze_source_dir.exists():
            raise FileNotFoundError(f"Bronze source directory not found: {self.bronze_source_dir}")
        bronze_files = sorted(self.bronze_source_dir.rglob("*.parquet"))
        if not bronze_files:
            raise FileNotFoundError(f"No Bronze Parquet files found in: {self.bronze_source_dir}")

        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-silver-incremental", delta=True)

        try:
            bronze_schema = _arrow_schema_to_spark(BRONZE_ARROW_SCHEMA)
            bronze_df = (
                spark.read.schema(bronze_schema)
                .option("recursiveFileLookup", "true")
                .parquet(str(self.bronze_source_dir))
                .filter(F.col("batch_id").isin(batch_ids))
            )

            affected_links = sorted(
                str(r["link_id"])
                for r in bronze_df.select("link_id")
                .filter(F.col("link_id").isNotNull())
                .distinct()
                .collect()
            )

            validated_df = bronze_df.mapInPandas(
                lambda it: _validate_partition_iter(it, run_id, executed_at),
                schema=UNIFIED_VALIDATION_SCHEMA,
            )
            within_deduped_df = _deduplicate_validated_df(validated_df)
            final_df = self._cross_run_dedup(spark, within_deduped_df, batch_ids).cache()

            accepted_df = _project_to_arrow_schema(
                final_df.filter(~F.col("is_quarantined")),
                SILVER_TRAFFIC_SCHEMA,
            ).cache()
            quarantined_df = _project_to_arrow_schema(
                final_df.filter(F.col("is_quarantined")),
                SILVER_QUARANTINE_SCHEMA,
            ).cache()

            input_rows = final_df.count()
            accepted_count = accepted_df.count()
            quarantined_count = quarantined_df.count()

            if input_rows != accepted_count + quarantined_count:
                raise RuntimeError(
                    f"Reconciliation failure: input={input_rows}, "
                    f"accepted={accepted_count}, quarantined={quarantined_count}"
                )

            try:
                acc_with_year = accepted_df.withColumn(
                    "year",
                    F.coalesce(F.year(F.col("data_as_of_local")).cast("string"), F.lit("unknown")),
                ).repartition("link_id", "year")

                if DeltaTable.isDeltaTable(spark, str(self.silver_traffic_dir)):
                    (
                        DeltaTable.forPath(spark, str(self.silver_traffic_dir))
                        .alias("t")
                        .merge(acc_with_year.alias("s"), "t.socrata_row_id = s.socrata_row_id")
                        .whenNotMatchedInsertAll()
                        .execute()
                    )
                else:
                    self.silver_traffic_dir.mkdir(parents=True, exist_ok=True)
                    (
                        acc_with_year.write.format("delta")
                        .mode("overwrite")
                        .partitionBy("link_id", "year")
                        .save(str(self.silver_traffic_dir))
                    )
                traffic_ver = int(
                    spark.sql(f"DESCRIBE HISTORY delta.`{self.silver_traffic_dir}` LIMIT 1")
                    .select("version")
                    .first()["version"]
                )

                quar_with_year = quarantined_df.withColumn(
                    "year",
                    F.coalesce(F.year(F.col("data_as_of_local")).cast("string"), F.lit("unknown")),
                ).repartition("link_id", "year")

                if DeltaTable.isDeltaTable(spark, str(self.silver_quarantine_dir)):
                    (
                        DeltaTable.forPath(spark, str(self.silver_quarantine_dir))
                        .alias("t")
                        .merge(
                            quar_with_year.alias("s"),
                            "t.socrata_row_id = s.socrata_row_id "
                            "AND t.bronze_batch_id = s.bronze_batch_id "
                            "AND t.rejection_reasons = s.rejection_reasons",
                        )
                        .whenNotMatchedInsertAll()
                        .execute()
                    )
                else:
                    self.silver_quarantine_dir.mkdir(parents=True, exist_ok=True)
                    (
                        quar_with_year.write.format("delta")
                        .mode("overwrite")
                        .partitionBy("link_id", "year")
                        .save(str(self.silver_quarantine_dir))
                    )
                quar_ver = int(
                    spark.sql(f"DESCRIBE HISTORY delta.`{self.silver_quarantine_dir}` LIMIT 1")
                    .select("version")
                    .first()["version"]
                )

                report = self._build_quality_report(
                    run_id=run_id,
                    executed_at_utc=executed_at,
                    bronze_files=bronze_files,
                    deduped_df=final_df,
                    accepted_df=accepted_df,
                    quarantined_df=quarantined_df,
                    input_rows=input_rows,
                    accepted_count=accepted_count,
                    quarantined_count=quarantined_count,
                    silver_files=[],
                    quarantine_files=[],
                    delta_versions={"traffic_speeds": traffic_ver, "quarantine": quar_ver},
                )
                report["mode"] = "incremental"
                report["batches_processed"] = batch_ids
                report["new_bronze_rows"] = input_rows
                report["rows_inserted"] = {
                    "traffic_speeds": accepted_count,
                    "quarantine": quarantined_count,
                }
                report["affected_links_count"] = len(affected_links)
                report["affected_links"] = affected_links
            finally:
                final_df.unpersist()
                accepted_df.unpersist()
                quarantined_df.unpersist()

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / f"quality_report_{run_id}.json", report)
            atomic_write_json(self.reports_dir / "latest_quality_report.json", report)

            LOGGER.info(
                "Spark Silver incremental run %s complete: batches=%d | input=%d | accepted=%d | quarantined=%d",
                run_id,
                len(batch_ids),
                input_rows,
                accepted_count,
                quarantined_count,
            )
            return report
        finally:
            if own_spark:
                spark.stop()

    def run(self) -> dict[str, Any]:
        """Execute PySpark Silver job with staging, atomic swap, and quality reporting."""
        if not self.bronze_source_dir.exists():
            raise FileNotFoundError(f"Bronze source directory not found: {self.bronze_source_dir}")
        bronze_files = sorted(self.bronze_source_dir.rglob("*.parquet"))
        if not bronze_files:
            raise FileNotFoundError(f"No Bronze Parquet files found in: {self.bronze_source_dir}")

        executed_at = datetime.now(timezone.utc)
        run_id = f"{executed_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

        own_spark = self._external_spark is None
        spark = self._external_spark or get_spark("urbanflow-silver")

        try:
            bronze_schema = _arrow_schema_to_spark(BRONZE_ARROW_SCHEMA)
            bronze_df = (
                spark.read.schema(bronze_schema)
                .option("recursiveFileLookup", "true")
                .parquet(str(self.bronze_source_dir))
            )

            validated_df = bronze_df.mapInPandas(
                lambda it: _validate_partition_iter(it, run_id, executed_at),
                schema=UNIFIED_VALIDATION_SCHEMA,
            )

            deduped_df = _deduplicate_validated_df(validated_df).cache()

            accepted_df = _project_to_arrow_schema(
                deduped_df.filter(~F.col("is_quarantined")),
                SILVER_TRAFFIC_SCHEMA,
            ).cache()
            quarantined_df = _project_to_arrow_schema(
                deduped_df.filter(F.col("is_quarantined")),
                SILVER_QUARANTINE_SCHEMA,
            ).cache()

            input_rows = deduped_df.count()
            accepted_count = accepted_df.count()
            quarantined_count = quarantined_df.count()

            if input_rows != accepted_count + quarantined_count:
                raise RuntimeError(
                    f"Reconciliation failure: input={input_rows}, "
                    f"accepted={accepted_count}, quarantined={quarantined_count}"
                )

            try:
                if self.output_format == "delta":
                    silver_files, traffic_ver = _write_delta_table(
                        spark, accepted_df, self.silver_traffic_dir
                    )
                    quarantine_files, quar_ver = _write_delta_table(
                        spark, quarantined_df, self.silver_quarantine_dir
                    )
                    report = self._build_quality_report(
                        run_id=run_id,
                        executed_at_utc=executed_at,
                        bronze_files=bronze_files,
                        deduped_df=deduped_df,
                        accepted_df=accepted_df,
                        quarantined_df=quarantined_df,
                        input_rows=input_rows,
                        accepted_count=accepted_count,
                        quarantined_count=quarantined_count,
                        silver_files=silver_files,
                        quarantine_files=quarantine_files,
                        delta_versions={"traffic_speeds": traffic_ver, "quarantine": quar_ver},
                    )
                else:
                    staging_root = self.spark_cfg.silver_dir / f".staging_{run_id}"
                    staged_traffic = staging_root / "traffic_speeds"
                    staged_quarantine = staging_root / "quarantine"
                    try:
                        silver_files = _write_hive_partitioned_parquet(accepted_df, staged_traffic)
                        quarantine_files = _write_hive_partitioned_parquet(
                            quarantined_df, staged_quarantine
                        )

                        report = self._build_quality_report(
                            run_id=run_id,
                            executed_at_utc=executed_at,
                            bronze_files=bronze_files,
                            deduped_df=deduped_df,
                            accepted_df=accepted_df,
                            quarantined_df=quarantined_df,
                            input_rows=input_rows,
                            accepted_count=accepted_count,
                            quarantined_count=quarantined_count,
                            silver_files=silver_files,
                            quarantine_files=quarantine_files,
                        )

                        _swap_dataset_dir(staged_traffic, self.silver_traffic_dir)
                        _swap_dataset_dir(staged_quarantine, self.silver_quarantine_dir)
                    finally:
                        if staging_root.exists():
                            shutil.rmtree(staging_root)
            finally:
                deduped_df.unpersist()
                accepted_df.unpersist()
                quarantined_df.unpersist()

            self.reports_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.reports_dir / f"quality_report_{run_id}.json", report)
            atomic_write_json(self.reports_dir / "latest_quality_report.json", report)

            LOGGER.info(
                "Spark Silver run %s complete: input=%d | accepted=%d | quarantined=%d | suspicious=%d",
                run_id,
                input_rows,
                accepted_count,
                quarantined_count,
                report["counts"]["suspicious_accepted_rows"],
            )
            return report
        finally:
            if own_spark:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run UrbanFlow PySpark Silver transformation.")
    parser.add_argument(
        "--format",
        choices=["delta", "parquet"],
        default=None,
        help="Output format override (default from configs/spark.yaml).",
    )
    args = parser.parse_args(argv)

    spark_cfg = load_spark_config(output_format=args.format)
    configure_logging(spark_cfg.base.log_level)
    job = SparkSilverJob(spark_cfg)
    job.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
