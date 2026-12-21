"""SparkSession factory for UrbanFlow."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def get_spark(app_name: str, delta: bool = True) -> SparkSession:
    """Build or retrieve a configured SparkSession for UrbanFlow."""
    from pyspark.sql import SparkSession

    master = os.environ.get("URBANFLOW_SPARK_MASTER", "local[*]")
    driver_memory = os.environ.get("URBANFLOW_SPARK_DRIVER_MEMORY", "3g")
    shuffle_partitions = os.environ.get("URBANFLOW_SPARK_SHUFFLE_PARTITIONS", "16")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    )
    if delta:
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    return builder.getOrCreate()
