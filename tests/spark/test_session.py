"""Tests for SparkSession configuration and Silver Parquet reading."""

from __future__ import annotations

from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import TimestampNTZType, TimestampType  # noqa: E402

SILVER_TRAFFIC_SPEEDS_PATH = Path("data") / "silver" / "traffic_speeds"


@pytest.mark.spark
def test_spark_session_timezone_is_utc(spark) -> None:
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"


@pytest.mark.spark
@pytest.mark.local_data
def test_silver_traffic_speeds_timestamp_types(spark) -> None:
    df = spark.read.option("recursiveFileLookup", "true").parquet(
        str(SILVER_TRAFFIC_SPEEDS_PATH)
    )
    fields = {field.name: field.dataType for field in df.schema.fields}

    assert isinstance(fields["data_as_of_local"], TimestampNTZType)
    assert isinstance(fields["data_as_of_utc"], TimestampType)


@pytest.mark.spark
@pytest.mark.local_data
def test_silver_min_data_as_of_local_matches_pyarrow(spark) -> None:
    df = spark.read.option("recursiveFileLookup", "true").parquet(
        str(SILVER_TRAFFIC_SPEEDS_PATH)
    )
    spark_min = df.agg(F.min("data_as_of_local")).first()[0]

    arrow_table = pq.read_table(SILVER_TRAFFIC_SPEEDS_PATH)
    arrow_min = pc.min(arrow_table["data_as_of_local"]).as_py()

    assert spark_min == arrow_min
    assert spark_min.tzinfo is None


@pytest.mark.spark
@pytest.mark.local_data
def test_silver_row_count(spark) -> None:
    df = spark.read.option("recursiveFileLookup", "true").parquet(
        str(SILVER_TRAFFIC_SPEEDS_PATH)
    )
    assert df.count() == 4659
