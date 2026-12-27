"""Pytest configuration and fixtures for Spark tests."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest

from urbanflow.spark.session import get_spark

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Session-scoped SparkSession for tests/spark."""
    pytest.importorskip("pyspark")
    session = get_spark("urbanflow-test")
    yield session
    session.stop()
