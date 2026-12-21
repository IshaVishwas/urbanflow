"""Pytest configuration and fixtures for Spark tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from urbanflow.spark.session import get_spark


@pytest.fixture(scope="session")
def spark() -> Iterator["SparkSession"]:  # type: ignore[name-defined]
    """Session-scoped SparkSession for tests/spark."""
    pytest.importorskip("pyspark")
    session = get_spark("urbanflow-test")
    yield session
    session.stop()
