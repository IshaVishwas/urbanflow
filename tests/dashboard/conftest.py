"""Dashboard pytest configuration."""

from __future__ import annotations

import pytest


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "local_data: tests that require local data/delta tables (skipped in CI demo-only runs)",
    )
