"""Unit tests for CrashBronzeLoader (mocked SocrataClient, no network)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from urbanflow.config import RetryConfig, SocrataSourceConfig
from urbanflow.ingestion.crash_loader import CrashBronzeLoader
from urbanflow.ingestion.socrata_client import PageResult


class _FakeCrashClient:
    def __init__(self, pages_by_where: dict[str, list[PageResult]]) -> None:
        self.pages_by_where = pages_by_where
        self.calls: list[tuple[str | None, str | None]] = []

    def iter_keyset_pages(
        self,
        where: str | None = None,
        select: str = "*,:id",
        page_size: int | None = None,
        start_after_id: str | None = None,
        max_rows: int | None = None,
    ):
        self.calls.append((where, start_after_id))
        for page in self.pages_by_where.get(where or "", []):
            if start_after_id is not None and page.last_id is not None and page.last_id <= start_after_id:
                continue
            yield page


def _source_cfg() -> SocrataSourceConfig:
    return SocrataSourceConfig(
        name="nyc_crashes",
        domain="data.cityofnewyork.us",
        dataset_id="h9gi-nx95",
        page_size=5000,
        request_timeout_seconds=30,
        retry=RetryConfig(),
    )


def test_crash_loader_month_windows_raw_json_missing_cols_and_resume(tmp_path: Path) -> None:
    sep_where = "crash_date >= '2026-09-01T00:00:00' AND crash_date <= '2026-09-30T23:59:59.999'"
    oct_where = "crash_date >= '2026-10-01T00:00:00' AND crash_date <= '2026-10-31T23:59:59.999'"

    pages = {
        sep_where: [
            PageResult(
                records=[
                    {
                        ":id": "r1",
                        "collision_id": "1001",
                        "crash_date": "2026-09-15T00:00:00.000",
                        "crash_time": "8:30",
                        "borough": "BRONX",
                        "latitude": "40.84",
                        "longitude": "-73.90",
                        "extra_future_col": "preserved_in_raw_json",
                    }
                ],
                last_id="r1",
                page_number=1,
            )
        ],
        oct_where: [
            PageResult(
                records=[
                    {
                        ":id": "r2",
                        "collision_id": "1002",
                        "crash_date": "2026-10-10T00:00:00.000",
                        "crash_time": "14:05",
                    }
                ],
                last_id="r2",
                page_number=1,
            )
        ],
    }

    client = _FakeCrashClient(pages)
    bronze_dir = tmp_path / "bronze" / "nyc_crashes"
    loader = CrashBronzeLoader(client=client, source_cfg=_source_cfg(), crashes_bronze_dir=bronze_dir)  # type: ignore[arg-type]

    m1 = loader.run("2026-09", "2026-10")
    assert m1["total_rows_written_this_batch"] == 2
    assert len(client.calls) == 2

    # Verify Parquet contents: raw_json preserved & missing columns are null
    sep_files = list((bronze_dir / "2026-09").glob("*.parquet"))
    assert len(sep_files) == 1
    sep_row = pq.read_table(sep_files[0]).to_pylist()[0]
    assert sep_row["collision_id"] == "1001"
    assert sep_row["off_street_name"] is None
    raw_obj = json.loads(sep_row["raw_json"])
    assert raw_obj["extra_future_col"] == "preserved_in_raw_json"

    # Second run skips both completed months without calling client
    m2 = loader.run("2026-09", "2026-10")
    assert m2["total_rows_written_this_batch"] == 0
    assert m2["months"]["2026-09"]["status"] == "skipped_already_completed"
    assert m2["months"]["2026-10"]["status"] == "skipped_already_completed"
    assert len(client.calls) == 2
