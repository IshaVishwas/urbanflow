"""Unit tests for resumable monthly Bronze backfill."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml

from urbanflow.config import load_config
from urbanflow.ingestion.backfill import generate_month_windows, load_active_links, run_backfill
from urbanflow.ingestion.historical_loader import HistoricalBronzeLoader
from urbanflow.ingestion.socrata_client import PageResult


class _FakeClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def iter_keyset_pages(
        self,
        where: str | None = None,
        select: str = "*,:id",
        page_size: int | None = None,
        start_after_id: str | None = None,
        max_rows: int | None = None,
    ):
        self.calls.append(
            {
                "where": where,
                "page_size": page_size,
                "start_after_id": start_after_id,
                "max_rows": max_rows,
            }
        )
        yield PageResult(
            records=[
                {
                    ":id": "row-1",
                    "id": "1",
                    "speed": "35.0",
                    "travel_time": "100",
                    "status": "0",
                    "data_as_of": "2026-11-05T10:00:00.000",
                    "link_id": "4616253",
                }
            ],
            last_id="row-1",
            page_number=1,
        )


def test_generate_month_windows_non_overlapping_and_handles_feb_30_31() -> None:
    # Non-leap year (2026) Feb=28, Mar=31, Apr=30
    windows_2026 = generate_month_windows("2026-02", "2026-04")
    assert windows_2026 == [
        ("2026-02", "2026-02-01T00:00:00", "2026-02-28T23:59:59.999"),
        ("2026-03", "2026-03-01T00:00:00", "2026-03-31T23:59:59.999"),
        ("2026-04", "2026-04-01T00:00:00", "2026-04-30T23:59:59.999"),
    ]
    # Leap year (2024) Feb=29
    windows_2024 = generate_month_windows("2024-02", "2024-02")
    assert windows_2024 == [
        ("2024-02", "2024-02-01T00:00:00", "2024-02-29T23:59:59.999"),
    ]


def test_backfill_skips_completed_segments_on_rerun(tmp_path: Path) -> None:
    links_file = tmp_path / "links_active.yaml"
    links_file.write_text(
        yaml.safe_dump({"links": [{"link_id": "4616253"}, {"link_id": "4616267"}]}),
        encoding="utf-8",
    )

    cfg = replace(load_config(), data_dir=tmp_path / "data")
    client = _FakeClient()
    loader = HistoricalBronzeLoader(client=client, cfg=cfg)  # type: ignore[arg-type]

    first = run_backfill(
        cfg=cfg,
        loader=loader,
        links_file=links_file,
        start_month="2026-11",
        end_month="2026-11",
        page_size=5000,
        project_root=tmp_path,
    )
    assert first[0]["rows_written"] == 2
    assert len(client.calls) == 2

    second = run_backfill(
        cfg=cfg,
        loader=loader,
        links_file=links_file,
        start_month="2026-11",
        end_month="2026-11",
        page_size=5000,
        project_root=tmp_path,
    )
    assert second[0]["rows_written"] == 0
    assert len(client.calls) == 2


def test_limit_links_takes_first_n_from_yaml(tmp_path: Path) -> None:
    links_file = tmp_path / "links_active.yaml"
    links_file.write_text(
        yaml.safe_dump(
            {"links": [{"link_id": f"L{i}"} for i in range(5)]}
        ),
        encoding="utf-8",
    )
    assert load_active_links(links_file, limit_links=3) == ["L0", "L1", "L2"]
    assert load_active_links(links_file, limit_links=None) == ["L0", "L1", "L2", "L3", "L4"]
