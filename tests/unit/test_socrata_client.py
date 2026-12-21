"""Unit tests for SocrataClient retries, error handling, and keyset pagination."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from urbanflow.config import RetryConfig, SocrataSourceConfig
from urbanflow.ingestion.socrata_client import SocrataAPIError, SocrataClient


def _make_response(status_code: int, json_body: Any = None, text: str = "", headers: dict[str, str] | None = None) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.text = text
    resp.headers = headers or {}
    resp.json.return_value = json_body
    return resp


def _source(max_attempts: int = 4) -> SocrataSourceConfig:
    return SocrataSourceConfig(
        name="test_source",
        domain="data.cityofnewyork.us",
        dataset_id="i4gi-tjb9",
        page_size=2,
        request_timeout_seconds=10,
        retry=RetryConfig(
            max_attempts=max_attempts,
            base_backoff_seconds=1.0,
            max_backoff_seconds=5.0,
        ),
    )


def test_retries_503_and_timeout_then_succeeds() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = [
        requests.Timeout("read timed out"),
        _make_response(503, text="Service Unavailable"),
        _make_response(200, json_body=[{"link_id": "4616253"}]),
    ]
    sleeps: list[float] = []

    client = SocrataClient(
        _source(max_attempts=4),
        app_token="secret-token",
        session=session,
        sleep_fn=sleeps.append,
    )
    rows = client.query({"$limit": 1})

    assert rows == [{"link_id": "4616253"}]
    assert session.headers["X-App-Token"] == "secret-token"
    assert len(sleeps) == 2


def test_respects_retry_after_on_429() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = [
        _make_response(429, text="Too Many Requests", headers={"Retry-After": "3"}),
        _make_response(200, json_body=[]),
    ]
    sleeps: list[float] = []

    client = SocrataClient(_source(max_attempts=3), session=session, sleep_fn=sleeps.append)
    rows = client.query({"$limit": 1})

    assert rows == []
    assert sleeps == [3.0]


def test_fails_fast_on_non_retryable_400() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.return_value = _make_response(400, text="Bad SoQL")
    sleeps: list[float] = []

    client = SocrataClient(_source(max_attempts=4), session=session, sleep_fn=sleeps.append)
    with pytest.raises(SocrataAPIError) as exc_info:
        client.query({"$where": "invalid"})

    assert exc_info.value.status_code == 400
    assert session.get.call_count == 1
    assert sleeps == []


def test_keyset_pagination_advances_cursor_and_respects_max_rows() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = [
        _make_response(
            200,
            json_body=[
                {":id": "row-1", "link_id": "4616253"},
                {":id": "row-2", "link_id": "4616253"},
            ],
        ),
        _make_response(
            200,
            json_body=[
                {":id": "row-3", "link_id": "4616253"},
            ],
        ),
    ]

    client = SocrataClient(_source(), session=session, sleep_fn=lambda _: None)
    pages = list(client.iter_keyset_pages(where="link_id = '4616253'", page_size=2, max_rows=3))

    assert len(pages) == 2
    assert [p.last_id for p in pages] == ["row-2", "row-3"]
    assert sum(len(p.records) for p in pages) == 3

    second_call_params = session.get.call_args_list[1].kwargs["params"]
    assert ":id > 'row-2'" in second_call_params["$where"]
