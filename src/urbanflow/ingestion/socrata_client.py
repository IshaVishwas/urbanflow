"""Resilient Socrata Open Data HTTP client with retry and keyset pagination."""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterator

import requests

from urbanflow.config import RetryConfig, SocrataSourceConfig

LOGGER = logging.getLogger("urbanflow.ingestion.socrata_client")

NON_RETRYABLE_STATUS_CODES = {400, 401, 403, 404}
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class SocrataAPIError(RuntimeError):
    """Raised when a Socrata API request fails permanently."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class PageResult:
    """Single paginated batch returned by Socrata."""

    records: list[dict[str, Any]]
    last_id: str | None
    page_number: int


def _compute_backoff(
    attempt: int,
    retry: RetryConfig,
    retry_after_header: str | None = None,
) -> float:
    """Compute sleep duration honoring Retry-After or exponential backoff with jitter."""
    if retry_after_header is not None:
        try:
            parsed = float(retry_after_header)
            if parsed >= 0:
                return min(parsed, retry.max_backoff_seconds)
        except ValueError:
            pass
    exp_delay = retry.base_backoff_seconds * (2 ** (attempt - 1))
    jitter = random.uniform(0.0, 0.5)
    return min(exp_delay + jitter, retry.max_backoff_seconds)


class SocrataClient:
    """HTTP client for querying Socrata SODA JSON endpoints and dataset metadata."""

    def __init__(
        self,
        source: SocrataSourceConfig,
        app_token: str | None = None,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.source = source
        self.app_token = app_token
        self._owns_session = session is None
        self.session = session or requests.Session()
        self.sleep_fn = sleep_fn

        self.session.headers.setdefault("Accept", "application/json")
        if app_token:
            self.session.headers["X-App-Token"] = app_token

    @property
    def resource_url(self) -> str:
        return f"https://{self.source.domain}/resource/{self.source.dataset_id}.json"

    @property
    def metadata_url(self) -> str:
        return f"https://{self.source.domain}/api/views/{self.source.dataset_id}.json"

    def close(self) -> None:
        if self._owns_session:
            self.session.close()

    def __enter__(self) -> SocrataClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a GET request returning parsed JSON with retry logic."""
        retry = self.source.retry
        last_error: Exception | None = None

        for attempt in range(1, retry.max_attempts + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.source.request_timeout_seconds,
                )
            except requests.RequestException as exc:
                last_error = exc
                LOGGER.warning(
                    "Request error on attempt %d/%d for %s: %s",
                    attempt,
                    retry.max_attempts,
                    url,
                    exc,
                )
                if attempt == retry.max_attempts:
                    break
                delay = _compute_backoff(attempt, retry)
                self.sleep_fn(delay)
                continue

            status = response.status_code
            if status == 200:
                return response.json()

            snippet = (response.text or "")[:400]
            if status in NON_RETRYABLE_STATUS_CODES:
                raise SocrataAPIError(
                    f"Non-retryable HTTP {status} from {url}: {snippet}",
                    status_code=status,
                )

            if status in RETRYABLE_STATUS_CODES or status >= 500:
                last_error = SocrataAPIError(
                    f"HTTP {status} from {url}: {snippet}",
                    status_code=status,
                )
                LOGGER.warning(
                    "Retryable HTTP %d on attempt %d/%d for %s",
                    status,
                    attempt,
                    retry.max_attempts,
                    url,
                )
                if attempt == retry.max_attempts:
                    break
                delay = _compute_backoff(
                    attempt,
                    retry,
                    retry_after_header=response.headers.get("Retry-After"),
                )
                self.sleep_fn(delay)
                continue

            raise SocrataAPIError(
                f"Unexpected HTTP {status} from {url}: {snippet}",
                status_code=status,
            )

        raise SocrataAPIError(
            f"Exhausted {retry.max_attempts} attempts for {url}: {last_error}"
        )

    def fetch_view_metadata(self) -> dict[str, Any]:
        """Fetch official Socrata view/column metadata for the configured dataset."""
        payload = self._get_json(self.metadata_url)
        if not isinstance(payload, dict):
            raise SocrataAPIError("Expected JSON object from view metadata endpoint.")
        return payload

    def query(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Run a SoQL query against the dataset resource endpoint."""
        payload = self._get_json(self.resource_url, params=params)
        if not isinstance(payload, list):
            raise SocrataAPIError("Expected JSON array from resource query endpoint.")
        return payload

    def iter_keyset_pages(
        self,
        where: str | None = None,
        select: str = "*,:id",
        page_size: int | None = None,
        start_after_id: str | None = None,
        max_rows: int | None = None,
    ) -> Iterator[PageResult]:
        """Iterate stably over rows using Socrata internal :id keyset pagination."""
        effective_page_size = page_size or self.source.page_size
        cursor = start_after_id
        fetched_total = 0
        page_number = 0

        while True:
            if max_rows is not None and fetched_total >= max_rows:
                break

            limit = effective_page_size
            if max_rows is not None:
                limit = min(limit, max_rows - fetched_total)

            clauses: list[str] = []
            if where:
                clauses.append(f"({where})")
            if cursor is not None:
                escaped_cursor = cursor.replace("'", "''")
                clauses.append(f":id > '{escaped_cursor}'")

            params: dict[str, Any] = {
                "$select": select,
                "$order": ":id ASC",
                "$limit": limit,
            }
            if clauses:
                params["$where"] = " AND ".join(clauses)

            rows = self.query(params)
            if not rows:
                break

            page_number += 1
            last_id_val = rows[-1].get(":id")
            last_id = str(last_id_val) if last_id_val is not None else None
            fetched_total += len(rows)

            yield PageResult(
                records=rows,
                last_id=last_id,
                page_number=page_number,
            )

            if len(rows) < limit or last_id is None:
                break
            cursor = last_id
