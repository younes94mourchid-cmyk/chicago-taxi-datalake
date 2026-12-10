"""Minimal client for the Socrata Open Data API (SODA) CSV endpoint.

Pages through ``/resource/<dataset>.csv`` with ``$limit``/``$offset`` and a
stable ``$order`` so that pages never overlap nor skip rows.
"""
from __future__ import annotations

import csv
import io
import time
from collections.abc import Iterator
from dataclasses import dataclass

import requests

from taxi_pipeline.common.config import SodaConfig
from taxi_pipeline.common.logging import get_logger

log = get_logger(__name__)

# Columns kept from the source. The *_centroid_location columns are dropped
# because they only duplicate latitude/longitude as WKT points.
SOURCE_COLUMNS: list[str] = [
    "trip_id",
    "taxi_id",
    "trip_start_timestamp",
    "trip_end_timestamp",
    "trip_seconds",
    "trip_miles",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_community_area",
    "dropoff_community_area",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "payment_type",
    "company",
    "pickup_centroid_latitude",
    "pickup_centroid_longitude",
    "dropoff_centroid_latitude",
    "dropoff_centroid_longitude",
]


# Network-level failures worth retrying. ChunkedEncodingError = connection cut
# mid-body (happens on large pages); it is NOT a subclass of ConnectionError.
RETRYABLE_ERRORS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
    requests.HTTPError,
)


@dataclass
class Page:
    offset: int
    rows: int
    content: bytes


def count_csv_rows(content: bytes) -> int:
    """Number of data rows (header excluded). Handles quoted multi-line fields."""
    reader = csv.reader(io.StringIO(content.decode("utf-8")))
    return max(sum(1 for _ in reader) - 1, 0)


class SodaClient:
    def __init__(self, cfg: SodaConfig | None = None, session: requests.Session | None = None):
        self.cfg = cfg or SodaConfig()
        self.session = session or requests.Session()
        if self.cfg.app_token:
            self.session.headers["X-App-Token"] = self.cfg.app_token

    @property
    def csv_url(self) -> str:
        return f"{self.cfg.base_url.rstrip('/')}/resource/{self.cfg.dataset_id}.csv"

    def _get(self, params: dict) -> bytes:
        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                resp = self.session.get(self.csv_url, params=params, timeout=self.cfg.timeout_s)
                if resp.status_code in (429, 500, 502, 503, 504):
                    raise requests.HTTPError(f"retryable status {resp.status_code}", response=resp)
                resp.raise_for_status()
                return resp.content
            except RETRYABLE_ERRORS as exc:
                retryable = not isinstance(exc, requests.HTTPError) or (
                    exc.response is not None and exc.response.status_code in (429, 500, 502, 503, 504)
                )
                if not retryable or attempt == self.cfg.max_retries:
                    raise
                wait = min(2**attempt, 60)
                log.warning("SODA request failed (%s), retry %d/%d in %ss", exc, attempt, self.cfg.max_retries, wait)
                time.sleep(wait)
        raise RuntimeError("unreachable")

    def iter_pages(self, where: str, columns: list[str] | None = None, order: str = "trip_start_timestamp, trip_id") -> Iterator[Page]:
        columns = columns or SOURCE_COLUMNS
        offset = 0
        while True:
            params = {
                "$select": ", ".join(columns),
                "$where": where,
                "$order": order,
                "$limit": self.cfg.page_size,
                "$offset": offset,
            }
            content = self._get(params)
            rows = count_csv_rows(content)
            if rows == 0:
                return
            log.info("Fetched page offset=%d rows=%d", offset, rows)
            yield Page(offset=offset, rows=rows, content=content)
            if rows < self.cfg.page_size:
                return
            offset += self.cfg.page_size
