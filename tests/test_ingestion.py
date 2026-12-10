from __future__ import annotations

import json

import pytest
from synthetic import make_rows, to_csv

from taxi_pipeline.common.config import SodaConfig
from taxi_pipeline.common.object_store import LocalObjectStore
from taxi_pipeline.ingestion.bronze_ingestion import build_where, ingest_month, load_reference_data
from taxi_pipeline.ingestion.soda_client import SodaClient, count_csv_rows


class FakeResponse:
    def __init__(self, content: bytes, status: int = 200):
        self.content, self.status_code = content, status

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.HTTPError(f"{self.status_code}", response=self)


class FakeSession:
    """Serves synthetic rows page by page, like the SODA API."""

    def __init__(self, rows: list[dict], fail_first: int = 0):
        self.rows, self.calls, self.fail_first, self.headers = rows, [], fail_first, {}

    def get(self, url, params, timeout):
        self.calls.append(params)
        if len(self.calls) <= self.fail_first:
            return FakeResponse(b"", 503)
        off, lim = params["$offset"], params["$limit"]
        return FakeResponse(to_csv(self.rows[off : off + lim]))


def test_count_csv_rows_handles_multiline_quoted_fields():
    assert count_csv_rows(b'a,b\n"x\ny",1\n"z",2\n') == 2
    assert count_csv_rows(b"a,b\n") == 0


def test_where_clause_filters_on_month():
    assert build_where("2023-01") == (
        "trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'"
    )


def test_pagination_stops_on_short_page(monkeypatch):
    rows = make_rows("2023-01", 25)
    session = FakeSession(rows)
    client = SodaClient(SodaConfig(page_size=10, max_retries=1), session=session)
    pages = list(client.iter_pages(where="1=1"))
    assert [p.rows for p in pages] == [10, 10, 5]
    assert [c["$offset"] for c in session.calls] == [0, 10, 20]
    assert session.calls[0]["$order"] == "trip_start_timestamp, trip_id"


def test_retries_transient_errors(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    session = FakeSession(make_rows("2023-01", 3), fail_first=2)
    client = SodaClient(SodaConfig(page_size=10, max_retries=3), session=session)
    assert sum(p.rows for p in client.iter_pages(where="1=1")) == 3


def test_retries_connection_cut_mid_body(monkeypatch):
    import requests

    monkeypatch.setattr("time.sleep", lambda s: None)
    session = FakeSession(make_rows("2023-01", 3))
    real_get, calls = session.get, []

    def flaky_get(url, params, timeout):
        calls.append(1)
        if len(calls) == 1:
            raise requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead")
        return real_get(url, params, timeout)

    session.get = flaky_get
    client = SodaClient(SodaConfig(page_size=10, max_retries=3), session=session)
    assert sum(p.rows for p in client.iter_pages(where="1=1")) == 3
    assert len(calls) == 2


def test_ingest_month_writes_pages_and_manifest_and_is_idempotent(tmp_path, local_lake):
    store = LocalObjectStore(local_lake.local_root)
    rows = make_rows("2023-01", 23)
    client = SodaClient(SodaConfig(page_size=10), session=FakeSession(rows))

    result = ingest_month("2023-01", client=client, store=store, storage=local_lake)
    assert result["row_count"] == 23 and result["file_count"] == 3 and not result["skipped"]
    keys = store.list_keys("bronze", "chicago_taxi_trips/trip_start_month=2023-01/")
    assert sorted(k.rsplit("/", 1)[1] for k in keys) == ["_manifest.json", "part-00000.csv", "part-00001.csv", "part-00002.csv"]
    # raw bytes are stored untouched
    assert store.get_bytes("bronze", keys[1]).startswith(b'"trip_id","taxi_id"')

    # Second run: skipped thanks to the manifest
    again = ingest_month("2023-01", client=client, store=store, storage=local_lake)
    assert again["skipped"]

    # Forced run with fewer rows: stale pages are removed
    client_small = SodaClient(SodaConfig(page_size=10), session=FakeSession(rows[:5]))
    forced = ingest_month("2023-01", force=True, client=client_small, store=store, storage=local_lake)
    assert forced["file_count"] == 1
    manifest = json.loads(store.get_bytes("bronze", "chicago_taxi_trips/trip_start_month=2023-01/_manifest.json"))
    assert manifest["row_count"] == 5
    assert len(store.list_keys("bronze", "chicago_taxi_trips/trip_start_month=2023-01/part-")) == 1


def test_empty_month_fails(local_lake):
    client = SodaClient(SodaConfig(page_size=10), session=FakeSession([]))
    with pytest.raises(RuntimeError, match="No rows"):
        ingest_month("2023-01", client=client, storage=local_lake)


def test_reference_data_upload(local_lake):
    key = load_reference_data(storage=local_lake)
    content = LocalObjectStore(local_lake.local_root).get_bytes("bronze", key).decode()
    assert content.splitlines()[0] == "community_area_id,community_area_name,side"
    assert len(content.splitlines()) == 78
