"""Landing of raw Chicago Taxi Trips CSV pages into the bronze layer.

Layout (one partition per month of ``trip_start_timestamp``)::

    s3://bronze/chicago_taxi_trips/trip_start_month=2023-01/part-00000.csv
    s3://bronze/chicago_taxi_trips/trip_start_month=2023-01/part-00001.csv
    s3://bronze/chicago_taxi_trips/trip_start_month=2023-01/_manifest.json

Files are stored exactly as returned by the API (no parsing). The manifest is
written last and acts as the success marker: a month that has a manifest is
complete and is skipped on re-runs unless ``force=True``.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from taxi_pipeline.common.config import COMMUNITY_AREAS_DATASET, TRIPS_DATASET, SodaConfig, StorageConfig
from taxi_pipeline.common.logging import get_logger
from taxi_pipeline.common.object_store import ObjectStore, get_object_store, put_json
from taxi_pipeline.common.periods import month_bounds, month_range
from taxi_pipeline.ingestion.soda_client import SOURCE_COLUMNS, SodaClient

log = get_logger(__name__)

SEEDS_DIR = Path(__file__).resolve().parents[3] / "seeds"


def month_prefix(month: str) -> str:
    return f"{TRIPS_DATASET}/trip_start_month={month}/"


def build_where(month: str) -> str:
    start, end = month_bounds(month)
    return f"trip_start_timestamp >= '{start}' AND trip_start_timestamp < '{end}'"


def ingest_month(
    month: str,
    force: bool = False,
    client: SodaClient | None = None,
    store: ObjectStore | None = None,
    storage: StorageConfig | None = None,
) -> dict:
    storage = storage or StorageConfig()
    store = store or get_object_store(storage)
    client = client or SodaClient()
    bucket = storage.bronze_bucket
    prefix = month_prefix(month)
    manifest_key = f"{prefix}_manifest.json"

    store.ensure_bucket(bucket)
    if store.exists(bucket, manifest_key) and not force:
        log.info("Month %s already ingested (manifest found), skipping", month)
        import json

        return {**json.loads(store.get_bytes(bucket, manifest_key)), "skipped": True}

    # Start from a clean partition: a previous failed attempt may have left pages.
    removed = store.delete_prefix(bucket, prefix)
    if removed:
        log.info("Removed %d stale objects under %s", removed, prefix)

    where = build_where(month)
    started_at = datetime.now(timezone.utc)
    total_rows, files = 0, []
    for i, page in enumerate(client.iter_pages(where=where)):
        key = f"{prefix}part-{i:05d}.csv"
        store.put_bytes(bucket, key, page.content)
        total_rows += page.rows
        files.append({"key": key, "rows": page.rows, "offset": page.offset})

    manifest = {
        "dataset": client.cfg.dataset_id,
        "source_url": client.csv_url,
        "month": month,
        "where": where,
        "columns": SOURCE_COLUMNS,
        "page_size": client.cfg.page_size,
        "row_count": total_rows,
        "file_count": len(files),
        "files": files,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    if total_rows == 0:
        raise RuntimeError(f"No rows returned by the API for month {month} ({where})")
    put_json(store, bucket, manifest_key, manifest)
    log.info("Ingested month %s: %d rows in %d files", month, total_rows, len(files))
    return {**manifest, "skipped": False}


def load_reference_data(store: ObjectStore | None = None, storage: StorageConfig | None = None) -> str:
    """Upload static reference data (Chicago community areas) to bronze."""
    storage = storage or StorageConfig()
    store = store or get_object_store(storage)
    store.ensure_bucket(storage.bronze_bucket)
    key = f"{COMMUNITY_AREAS_DATASET}/community_areas.csv"
    store.put_bytes(storage.bronze_bucket, key, (SEEDS_DIR / "community_areas.csv").read_bytes())
    log.info("Uploaded reference data to %s/%s", storage.bronze_bucket, key)
    return key


def ensure_buckets(storage: StorageConfig | None = None) -> None:
    storage = storage or StorageConfig()
    store = get_object_store(storage)
    for bucket in storage.buckets:
        store.ensure_bucket(bucket)
        log.info("Bucket ready: %s", bucket)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download Chicago Taxi Trips from the SODA API into the bronze layer")
    parser.add_argument("--start-month", required=True, help="First month, YYYY-MM (inclusive)")
    parser.add_argument("--end-month", required=True, help="Last month, YYYY-MM (inclusive)")
    parser.add_argument("--force", action="store_true", help="Re-download months that are already ingested")
    args = parser.parse_args(argv)

    client = SodaClient(SodaConfig())
    load_reference_data()
    for month in month_range(args.start_month, args.end_month):
        ingest_month(month, force=args.force, client=client)


if __name__ == "__main__":
    main()
