"""End-to-end run of the Spark jobs on a local-filesystem lake (no Docker)."""
from __future__ import annotations

import json

from synthetic import make_rows, to_csv, with_defects

from taxi_pipeline.common.object_store import LocalObjectStore
from taxi_pipeline.ingestion.bronze_ingestion import load_reference_data


def test_bronze_to_gold(local_lake, monkeypatch, spark):
    store = LocalObjectStore(local_lake.local_root)
    for month in ("2023-01", "2023-02"):
        rows = with_defects(make_rows(month, 300))
        prefix = f"chicago_taxi_trips/trip_start_month={month}/"
        store.put_bytes("bronze", prefix + "part-00000.csv", to_csv(rows[:200]))
        store.put_bytes("bronze", prefix + "part-00001.csv", to_csv(rows[200:]))
    load_reference_data(storage=local_lake)

    # The jobs reuse the already-running test SparkSession (getOrCreate); don't let them stop it.
    monkeypatch.setattr(type(spark), "stop", lambda self: None)
    from taxi_pipeline.jobs import bronze_to_silver, silver_to_gold

    report = bronze_to_silver.run("2023-01", "2023-02", storage=local_lake)
    assert report["passed"]
    assert report["metrics"]["silver_rows"] == 2 * 301
    assert report["metrics"]["duplicates_removed"] == 2
    assert report["metrics"]["rejection_breakdown"]["negative_amount"] == 2

    # Idempotence: re-running one month does not touch / duplicate the other one
    bronze_to_silver.run("2023-02", "2023-02", storage=local_lake)
    silver = spark.read.parquet(local_lake.uri("silver", "chicago_taxi_trips"))
    assert silver.count() == 2 * 301
    assert silver.select("trip_id").distinct().count() == 2 * 301

    gold_report = silver_to_gold.run(storage=local_lake)
    assert gold_report["passed"], json.dumps(gold_report, indent=2)
    daily = spark.read.parquet(local_lake.uri("gold", "daily_kpis"))
    assert daily.agg({"trips": "sum"}).first()[0] == 2 * 301
    ranking = spark.read.parquet(local_lake.uri("gold", "pickup_area_ranking"))
    assert ranking.filter("community_area_name = 'Unknown'").count() == 0
