"""Spark job: silver -> gold analytical tables (Parquet).

Gold tables are fully recomputed from silver at each run: they are small,
always consistent with silver, and this avoids incremental-merge complexity.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from taxi_pipeline.common.config import COMMUNITY_AREAS_DATASET, QUALITY_REPORTS, TRIPS_DATASET, StorageConfig
from taxi_pipeline.common.logging import get_logger
from taxi_pipeline.common.object_store import get_object_store, put_json
from taxi_pipeline.common.spark import build_spark
from taxi_pipeline.quality import checks
from taxi_pipeline.transformations.gold import build_gold_tables

log = get_logger(__name__)

AREAS_SCHEMA = StructType(
    [
        StructField("community_area_id", IntegerType(), False),
        StructField("community_area_name", StringType(), False),
        StructField("side", StringType(), True),
    ]
)


def run(storage: StorageConfig | None = None) -> dict:
    storage = storage or StorageConfig()
    spark = build_spark("silver_to_gold", storage)

    trips = spark.read.parquet(storage.uri(storage.silver_bucket, TRIPS_DATASET)).persist()
    areas = spark.read.option("header", True).schema(AREAS_SCHEMA).csv(
        storage.uri(storage.bronze_bucket, COMMUNITY_AREAS_DATASET)
    )

    tables = build_gold_tables(trips, areas)
    metrics, results = {}, []
    for name, df in tables.items():
        df = df.persist()
        rows = df.count()
        metrics[name] = rows
        results.append(checks.CheckResult(f"gold_{name}_not_empty", rows > 0, rows, "> 0 rows"))
        tables[name] = df

    # Reconciliation: gold must account for every silver trip and dollar.
    silver_totals = trips.agg(F.count("*").alias("n"), F.sum("trip_total").alias("rev")).first()
    gold_totals = tables["daily_kpis"].agg(F.sum("trips").alias("n"), F.sum("total_revenue").alias("rev")).first()
    results.append(checks.CheckResult("gold_trips_reconcile_with_silver", silver_totals.n == gold_totals.n, gold_totals.n, f"== {silver_totals.n}"))
    revenue_gap = abs(float(silver_totals.rev or 0) - float(gold_totals.rev or 0))
    results.append(checks.CheckResult("gold_revenue_reconcile_with_silver", revenue_gap < 1.0, round(revenue_gap, 2), "< 1.0 USD gap"))
    results.extend(checks.check_non_negative(tables["daily_kpis"], ["total_revenue", "trips"], "gold_daily_kpis"))

    report = {
        "job": "silver_to_gold",
        "run_at": datetime.now(timezone.utc).isoformat(),
        "metrics": {"rows_per_table": metrics, "silver_trips": silver_totals.n},
        **checks.summarize(results),
    }
    put_json(get_object_store(storage), storage.gold_bucket, f"{QUALITY_REPORTS}/silver_to_gold/latest.json", report)
    checks.enforce(results)

    for name, df in tables.items():
        path = storage.uri(storage.gold_bucket, name)
        df.coalesce(1).write.mode("overwrite").parquet(path)
        log.info("Gold table %s written (%d rows) -> %s", name, metrics[name], path)

    spark.stop()
    return report


def main(argv: list[str] | None = None) -> None:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    run()


if __name__ == "__main__":
    main()
