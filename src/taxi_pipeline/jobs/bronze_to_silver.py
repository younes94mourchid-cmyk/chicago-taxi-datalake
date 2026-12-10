"""Spark job: bronze (raw CSV) -> silver (typed, cleaned, deduplicated Parquet).

Usage::

    python -m taxi_pipeline.jobs.bronze_to_silver --start-month 2023-01 --end-month 2023-03

Only the requested months are (re)processed: thanks to dynamic partition
overwrite, re-running a period is idempotent and leaves other months untouched.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F

from taxi_pipeline.common.config import (
    QUALITY_REPORTS,
    REJECTED_DATASET,
    TRIPS_DATASET,
    QualityConfig,
    StorageConfig,
)
from taxi_pipeline.common.logging import get_logger
from taxi_pipeline.common.object_store import get_object_store, put_json
from taxi_pipeline.common.periods import month_range
from taxi_pipeline.common.spark import build_spark
from taxi_pipeline.quality import checks
from taxi_pipeline.transformations.silver import BRONZE_SCHEMA, bronze_to_silver

log = get_logger(__name__)


def run(start_month: str, end_month: str, storage: StorageConfig | None = None, quality: QualityConfig | None = None) -> dict:
    storage = storage or StorageConfig()
    quality = quality or QualityConfig()
    months = month_range(start_month, end_month)
    spark = build_spark("bronze_to_silver", storage)

    bronze_base = storage.uri(storage.bronze_bucket, TRIPS_DATASET)
    paths = [f"{bronze_base}/trip_start_month={m}/*.csv" for m in months]
    log.info("Reading bronze months %s", months)

    raw = (
        spark.read.option("header", True)
        .option("basePath", bronze_base)
        .option("escape", '"')  # RFC 4180: quotes are escaped by doubling them
        .option("multiLine", True)
        .option("mode", "PERMISSIVE")
        .schema(BRONZE_SCHEMA)
        .csv(paths)
        .withColumn("trip_start_month", F.regexp_extract(F.input_file_name(), r"trip_start_month=(\d{4}-\d{2})", 1))
        .withColumn("_source_file", F.input_file_name())
    )

    silver, rejected = bronze_to_silver(raw)
    silver = silver.persist()
    rejected = rejected.persist()

    bronze_rows = raw.count()
    silver_rows = silver.count()
    rejected_rows = rejected.count()
    duplicates_removed = bronze_rows - rejected_rows - silver_rows
    log.info("bronze=%d silver=%d rejected=%d duplicates=%d", bronze_rows, silver_rows, rejected_rows, duplicates_removed)

    rejection_breakdown = {
        r["reason"]: r["count"]
        for r in rejected.select(F.explode("rejection_reasons").alias("reason")).groupBy("reason").count().collect()
    }

    results = [
        checks.check_not_empty(silver, "silver"),
        checks.check_ratio("silver_valid_ratio", silver_rows, bronze_rows, quality.min_valid_ratio),
        checks.check_unique(silver, "trip_id", "silver"),
        *checks.check_no_nulls(silver, ["trip_id", "trip_start_ts", "trip_date", "trip_total"], "silver"),
        *checks.check_non_negative(silver, ["fare", "trip_total", "trip_seconds"], "silver"),
        checks.check_ratio(
            "silver_outlier_ratio_below_10pct",
            silver.filter(~F.col("is_outlier")).count(),
            silver_rows,
            0.90,
            blocking=False,
        ),
    ]
    report = {
        "job": "bronze_to_silver",
        "months": months,
        "run_at": datetime.now(timezone.utc).isoformat(),
        "metrics": {
            "bronze_rows": bronze_rows,
            "silver_rows": silver_rows,
            "rejected_rows": rejected_rows,
            "duplicates_removed": duplicates_removed,
            "rejection_breakdown": rejection_breakdown,
        },
        **checks.summarize(results),
    }
    store = get_object_store(storage)
    report_key = f"{QUALITY_REPORTS}/bronze_to_silver/{start_month}_{end_month}.json"
    put_json(store, storage.silver_bucket, report_key, report)
    log.info("Quality report written to %s/%s", storage.silver_bucket, report_key)

    # Fail *before* writing: invalid data never lands in silver.
    checks.enforce(results)

    (
        silver.repartition("trip_month")
        .write.mode("overwrite")
        .option("maxRecordsPerFile", 1_000_000)
        .partitionBy("trip_month")
        .parquet(storage.uri(storage.silver_bucket, TRIPS_DATASET))
    )
    (
        rejected.withColumn("trip_month", F.col("trip_start_month"))
        .drop("trip_start_month")
        .repartition("trip_month")
        .write.mode("overwrite")
        .partitionBy("trip_month")
        .parquet(storage.uri(storage.silver_bucket, REJECTED_DATASET))
    )
    log.info("Silver written for months %s", months)
    spark.stop()
    return report


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-month", required=True)
    parser.add_argument("--end-month", required=True)
    args = parser.parse_args(argv)
    run(args.start_month, args.end_month)


if __name__ == "__main__":
    main()
