from __future__ import annotations

from synthetic import make_rows, with_defects
from pyspark.sql import functions as F

from taxi_pipeline.transformations.silver import BRONZE_SCHEMA, bronze_to_silver


def _bronze_df(spark, rows, month="2023-01"):
    data = [tuple(r[f.name] for f in BRONZE_SCHEMA.fields) for r in rows]
    return (
        spark.createDataFrame(data, BRONZE_SCHEMA)
        .withColumn("trip_start_month", F.lit(month))
        .withColumn("_source_file", F.lit(f"s3a://bronze/x/trip_start_month={month}/part-00000.csv"))
    )


def test_bronze_to_silver_types_cleans_and_rejects(spark):
    rows = with_defects(make_rows("2023-01", 50))
    silver, rejected = bronze_to_silver(_bronze_df(spark, rows))
    silver_rows = {r.trip_id: r for r in silver.collect()}

    # 50 good rows + "weird-area" (repaired, kept); duplicate collapsed
    assert len(silver_rows) == 51
    assert silver.select("trip_id").distinct().count() == silver.count()

    reasons = {tuple(r.rejection_reasons) for r in rejected.collect()}
    assert ("negative_amount",) in reasons
    assert ("end_before_start",) in reasons
    assert ("missing_trip_id",) in reasons

    weird = silver_rows[f"weird-area-{rows[0]['trip_id']}"]
    assert weird.pickup_community_area is None  # 99 is not a Chicago community area
    assert weird.company == "Flash Cab"
    assert weird.payment_type == "Cash"

    sample = silver_rows[rows[1]["trip_id"]]
    assert str(sample.trip_start_ts).startswith(rows[1]["trip_start_timestamp"][:10])
    assert sample.trip_month == "2023-01"
    assert 1 <= sample.pickup_day_of_week <= 7
    assert sample.trip_minutes == round(int(rows[1]["trip_seconds"]) / 60, 2)


def test_rows_outside_partition_month_are_rejected(spark):
    rows = make_rows("2023-02", 5)
    silver, rejected = bronze_to_silver(_bronze_df(spark, rows, month="2023-01"))
    assert silver.count() == 0
    assert {tuple(r.rejection_reasons) for r in rejected.collect()} == {("out_of_partition_month",)}


def test_outlier_flag(spark):
    rows = make_rows("2023-01", 2)
    rows[0]["trip_seconds"] = "0"
    rows[1]["trip_seconds"] = "60000"  # ~16h: valid but suspicious
    silver, _ = bronze_to_silver(_bronze_df(spark, rows))
    assert [r.is_outlier for r in silver.orderBy("trip_id").collect()] == [True, True]


def test_missing_duration_is_derived_from_timestamps(spark):
    rows = make_rows("2023-01", 1)
    rows[0]["trip_seconds"] = ""
    rows[0]["trip_start_timestamp"] = "2023-01-10T10:00:00.000"
    rows[0]["trip_end_timestamp"] = "2023-01-10T10:30:00.000"
    silver, _ = bronze_to_silver(_bronze_df(spark, rows))
    assert silver.first().trip_seconds == 1800
