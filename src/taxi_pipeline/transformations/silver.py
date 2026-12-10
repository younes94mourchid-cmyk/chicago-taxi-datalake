"""Bronze -> silver transformations (pure DataFrame functions, unit-tested).

Steps: typing -> normalisation -> derived columns -> validation (valid /
rejected split) -> de-duplication on ``trip_id``.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from taxi_pipeline.ingestion.soda_client import SOURCE_COLUMNS

# Bronze is read with an all-string schema: typing is an explicit silver step,
# so that a malformed value never silently breaks the read.
BRONZE_SCHEMA = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])

MAX_TRIP_SECONDS = 24 * 3600
COMMUNITY_AREA_MIN, COMMUNITY_AREA_MAX = 1, 77

# Soft anomalies: rows are kept but flagged, and excluded from duration KPIs.
OUTLIER_MIN_SECONDS = 60
OUTLIER_MAX_SECONDS = 4 * 3600
OUTLIER_MAX_MILES = 100.0
OUTLIER_MAX_FARE = 500.0
OUTLIER_MAX_SPEED_MPH = 80.0

DECIMAL = "decimal(10,2)"


def _clean_string(col: str) -> F.Column:
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def cast_types(df: DataFrame) -> DataFrame:
    """Cast raw strings to proper types. Unparseable values become null."""
    return df.select(
        _clean_string("trip_id").alias("trip_id"),
        _clean_string("taxi_id").alias("taxi_id"),
        F.to_timestamp("trip_start_timestamp").alias("trip_start_ts"),
        F.to_timestamp("trip_end_timestamp").alias("trip_end_ts"),
        F.col("trip_seconds").cast("double").cast("int").alias("trip_seconds"),
        F.col("trip_miles").cast("double").alias("trip_miles"),
        _clean_string("pickup_census_tract").alias("pickup_census_tract"),
        _clean_string("dropoff_census_tract").alias("dropoff_census_tract"),
        F.col("pickup_community_area").cast("double").cast("int").alias("pickup_community_area"),
        F.col("dropoff_community_area").cast("double").cast("int").alias("dropoff_community_area"),
        F.col("fare").cast(DECIMAL).alias("fare"),
        F.col("tips").cast(DECIMAL).alias("tips"),
        F.col("tolls").cast(DECIMAL).alias("tolls"),
        F.col("extras").cast(DECIMAL).alias("extras"),
        F.col("trip_total").cast(DECIMAL).alias("trip_total"),
        _clean_string("payment_type").alias("payment_type"),
        _clean_string("company").alias("company"),
        F.col("pickup_centroid_latitude").cast("double").alias("pickup_latitude"),
        F.col("pickup_centroid_longitude").cast("double").alias("pickup_longitude"),
        F.col("dropoff_centroid_latitude").cast("double").alias("dropoff_latitude"),
        F.col("dropoff_centroid_longitude").cast("double").alias("dropoff_longitude"),
        *[c for c in ("trip_start_month", "_source_file") if c in df.columns],
    )


def _valid_area(col: str) -> F.Column:
    c = F.col(col)
    return F.when(c.between(COMMUNITY_AREA_MIN, COMMUNITY_AREA_MAX), c)


def normalize(df: DataFrame) -> DataFrame:
    """Harmonise categorical values and repair what can be repaired."""
    return (
        df.withColumn("payment_type", F.coalesce(F.initcap(F.lower("payment_type")), F.lit("Unknown")))
        .withColumn("company", F.coalesce(F.regexp_replace("company", r"\s+", " "), F.lit("Unknown")))
        # Out-of-range community areas (outside 1..77) are unknown, not invalid trips.
        .withColumn("pickup_community_area", _valid_area("pickup_community_area"))
        .withColumn("dropoff_community_area", _valid_area("dropoff_community_area"))
        # Missing duration: fall back on the timestamps (they are rounded to 15 min upstream).
        .withColumn(
            "trip_seconds",
            F.coalesce(
                F.col("trip_seconds"),
                (F.unix_timestamp("trip_end_ts") - F.unix_timestamp("trip_start_ts")).cast("int"),
            ),
        )
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    duration_h = F.col("trip_seconds") / F.lit(3600.0)
    is_outlier = (
        (F.col("trip_seconds") < OUTLIER_MIN_SECONDS)
        | (F.col("trip_seconds") > OUTLIER_MAX_SECONDS)
        | (F.col("trip_miles") > OUTLIER_MAX_MILES)
        | (F.col("fare") > OUTLIER_MAX_FARE)
        | ((F.col("trip_seconds") > 0) & (F.col("trip_miles") / duration_h > OUTLIER_MAX_SPEED_MPH))
    )
    return (
        df.withColumn("trip_date", F.to_date("trip_start_ts"))
        .withColumn("trip_month", F.date_format("trip_start_ts", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("trip_start_ts"))
        # 1 = Monday ... 7 = Sunday (ISO)
        .withColumn("pickup_day_of_week", ((F.dayofweek("trip_start_ts") + 5) % 7) + 1)
        .withColumn("trip_minutes", F.round(F.col("trip_seconds") / 60.0, 2))
        .withColumn(
            "avg_speed_mph",
            F.when(F.col("trip_seconds") > 0, F.round(F.col("trip_miles") / duration_h, 2)),
        )
        .withColumn(
            "tip_pct",
            F.when(F.col("fare") > 0, F.round(F.col("tips") / F.col("fare") * 100, 2)),
        )
        .withColumn("is_outlier", F.coalesce(is_outlier, F.lit(False)))
    )


def rejection_rules() -> list[tuple[str, F.Column]]:
    """``(reason, condition that makes the row invalid)`` pairs.

    Built lazily: Column objects need an active SparkContext.
    """
    return [
        ("missing_trip_id", F.col("trip_id").isNull()),
        ("missing_start_ts", F.col("trip_start_ts").isNull()),
        ("end_before_start", F.col("trip_end_ts") < F.col("trip_start_ts")),
        ("invalid_duration", (F.col("trip_seconds") < 0) | (F.col("trip_seconds") > MAX_TRIP_SECONDS)),
        ("negative_distance", F.col("trip_miles") < 0),
        (
            "negative_amount",
            (F.col("fare") < 0) | (F.col("tips") < 0) | (F.col("tolls") < 0) | (F.col("extras") < 0) | (F.col("trip_total") < 0),
        ),
        ("missing_trip_total", F.col("trip_total").isNull()),
    ]


def split_valid_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Tag each row with the list of rules it violates and split the dataset."""
    reasons = F.array_compact(
        F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rejection_rules()])
    )
    tagged = df.withColumn("rejection_reasons", reasons)
    valid = tagged.filter(F.size("rejection_reasons") == 0).drop("rejection_reasons")
    rejected = tagged.filter(F.size("rejection_reasons") > 0)
    return valid, rejected


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep a single row per ``trip_id`` (deterministic: last source file wins)."""
    order_col = F.col("_source_file").desc() if "_source_file" in df.columns else F.lit(1)
    w = Window.partitionBy("trip_id").orderBy(order_col)
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


SILVER_COLUMNS = [
    "trip_id",
    "taxi_id",
    "trip_start_ts",
    "trip_end_ts",
    "trip_date",
    "pickup_hour",
    "pickup_day_of_week",
    "trip_seconds",
    "trip_minutes",
    "trip_miles",
    "avg_speed_mph",
    "pickup_community_area",
    "dropoff_community_area",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_latitude",
    "pickup_longitude",
    "dropoff_latitude",
    "dropoff_longitude",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "tip_pct",
    "payment_type",
    "company",
    "is_outlier",
    "_source_file",
    "_processed_at",
    "trip_month",
]


def bronze_to_silver(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Full bronze -> silver chain. Returns ``(silver, rejected)``."""
    typed = add_derived_columns(normalize(cast_types(df)))
    valid, rejected = split_valid_rejected(typed)
    # A row whose start timestamp is outside its bronze partition month means
    # the extraction filter is broken: reject it instead of polluting another month.
    if "trip_start_month" in df.columns:
        wrong_month = F.col("trip_month") != F.col("trip_start_month")
        rejected = rejected.unionByName(
            valid.filter(wrong_month).withColumn("rejection_reasons", F.array(F.lit("out_of_partition_month")))
        )
        valid = valid.filter(~wrong_month)
    silver = deduplicate(valid).withColumn("_processed_at", F.current_timestamp())
    for col in ("_source_file",):
        if col not in silver.columns:
            silver = silver.withColumn(col, F.lit(None).cast("string"))
    return silver.select(*SILVER_COLUMNS), rejected.withColumn("_processed_at", F.current_timestamp())
