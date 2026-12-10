"""Silver -> gold business aggregates (pure DataFrame functions, unit-tested).

Each function returns one analytical table, ready for BI consumption.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MONEY = "decimal(14,2)"


def _money(col: F.Column) -> F.Column:
    return F.round(col, 2).cast(MONEY)


def _clean_duration(col: str = "trip_minutes") -> F.Column:
    """Duration KPIs ignore flagged outliers (0-second trips, 20h trips...)."""
    return F.when(~F.col("is_outlier"), F.col(col))


def daily_kpis(trips: DataFrame) -> DataFrame:
    """One row per day: volume, revenue and duration KPIs."""
    return (
        trips.groupBy("trip_date")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("taxi_id").alias("active_taxis"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            _money(F.sum("fare")).alias("total_fares"),
            _money(F.sum("tips")).alias("total_tips"),
            _money(F.avg("trip_total")).alias("avg_revenue_per_trip"),
            F.round(F.avg(_clean_duration()), 2).alias("avg_trip_minutes"),
            F.round(F.percentile_approx(_clean_duration(), 0.5, 1000), 2).alias("median_trip_minutes"),
            F.round(F.avg("trip_miles"), 2).alias("avg_trip_miles"),
            F.round(F.sum(F.col("is_outlier").cast("int")) / F.count("*") * 100, 2).alias("outlier_pct"),
        )
        .withColumn("trip_month", F.date_format("trip_date", "yyyy-MM"))
        .withColumn("day_of_week", F.date_format("trip_date", "EEEE"))
        .withColumn("revenue_per_taxi", _money(F.col("total_revenue") / F.col("active_taxis")))
        .orderBy("trip_date")
    )


def hourly_demand(trips: DataFrame) -> DataFrame:
    """Average demand profile by day-of-week x hour (heatmap-ready)."""
    days_per_dow = trips.groupBy("pickup_day_of_week").agg(F.countDistinct("trip_date").alias("n_days"))
    return (
        trips.groupBy("pickup_day_of_week", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg(_clean_duration()), 2).alias("avg_trip_minutes"),
            _money(F.avg("trip_total")).alias("avg_revenue_per_trip"),
            F.round(F.avg(_clean_duration("avg_speed_mph")), 2).alias("avg_speed_mph"),
        )
        .join(days_per_dow, "pickup_day_of_week")
        .withColumn("avg_trips_per_day", F.round(F.col("trips") / F.col("n_days"), 1))
        .drop("n_days")
        .orderBy("pickup_day_of_week", "pickup_hour")
    )


def pickup_area_ranking(trips: DataFrame, areas: DataFrame) -> DataFrame:
    """Pickup community areas ranked by number of trips, per month."""
    agg = (
        trips.filter(F.col("pickup_community_area").isNotNull())
        .groupBy("trip_month", "pickup_community_area")
        .agg(
            F.count("*").alias("trips"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            _money(F.avg("trip_total")).alias("avg_revenue_per_trip"),
            F.round(F.avg(_clean_duration()), 2).alias("avg_trip_minutes"),
        )
    )
    month_total = Window.partitionBy("trip_month")
    rank_w = Window.partitionBy("trip_month").orderBy(F.desc("trips"), F.asc("community_area_id"))
    return (
        agg.join(areas, agg.pickup_community_area == areas.community_area_id, "left")
        .select(
            "trip_month",
            F.col("pickup_community_area").alias("community_area_id"),
            F.coalesce("community_area_name", F.lit("Unknown")).alias("community_area_name"),
            F.coalesce("side", F.lit("Unknown")).alias("side"),
            "trips",
            "total_revenue",
            "avg_revenue_per_trip",
            "avg_trip_minutes",
        )
        .withColumn("share_of_trips_pct", F.round(F.col("trips") / F.sum("trips").over(month_total) * 100, 2))
        .withColumn("rank", F.row_number().over(rank_w))
        .orderBy("trip_month", "rank")
    )


def top_routes(trips: DataFrame, areas: DataFrame, top_n: int = 100) -> DataFrame:
    """Most frequent pickup -> dropoff community-area pairs over the whole period."""
    pickup = areas.select(
        F.col("community_area_id").alias("pickup_community_area"),
        F.col("community_area_name").alias("pickup_area_name"),
    )
    dropoff = areas.select(
        F.col("community_area_id").alias("dropoff_community_area"),
        F.col("community_area_name").alias("dropoff_area_name"),
    )
    rank_w = Window.orderBy(F.desc("trips"), "pickup_community_area", "dropoff_community_area")
    return (
        trips.filter(F.col("pickup_community_area").isNotNull() & F.col("dropoff_community_area").isNotNull())
        .groupBy("pickup_community_area", "dropoff_community_area")
        .agg(
            F.count("*").alias("trips"),
            _money(F.avg("trip_total")).alias("avg_revenue_per_trip"),
            F.round(F.avg(_clean_duration()), 2).alias("avg_trip_minutes"),
            F.round(F.avg("trip_miles"), 2).alias("avg_trip_miles"),
        )
        .withColumn("rank", F.row_number().over(rank_w))
        .filter(F.col("rank") <= top_n)
        .join(F.broadcast(pickup), "pickup_community_area", "left")
        .join(F.broadcast(dropoff), "dropoff_community_area", "left")
        .select(
            "rank",
            "pickup_community_area",
            "pickup_area_name",
            "dropoff_community_area",
            "dropoff_area_name",
            "trips",
            "avg_revenue_per_trip",
            "avg_trip_minutes",
            "avg_trip_miles",
        )
        .orderBy("rank")
    )


def payment_mix(trips: DataFrame) -> DataFrame:
    """Share of trips / revenue per payment type and month, with tipping behaviour."""
    month_w = Window.partitionBy("trip_month")
    return (
        trips.groupBy("trip_month", "payment_type")
        .agg(
            F.count("*").alias("trips"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .withColumn("share_of_trips_pct", F.round(F.col("trips") / F.sum("trips").over(month_w) * 100, 2))
        .withColumn(
            "share_of_revenue_pct", F.round(F.col("total_revenue") / F.sum("total_revenue").over(month_w) * 100, 2)
        )
        .orderBy("trip_month", F.desc("trips"))
    )


def company_performance(trips: DataFrame) -> DataFrame:
    """Fleet KPIs per taxi company and month."""
    return (
        trips.groupBy("trip_month", "company")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("taxi_id").alias("active_taxis"),
            _money(F.sum("trip_total")).alias("total_revenue"),
            F.round(F.avg(_clean_duration()), 2).alias("avg_trip_minutes"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .withColumn("revenue_per_taxi", _money(F.col("total_revenue") / F.col("active_taxis")))
        .withColumn("trips_per_taxi", F.round(F.col("trips") / F.col("active_taxis"), 1))
        .orderBy("trip_month", F.desc("total_revenue"))
    )


def build_gold_tables(trips: DataFrame, areas: DataFrame) -> dict[str, DataFrame]:
    return {
        "daily_kpis": daily_kpis(trips),
        "hourly_demand": hourly_demand(trips),
        "pickup_area_ranking": pickup_area_ranking(trips, areas),
        "top_routes": top_routes(trips, areas),
        "payment_mix": payment_mix(trips),
        "company_performance": company_performance(trips),
    }
