from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import pytest

from taxi_pipeline.transformations.gold import build_gold_tables

COLUMNS = [
    "trip_id", "taxi_id", "trip_date", "trip_month", "pickup_day_of_week", "pickup_hour",
    "pickup_community_area", "dropoff_community_area", "trip_minutes", "trip_miles", "avg_speed_mph",
    "fare", "tips", "trip_total", "tip_pct", "payment_type", "company", "is_outlier", "trip_start_ts",
]


@pytest.fixture
def trips(spark):
    d1, d2 = date(2023, 1, 2), date(2023, 1, 3)
    rows = [
        ("t1", "a", d1, "2023-01", 1, 8, 8, 32, 10.0, 2.0, 12.0, Decimal("10.00"), Decimal("2.00"), Decimal("12.00"), 20.0, "Credit Card", "Flash Cab", False),
        ("t2", "a", d1, "2023-01", 1, 9, 8, 32, 20.0, 4.0, 12.0, Decimal("20.00"), Decimal("0.00"), Decimal("20.00"), 0.0, "Cash", "Flash Cab", False),
        ("t3", "b", d1, "2023-01", 1, 9, 32, 8, 0.0, 0.0, None, Decimal("5.00"), Decimal("0.00"), Decimal("5.00"), 0.0, "Cash", "Sun Taxi", True),
        ("t4", "c", d2, "2023-01", 2, 9, 76, 8, 40.0, 17.0, 25.5, Decimal("50.00"), Decimal("10.00"), Decimal("63.00"), 20.0, "Credit Card", "Sun Taxi", False),
    ]
    data = [r + (datetime(2023, 1, 2, r[5]),) for r in rows]
    return spark.createDataFrame(data, COLUMNS)


@pytest.fixture
def areas(spark):
    return spark.createDataFrame(
        [(8, "Near North Side", "Central"), (32, "Loop", "Central"), (76, "O'Hare", "Far North Side")],
        ["community_area_id", "community_area_name", "side"],
    )


def test_daily_kpis(trips, areas):
    daily = {r.trip_date: r for r in build_gold_tables(trips, areas)["daily_kpis"].collect()}
    jan2 = daily[date(2023, 1, 2)]
    assert jan2.trips == 3
    assert jan2.active_taxis == 2
    assert jan2.total_revenue == Decimal("37.00")
    assert jan2.avg_trip_minutes == 15.0  # the outlier (0 min) is excluded
    assert jan2.day_of_week == "Monday"
    assert daily[date(2023, 1, 3)].revenue_per_taxi == Decimal("63.00")


def test_pickup_ranking_joins_area_names(trips, areas):
    ranking = build_gold_tables(trips, areas)["pickup_area_ranking"].collect()
    assert [(r.rank, r.community_area_name, r.trips) for r in ranking] == [
        (1, "Near North Side", 2),
        (2, "Loop", 1),
        (3, "O'Hare", 1),
    ]
    assert sum(r.share_of_trips_pct for r in ranking) == pytest.approx(100.0)


def test_top_routes(trips, areas):
    routes = build_gold_tables(trips, areas)["top_routes"].collect()
    assert (routes[0].pickup_area_name, routes[0].dropoff_area_name, routes[0].trips) == ("Near North Side", "Loop", 2)


def test_payment_mix_shares(trips, areas):
    mix = {r.payment_type: r for r in build_gold_tables(trips, areas)["payment_mix"].collect()}
    assert mix["Cash"].trips == 2 and mix["Credit Card"].trips == 2
    assert mix["Credit Card"].share_of_revenue_pct == pytest.approx(75.0)


def test_company_performance(trips, areas):
    perf = {r.company: r for r in build_gold_tables(trips, areas)["company_performance"].collect()}
    assert perf["Flash Cab"].active_taxis == 1
    assert perf["Flash Cab"].revenue_per_taxi == Decimal("32.00")


def test_hourly_demand_normalises_by_number_of_days(trips, areas):
    hourly = {(r.pickup_day_of_week, r.pickup_hour): r for r in build_gold_tables(trips, areas)["hourly_demand"].collect()}
    assert hourly[(1, 9)].trips == 2
    assert hourly[(1, 9)].avg_trips_per_day == 2.0
