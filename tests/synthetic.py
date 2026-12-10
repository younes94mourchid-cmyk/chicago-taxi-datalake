"""Synthetic Chicago-Taxi-like CSV data, in the exact format returned by SODA."""
from __future__ import annotations

import csv
import io
import random
from datetime import datetime, timedelta

from taxi_pipeline.ingestion.soda_client import SOURCE_COLUMNS

COMPANIES = ["Flash Cab", "Taxi Affiliation Services", "Sun Taxi", "City Service", "Chicago Carriage Cab Corp"]
PAYMENTS = ["Credit Card", "Cash", "Mobile", "Prcard", "Unknown"]


def make_rows(month: str, n: int, seed: int = 42) -> list[dict]:
    rng = random.Random(f"{month}-{seed}")
    year, mon = map(int, month.split("-"))
    start_of_month = datetime(year, mon, 1)
    rows = []
    for i in range(n):
        start = start_of_month + timedelta(minutes=15 * rng.randint(0, 27 * 24 * 4))
        seconds = rng.randint(120, 3600)
        miles = round(seconds / 3600 * rng.uniform(5, 30), 2)
        fare = round(3.25 + miles * 2.25, 2)
        payment = rng.choice(PAYMENTS)
        tips = round(fare * rng.choice([0, 0.15, 0.2]), 2) if payment == "Credit Card" else 0.0
        extras = rng.choice([0.0, 1.0, 4.0])
        rows.append(
            {
                "trip_id": f"{month}-{seed}-{i:07d}",
                "taxi_id": f"taxi-{rng.randint(1, 200):04d}",
                "trip_start_timestamp": start.strftime("%Y-%m-%dT%H:%M:%S.000"),
                "trip_end_timestamp": (start + timedelta(minutes=15 * (seconds // 900 + 1))).strftime("%Y-%m-%dT%H:%M:%S.000"),
                "trip_seconds": str(seconds),
                "trip_miles": str(miles),
                "pickup_census_tract": "",
                "dropoff_census_tract": "",
                "pickup_community_area": str(rng.choice([8, 32, 76, 28, 6, 33, 7, 24, 3, 56])),
                "dropoff_community_area": str(rng.randint(1, 77)),
                "fare": f"{fare:.2f}",
                "tips": f"{tips:.2f}",
                "tolls": "0.00",
                "extras": f"{extras:.2f}",
                "trip_total": f"{fare + tips + extras:.2f}",
                "payment_type": payment,
                "company": rng.choice(COMPANIES),
                "pickup_centroid_latitude": "41.880994471",
                "pickup_centroid_longitude": "-87.632746489",
                "dropoff_centroid_latitude": "41.899602111",
                "dropoff_centroid_longitude": "-87.633308037",
            }
        )
    return rows


def with_defects(rows: list[dict]) -> list[dict]:
    """Append a few known-bad rows: duplicate, negative fare, end<start, garbage."""
    base = dict(rows[0])
    dup = dict(base)  # exact duplicate trip_id
    neg = {**base, "trip_id": "bad-negative-fare", "fare": "-5.00", "trip_total": "-5.00"}
    backwards = {
        **base,
        "trip_id": "bad-end-before-start",
        "trip_end_timestamp": "2000-01-01T00:00:00.000",
    }
    no_id = {**base, "trip_id": ""}
    weird_area = {**base, "trip_id": f"weird-area-{base['trip_id']}", "pickup_community_area": "99", "company": "  Flash   Cab  ", "payment_type": "CASH"}
    return rows + [dup, neg, backwards, no_id, weird_area]


def to_csv(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=SOURCE_COLUMNS, quoting=csv.QUOTE_ALL, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")
