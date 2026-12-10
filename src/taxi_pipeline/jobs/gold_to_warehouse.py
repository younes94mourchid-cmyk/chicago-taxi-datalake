"""Spark job: publish gold tables to the PostgreSQL serving layer.

The lake stays the source of truth; Postgres is the exposition layer that BI
tools (Metabase, Superset, Power BI...) and SQL users connect to.
Tables are written to a staging name then swapped in one transaction, so
readers never see a half-loaded table.
"""
from __future__ import annotations

import argparse

from taxi_pipeline.common.config import StorageConfig, WarehouseConfig
from taxi_pipeline.common.logging import get_logger
from taxi_pipeline.common.spark import build_spark

log = get_logger(__name__)

GOLD_TABLES = [
    "daily_kpis",
    "hourly_demand",
    "pickup_area_ranking",
    "top_routes",
    "payment_mix",
    "company_performance",
]


def _swap_tables(spark, wh: WarehouseConfig, tables: list[str]) -> None:
    """Atomically replace ``schema.t`` by ``schema.t__staging`` for every table, via JDBC."""
    jvm = spark.sparkContext._jvm
    conn = jvm.java.sql.DriverManager.getConnection(wh.jdbc_url, wh.user, wh.password)
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        for t in tables:
            stmt.execute(f'DROP TABLE IF EXISTS "{wh.schema}"."{t}" CASCADE')
            stmt.execute(f'ALTER TABLE "{wh.schema}"."{t}__staging" RENAME TO "{t}"')
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _ensure_schema(spark, wh: WarehouseConfig) -> None:
    jvm = spark.sparkContext._jvm
    conn = jvm.java.sql.DriverManager.getConnection(wh.jdbc_url, wh.user, wh.password)
    try:
        conn.createStatement().execute(f'CREATE SCHEMA IF NOT EXISTS "{wh.schema}"')
    finally:
        conn.close()


def run(storage: StorageConfig | None = None, warehouse: WarehouseConfig | None = None) -> dict:
    storage = storage or StorageConfig()
    wh = warehouse or WarehouseConfig()
    spark = build_spark("gold_to_warehouse", storage)
    # Make sure the JDBC driver is registered with DriverManager.
    spark.sparkContext._jvm.java.lang.Class.forName("org.postgresql.Driver")
    _ensure_schema(spark, wh)

    loaded = {}
    for table in GOLD_TABLES:
        df = spark.read.parquet(storage.uri(storage.gold_bucket, table))
        (
            df.write.format("jdbc")
            .option("url", wh.jdbc_url)
            .option("dbtable", f'"{wh.schema}"."{table}__staging"')
            .option("user", wh.user)
            .option("password", wh.password)
            .option("driver", "org.postgresql.Driver")
            .option("batchsize", 10000)
            .mode("overwrite")
            .save()
        )
        loaded[table] = df.count()
        log.info("Staged %s.%s (%d rows)", wh.schema, table, loaded[table])

    _swap_tables(spark, wh, GOLD_TABLES)
    log.info("Published %d tables to %s", len(GOLD_TABLES), wh.jdbc_url)
    spark.stop()
    return loaded


def main(argv: list[str] | None = None) -> None:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    run()


if __name__ == "__main__":
    main()
