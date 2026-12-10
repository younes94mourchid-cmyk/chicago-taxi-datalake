"""Chicago Taxi Trips - end-to-end medallion pipeline.

    plan_months ─┬─> ingest_month[2023-01] ─┐
                 ├─> ingest_month[2023-02] ─┤
                 └─> ingest_month[...]    ──┼─> bronze_to_silver ─> silver_to_gold ─> gold_to_warehouse
    prepare_lake ─> load_reference_data ────┘

* Ingestion (Python, I/O bound) runs inside Airflow, one mapped task per month.
* Processing runs in Spark, launched as a separate process per job so that the
  JVM never lives inside the Airflow worker.
* Every step is idempotent: re-triggering the DAG for the same period yields
  the same lake state.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

MONTH_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"
SPARK_JOB = "cd /opt/airflow && python -m taxi_pipeline.jobs.{job} {args}"
PERIOD_ARGS = "--start-month {{ params.start_month }} --end-month {{ params.end_month }}"


@dag(
    dag_id="chicago_taxi_pipeline",
    description="Chicago Taxi Trips: SODA API -> bronze -> silver -> gold -> Postgres",
    schedule=None,  # triggered manually / by `make run`; see README for a monthly schedule
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["datalake", "spark", "chicago-taxi"],
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "start_month": Param("2023-01", type="string", pattern=MONTH_PATTERN, description="First month (YYYY-MM)"),
        "end_month": Param("2023-03", type="string", pattern=MONTH_PATTERN, description="Last month (YYYY-MM), inclusive"),
        "force_reingest": Param(False, type="boolean", description="Re-download months already in bronze"),
    },
    render_template_as_native_obj=False,
    doc_md=__doc__,
)
def chicago_taxi_pipeline():
    @task
    def prepare_lake() -> None:
        from taxi_pipeline.ingestion.bronze_ingestion import ensure_buckets

        ensure_buckets()

    @task
    def plan_months(params=None) -> list[str]:
        from taxi_pipeline.common.periods import month_range

        months = month_range(params["start_month"], params["end_month"])
        if len(months) > 12:
            raise ValueError(f"{len(months)} months requested: keep the period to 12 months max for a local run")
        return months

    @task(max_active_tis_per_dagrun=2, retries=3, retry_delay=timedelta(minutes=2))
    def ingest_month(month: str, params=None) -> dict:
        from taxi_pipeline.ingestion.bronze_ingestion import ingest_month as _ingest

        manifest = _ingest(month, force=params["force_reingest"])
        return {k: manifest[k] for k in ("month", "row_count", "file_count", "skipped")}

    @task
    def load_reference_data() -> str:
        from taxi_pipeline.ingestion.bronze_ingestion import load_reference_data as _load

        return _load()

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=SPARK_JOB.format(job="bronze_to_silver", args=PERIOD_ARGS),
        execution_timeout=timedelta(hours=1),
    )
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=SPARK_JOB.format(job="silver_to_gold", args=""),
        execution_timeout=timedelta(minutes=30),
    )
    gold_to_warehouse = BashOperator(
        task_id="gold_to_warehouse",
        bash_command=SPARK_JOB.format(job="gold_to_warehouse", args=""),
        execution_timeout=timedelta(minutes=30),
    )

    lake = prepare_lake()
    months = plan_months()
    ingested = ingest_month.expand(month=months)
    reference = load_reference_data()
    lake >> [months, reference]
    [ingested, reference] >> bronze_to_silver >> silver_to_gold >> gold_to_warehouse


chicago_taxi_pipeline()
