"""Hourly incremental ELT: Postgres -> DuckDB raw -> dbt (snapshot, staging, marts, tests).

Design notes
------------
* One mapped extract-load task per source table, so a failure retries only that table.
* ``max_active_tis_per_dagrun=1``: DuckDB allows a single writer, so table loads run one at a
  time. On Snowflake/Postgres this limit would be lifted.
* Every load is idempotent (inclusive watermark + upsert + atomic watermark advance), so
  retries and manual re-runs are safe.
* ``dbt source freshness`` runs first and fails the run if the raw layer is stale.
* Heavy imports happen inside the task, keeping DAG parsing fast for the scheduler.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task
    from airflow.operators.bash import BashOperator

TABLES = ["customers", "products", "orders", "order_items"]
DBT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT = f"cd {DBT_DIR} && dbt --no-use-colors"


@dag(
    dag_id="retail_elt",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2), "owner": "data-eng"},
    tags=["elt", "cdc", "dbt"],
    doc_md=__doc__,
)
def retail_elt():
    @task(max_active_tis_per_dagrun=1)
    def extract_load(table: str) -> dict:
        from sqlalchemy import create_engine

        from retail_elt.config import Settings
        from retail_elt.pipeline import run_table
        from retail_elt.warehouse import Warehouse

        settings = Settings.from_env()
        engine = create_engine(settings.source_db_url)
        try:
            with Warehouse(settings.warehouse_path) as wh:
                return run_table(table, engine, wh, settings.lookback_seconds).as_dict()
        finally:
            engine.dispose()

    loads = extract_load.expand(table=TABLES)

    freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT} source freshness --profiles-dir .",
    )
    build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --profiles-dir .",
    )

    loads >> freshness >> build


retail_elt()
