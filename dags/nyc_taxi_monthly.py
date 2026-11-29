"""Monthly NYC taxi pipeline: ingest -> Spark clean -> load -> dbt build.

TLC publishes each month about two months late, so the run on 1 March processes January.
Every task calls the same CLI you use by hand, and every step is idempotent, so a failed
run can simply be cleared and re-run.

Works on local Airflow (docker compose) and on Cloud Composer: set PIPELINE_MODE=gcp
and the GCP variables from .env.example in the Airflow environment.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("PIPELINE_PROJECT_DIR", "/opt/project")
PYTHON = os.environ.get("PIPELINE_PYTHON", "python")

# Month to process = two months before the run's data interval start, as YYYY-MM.
MONTH = (
    "{{ (data_interval_start - macros.dateutil.relativedelta.relativedelta(months=2)).strftime('%Y-%m') }}"
)


def step(task_id: str, command: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} -m taxi_pipeline {command}",
    )


with DAG(
    dag_id="nyc_taxi_monthly",
    description="NYC TLC yellow taxi: GCS -> Spark -> BigQuery -> dbt",
    schedule="0 6 1 * *",  # 06:00 UTC on the 1st of every month
    start_date=datetime(2024, 3, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["nyc-taxi", "spark", "bigquery", "dbt"],
) as dag:
    ingest = step("ingest", f"ingest --months {MONTH}")
    transform = step("spark_clean", f"transform --months {MONTH}")
    load = step("load_warehouse", f"load --months {MONTH}")
    dbt_build = step("dbt_build", "dbt")

    ingest >> transform >> load >> dbt_build
