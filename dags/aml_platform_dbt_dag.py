"""Phase 5 — Cloud Composer orchestrates dbt.

Production pattern: Composer (managed Airflow) runs the dbt models on a schedule.
The dbt project is uploaded to the Composer bucket's data folder
(gs://<bucket>/data/dbt → /home/airflow/gcs/data/dbt on workers), and dbt-bigquery
is installed as a PyPI package on the environment.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/home/airflow/gcs/data/dbt"

default_args = {"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="aml_platform_dbt",
    description="Composer orchestrates dbt models for the AML platform",
    schedule="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    default_args=default_args,
    tags=["aml", "dbt", "gcp"],
) as dag:

    _env = (f"cd {DBT_DIR} && DBT_PROFILES_DIR={DBT_DIR} "
            "DBT_TARGET_PATH=/tmp/dbt_target DBT_LOG_PATH=/tmp/dbt_logs ")

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=_env + "dbt run --no-use-colors --target dev",
    )

    dbt_run
