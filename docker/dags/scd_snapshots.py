"""
Airflow DAG: orchestrate dbt for the banking project.

Place in ./docker/dags/ (mounted into the Airflow containers at /opt/airflow/dags).

Order of work:
  1. dbt_run_staging - (re)create the staging views the snapshots read from
  2. dbt_snapshot    - SCD2 history for customers and accounts
  3. dbt_run_marts   - dimensions and fact tables (they ref() the snapshots)
  4. dbt_test        - run all tests

Requirements inside the Airflow containers:
  * dbt-snowflake installed (check: docker exec airflow-scheduler dbt --version)
  * /home/airflow/.dbt/profiles.yml  (i.e. banking_dbt/.dbt/profiles.yml on your machine)
  * SNOWFLAKE_* environment variables (already passed to the containers)
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/opt/airflow/banking_dbt"
PROFILES_DIR = "/home/airflow/.dbt"


def dbt(command: str) -> str:
    return f"cd {DBT_DIR} && dbt {command} --profiles-dir {PROFILES_DIR}"


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="SCD2_snapshots",
    default_args=default_args,
    description="Run dbt staging, snapshots (SCD2), marts and tests",
    schedule="@daily",  # snapshots capture at most one version per run, so this sets history granularity
    start_date=datetime(2025, 9, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "snapshots"],
) as dag:

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=dbt("run --select staging"),
        execution_timeout=timedelta(minutes=15),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=dbt("snapshot"),
        execution_timeout=timedelta(minutes=15),
    )

    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=dbt("run --select marts"),
        execution_timeout=timedelta(minutes=15),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=dbt("test"),
        execution_timeout=timedelta(minutes=15),
    )

    dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test