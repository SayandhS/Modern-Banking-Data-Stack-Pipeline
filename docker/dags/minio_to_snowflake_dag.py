"""
Airflow DAG: load Parquet files from MinIO into Snowflake RAW tables.

Place in ./docker/dags/ (mounted into the Airflow containers at /opt/airflow/dags).

Flow:
  1. download_minio   - download every unprocessed .parquet file under <table>/ in the bucket
  2. load_snowflake   - PUT files to each table's stage, COPY INTO the table, then move the
                        MinIO objects to processed/<original key> so they are never loaded twice

Environment variables must be set on the Airflow containers (see docker-compose additions):
  MINIO_ENDPOINT (http://minio:9000), MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_BUCKET,
  SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_ACCOUNT, SNOWFLAKE_WAREHOUSE,
  SNOWFLAKE_DB, SNOWFLAKE_SCHEMA
"""
import os
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator
from botocore.client import Config

TABLES = ["customers", "accounts", "transactions"]
LOCAL_DIR = os.getenv("MINIO_LOCAL_DIR", "/tmp/minio_downloads")
PROCESSED_PREFIX = "processed/"


# -----------------------------
# Helpers (env is read at run time, so a missing variable fails the task, not DAG parsing)
# -----------------------------
def _env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(
            f"Environment variable {name} is not set in the Airflow container")
    return value


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=_env("MINIO_ENDPOINT"),
        aws_access_key_id=_env("MINIO_ACCESS_KEY"),
        aws_secret_access_key=_env("MINIO_SECRET_KEY"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={
                      "addressing_style": "path"}),
    )


# -----------------------------
# Task 1: download from MinIO
# -----------------------------
def download_from_minio():
    bucket = _env("MINIO_BUCKET")
    s3 = _s3_client()
    os.makedirs(LOCAL_DIR, exist_ok=True)

    # handles more than 1,000 objects
    paginator = s3.get_paginator("list_objects_v2")
    downloads = {}
    for table in TABLES:
        entries = []
        # Prefix "<table>/" does not match "processed/<table>/...", so loaded files are skipped
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{table}/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".parquet"):
                    continue
                # Unique, stage-friendly local name (no slashes or '=')
                local_file = os.path.join(
                    LOCAL_DIR, key.replace("/", "__").replace("=", "-"))
                s3.download_file(bucket, key, local_file)
                entries.append({"key": key, "local": local_file})
        downloads[table] = entries
        print(f"{table}: downloaded {len(entries)} file(s)")
    return downloads  # small dict of paths, passed to the next task via XCom


# -----------------------------
# Task 2: load into Snowflake and mark files processed
# -----------------------------
def load_to_snowflake(ti):
    downloads = ti.xcom_pull(task_ids="download_minio") or {}
    if not any(downloads.values()):
        print("No new files found in MinIO. Nothing to load.")
        return

    # Imported here, not at module level, so the connector's native code is initialised
    # inside the forked task process (importing it before Airflow forks can deadlock).
    import snowflake.connector

    bucket = _env("MINIO_BUCKET")
    s3 = _s3_client()

    conn = snowflake.connector.connect(
        user=_env("SNOWFLAKE_USER"),
        password=_env("SNOWFLAKE_PASSWORD"),
        account=_env("SNOWFLAKE_ACCOUNT"),
        warehouse=_env("SNOWFLAKE_WAREHOUSE"),
        database=_env("SNOWFLAKE_DB"),
        schema=_env("SNOWFLAKE_SCHEMA"),
        login_timeout=60,
        network_timeout=120,
    )
    try:
        cur = conn.cursor()
        for table, entries in downloads.items():
            if not entries:
                print(f"{table}: no new files, skipping")
                continue

            for entry in entries:
                cur.execute(
                    f"PUT 'file://{entry['local']}' @%{table} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
                )
            print(f"{table}: staged {len(entries)} file(s)")

            # No ON_ERROR override: a bad file fails the task instead of silently dropping rows.
            # PURGE removes staged files after a successful load.
            cur.execute(
                f"""
                COPY INTO {table}
                FROM @%{table}
                FILE_FORMAT = (TYPE = PARQUET)
                PURGE = TRUE
                """
            )
            print(f"{table}: COPY INTO result: {cur.fetchall()}")

            # Only after a successful COPY: move the MinIO objects so they aren't reloaded
            for entry in entries:
                key = entry["key"]
                s3.copy_object(
                    Bucket=bucket,
                    CopySource={"Bucket": bucket, "Key": key},
                    Key=f"{PROCESSED_PREFIX}{key}",
                )
                s3.delete_object(Bucket=bucket, Key=key)
                try:
                    os.remove(entry["local"])
                except OSError:
                    pass
            print(f"{table}: moved {len(entries)} object(s) to {PROCESSED_PREFIX}")
        cur.close()
    finally:
        conn.close()


# -----------------------------
# DAG
# -----------------------------
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="minio_to_snowflake_banking",
    default_args=default_args,
    description="Load MinIO parquet files into Snowflake RAW tables",
    # every 15 minutes; every minute would keep the warehouse awake
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,  # prevent overlapping runs
    tags=["banking", "minio", "snowflake"],
) as dag:

    download_minio = PythonOperator(
        task_id="download_minio",
        python_callable=download_from_minio,
    )

    load_snowflake = PythonOperator(
        task_id="load_snowflake",
        python_callable=load_to_snowflake,
        execution_timeout=timedelta(minutes=10),
    )

    download_minio >> load_snowflake
