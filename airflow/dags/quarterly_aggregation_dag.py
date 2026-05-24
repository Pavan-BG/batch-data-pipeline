"""
quarterly_aggregation_dag.py
============================

Conception phase, Sections 5, 7.1 and 10.

Owns the *when* of aggregation. Four times a year (cron 0 0 1 1,4,7,10 *) it:

  1. run_spark  — launches the Spark batch job container, which reads the
                  accumulated raw lake, cleans + feature-engineers + aggregates,
                  and writes the two output tables to the *_staging tables.
  2. promote    — performs the atomic staging -> live swap in a single
                  transaction (promote_aggregates) and records an audit row.

Splitting write and promote makes the swap atomic and the run history clear:
if Spark fails, the live tables (the previous quarter) are never touched.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "batch-data-pipeline_dataeng")
SPARK_IMAGE = os.environ.get("SPARK_IMAGE", "batch-data-pipeline-spark:latest")

SPARK_ENV = {
    "MINIO_ENDPOINT": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
    "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", ""),
    "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", ""),
    "RAW_BUCKET": os.environ.get("RAW_BUCKET", "raw"),
    "POSTGRES_HOST": os.environ.get("POSTGRES_HOST", "postgres"),
    "POSTGRES_PORT": os.environ.get("POSTGRES_PORT", "5432"),
    "POSTGRES_DB": os.environ.get("POSTGRES_DB", "aggregates"),
    "SPARK_DB_USER": os.environ.get("SPARK_DB_USER", ""),
    "SPARK_DB_PASSWORD": os.environ.get("SPARK_DB_PASSWORD", ""),
}

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(hours=1),
}


def promote_callable(**context):
    """Atomic staging -> live swap + audit row, in one transaction."""
    quarter = context["params"].get("snapshot_quarter") \
        or context["dag_run"].conf.get("snapshot_quarter") if context.get("dag_run") else None
    conn = psycopg2.connect(
        host=SPARK_ENV["POSTGRES_HOST"], port=SPARK_ENV["POSTGRES_PORT"],
        dbname=SPARK_ENV["POSTGRES_DB"], user=SPARK_ENV["SPARK_DB_USER"],
        password=SPARK_ENV["SPARK_DB_PASSWORD"],
    )
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM customer_aggregates_staging;")
            n_cust = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM product_aggregates_staging;")
            n_prod = cur.fetchone()[0]
            cur.execute("SELECT promote_aggregates();")
            cur.execute(
                "INSERT INTO pipeline_runs "
                "(dag_id, run_type, snapshot_quarter, rows_customers, "
                " rows_products, finished_at, status) "
                "VALUES ('quarterly_aggregation','aggregation',%s,%s,%s,now(),'success')",
                (quarter, n_cust, n_prod),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


with DAG(
    dag_id="quarterly_aggregation",
    description="Quarterly Spark aggregation of the raw lake into PostgreSQL.",
    schedule="0 0 1 1,4,7,10 *",                # Jan/Apr/Jul/Oct, 1st
    start_date=pendulum.datetime(2011, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    params={"snapshot_quarter": None},
    tags=["dlmdsede02", "task1", "aggregation", "quarterly"],
) as dag:

    run_spark = DockerOperator(
        task_id="run_spark",
        image=SPARK_IMAGE,
        # Spark image ENTRYPOINT is `spark-submit ... batch_aggregate.py`.
        command=[
            "--quarter",
            "{{ data_interval_start.strftime('%Y') }}-Q"
            "{{ (data_interval_start.month - 1) // 3 + 1 }}",
            "--dag-id", "quarterly_aggregation",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        environment=SPARK_ENV,
        mount_tmp_dir=False,
        auto_remove="success",
    )

    promote = PythonOperator(
        task_id="promote",
        python_callable=promote_callable,
    )

    run_spark >> promote
