"""
monthly_ingest_dag.py
=====================

Conception phase, Sections 3 and 10.

Owns the *when* of ingestion. On the first of each month (cron 0 0 1 * *) it
launches the ingestion worker container for the month that just completed
(data_interval_start), which reads that month's CSV, converts it to Parquet,
and writes it to the MinIO raw lake.

Airflow is a thin scheduler here: the worker holds all the ingestion logic,
so it can be tested without Airflow in the loop. Retries with exponential
backoff are configured per task (Section 7.1).
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

HOST_PROJECT_DIR = os.environ.get("HOST_PROJECT_DIR", "")
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "batch-data-pipeline_dataeng")
INGESTION_IMAGE = os.environ.get("INGESTION_IMAGE", "batch-data-pipeline-ingestion:latest")

# Environment handed to the launched ingestion container.
WORKER_ENV = {
    "MINIO_ENDPOINT": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
    "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", ""),
    "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", ""),
    "RAW_BUCKET": os.environ.get("RAW_BUCKET", "raw"),
}

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

with DAG(
    dag_id="monthly_ingest",
    description="Ingest one month of transaction CSV into the MinIO raw lake.",
    schedule="0 0 1 * *",                       # 1st of each month
    start_date=pendulum.datetime(2010, 12, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["dlmdsede02", "task1", "ingestion", "monthly"],
) as dag:

    ingest = DockerOperator(
        task_id="ingest_month",
        image=INGESTION_IMAGE,
        # Worker ENTRYPOINT is `python ingest.py`; we append the args.
        command=[
            "--year", "{{ data_interval_start.year }}",
            "--month", "{{ '%02d' % data_interval_start.month }}",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        environment=WORKER_ENV,
        mounts=[Mount(source=f"{HOST_PROJECT_DIR}/data", target="/data", type="bind")]
        if HOST_PROJECT_DIR else [],
        mount_tmp_dir=False,
        auto_remove="success",
    )
