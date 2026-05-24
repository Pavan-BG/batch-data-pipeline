# Batch-Processing Data Architecture for ML Model Retraining

**Course:** Data Engineering (DLMDSEDE02) · **Task 1** · Development Phase
**Author:** Pavan Bhadravathi Govindaraju
**Use case:** backend data infrastructure for a quarterly ML retraining job on
e-commerce transaction data (Online Retail II).

This repository is the practical implementation of the architecture approved in
the conception phase. It is a fully reproducible, container-based batch pipeline
declared as Infrastructure-as-Code in a single `docker-compose.yml`.

---

## 1. What it does

Monthly transaction CSV files are ingested into a raw data lake; every quarter a
Spark job cleans and aggregates the accumulated history into per-customer and
per-product tables; a REST API serves those tables to the downstream ML
retraining job.

```
Monthly CSV  ──read──►  Ingestion Worker  ──Parquet──►   MinIO (raw lake)
   drops                (python:3.11-slim)              partitioned year/month
                                                                │
                          Apache Airflow                        │ read partitioned
                       (schedules both DAGs)                    ▼ Parquet (quarterly)
            monthly ingest DAG  +  quarterly aggregation DAG
                                                          Apache Spark batch job
                                                     Clean→Transform→Feature→Aggregate
                                                                │
                                                                ▼ write (atomic swap)
   ML Training Job ◄──JSON/REST──  FastAPI  ◄──query──  PostgreSQL (aggregated store)
     (out of scope)               (read-only role)         ACID · ACID swap
```

| # | Microservice      | Image                          | Role                                  |
|---|-------------------|--------------------------------|---------------------------------------|
| 1 | PostgreSQL        | `postgres:16`                  | Aggregated store (ACID) + Airflow meta |
| 2 | MinIO             | `minio/minio:RELEASE.2024-03-07` | Raw data lake (S3-compatible)        |
| 3 | createbuckets     | `minio/mc`                     | One-shot: provisions the `raw` bucket |
| 4 | Ingestion Worker  | `python:3.11-slim` (custom)    | CSV → validate → Parquet → MinIO      |
| 5 | Apache Spark      | `bitnami/spark:3.5` (custom)   | Quarterly batch aggregation           |
| 6 | Apache Airflow    | `apache/airflow:2.9.0` (custom)| Scheduling & orchestration (2 DAGs)   |
| 7 | FastAPI           | `python:3.11-slim` (custom)    | Delivery API (the only exposed port)  |

---

## 2. Prerequisites

* Docker + Docker Compose v2
* ~8 GB RAM free (Airflow + MinIO + Spark + PostgreSQL + two custom services)
* Python 3.10+ on the host (only to run the helper scripts in `scripts/`)

---

## 3. Quick start

```bash
# 1. Configure environment
make init                      # copies .env.example -> .env
# Edit .env and set HOST_PROJECT_DIR to the ABSOLUTE path of this folder, e.g.
#   HOST_PROJECT_DIR=/home/pavan/batch-data-pipeline

# 2. Build all images (standing services + on-demand job images)
make build

# 3. Create some data (synthetic ~1.05M rows of monthly CSVs)
pip install pandas numpy
make data                      # writes data/incoming/2010-12.csv ... 2011-12.csv

# 4. Start the standing stack
make up                        # postgres, minio, createbuckets, airflow, api
```

Then either drive it through **Airflow** or run the stages **manually**.

### Option A — manual run (fastest way to see it work end-to-end)

```bash
# ingest a few months into the lake
make ingest Y=2011 M=01
make ingest Y=2011 M=02
make ingest Y=2011 M=03

# run the quarterly Spark aggregation + atomic promote
make aggregate

# query the delivery API
make api-test
curl "localhost:8000/customers?limit=5"
curl "localhost:8000/products?limit=5"
```

### Option B — Airflow (the scheduled production path)

1. Open the Airflow UI at <http://localhost:8080> (login `admin` / `admin`).
2. Un-pause **`monthly_ingest`** and trigger a run (or wait for the `0 0 1 * *`
   schedule). It launches the ingestion worker for the month that just ended.
3. Un-pause **`quarterly_aggregation`** and trigger a run. It launches the Spark
   job (`run_spark`) and then performs the atomic swap (`promote`).

> Airflow launches the job containers via the `DockerOperator`, so the Airflow
> containers mount the host Docker socket. On Linux the `airflow` user may need
> permission to use `/var/run/docker.sock` — if a task fails with a permission
> error, add the host's `docker` group GID to the airflow services
> (`group_add: ["<docker-gid>"]`) or adjust the socket permissions. The manual
> path (Option A) needs none of this.

---

## 4. Using the real dataset

The synthetic generator is for convenience. To use the genuine **Online
Retail II** dataset (~1,067,000 rows):

```bash
# Download from Kaggle or UCI (see scripts/split_monthly.py for links), then:
pip install pandas openpyxl
python scripts/split_monthly.py --input online_retail_II.xlsx
```

This writes one CSV per month into `data/incoming/`, ready for ingestion.

---

## 5. Repository layout

```
batch-data-pipeline/
├── docker-compose.yml          # IaC single source of truth (all 7 services)
├── .env.example                # configuration template
├── Makefile                    # convenience commands
│
├── ingestion/                  # Ingestion Worker microservice
│   ├── Dockerfile              #   python:3.11-slim + pandas/pyarrow/boto3
│   └── ingest.py               #   CSV → validate → Parquet → MinIO
│
├── spark/                      # Spark batch job microservice
│   ├── Dockerfile              #   bitnami/spark:3.5 + hadoop-aws + JDBC jars
│   └── jobs/batch_aggregate.py #   4-stage clean/feature/aggregate job
│
├── airflow/                    # Orchestration microservice
│   ├── Dockerfile              #   apache/airflow:2.9.0 + docker/postgres providers
│   └── dags/
│       ├── monthly_ingest_dag.py        # 0 0 1 * *
│       └── quarterly_aggregation_dag.py # 0 0 1 1,4,7,10 *
│
├── api/                        # FastAPI delivery microservice
│   ├── Dockerfile
│   └── app/{main,database,models,cache}.py
│
├── postgres/init/              # runs on first DB init
│   ├── 00_airflow_db.sql       #   create airflow metadata DB
│   ├── 01_schema.sql           #   target + staging tables, promote() swap fn
│   └── 02_roles.sh             #   least-privilege spark_writer / api_reader
│
├── minio/create-buckets.sh     # provisions the raw bucket
├── scripts/                    # data helpers (host-side)
│   ├── generate_sample_data.py
│   └── split_monthly.py
└── data/incoming/              # monthly CSV drops land here
```

---

## 6. How requirements map to the implementation

| Conception-phase requirement | Where it lives |
|------------------------------|----------------|
| Ingestion microservices | `airflow/dags/monthly_ingest_dag.py` (when) + `ingestion/ingest.py` (how) |
| Storage: raw lake | MinIO service; Parquet partitioned `year=/month=` |
| Storage: aggregated store | `postgres:16`; `customer_aggregates`, `product_aggregates` |
| Pre-processing & aggregation | `spark/jobs/batch_aggregate.py` (4 stages) |
| Data delivery | `api/app/main.py` REST endpoints |
| Reliability | Airflow retries + backoff; persistent volumes; atomic `promote_aggregates()` |
| Scalability | Spark `local[*]` → cluster is a config change; MinIO/S3 swap-in |
| Maintainability | one `docker-compose.yml`; per-service Dockerfiles + pinned deps |
| Security/governance | only API port exposed; least-privilege DB roles; raw-zone audit trail; `pipeline_runs` |
| Docker images | per the Section 9 table; jars baked into the Spark image |
| Frequencies | monthly ingest `0 0 1 * *`, quarterly aggregation `0 0 1 1,4,7,10 *` |

### The atomic quarterly swap

Spark writes only to the `*_staging` tables. The `promote` step then runs
`SELECT promote_aggregates();` — a single transaction that TRUNCATEs the live
tables and re-inserts from staging. A downstream trainer therefore always sees a
consistent snapshot: either the previous quarter or the new one, never a
half-written table.

---

## 7. Verified behaviour

The ingestion validation path and the full Spark transform chain (partitioned
read → clean → feature engineering → per-customer/per-product aggregation) were
run locally against generated data; output column names, ordering and types
match the PostgreSQL DDL exactly. The S3A read and JDBC write require the running
MinIO/PostgreSQL containers and are exercised by the steps in Section 3.

---

## 8. Notes & known limitations

* Single-node Spark in a local container does not exercise true distributed
  execution — by design (local development per the assignment).
* Quarterly cadence means a pipeline issue may surface only when the trainer
  needs output; Airflow alerting on exhausted retries mitigates this.
* Two storage systems (lake + RDBMS) is a larger operational footprint than a
  single database, accepted in exchange for safe, replayable reprocessing.
