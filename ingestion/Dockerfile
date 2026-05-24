# =============================================================================
#  Ingestion Worker — custom image on python:3.11-slim
#  Reads monthly CSV drops, validates schema, converts to Parquet, and writes
#  partitioned files to the MinIO raw lake. (Conception phase, Section 3 & 9.)
# =============================================================================
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest.py .

# Default entrypoint; Airflow/CLI pass --year / --month at run time.
ENTRYPOINT ["python", "ingest.py"]
