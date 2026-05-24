"""
ingest.py — Ingestion Worker
============================

Conception phase, Section 3 (Microservices: Ingestion).

Responsibilities (the "how"; Airflow owns the "when"):
  1. Read the monthly transaction CSV for a given (year, month).
  2. Validate that the expected Online Retail II columns are present and
     coercible to the correct types.
  3. Drop rows that violate the schema beyond what later cleaning can repair
     (e.g. unparseable dates, non-numeric quantities/prices).
  4. Convert the validated frame to Parquet.
  5. Write it to the MinIO raw lake under raw/year=YYYY/month=MM/data.parquet.

The worker is intentionally Airflow-agnostic so it can be tested standalone:

    python ingest.py --year 2010 --month 12
    python ingest.py --year 2010 --month 12 --input /data/incoming/2010-12.csv
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import sys

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [ingestion] %(levelname)s %(message)s",
)
log = logging.getLogger("ingestion")

# Online Retail II canonical schema. Source files sometimes use "Customer ID"
# with a space; we normalise to CustomerID internally.
EXPECTED_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "CustomerID",
    "Country",
]
COLUMN_ALIASES = {
    "Customer ID": "CustomerID",
    "UnitPrice": "Price",
    "InvoiceNo": "Invoice",
}


def get_s3_client():
    """boto3 S3 client pointed at MinIO. Same code targets AWS S3 unchanged."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def read_and_validate(input_path: str) -> pd.DataFrame:
    """Load the CSV, normalise column names, enforce types, drop bad rows."""
    log.info("Reading CSV: %s", input_path)
    df = pd.read_csv(input_path, dtype=str, encoding="ISO-8859-1")

    df = df.rename(columns={k: v for k, v in COLUMN_ALIASES.items() if k in df.columns})

    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(
            f"Input is missing required columns {missing}. "
            f"Found columns: {list(df.columns)}"
        )

    df = df[EXPECTED_COLUMNS].copy()
    rows_in = len(df)

    # Type coercion. Rows that fail hard coercion are dropped here; softer
    # cleaning (returns, guest checkouts, duplicates) is the Spark job's task.
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
    df["Price"] = pd.to_numeric(df["Price"], errors="coerce")
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")

    before = len(df)
    df = df.dropna(subset=["Invoice", "StockCode", "Quantity", "Price", "InvoiceDate"])
    dropped = before - len(df)

    # Keep CustomerID as a nullable string; missing IDs are guest checkouts
    # and are handled (not discarded) downstream.
    df["CustomerID"] = df["CustomerID"].fillna("").astype(str).str.replace(r"\.0$", "", regex=True)
    df["Country"] = df["Country"].fillna("Unknown")
    df["Description"] = df["Description"].fillna("")

    log.info(
        "Validation complete: %d rows in, %d schema-violating rows dropped, "
        "%d rows out.", rows_in, dropped, len(df),
    )
    if df.empty:
        raise ValueError("No valid rows remained after validation.")
    return df


def write_parquet_to_minio(df: pd.DataFrame, year: int, month: int) -> str:
    """Serialise to Parquet in memory and PUT to the partitioned lake path."""
    bucket = os.environ.get("RAW_BUCKET", "raw")
    key = f"year={year:04d}/month={month:02d}/data.parquet"

    buf = io.BytesIO() 
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, buf, compression="snappy", coerce_timestamps="us", allow_truncated_timestamps=True)
    buf.seek(0)

    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        log.warning("Bucket '%s' not found; attempting to create it.", bucket)
        s3.create_bucket(Bucket=bucket)

    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    uri = f"s3://{bucket}/{key}"
    log.info("Wrote %d rows -> %s (%.1f KiB).", len(df), uri, len(buf.getvalue()) / 1024)
    return uri


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Monthly CSV -> Parquet -> MinIO")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument(
        "--input",
        default=None,
        help="CSV path. Defaults to /data/incoming/<YYYY>-<MM>.csv",
    )
    args = parser.parse_args(argv)

    input_path = args.input or f"/data/incoming/{args.year:04d}-{args.month:02d}.csv"
    if not os.path.exists(input_path):
        log.error("Input file does not exist: %s", input_path)
        log.error("Generate sample data or split the dataset first "
                  "(see scripts/). Nothing to ingest.")
        return 2

    df = read_and_validate(input_path)
    write_parquet_to_minio(df, args.year, args.month)
    log.info("Ingestion finished for %04d-%02d.", args.year, args.month)
    return 0


if __name__ == "__main__":
    sys.exit(main())
