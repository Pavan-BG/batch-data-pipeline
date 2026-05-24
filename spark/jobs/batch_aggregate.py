"""
batch_aggregate.py — Apache Spark batch processing job
======================================================

Conception phase, Section 5 (Pre-Processing and Aggregation).

Four clear stages:
  STAGE 1  READ      partitioned Parquet from the MinIO raw lake (s3a://).
  STAGE 2  CLEAN     guests, returns, duplicates, type casts.
  STAGE 3  FEATURES  per-customer and per-product derived metrics.
  STAGE 4  AGGREGATE write the two output tables to PostgreSQL *staging*.

The job writes to the *_staging tables only. A separate transactional swap
(promote_aggregates) makes the new quarter visible atomically — run either by
the Airflow `promote` task, or here when invoked with --promote.

Run modes:
    spark-submit batch_aggregate.py                 # write staging only
    spark-submit batch_aggregate.py --promote       # write + atomic swap
    spark-submit batch_aggregate.py --quarter 2011-Q4
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [spark-job] %(levelname)s %(message)s")
log = logging.getLogger("spark-job")


# ---------------------------------------------------------------------------
# Configuration pulled from the environment (injected by compose / Airflow).
# ---------------------------------------------------------------------------
def cfg():
    return {
        "minio_endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        "minio_key": os.environ["MINIO_ROOT_USER"],
        "minio_secret": os.environ["MINIO_ROOT_PASSWORD"],
        "raw_bucket": os.environ.get("RAW_BUCKET", "raw"),
        "pg_host": os.environ.get("POSTGRES_HOST", "postgres"),
        "pg_port": os.environ.get("POSTGRES_PORT", "5432"),
        "pg_db": os.environ.get("POSTGRES_DB", "aggregates"),
        "pg_user": os.environ["SPARK_DB_USER"],
        "pg_password": os.environ["SPARK_DB_PASSWORD"],
    }


def build_spark(c) -> SparkSession:
    endpoint = c["minio_endpoint"].replace("http://", "").replace("https://", "")
    ssl = "true" if c["minio_endpoint"].startswith("https") else "false"
    return (
        SparkSession.builder.appName("batch-aggregate")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", c["minio_key"])
        .config("spark.hadoop.fs.s3a.secret.key", c["minio_secret"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# STAGE 1 — read partitioned Parquet from the lake
# ---------------------------------------------------------------------------
def read_raw(spark, c):
    path = f"s3a://{c['raw_bucket']}/"
    log.info("STAGE 1 — reading partitioned Parquet from %s", path)
    df = spark.read.parquet(path)   # year=/month= become partition columns
    log.info("STAGE 1 — read %d raw rows.", df.count())
    return df


# ---------------------------------------------------------------------------
# STAGE 2 — cleaning
# ---------------------------------------------------------------------------
def clean(df):
    log.info("STAGE 2 — cleaning")

    df = df.withColumn("Quantity", F.col("Quantity").cast("double")) \
           .withColumn("Price", F.col("Price").cast("double")) \
           .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate"))

    # Collapse duplicate invoice lines.
    df = df.dropDuplicates(
        ["Invoice", "StockCode", "Quantity", "InvoiceDate", "CustomerID"]
    )

    # Tag guests (missing CustomerID) rather than discarding their activity.
    df = df.withColumn(
        "CustomerID",
        F.when((F.col("CustomerID").isNull()) | (F.trim(F.col("CustomerID")) == ""),
               F.lit("GUEST")).otherwise(F.col("CustomerID")),
    ).withColumn("is_guest", F.col("CustomerID") == F.lit("GUEST"))

    # Separate returns (negative quantity) from sales for clear accounting.
    df = df.withColumn("is_return", F.col("Quantity") < 0)
    df = df.withColumn("line_revenue", F.col("Quantity") * F.col("Price"))

    # Drop nonsensical rows (zero price AND zero quantity).
    df = df.filter(~((F.col("Quantity") == 0) & (F.col("Price") == 0)))

    log.info("STAGE 2 — %d rows after cleaning.", df.count())
    return df


# ---------------------------------------------------------------------------
# STAGE 3 + 4 — features + aggregation into the two output frames
# ---------------------------------------------------------------------------
def build_customer_aggregates(df, snapshot_quarter):
    log.info("STAGE 3/4 — customer aggregates")
    sales = df.filter(~F.col("is_return"))

    base = df.groupBy("CustomerID").agg(
        F.first("is_guest").alias("is_guest"),
        F.first("Country").alias("country"),
        F.round(F.sum("line_revenue"), 2).alias("total_spend"),
        F.countDistinct("Invoice").cast("int").alias("transaction_count"),
        F.sum(F.when(~F.col("is_return"), F.col("Quantity")).otherwise(0))
            .cast("int").alias("total_quantity"),
        F.countDistinct("StockCode").cast("int").alias("distinct_products"),
        F.sum(F.col("is_return").cast("int")).cast("int").alias("return_line_count"),
        F.min("InvoiceDate").alias("first_purchase"),
        F.max("InvoiceDate").alias("last_purchase"),
    )
    base = base.withColumn(
        "avg_basket_value",
        F.round(F.when(F.col("transaction_count") > 0,
                       F.col("total_spend") / F.col("transaction_count"))
                 .otherwise(0.0), 2),
    )

    # Most frequent product per customer (by sold quantity).
    prod_qty = (sales.groupBy("CustomerID", "StockCode", "Description")
                .agg(F.sum("Quantity").alias("q")))
    w = Window.partitionBy("CustomerID").orderBy(F.col("q").desc(),
                                                 F.col("StockCode").asc())
    top = (prod_qty.withColumn("rk", F.row_number().over(w))
           .filter(F.col("rk") == 1)
           .select(
               "CustomerID",
               F.col("StockCode").alias("top_product_stockcode"),
               F.col("Description").alias("top_product_description")))

    out = (base.join(top, "CustomerID", "left")
           .withColumnRenamed("CustomerID", "customer_id")
           .withColumn("snapshot_quarter", F.lit(snapshot_quarter))
           .withColumn("updated_at", F.current_timestamp()))

    # Column order MUST match customer_aggregates table definition.
    return out.select(
        "customer_id", "is_guest", "country", "total_spend",
        "transaction_count", "total_quantity", "distinct_products",
        "avg_basket_value", "return_line_count",
        "top_product_stockcode", "top_product_description",
        "first_purchase", "last_purchase", "snapshot_quarter", "updated_at",
    )


def build_product_aggregates(df, snapshot_quarter):
    log.info("STAGE 3/4 — product aggregates")
    out = (df.groupBy("StockCode").agg(
        F.first("Description").alias("description"),
        F.sum(F.when(~F.col("is_return"), F.col("Quantity")).otherwise(0))
            .cast("long").alias("total_quantity_sold"),
        F.round(F.sum("line_revenue"), 2).alias("total_revenue"),
        F.countDistinct("CustomerID").cast("int").alias("distinct_customers"),
        F.count("*").cast("int").alias("order_line_count"),
        F.sum(F.col("is_return").cast("int")).cast("int").alias("return_line_count"),
        F.round(F.avg("Price"), 4).alias("avg_unit_price"),
    )
        .withColumnRenamed("StockCode", "stock_code")
        .withColumn("snapshot_quarter", F.lit(snapshot_quarter))
        .withColumn("updated_at", F.current_timestamp()))

    return out.select(
        "stock_code", "description", "total_quantity_sold", "total_revenue",
        "distinct_customers", "order_line_count", "return_line_count",
        "avg_unit_price", "snapshot_quarter", "updated_at",
    )


# ---------------------------------------------------------------------------
# Write to PostgreSQL staging (truncate-overwrite preserves grants + schema)
# ---------------------------------------------------------------------------
def write_staging(df, table, c):
    url = f"jdbc:postgresql://{c['pg_host']}:{c['pg_port']}/{c['pg_db']}"
    log.info("Writing %d rows to staging table %s", df.count(), table)
    (df.write
       .format("jdbc")
       .option("url", url)
       .option("dbtable", table)
       .option("user", c["pg_user"])
       .option("password", c["pg_password"])
       .option("driver", "org.postgresql.Driver")
       .option("truncate", "true")
       .mode("overwrite")
       .save())


def promote(c, dag_id, snapshot_quarter, n_cust, n_prod):
    """Atomic swap of staging -> live in a single transaction + audit row."""
    import psycopg2
    log.info("PROMOTE — atomic swap of staging -> live tables")
    conn = psycopg2.connect(
        host=c["pg_host"], port=c["pg_port"], dbname=c["pg_db"],
        user=c["pg_user"], password=c["pg_password"],
    )
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SELECT promote_aggregates();")
            cur.execute(
                "INSERT INTO pipeline_runs "
                "(dag_id, run_type, snapshot_quarter, rows_customers, "
                " rows_products, finished_at, status) "
                "VALUES (%s,'aggregation',%s,%s,%s, now(),'success')",
                (dag_id, snapshot_quarter, n_cust, n_prod),
            )
        conn.commit()
        log.info("PROMOTE — committed.")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def current_quarter() -> str:
    today = dt.date.today()
    return f"{today.year}-Q{(today.month - 1) // 3 + 1}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", default=None,
                        help="Snapshot label, e.g. 2011-Q4. Defaults to now.")
    parser.add_argument("--promote", action="store_true",
                        help="Perform the atomic staging->live swap after write.")
    parser.add_argument("--dag-id", default="manual")
    args = parser.parse_args()

    snapshot_quarter = args.quarter or current_quarter()
    c = cfg()
    spark = build_spark(c)
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw = read_raw(spark, c)
        cleaned = clean(raw)
        cleaned.cache()

        cust = build_customer_aggregates(cleaned, snapshot_quarter)
        prod = build_product_aggregates(cleaned, snapshot_quarter)
        n_cust, n_prod = cust.count(), prod.count()

        write_staging(cust, "customer_aggregates_staging", c)
        write_staging(prod, "product_aggregates_staging", c)
        log.info("Staging written: %d customers, %d products (quarter %s).",
                 n_cust, n_prod, snapshot_quarter)

        if args.promote:
            promote(c, args.dag_id, snapshot_quarter, n_cust, n_prod)
        else:
            log.info("Skipping promote (run with --promote, or let the "
                     "Airflow promote task perform the swap).")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
