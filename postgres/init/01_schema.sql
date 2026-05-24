-- ============================================================================
--  01_schema.sql   (runs inside the `aggregates` database)
--
--  Two output tables consumed by the downstream ML retraining job:
--      customer_aggregates   — per-customer behavioural summary
--      product_aggregates    — per-product performance summary
--
--  Each has a *_staging twin. Spark writes (overwrites) the staging tables,
--  then a single transactional swap (promote_aggregates) makes the new
--  quarter visible atomically. A downstream consumer therefore never sees a
--  half-written table — it sees either the previous quarter or the new one.
--
--  pipeline_runs gives governance/audit: which run produced which snapshot.
-- ============================================================================

-- ---- target tables ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS customer_aggregates (
    customer_id            TEXT PRIMARY KEY,
    is_guest               BOOLEAN      NOT NULL DEFAULT FALSE,
    country                TEXT,
    total_spend            NUMERIC(14,2) NOT NULL DEFAULT 0,
    transaction_count      INTEGER       NOT NULL DEFAULT 0,
    total_quantity         INTEGER       NOT NULL DEFAULT 0,
    distinct_products       INTEGER      NOT NULL DEFAULT 0,
    avg_basket_value       NUMERIC(14,2) NOT NULL DEFAULT 0,
    return_line_count      INTEGER       NOT NULL DEFAULT 0,
    top_product_stockcode  TEXT,
    top_product_description TEXT,
    first_purchase         TIMESTAMP,
    last_purchase          TIMESTAMP,
    snapshot_quarter       TEXT,          -- e.g. '2011-Q4'
    updated_at             TIMESTAMP     NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS product_aggregates (
    stock_code             TEXT PRIMARY KEY,
    description            TEXT,
    total_quantity_sold    BIGINT        NOT NULL DEFAULT 0,
    total_revenue          NUMERIC(16,2) NOT NULL DEFAULT 0,
    distinct_customers     INTEGER       NOT NULL DEFAULT 0,
    order_line_count       INTEGER       NOT NULL DEFAULT 0,
    return_line_count      INTEGER       NOT NULL DEFAULT 0,
    avg_unit_price         NUMERIC(12,4) NOT NULL DEFAULT 0,
    snapshot_quarter       TEXT,
    updated_at             TIMESTAMP     NOT NULL DEFAULT now()
);

-- ---- staging twins (Spark writes here first) -------------------------------
CREATE TABLE IF NOT EXISTS customer_aggregates_staging
    (LIKE customer_aggregates INCLUDING DEFAULTS);

CREATE TABLE IF NOT EXISTS product_aggregates_staging
    (LIKE product_aggregates INCLUDING DEFAULTS);

-- ---- governance / audit ----------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id            BIGSERIAL PRIMARY KEY,
    dag_id            TEXT,
    run_type          TEXT,              -- 'ingestion' | 'aggregation'
    snapshot_quarter  TEXT,
    rows_customers    INTEGER,
    rows_products     INTEGER,
    started_at        TIMESTAMP NOT NULL DEFAULT now(),
    finished_at       TIMESTAMP,
    status            TEXT NOT NULL DEFAULT 'running'
);

-- ---- atomic swap -----------------------------------------------------------
-- Promotes whatever is in the staging tables to the live tables in ONE
-- transaction. Either both target tables flip to the new quarter, or neither
-- does. Called by the Airflow `promote` task after Spark finishes writing.
CREATE OR REPLACE FUNCTION promote_aggregates()
RETURNS void AS $$
BEGIN
    -- TRUNCATE + INSERT inside the implicit function transaction.
    TRUNCATE TABLE customer_aggregates;
    INSERT INTO customer_aggregates SELECT * FROM customer_aggregates_staging;

    TRUNCATE TABLE product_aggregates;
    INSERT INTO product_aggregates SELECT * FROM product_aggregates_staging;
END;
$$ LANGUAGE plpgsql;
