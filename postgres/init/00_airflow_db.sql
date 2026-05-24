-- ============================================================================
--  00_airflow_db.sql
--  Airflow stores its metadata in the same PostgreSQL instance but in its own
--  database, keeping it cleanly separated from the analytical aggregate store.
--  Init scripts run connected to POSTGRES_DB (aggregates); this just adds the
--  second database.
-- ============================================================================
CREATE DATABASE airflow;
