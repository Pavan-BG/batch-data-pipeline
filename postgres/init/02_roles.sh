#!/bin/bash
# ============================================================================
#  02_roles.sh   (shell init scripts can read environment variables, .sql
#                 files cannot — so role passwords come in via the env)
#
#  Implements least privilege (Section 8 of the conception phase):
#    spark_writer : INSERT / UPDATE / TRUNCATE on aggregate + staging tables,
#                   EXECUTE on promote_aggregates(); no DROP, no role mgmt.
#    api_reader   : SELECT only on the two live aggregate tables.
#
#  Even if the FastAPI service is compromised, api_reader cannot modify data.
# ============================================================================
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" <<-SQL
    -- ---- writer role used by the Spark batch job ----
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${SPARK_DB_USER}') THEN
            CREATE ROLE ${SPARK_DB_USER} LOGIN PASSWORD '${SPARK_DB_PASSWORD}';
        END IF;
    END
    \$\$;

    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${SPARK_DB_USER};
    GRANT USAGE ON SCHEMA public TO ${SPARK_DB_USER};
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON
        customer_aggregates, product_aggregates,
        customer_aggregates_staging, product_aggregates_staging,
        pipeline_runs
        TO ${SPARK_DB_USER};
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ${SPARK_DB_USER};
    GRANT EXECUTE ON FUNCTION promote_aggregates() TO ${SPARK_DB_USER};

    -- ---- read-only role used by the FastAPI delivery service ----
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${API_DB_USER}') THEN
            CREATE ROLE ${API_DB_USER} LOGIN PASSWORD '${API_DB_PASSWORD}';
        END IF;
    END
    \$\$;

    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${API_DB_USER};
    GRANT USAGE ON SCHEMA public TO ${API_DB_USER};
    GRANT SELECT ON customer_aggregates, product_aggregates, pipeline_runs
        TO ${API_DB_USER};
SQL

echo "02_roles.sh: spark_writer and api_reader roles configured."
