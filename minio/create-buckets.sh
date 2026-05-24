#!/bin/sh
# ============================================================================
#  create-buckets.sh
#  One-shot bootstrap: waits for MinIO, registers an alias, and creates the
#  raw/ bucket that the ingestion worker writes partitioned Parquet into.
#  Idempotent — re-running on an existing bucket is a no-op.
# ============================================================================
set -e

echo "create-buckets: waiting for MinIO to be ready..."
until mc alias set local "${MINIO_ENDPOINT:-http://minio:9000}" \
        "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
    sleep 2
done

echo "create-buckets: creating bucket '${RAW_BUCKET}' (if absent)..."
mc mb --ignore-existing "local/${RAW_BUCKET}"

# Versioning gives the raw zone an immutable audit trail (Section 8).
mc version enable "local/${RAW_BUCKET}" || true

echo "create-buckets: done."
mc ls local
