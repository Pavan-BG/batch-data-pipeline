"""
database.py — read-only PostgreSQL access for the delivery service.

The service connects with the api_reader role (SELECT only). Even a full
compromise of this process cannot mutate the aggregate store (Section 8,
least privilege). A small connection pool keeps the quarterly-refresh
workload cheap.
"""
from __future__ import annotations

import os
from contextlib import contextmanager

import psycopg2
import psycopg2.extras
from psycopg2 import pool

_POOL: pool.SimpleConnectionPool | None = None


def init_pool() -> None:
    global _POOL
    if _POOL is None:
        _POOL = pool.SimpleConnectionPool(
            minconn=1,
            maxconn=5,
            host=os.environ.get("POSTGRES_HOST", "postgres"),
            port=os.environ.get("POSTGRES_PORT", "5432"),
            dbname=os.environ.get("POSTGRES_DB", "aggregates"),
            user=os.environ["API_DB_USER"],
            password=os.environ["API_DB_PASSWORD"],
        )


def close_pool() -> None:
    global _POOL
    if _POOL is not None:
        _POOL.closeall()
        _POOL = None


@contextmanager
def get_cursor():
    """Yield a RealDictCursor; connection returned to the pool on exit."""
    if _POOL is None:
        init_pool()
    conn = _POOL.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            yield cur
        conn.commit()
    finally:
        _POOL.putconn(conn)
