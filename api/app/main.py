"""
main.py — FastAPI Delivery Service
==================================

Conception phase, Section 6. Exposes the latest aggregation tables as JSON to
the downstream ML retraining job. The trainer pulls its dataset through these
endpoints rather than touching PostgreSQL directly, which (a) keeps DB
credentials inside the pipeline boundary and (b) gives a stable contract layer
that survives a future migration of the store.

Endpoints:
    GET /health
    GET /aggregates/summary
    GET /customers?limit=&offset=&country=
    GET /customers/{customer_id}
    GET /products?limit=&offset=
    GET /products/{stock_code}
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query

from .cache import cached
from .database import close_pool, get_cursor, init_pool
from .models import (
    CustomerAggregate,
    HealthResponse,
    ProductAggregate,
    SummaryResponse,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_pool()
    yield
    close_pool()


app = FastAPI(
    title="Batch Pipeline Delivery API",
    description="Serves per-customer and per-product aggregates for the "
                "quarterly ML retraining job (DLMDSEDE02, Task 1).",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health():
    try:
        with get_cursor() as cur:
            cur.execute("SELECT 1 AS ok;")
            cur.fetchone()
        return HealthResponse(status="ok", database="reachable")
    except Exception:
        raise HTTPException(status_code=503, detail="database unreachable")


@app.get("/aggregates/summary", response_model=SummaryResponse, tags=["meta"])
def summary():
    def produce():
        with get_cursor() as cur:
            cur.execute("SELECT count(*) AS n FROM customer_aggregates;")
            c = cur.fetchone()["n"]
            cur.execute("SELECT count(*) AS n FROM product_aggregates;")
            p = cur.fetchone()["n"]
            cur.execute(
                "SELECT snapshot_quarter, max(updated_at) AS last_refresh "
                "FROM customer_aggregates GROUP BY snapshot_quarter "
                "ORDER BY last_refresh DESC LIMIT 1;"
            )
            row = cur.fetchone()
        return SummaryResponse(
            customer_rows=c,
            product_rows=p,
            latest_snapshot_quarter=row["snapshot_quarter"] if row else None,
            last_refresh=row["last_refresh"] if row else None,
        )

    return cached("summary", produce)


@app.get("/customers", response_model=list[CustomerAggregate], tags=["customers"])
def list_customers(
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    country: str | None = None,
):
    def produce():
        with get_cursor() as cur:
            if country:
                cur.execute(
                    "SELECT * FROM customer_aggregates WHERE country = %s "
                    "ORDER BY total_spend DESC LIMIT %s OFFSET %s;",
                    (country, limit, offset),
                )
            else:
                cur.execute(
                    "SELECT * FROM customer_aggregates "
                    "ORDER BY total_spend DESC LIMIT %s OFFSET %s;",
                    (limit, offset),
                )
            return [dict(r) for r in cur.fetchall()]

    key = f"customers:{country}:{limit}:{offset}"
    return cached(key, produce)


@app.get("/customers/{customer_id}", response_model=CustomerAggregate,
         tags=["customers"])
def get_customer(customer_id: str):
    with get_cursor() as cur:
        cur.execute("SELECT * FROM customer_aggregates WHERE customer_id = %s;",
                    (customer_id,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="customer not found")
    return dict(row)


@app.get("/products", response_model=list[ProductAggregate], tags=["products"])
def list_products(
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    def produce():
        with get_cursor() as cur:
            cur.execute(
                "SELECT * FROM product_aggregates "
                "ORDER BY total_revenue DESC LIMIT %s OFFSET %s;",
                (limit, offset),
            )
            return [dict(r) for r in cur.fetchall()]

    return cached(f"products:{limit}:{offset}", produce)


@app.get("/products/{stock_code}", response_model=ProductAggregate,
         tags=["products"])
def get_product(stock_code: str):
    with get_cursor() as cur:
        cur.execute("SELECT * FROM product_aggregates WHERE stock_code = %s;",
                    (stock_code,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="product not found")
    return dict(row)
