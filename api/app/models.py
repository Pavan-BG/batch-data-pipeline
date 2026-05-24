"""models.py — Pydantic response schemas for the delivery API."""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class CustomerAggregate(BaseModel):
    customer_id: str
    is_guest: bool
    country: str | None = None
    total_spend: float
    transaction_count: int
    total_quantity: int
    distinct_products: int
    avg_basket_value: float
    return_line_count: int
    top_product_stockcode: str | None = None
    top_product_description: str | None = None
    first_purchase: datetime | None = None
    last_purchase: datetime | None = None
    snapshot_quarter: str | None = None
    updated_at: datetime | None = None


class ProductAggregate(BaseModel):
    stock_code: str
    description: str | None = None
    total_quantity_sold: int
    total_revenue: float
    distinct_customers: int
    order_line_count: int
    return_line_count: int
    avg_unit_price: float
    snapshot_quarter: str | None = None
    updated_at: datetime | None = None


class SummaryResponse(BaseModel):
    customer_rows: int
    product_rows: int
    latest_snapshot_quarter: str | None = None
    last_refresh: datetime | None = None


class HealthResponse(BaseModel):
    status: str
    database: str
