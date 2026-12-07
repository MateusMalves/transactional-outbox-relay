from datetime import datetime

from pydantic import BaseModel, Field


class OrderCreate(BaseModel):
    customer_reference: str = Field(min_length=1, max_length=120)
    amount_cents: int = Field(gt=0)
    currency: str = Field(default="BRL", min_length=3, max_length=3)


class OrderOut(BaseModel):
    id: str
    customer_reference: str
    amount_cents: int
    currency: str
    status: str
    version: int
    created_at: datetime


class OutboxEventOut(BaseModel):
    id: str
    aggregate_type: str
    aggregate_id: str
    sequence: int
    event_type: str
    status: str
    attempts: int
    last_error: str | None
    created_at: datetime
    published_at: datetime | None
    broker_message_id: str | None
    correlation_id: str


class OutboxEventPage(BaseModel):
    items: list[OutboxEventOut]
    next_cursor: str | None
