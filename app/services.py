import logging
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.logging_config import correlation_id_var
from app.models import Order, OrderStatus, OutboxEvent

logger = logging.getLogger("outbox.orders")

ALLOWED_TRANSITIONS = {
    OrderStatus.CREATED: {OrderStatus.CONFIRMED, OrderStatus.CANCELLED},
    OrderStatus.CONFIRMED: {OrderStatus.CANCELLED},
    OrderStatus.CANCELLED: set(),
}


class OrderNotFound(Exception):
    pass


class InvalidTransition(Exception):
    pass


def _event_for(order: Order, event_type: str) -> OutboxEvent:
    return OutboxEvent(
        aggregate_type="order",
        aggregate_id=order.id,
        sequence=order.version,
        event_type=event_type,
        correlation_id=correlation_id_var.get(),
        payload={
            "order_id": order.id,
            "customer_reference": order.customer_reference,
            "amount_cents": order.amount_cents,
            "currency": order.currency,
            "status": order.status.value,
            "version": order.version,
        },
    )


def create_order(
    db: Session, *, customer_reference: str, amount_cents: int, currency: str = "BRL"
) -> Order:
    """Write the order and its outbox event in ONE transaction.

    Either both rows commit or neither does: there is no window where the
    order exists but the event was never recorded (the dual-write problem).
    """
    order = Order(
        customer_reference=customer_reference,
        amount_cents=amount_cents,
        currency=currency.upper(),
    )
    try:
        db.add(order)
        db.flush()  # assigns order.id without committing
        event = _event_for(order, "order.created")
        db.add(event)
        db.commit()
    except Exception:
        db.rollback()
        raise
    logger.info(
        "order created with outbox event",
        extra={
            "event_id": event.id,
            "aggregate_id": order.id,
            "event_type": event.event_type,
        },
    )
    return order


def transition_order(db: Session, order_id: str, target: OrderStatus) -> Order:
    """Transition an order and append its event atomically.

    On PostgreSQL the order row is locked FOR UPDATE so concurrent
    transitions serialize and sequence numbers stay gapless per aggregate.
    """
    stmt = select(Order).where(Order.id == order_id)
    if db.bind is not None and db.bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update()
    order = db.scalar(stmt)
    if order is None:
        db.rollback()
        raise OrderNotFound(order_id)
    if target not in ALLOWED_TRANSITIONS[order.status]:
        db.rollback()
        raise InvalidTransition(f"{order.status.value} -> {target.value}")
    try:
        order.status = target
        order.version += 1
        order.updated_at = datetime.now(UTC)
        db.add(_event_for(order, f"order.{target.value}"))
        db.commit()
    except Exception:
        db.rollback()
        raise
    return order
