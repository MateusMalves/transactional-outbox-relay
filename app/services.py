import hashlib
import json
import logging
import threading
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.logging_config import correlation_id_var
from app.models import IdempotencyKey, Order, OrderStatus, OutboxEvent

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


class IdempotencyConflict(Exception):
    pass


_key_locks: dict[str, threading.Lock] = {}
_key_locks_guard = threading.Lock()


def _fingerprint(customer_reference: str, amount_cents: int, currency: str) -> str:
    canonical = json.dumps(
        {
            "customer_reference": customer_reference,
            "amount_cents": amount_cents,
            "currency": currency.upper(),
        },
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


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
    db: Session,
    *,
    customer_reference: str,
    amount_cents: int,
    currency: str = "BRL",
    idempotency_key: str | None = None,
) -> tuple[Order, bool]:
    """Write order + outbox event (+ idempotency key) in ONE transaction.

    Returns (order, replayed). With an Idempotency-Key, a retry with the
    same payload returns the original order instead of creating a second
    order/event; the same key with a different payload conflicts. The
    unique key row commits atomically with the order, so concurrent
    retries cannot both win (the loser rolls back and re-reads).
    """
    if idempotency_key is not None:
        # Serialize same-key callers in-process; the unique constraint is
        # the cross-process guard.
        with _key_locks_guard:
            lock = _key_locks.setdefault(idempotency_key, threading.Lock())
        with lock:
            return _create_order(
                db, customer_reference, amount_cents, currency, idempotency_key
            )
    return _create_order(db, customer_reference, amount_cents, currency, None)


def _create_order(db, customer_reference, amount_cents, currency, idempotency_key):
    fingerprint = _fingerprint(customer_reference, amount_cents, currency)
    if idempotency_key is not None:
        existing = db.get(IdempotencyKey, idempotency_key)
        if existing is not None:
            if existing.fingerprint != fingerprint:
                db.rollback()
                raise IdempotencyConflict(idempotency_key)
            order = db.get(Order, existing.order_id)
            db.rollback()
            return order, True
    order = Order(
        customer_reference=customer_reference,
        amount_cents=amount_cents,
        currency=currency.upper(),
    )
    try:
        db.add(order)
        db.flush()
        event = _event_for(order, "order.created")
        db.add(event)
        if idempotency_key is not None:
            db.add(
                IdempotencyKey(
                    key=idempotency_key, fingerprint=fingerprint, order_id=order.id
                )
            )
        db.commit()
    except IntegrityError:
        db.rollback()
        if idempotency_key is None:
            raise
        existing = db.get(IdempotencyKey, idempotency_key)
        if existing is None:
            raise
        if existing.fingerprint != fingerprint:
            raise IdempotencyConflict(idempotency_key) from None
        order = db.get(Order, existing.order_id)
        db.rollback()
        return order, True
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
    return order, False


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
