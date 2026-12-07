import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import Order, OrderStatus, OutboxEvent
from app.services import InvalidTransition, create_order, transition_order


def _counts(db):
    return (
        db.scalar(select(func.count()).select_from(Order)),
        db.scalar(select(func.count()).select_from(OutboxEvent)),
    )


def test_create_order_writes_order_and_event_together(sessions):
    db = sessions()
    order, _ = create_order(db, customer_reference="cust-1", amount_cents=5000)
    events = db.scalars(select(OutboxEvent)).all()
    assert len(events) == 1
    assert events[0].aggregate_id == order.id
    assert events[0].event_type == "order.created"
    assert events[0].sequence == 1
    assert events[0].status.value == "pending"
    db.close()


def test_failure_at_commit_rolls_back_both_rows(sessions, monkeypatch):
    db = sessions()
    real_commit = Session.commit

    def exploding_commit(self):
        raise RuntimeError("simulated crash before commit")

    monkeypatch.setattr(Session, "commit", exploding_commit)
    with pytest.raises(RuntimeError):
        create_order(db, customer_reference="cust-1", amount_cents=5000)
    monkeypatch.setattr(Session, "commit", real_commit)
    # Atomicity: neither the order nor the event survived.
    assert _counts(db) == (0, 0)
    db.close()


def test_transition_appends_sequenced_event_atomically(sessions):
    db = sessions()
    order, _ = create_order(db, customer_reference="cust-1", amount_cents=5000)
    transition_order(db, order.id, OrderStatus.CONFIRMED)
    events = db.scalars(select(OutboxEvent).order_by(OutboxEvent.sequence)).all()
    assert [e.event_type for e in events] == ["order.created", "order.confirmed"]
    assert [e.sequence for e in events] == [1, 2]
    db.close()


def test_invalid_transition_writes_no_event(sessions):
    db = sessions()
    order, _ = create_order(db, customer_reference="cust-1", amount_cents=5000)
    transition_order(db, order.id, OrderStatus.CANCELLED)
    with pytest.raises(InvalidTransition):
        transition_order(db, order.id, OrderStatus.CONFIRMED)
    assert _counts(db) == (1, 2)
    db.close()
