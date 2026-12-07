from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.dialects import postgresql

from app.models import OrderStatus, OutboxEvent, OutboxStatus
from app.publisher import InMemoryPublisher
from app.relay import Relay, claim_query
from app.services import create_order, transition_order

NOW = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)  # safely after real creation times


def _events(db):
    return db.scalars(
        select(OutboxEvent).order_by(OutboxEvent.aggregate_id, OutboxEvent.sequence)
    ).all()


def test_relay_publishes_pending_only(sessions, relay, publisher):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()

    stats = relay.poll_once(now=NOW + timedelta(days=1))
    assert (stats.published, stats.failed, stats.dead) == (2, 0, 0)
    assert len(publisher.messages) == 2

    # Second poll: nothing pending, nothing republished.
    stats = relay.poll_once(now=NOW + timedelta(days=1))
    assert stats.published == 0
    assert len(publisher.messages) == 2


def test_relay_retries_with_backoff_then_succeeds(sessions):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    db.close()
    publisher = InMemoryPublisher(fail_times=1)
    relay = Relay(
        sessions,
        publisher,
        max_attempts=3,
        backoff_base_seconds=10.0,
        random_source=lambda: 1.0,  # equal jitter at its cap: exactly 10s
    )
    t0 = NOW + timedelta(days=1)

    stats = relay.poll_once(now=t0)
    assert (stats.published, stats.failed) == (0, 1)
    db = sessions()
    event = _events(db)[0]
    assert event.attempts == 1
    assert event.status == OutboxStatus.PENDING
    assert "simulated broker failure" in event.last_error
    next_attempt = event.next_attempt_at.replace(tzinfo=UTC)
    assert next_attempt == t0 + timedelta(seconds=10)
    db.close()

    # Not due yet: relay must not retry early.
    assert relay.poll_once(now=t0 + timedelta(seconds=5)).published == 0
    # Due: succeeds, error cleared.
    assert relay.poll_once(now=t0 + timedelta(seconds=11)).published == 1
    db = sessions()
    event = _events(db)[0]
    assert event.status == OutboxStatus.PUBLISHED
    assert event.last_error is None
    db.close()


def test_relay_dead_letters_after_max_attempts(sessions):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    db.close()
    publisher = InMemoryPublisher(fail_times=99)
    relay = Relay(sessions, publisher, max_attempts=3, backoff_base_seconds=1.0)
    t = NOW + timedelta(days=1)
    outcomes = []
    for _ in range(3):
        stats = relay.poll_once(now=t)
        outcomes.append((stats.failed, stats.dead))
        t += timedelta(minutes=5)
    assert outcomes == [(1, 0), (1, 0), (0, 1)]
    db = sessions()
    event = _events(db)[0]
    assert event.status == OutboxStatus.DEAD
    assert event.attempts == 3
    db.close()
    # Dead events are never claimed again.
    assert relay.poll_once(now=t + timedelta(days=1)).published == 0


def test_per_aggregate_ordering_blocks_later_sequence(sessions):
    db = sessions()
    order, _ = create_order(db, customer_reference="cust-1", amount_cents=1000)
    transition_order(db, order.id, OrderStatus.CONFIRMED)
    other, _ = create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()

    publisher = InMemoryPublisher(fail_times=1)  # first publish attempt fails
    relay = Relay(sessions, publisher, max_attempts=5, backoff_base_seconds=60.0)
    t0 = NOW + timedelta(days=1)
    relay.poll_once(now=t0)

    published = [(m["aggregate_id"], m["sequence"]) for m in publisher.messages]
    # The blocked aggregate's sequence 2 must NOT overtake sequence 1,
    # while the unrelated aggregate proceeds.
    assert (order.id, 2) not in published
    assert (other.id, 1) in published

    relay.poll_once(now=t0 + timedelta(minutes=5))
    published = [(m["aggregate_id"], m["sequence"]) for m in publisher.messages]
    assert [seq for agg, seq in published if agg == order.id] == [1, 2]


def test_claim_query_uses_skip_locked_on_postgres():
    sql = str(
        claim_query(NOW, "postgresql").compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        )
    )
    assert "FOR UPDATE SKIP LOCKED" in sql
    sqlite_sql = str(claim_query(NOW, "sqlite"))
    assert "FOR UPDATE" not in sqlite_sql
