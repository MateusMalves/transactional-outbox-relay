import json
import re
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.api import create_app
from app.config import Settings
from app.consumer import RedisStreamConsumer, apply_order_event
from app.database import Base
from app.models import Order, OrderProjection, OutboxEvent, OutboxStatus, ProcessedEvent
from app.publisher import InMemoryPublisher
from app.relay import Relay
from app.services import create_order
from tests.fake_redis import FakeRedis

NOW = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)


def file_sessions(tmp_path, name="test.db"):
    engine = create_engine(
        f"sqlite:///{tmp_path / name}",
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


def stream_fields(event_id="evt-1", sequence=1, status="created"):
    return {
        "event_id": event_id,
        "aggregate_type": "order",
        "aggregate_id": "order-1",
        "sequence": str(sequence),
        "event_type": f"order.{status}",
        "correlation_id": "corr-9",
        "payload": json.dumps(
            {
                "order_id": "order-1",
                "customer_reference": "cust-1",
                "amount_cents": 5000,
                "currency": "BRL",
                "status": status,
                "version": sequence,
            }
        ),
    }


# --- 1. PEL recovery -------------------------------------------------------


def test_pel_crash_after_commit_before_ack_is_recovered_and_deduped(sessions):
    fake = FakeRedis()
    fake.xadd("orders.events", stream_fields())
    c1 = RedisStreamConsumer(fake, "orders.events", "g1", "c1", sessions)
    c1.ensure_group()
    fake.fail_ack_times = 1  # crash after DB commit, before XACK
    with pytest.raises(ConnectionError):
        c1.poll_once()
    assert fake.xpending("orders.events", "g1")["pending"] == 1

    c2 = RedisStreamConsumer(
        fake, "orders.events", "g1", "c2", sessions, min_idle_ms=60_000
    )
    # Not idle long enough: c2 must not steal c1's in-flight message,
    # and ">" alone would never redeliver it.
    assert c2.poll_once() == 0
    fake.advance(60_000)
    assert c2.poll_once() == 1
    assert c2.recovered_total == 1
    assert fake.xpending("orders.events", "g1")["pending"] == 0
    db = sessions()
    # Applied exactly once despite redelivery; traceability persisted.
    assert db.scalar(select(func.count()).select_from(ProcessedEvent)) == 1
    row = db.scalar(select(ProcessedEvent))
    assert row.broker_message_id == "1-0"
    assert row.correlation_id == "corr-9"
    assert row.processing_duration_ms is not None
    assert db.get(OrderProjection, "order-1").last_sequence == 1
    db.close()


def test_pel_dead_consumer_message_recovered_by_another(sessions):
    fake = FakeRedis()
    fake.xadd("orders.events", stream_fields())
    fake.xgroup_create("orders.events", "g1", id="0", mkstream=True)
    # c-dead receives and dies without processing or ACK.
    fake.xreadgroup("g1", "c-dead", {"orders.events": ">"}, count=10)
    fake.advance(120_000)
    c2 = RedisStreamConsumer(
        fake, "orders.events", "g1", "c2", sessions, min_idle_ms=60_000
    )
    assert c2.poll_once() == 1
    assert fake.acked == ["1-0"]


def test_pel_empty_page_does_not_end_recovery_sweep(sessions):
    """XAUTOCLAIM may examine a page with no eligible entries and still
    return a non-zero cursor; entries behind that page must be recovered
    in the same sweep, not delayed to a later poll."""
    fake = FakeRedis()
    for seq in (1, 2, 3):
        fake.xadd("orders.events", stream_fields(event_id=f"evt-{seq}", sequence=seq))
    fake.xgroup_create("orders.events", "g1", id="0", mkstream=True)
    fake.xreadgroup("g1", "c-dead", {"orders.events": ">"}, count=10)
    fake.advance(120_000)
    # First page (reclaim_batch=2) holds only in-flight entries: nothing
    # eligible, but the scan cursor has not wrapped yet.
    pel = fake.groups["g1"]["pel"]
    pel["1-0"]["delivered_at_ms"] = fake.now_ms
    pel["2-0"]["delivered_at_ms"] = fake.now_ms
    c2 = RedisStreamConsumer(
        fake,
        "orders.events",
        "g1",
        "c2",
        sessions,
        min_idle_ms=60_000,
        reclaim_batch=2,
    )
    assert c2.poll_once() == 1
    assert c2.recovered_total == 1
    assert fake.acked == ["3-0"]
    assert fake.xpending("orders.events", "g1")["pending"] == 2


def test_pel_recovery_stops_on_repeated_cursor(sessions):
    """Safeguard: a server/fake returning the same non-zero cursor
    forever must not spin the sweep indefinitely."""

    class StuckCursorRedis:
        def xautoclaim(self, *args, **kwargs):
            return ["5-0", [], []]

        def xreadgroup(self, *args, **kwargs):
            return []

    consumer = RedisStreamConsumer(
        StuckCursorRedis(), "orders.events", "g1", "c2", sessions
    )
    assert consumer.poll_once() == 0
    assert consumer.recovered_total == 0


# --- 2/3. Lease claiming + jitter ------------------------------------------


def test_lease_claim_commits_before_publish_and_blocks_other_relay(sessions):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    db.close()
    seen = {}

    class CheckingPublisher(InMemoryPublisher):
        def publish(self, event):
            check = sessions()
            row = check.get(OutboxEvent, event.id)
            seen["status"] = row.status
            seen["claimed_by"] = row.claimed_by
            check.close()
            return super().publish(event)

    relay = Relay(sessions, CheckingPublisher(), worker_id="relay-a")
    assert relay.poll_once(now=NOW).published == 1
    # During publish the lease was already committed and visible.
    assert seen == {"status": OutboxStatus.PROCESSING, "claimed_by": "relay-a"}
    db = sessions()
    event = db.scalar(select(OutboxEvent))
    assert event.status == OutboxStatus.PUBLISHED
    assert event.broker_message_id == "mem-1"
    assert event.claimed_by is None and event.claim_expires_at is None
    db.close()


def test_expired_lease_recovered_unexpired_lease_respected(sessions):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()
    publisher = InMemoryPublisher()
    relay_a = Relay(sessions, publisher, worker_id="a", lease_seconds=30)
    relay_b = Relay(sessions, publisher, worker_id="b", lease_seconds=30)
    claimed = relay_a._claim_next(NOW)  # crash between claim and publish
    assert claimed is not None
    # B cannot take A's unexpired lease, but claims the other aggregate.
    stats = relay_b.poll_once(now=NOW + timedelta(seconds=10))
    assert stats.published == 1
    assert [m["event_id"] for m in publisher.messages] != [claimed.id]
    # After expiry B recovers A's event.
    stats = relay_b.poll_once(now=NOW + timedelta(seconds=31))
    assert (stats.published, stats.recovered_leases) == (1, 1)
    assert claimed.id in [m["event_id"] for m in publisher.messages]


def test_crash_between_publish_and_finalize_republishes_duplicate(
    sessions, monkeypatch
):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    db.close()
    publisher = InMemoryPublisher()
    relay = Relay(sessions, publisher, worker_id="a", lease_seconds=30)

    def crash(*_args):
        raise RuntimeError("crash after publish, before state update")

    monkeypatch.setattr(relay, "_finalize_success", crash)
    with pytest.raises(RuntimeError):
        relay.poll_once(now=NOW)
    assert len(publisher.messages) == 1
    monkeypatch.undo()
    stats = relay.poll_once(now=NOW + timedelta(seconds=31))
    assert stats.published == 1
    # At-least-once: same event published twice, consumer dedupe absorbs.
    assert len(publisher.messages) == 2
    assert publisher.messages[0]["event_id"] == publisher.messages[1]["event_id"]


def test_concurrent_relays_claim_distinct_events(sessions):
    db = sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()
    a = Relay(sessions, InMemoryPublisher(), worker_id="a")
    b = Relay(sessions, InMemoryPublisher(), worker_id="b")
    first, second = a._claim_next(NOW), b._claim_next(NOW)
    assert first is not None and second is not None
    assert first.id != second.id


@pytest.mark.parametrize("fraction", [0.0, 0.25, 0.5, 1.0])
def test_backoff_equal_jitter_bounds(sessions, fraction):
    relay = Relay(
        sessions,
        InMemoryPublisher(),
        backoff_base_seconds=10.0,
        backoff_cap_seconds=25.0,
        random_source=lambda: fraction,
    )
    for attempts, capped in [(1, 10), (2, 20), (3, 25), (9, 25)]:
        delay = relay._backoff(attempts).total_seconds()
        assert capped / 2 <= delay <= capped


# --- 4. Consumer concurrency ordering --------------------------------------


def test_concurrent_same_aggregate_processing_does_not_regress(tmp_path):
    sessions = file_sessions(tmp_path)
    payload1 = json.loads(stream_fields(sequence=1)["payload"])
    payload2 = json.loads(stream_fields(sequence=2, status="confirmed")["payload"])
    errors = []

    def apply(event_id, sequence, payload):
        db = sessions()
        try:
            apply_order_event(db, event_id=event_id, sequence=sequence, payload=payload)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            db.close()

    threads = [
        threading.Thread(target=apply, args=("evt-2", 2, payload2)),
        threading.Thread(target=apply, args=("evt-1", 1, payload1)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    db = sessions()
    projection = db.get(OrderProjection, "order-1")
    assert (projection.status, projection.last_sequence) == ("confirmed", 2)
    db.close()


# --- 7/10/12. API: ready, idempotency, cursor pagination --------------------


def test_ready_ok_and_503_when_redis_down(sessions, client):
    assert client.get("/ready").json()["status"] == "ready"

    class BrokenRedis:
        def ping(self):
            raise ConnectionError("down")

    broken = TestClient(create_app(sessions, redis_client=BrokenRedis()))
    response = broken.get("/ready")
    assert response.status_code == 503
    assert response.json()["checks"]["redis"] == "unavailable"
    assert broken.get("/health").status_code == 200  # liveness unaffected


def test_idempotency_key_replay_and_conflict(client):
    headers = {"Idempotency-Key": "order-key-1"}
    body = {"customer_reference": "cust-1", "amount_cents": 1000}
    first = client.post("/orders", json=body, headers=headers)
    replay = client.post("/orders", json=body, headers=headers)
    assert first.status_code == replay.status_code == 201
    assert first.json()["id"] == replay.json()["id"]
    assert replay.headers["Idempotency-Replayed"] == "true"
    conflict = client.post(
        "/orders",
        json={"customer_reference": "cust-1", "amount_cents": 9999},
        headers=headers,
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"
    assert client.get("/metrics").json()["orders"] == 1


def test_concurrent_same_idempotency_key_creates_one_order(tmp_path):
    sessions = file_sessions(tmp_path)
    results, errors = [], []

    def create():
        db = sessions()
        try:
            order, replayed = create_order(
                db,
                customer_reference="cust-1",
                amount_cents=1000,
                idempotency_key="shared-key",
            )
            results.append((order.id, replayed))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            db.close()

    threads = [threading.Thread(target=create) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert len({order_id for order_id, _ in results}) == 1
    assert sum(1 for _id, replayed in results if not replayed) == 1
    db = sessions()
    assert db.scalar(select(func.count()).select_from(Order)) == 1
    assert db.scalar(select(func.count()).select_from(OutboxEvent)) == 1
    db.close()


def test_cursor_pagination_filters_and_invalid_cursor(client):
    ids = []
    for i in range(5):
        created = client.post(
            "/orders", json={"customer_reference": f"cust-{i}", "amount_cents": 100}
        ).json()
        ids.append(created["id"])
    seen, cursor = [], None
    while True:
        params = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = client.get("/outbox/events", params=params).json()
        seen.extend(e["id"] for e in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert len(seen) == len(set(seen)) == 5

    filtered = client.get(
        "/outbox/events",
        params={"aggregate_id": ids[0], "event_type": "order.created"},
    ).json()
    assert [e["aggregate_id"] for e in filtered["items"]] == [ids[0]]
    assert (
        client.get("/outbox/events", params={"status": "published"}).json()["items"]
        == []
    )
    bad = client.get("/outbox/events", params={"cursor": "not-a-cursor"})
    assert bad.status_code == 422
    assert bad.json()["error"]["code"] == "invalid_cursor"


def test_metrics_expanded_fields(client):
    client.post("/orders", json={"customer_reference": "cust-1", "amount_cents": 100})
    client.post("/relay/run-once")
    metrics = client.get("/metrics").json()
    assert metrics["publish_attempts_total"] == 1
    assert metrics["dead_letter_total"] == 0
    assert metrics["oldest_dead_age_seconds"] is None
    assert metrics["avg_publish_latency_seconds"] is not None
    assert metrics["publish_rate_last_60s_per_minute"] == 1
    assert metrics["redis_pending_count"] is None  # no consumer wired in tests
    assert metrics["consumer"]["processed_total"] == 0


def test_metrics_latency_and_rate_values(client, sessions):
    """SQL aggregates must return the same values the old Python-side
    computation did: avg latency over all published, rate over 60s."""
    client.post("/orders", json={"customer_reference": "cust-1", "amount_cents": 100})
    client.post("/orders", json={"customer_reference": "cust-2", "amount_cents": 200})
    client.post("/relay/run-once")
    now = datetime.now(UTC)
    db = sessions()
    events = list(
        db.scalars(select(OutboxEvent).order_by(OutboxEvent.created_at, OutboxEvent.id))
    )
    assert len(events) == 2
    # Latency 60s, published inside the last-60s window.
    events[0].created_at = now - timedelta(seconds=90)
    events[0].published_at = now - timedelta(seconds=30)
    # Latency 120s, published an hour ago: counts in avg, not in rate.
    events[1].created_at = now - timedelta(seconds=3720)
    events[1].published_at = now - timedelta(seconds=3600)
    db.commit()
    db.close()
    metrics = client.get("/metrics").json()
    assert metrics["avg_publish_latency_seconds"] == pytest.approx(90.0, abs=0.01)
    assert metrics["publish_rate_last_60s_per_minute"] == 1


# --- 11. Config validation ---------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"batch_size": 0},
        {"max_attempts": 0},
        {"poll_interval_seconds": 0},
        {"backoff_base_seconds": 0},
        {"backoff_base_seconds": 10, "backoff_cap_seconds": 5},
        {"relay_lease_seconds": 0},
        {"consumer_min_idle_ms": -1},
        {"consumer_reclaim_batch": 0},
    ],
)
def test_settings_validation(kwargs):
    with pytest.raises(ValueError, match="invalid settings"):
        Settings(**kwargs)


def test_settings_env_parse_error_is_clear(monkeypatch):
    monkeypatch.setenv("RELAY_BATCH_SIZE", "fifty")
    with pytest.raises(ValueError, match="RELAY_BATCH_SIZE"):
        Settings.from_env()


# --- 8. Alembic --------------------------------------------------------------


def test_alembic_migration_cycle_sqlite(tmp_path, monkeypatch):
    from alembic import command
    from alembic.config import Config

    url = f"sqlite:///{tmp_path / 'mig.db'}"
    monkeypatch.setenv("DATABASE_URL", url)
    config = Config("alembic.ini")
    command.upgrade(config, "head")
    engine = create_engine(url)
    from sqlalchemy import inspect

    tables = set(inspect(engine).get_table_names())
    assert {"orders", "outbox_events", "idempotency_keys"} <= tables
    command.downgrade(config, "base")
    command.upgrade(config, "head")
    command.check(config)


# --- README Mermaid ----------------------------------------------------------


def test_readme_mermaid_blocks_have_no_breaking_semicolons():
    readme = Path("README.md").read_text()
    blocks = re.findall(r"```mermaid\n(.*?)```", readme, re.DOTALL)
    assert blocks, "README should contain mermaid diagrams"
    for block in blocks:
        assert ";" not in block, f"semicolon breaks GitHub mermaid:\n{block}"
