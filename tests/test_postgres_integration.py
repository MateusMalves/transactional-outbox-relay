import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, inspect, make_url, text
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.publisher import InMemoryPublisher
from app.relay import Relay, claim_query
from app.services import create_order

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(
        not os.getenv("TEST_DATABASE_URL"),
        reason="TEST_DATABASE_URL not set (PostgreSQL integration suite)",
    ),
]


@pytest.fixture()
def pg_sessions():
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, expire_on_commit=False)
    Base.metadata.drop_all(engine)


def test_skip_locked_claim_does_not_block_other_relay(pg_sessions):
    db = pg_sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()

    now = datetime.now(UTC) + timedelta(minutes=1)
    first, second = pg_sessions(), pg_sessions()
    claimed_first = first.scalar(claim_query(now, "postgresql"))
    assert claimed_first is not None
    # Row is locked by the first relay's open transaction: the second relay
    # must skip it and claim the other event instead of blocking.
    claimed_second = second.scalar(claim_query(now, "postgresql"))
    assert claimed_second is not None
    assert claimed_second.id != claimed_first.id
    first.rollback()
    second.rollback()
    first.close()
    second.close()


def test_lease_claiming_between_relays_on_postgres(pg_sessions):
    db = pg_sessions()
    create_order(db, customer_reference="cust-1", amount_cents=1000)
    create_order(db, customer_reference="cust-2", amount_cents=2000)
    db.close()
    now = datetime.now(UTC) + timedelta(minutes=1)
    relay_a = Relay(pg_sessions, InMemoryPublisher(), worker_id="a")
    relay_b = Relay(pg_sessions, InMemoryPublisher(), worker_id="b")
    first = relay_a._claim_next(now)
    second = relay_b._claim_next(now)
    assert first is not None and second is not None
    assert first.id != second.id
    # Leases are committed: a third relay finds nothing claimable yet.
    relay_c = Relay(pg_sessions, InMemoryPublisher(), worker_id="c")
    assert relay_c._claim_next(now) is None


def test_alembic_migration_cycle_postgres(monkeypatch):
    """README claims the Alembic cycle runs on PostgreSQL in CI; this is
    that test (marked postgres, so the integration job picks it up).
    Runs in a throwaway schema via search_path so it cannot collide
    with the relay tests sharing the CI database, and drops it after."""
    from alembic import command
    from alembic.config import Config

    schema = f"alembic_test_{uuid.uuid4().hex[:12]}"
    base_url = make_url(os.environ["TEST_DATABASE_URL"])
    admin = create_engine(base_url)
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    try:
        url = base_url.update_query_dict(
            {"options": f"-c search_path={schema}"}
        ).render_as_string(hide_password=False)
        monkeypatch.setenv("DATABASE_URL", url)
        config = Config("alembic.ini")
        command.upgrade(config, "head")
        tables = set(inspect(admin).get_table_names(schema=schema))
        assert {"orders", "outbox_events", "idempotency_keys"} <= tables
        command.downgrade(config, "base")
        tables = set(inspect(admin).get_table_names(schema=schema))
        assert tables == {"alembic_version"}
        # Enum types must be gone too, or this second upgrade collides.
        command.upgrade(config, "head")
        command.check(config)
    finally:
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()
