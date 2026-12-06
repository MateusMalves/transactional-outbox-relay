import os
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.relay import claim_query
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
