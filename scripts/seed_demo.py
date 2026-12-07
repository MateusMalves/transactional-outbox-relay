"""Seed fictional orders and run the relay once with the in-memory publisher.

Usage: DATABASE_URL=sqlite:///./outbox.db python -m scripts.seed_demo
"""

from app.config import Settings
from app.database import Base, make_engine, make_session_factory
from app.models import OrderStatus
from app.publisher import InMemoryPublisher
from app.relay import Relay
from app.services import create_order, transition_order


def main() -> None:
    settings = Settings.from_env()
    engine = make_engine(settings.database_url)
    Base.metadata.create_all(engine)  # demo convenience; deployments use Alembic
    sessions = make_session_factory(engine)
    db = sessions()
    try:
        order, _ = create_order(
            db, customer_reference="demo-customer-1", amount_cents=12990
        )
        transition_order(db, order.id, OrderStatus.CONFIRMED)
        create_order(db, customer_reference="demo-customer-2", amount_cents=4990)
    finally:
        db.close()
    publisher = InMemoryPublisher()
    stats = Relay(sessions, publisher).poll_once()
    print(f"published={stats.published} failed={stats.failed} dead={stats.dead}")
    for message in publisher.messages:
        print(message["event_type"], message["aggregate_id"], message["sequence"])


if __name__ == "__main__":
    main()
