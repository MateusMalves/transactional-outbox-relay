import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import create_app
from app.database import Base
from app.publisher import InMemoryPublisher
from app.relay import Relay


@pytest.fixture()
def sessions():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


@pytest.fixture()
def publisher():
    return InMemoryPublisher()


@pytest.fixture()
def relay(sessions, publisher):
    return Relay(sessions, publisher, max_attempts=3, backoff_base_seconds=10.0)


@pytest.fixture()
def client(sessions, relay):
    return TestClient(create_app(sessions, relay=relay))
