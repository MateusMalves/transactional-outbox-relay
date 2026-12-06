from app.api import create_app
from app.config import Settings
from app.database import Base, make_engine, make_session_factory
from app.logging_config import configure_logging
from app.publisher import RedisStreamsPublisher
from app.relay import Relay

settings = Settings.from_env()
configure_logging()
engine = make_engine(settings.database_url)
Base.metadata.create_all(engine)
sessions = make_session_factory(engine)
relay = Relay(
    sessions,
    RedisStreamsPublisher(settings.redis_url, settings.stream),
    max_attempts=settings.max_attempts,
    backoff_base_seconds=settings.backoff_base_seconds,
    backoff_cap_seconds=settings.backoff_cap_seconds,
)
app = create_app(sessions, relay=relay)
