import redis as redis_lib

from app.api import create_app
from app.config import Settings
from app.consumer import RedisStreamConsumer
from app.database import make_engine, make_session_factory
from app.logging_config import configure_logging
from app.publisher import RedisStreamsPublisher
from app.relay import Relay

settings = Settings.from_env()
configure_logging()
engine = make_engine(settings.database_url)
# Schema via Alembic migrations (independent deployment step).
sessions = make_session_factory(engine)
relay = Relay(
    sessions,
    RedisStreamsPublisher(settings.redis_url, settings.stream),
    max_attempts=settings.max_attempts,
    backoff_base_seconds=settings.backoff_base_seconds,
    backoff_cap_seconds=settings.backoff_cap_seconds,
    lease_seconds=settings.relay_lease_seconds,
)
redis_client = redis_lib.Redis.from_url(settings.redis_url, decode_responses=True)
consumer = RedisStreamConsumer(
    redis_client,
    settings.stream,
    settings.consumer_group,
    settings.consumer_name,
    sessions,
    min_idle_ms=settings.consumer_min_idle_ms,
    reclaim_batch=settings.consumer_reclaim_batch,
)
app = create_app(sessions, relay=relay, consumer=consumer, redis_client=redis_client)
