"""Relay worker: poll the outbox and publish to Redis Streams.

Run: python -m app.worker (after `alembic upgrade head`).
Multiple replicas are safe: lease claiming on PostgreSQL uses
FOR UPDATE SKIP LOCKED for the short claim transaction only.
"""

import logging
import time

from app.config import Settings
from app.database import make_engine, make_session_factory
from app.logging_config import configure_logging
from app.publisher import RedisStreamsPublisher
from app.relay import Relay

logger = logging.getLogger("outbox.worker")


def main() -> None:
    settings = Settings.from_env()
    configure_logging()
    engine = make_engine(settings.database_url)
    relay = Relay(
        make_session_factory(engine),
        RedisStreamsPublisher(settings.redis_url, settings.stream),
        max_attempts=settings.max_attempts,
        backoff_base_seconds=settings.backoff_base_seconds,
        backoff_cap_seconds=settings.backoff_cap_seconds,
        lease_seconds=settings.relay_lease_seconds,
    )
    logger.info("relay worker started")
    try:
        while True:
            stats = relay.poll_once(batch_size=settings.batch_size)
            if stats.published or stats.failed or stats.dead:
                logger.info(
                    "poll complete: published=%s failed=%s dead=%s",
                    stats.published,
                    stats.failed,
                    stats.dead,
                )
                continue  # backlog may remain; poll again immediately
            time.sleep(settings.poll_interval_seconds)
    except KeyboardInterrupt:
        logger.info("relay worker stopped")


if __name__ == "__main__":
    main()
