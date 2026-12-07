"""Consumer worker: read Redis Streams and apply events idempotently.

Run: python -m app.consumer_worker (after `alembic upgrade head`).
Each poll runs XAUTOCLAIM PEL recovery before reading new messages, so
this process is the missing half of the end-to-end stack:
API -> outbox -> relay -> Redis Stream -> consumer -> projection.

Shutdown is graceful: SIGTERM/SIGINT only set a stop flag, the current
poll batch finishes (including its XACKs), then the loop exits. A hard
kill mid-batch is still safe: unACKed messages stay in the PEL and the
next consumer recovers them, with dedupe absorbing any redelivery.
"""

import logging
import signal
import threading
from collections.abc import Callable

from app.config import Settings
from app.consumer import RedisStreamConsumer
from app.database import make_engine, make_session_factory
from app.logging_config import configure_logging

logger = logging.getLogger("outbox.consumer_worker")


def build_consumer(settings: Settings, client=None, sessions=None):
    """Wire settings + Redis client + DB sessions into a consumer."""
    if client is None:
        import redis  # lazy: tests inject a fake, no server needed

        client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    if sessions is None:
        sessions = make_session_factory(make_engine(settings.database_url))
    return RedisStreamConsumer(
        client,
        settings.stream,
        settings.consumer_group,
        settings.consumer_name,
        sessions,
        min_idle_ms=settings.consumer_min_idle_ms,
        reclaim_batch=settings.consumer_reclaim_batch,
    )


def run_loop(
    consumer,
    *,
    poll_interval_seconds: float,
    batch_size: int = 50,
    block_ms: int = 1000,
    error_backoff_base_seconds: float = 1.0,
    error_backoff_cap_seconds: float = 60.0,
    stop_event: threading.Event | None = None,
    sleep: Callable[[float], object] | None = None,
    max_iterations: int | None = None,
) -> int:
    """Poll until stopped. Returns total messages processed.

    Errors (Redis/DB down, group creation failing at startup) back off
    exponentially instead of crash-looping; the group is (re)ensured
    before the first successful poll. ``max_iterations`` bounds the loop
    for tests; production passes None and stops via ``stop_event``.
    """
    stop = stop_event if stop_event is not None else threading.Event()
    wait = sleep if sleep is not None else stop.wait
    total = 0
    failures = 0
    group_ready = False
    iteration = 0
    while not stop.is_set():
        if max_iterations is not None and iteration >= max_iterations:
            break
        iteration += 1
        try:
            if not group_ready:
                consumer.ensure_group()
                group_ready = True
            processed = consumer.poll_once(count=batch_size, block_ms=block_ms)
        except Exception:
            failures += 1
            delay = min(
                error_backoff_cap_seconds,
                error_backoff_base_seconds * (2 ** (failures - 1)),
            )
            logger.exception(
                "consumer poll failed, backing off %.1fs (failure %s)",
                delay,
                failures,
            )
            if not stop.is_set() and (
                max_iterations is None or iteration < max_iterations
            ):
                wait(delay)
            continue
        failures = 0
        total += processed
        if processed:
            logger.info(
                "consumer poll complete: processed=%s recovered_total=%s",
                processed,
                getattr(consumer, "recovered_total", 0),
            )
            continue  # backlog may remain; poll again immediately
        if not stop.is_set() and (max_iterations is None or iteration < max_iterations):
            wait(poll_interval_seconds)
    return total


def install_signal_handlers(stop_event: threading.Event) -> None:
    """SIGTERM/SIGINT set the stop flag; the current batch finishes."""

    def _handler(signum, _frame):
        logger.info("received signal %s, finishing current batch", signum)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, _handler)


def main() -> None:
    settings = Settings.from_env()
    configure_logging()
    engine = make_engine(settings.database_url)
    consumer = build_consumer(settings, sessions=make_session_factory(engine))
    stop_event = threading.Event()
    install_signal_handlers(stop_event)
    logger.info(
        "consumer worker started: stream=%s group=%s consumer=%s",
        settings.stream,
        settings.consumer_group,
        settings.consumer_name,
    )
    try:
        run_loop(
            consumer,
            poll_interval_seconds=settings.consumer_poll_interval_seconds,
            batch_size=settings.consumer_batch_size,
            error_backoff_base_seconds=settings.backoff_base_seconds,
            error_backoff_cap_seconds=settings.backoff_cap_seconds,
            stop_event=stop_event,
        )
    except KeyboardInterrupt:  # signal handler normally covers this
        logger.info("consumer worker interrupted")
    finally:
        engine.dispose()
    logger.info("consumer worker stopped")


if __name__ == "__main__":
    main()
