import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import exists, select
from sqlalchemy.orm import Session, aliased, sessionmaker

from app.models import OutboxEvent, OutboxStatus
from app.publisher import Publisher

logger = logging.getLogger("outbox.relay")


@dataclass
class RelayStats:
    published: int = 0
    failed: int = 0
    dead: int = 0


def claim_query(now: datetime, dialect_name: str):
    """Next eligible event: due, pending, and not blocked by an earlier
    unpublished event of the same aggregate (per-aggregate ordering).

    On PostgreSQL the row is claimed with FOR UPDATE SKIP LOCKED so several
    relay replicas can poll concurrently without double-claiming; a locked
    row is simply skipped and picked up by a later poll.
    """
    earlier = aliased(OutboxEvent)
    blocked = exists(
        select(earlier.id).where(
            earlier.aggregate_type == OutboxEvent.aggregate_type,
            earlier.aggregate_id == OutboxEvent.aggregate_id,
            earlier.sequence < OutboxEvent.sequence,
            earlier.status != OutboxStatus.PUBLISHED,
        )
    )
    stmt = (
        select(OutboxEvent)
        .where(
            OutboxEvent.status == OutboxStatus.PENDING,
            OutboxEvent.next_attempt_at <= now,
            ~blocked,
        )
        .order_by(
            OutboxEvent.created_at, OutboxEvent.aggregate_id, OutboxEvent.sequence
        )
        .limit(1)
    )
    if dialect_name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)
    return stmt


class Relay:
    def __init__(
        self,
        session_factory: sessionmaker,
        publisher: Publisher,
        *,
        max_attempts: int = 5,
        backoff_base_seconds: float = 1.0,
        backoff_cap_seconds: float = 60.0,
    ) -> None:
        self._sessions = session_factory
        self._publisher = publisher
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base_seconds
        self._backoff_cap = backoff_cap_seconds

    def _backoff(self, attempts: int) -> timedelta:
        seconds = min(self._backoff_cap, self._backoff_base * (2 ** (attempts - 1)))
        return timedelta(seconds=seconds)

    def poll_once(
        self, batch_size: int = 50, now: datetime | None = None
    ) -> RelayStats:
        """Publish up to batch_size due events, one transaction per event.

        Publish-then-mark inside the claim transaction means a crash after
        the broker accepted the message but before commit republishes the
        event on the next poll: at-least-once delivery. Consumers must
        dedupe (see app/consumer.py). Exactly-once across a DB and a broker
        is not achievable here and is not claimed.
        """
        stats = RelayStats()
        for _ in range(batch_size):
            outcome = self._publish_next(now or datetime.now(UTC))
            if outcome is None:
                break
            if outcome == "published":
                stats.published += 1
            elif outcome == "dead":
                stats.dead += 1
            else:
                stats.failed += 1
        return stats

    def _publish_next(self, now: datetime) -> str | None:
        db: Session = self._sessions()
        try:
            dialect = db.bind.dialect.name if db.bind is not None else ""
            event = db.scalar(claim_query(now, dialect))
            if event is None:
                db.rollback()
                return None
            try:
                self._publisher.publish(event)
            except Exception as exc:  # broker failure: retry or dead-letter
                event.attempts += 1
                event.last_error = f"{type(exc).__name__}: {exc}"[:500]
                if event.attempts >= self._max_attempts:
                    event.status = OutboxStatus.DEAD
                    outcome = "dead"
                else:
                    event.next_attempt_at = now + self._backoff(event.attempts)
                    outcome = "failed"
                db.commit()
                logger.warning(
                    "publish failed",
                    extra={
                        "event_id": event.id,
                        "aggregate_id": event.aggregate_id,
                        "event_type": event.event_type,
                        "attempts": event.attempts,
                    },
                )
                return outcome
            event.attempts += 1
            event.status = OutboxStatus.PUBLISHED
            event.published_at = now
            event.last_error = None
            db.commit()
            return "published"
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
