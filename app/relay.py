import logging
import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import and_, exists, or_, select
from sqlalchemy.orm import Session, aliased, sessionmaker

from app.models import OutboxEvent, OutboxStatus
from app.publisher import Publisher

logger = logging.getLogger("outbox.relay")


@dataclass
class RelayStats:
    published: int = 0
    failed: int = 0
    dead: int = 0
    recovered_leases: int = 0


@dataclass(frozen=True)
class ClaimedEvent:
    """Detached snapshot of a claimed event, safe to publish after commit."""

    id: str
    aggregate_type: str
    aggregate_id: str
    sequence: int
    event_type: str
    payload: dict
    correlation_id: str
    recovered_lease: bool = False

    @classmethod
    def from_row(cls, event: OutboxEvent, *, recovered_lease: bool) -> "ClaimedEvent":
        return cls(
            id=event.id,
            aggregate_type=event.aggregate_type,
            aggregate_id=event.aggregate_id,
            sequence=event.sequence,
            event_type=event.event_type,
            payload=dict(event.payload),
            correlation_id=event.correlation_id,
            recovered_lease=recovered_lease,
        )


def claim_query(now: datetime, dialect_name: str, exclude_ids=()):
    """Next claimable event: due pending, or processing with an expired
    lease, not blocked by an earlier unpublished event of the same
    aggregate. FOR UPDATE SKIP LOCKED only guards the short claim
    transaction that persists the lease, never the Redis publish."""
    earlier = aliased(OutboxEvent)
    blocked = exists(
        select(earlier.id).where(
            earlier.aggregate_type == OutboxEvent.aggregate_type,
            earlier.aggregate_id == OutboxEvent.aggregate_id,
            earlier.sequence < OutboxEvent.sequence,
            earlier.status != OutboxStatus.PUBLISHED,
        )
    )
    claimable = or_(
        and_(
            OutboxEvent.status == OutboxStatus.PENDING,
            OutboxEvent.next_attempt_at <= now,
        ),
        and_(
            OutboxEvent.status == OutboxStatus.PROCESSING,
            OutboxEvent.claim_expires_at.is_not(None),
            OutboxEvent.claim_expires_at <= now,
        ),
    )
    stmt = (
        select(OutboxEvent)
        .where(claimable, ~blocked)
        .order_by(
            OutboxEvent.created_at, OutboxEvent.aggregate_id, OutboxEvent.sequence
        )
        .limit(1)
    )
    if exclude_ids:
        stmt = stmt.where(OutboxEvent.id.not_in(list(exclude_ids)))
    if dialect_name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)
    return stmt


class Relay:
    """Lease-based relay: claim+commit, publish outside any DB
    transaction, then finalize only if this worker still owns the lease.
    Crash after claim -> expired lease reclaimed. Crash after publish ->
    republish after expiry (at-least-once, consumer dedupes)."""

    def __init__(
        self,
        session_factory: sessionmaker,
        publisher: Publisher,
        *,
        max_attempts: int = 5,
        backoff_base_seconds: float = 1.0,
        backoff_cap_seconds: float = 60.0,
        lease_seconds: float = 30.0,
        worker_id: str | None = None,
        random_source: Callable[[], float] | None = None,
    ) -> None:
        if max_attempts <= 0:
            raise ValueError("max_attempts must be > 0")
        if backoff_base_seconds <= 0:
            raise ValueError("backoff_base_seconds must be > 0")
        if backoff_cap_seconds < backoff_base_seconds:
            raise ValueError("backoff_cap_seconds must be >= backoff_base_seconds")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        self._sessions = session_factory
        self._publisher = publisher
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base_seconds
        self._backoff_cap = backoff_cap_seconds
        self._lease_seconds = lease_seconds
        self.worker_id = worker_id or f"relay-{uuid.uuid4()}"
        self._random = random_source or random.random

    def _backoff(self, attempts: int) -> timedelta:
        """Equal jitter within [capped/2, capped]; injectable randomness."""
        capped = min(self._backoff_cap, self._backoff_base * (2 ** (attempts - 1)))
        fraction = min(max(self._random(), 0.0), 1.0)
        return timedelta(seconds=capped / 2 + fraction * capped / 2)

    def poll_once(
        self, batch_size: int = 50, now: datetime | None = None
    ) -> RelayStats:
        if batch_size <= 0:
            raise ValueError("batch_size must be > 0")
        stats = RelayStats()
        attempted: set[str] = set()
        for _ in range(batch_size):
            moment = now or datetime.now(UTC)
            claimed = self._claim_next(moment, attempted)
            if claimed is None:
                break
            attempted.add(claimed.id)
            if claimed.recovered_lease:
                stats.recovered_leases += 1
            outcome = self._publish_claimed(claimed, moment)
            if outcome == "published":
                stats.published += 1
            elif outcome == "dead":
                stats.dead += 1
            else:
                stats.failed += 1
        return stats

    def _claim_next(self, now: datetime, exclude_ids=()) -> ClaimedEvent | None:
        db: Session = self._sessions()
        try:
            dialect = db.bind.dialect.name if db.bind is not None else ""
            event = db.scalar(claim_query(now, dialect, exclude_ids))
            if event is None:
                db.rollback()
                return None
            recovered = event.status == OutboxStatus.PROCESSING
            event.status = OutboxStatus.PROCESSING
            event.claimed_by = self.worker_id
            event.claim_expires_at = now + timedelta(seconds=self._lease_seconds)
            snapshot = ClaimedEvent.from_row(event, recovered_lease=recovered)
            db.commit()
            return snapshot
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _publish_claimed(self, claimed: ClaimedEvent, now: datetime) -> str:
        try:
            broker_message_id = self._publisher.publish(claimed)
        except Exception as exc:
            return self._finalize_failure(claimed, now, exc)
        return self._finalize_success(claimed, now, str(broker_message_id))

    def _owned_event(self, db: Session, claimed: ClaimedEvent) -> OutboxEvent | None:
        stmt = select(OutboxEvent).where(
            OutboxEvent.id == claimed.id,
            OutboxEvent.status == OutboxStatus.PROCESSING,
            OutboxEvent.claimed_by == self.worker_id,
        )
        if db.bind is not None and db.bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        return db.scalar(stmt)

    def _finalize_success(
        self, claimed: ClaimedEvent, now: datetime, broker_message_id: str
    ) -> str:
        db: Session = self._sessions()
        try:
            event = self._owned_event(db, claimed)
            if event is None:
                db.rollback()
                logger.warning(
                    "published after losing lease; duplicate absorbed downstream",
                    extra={
                        "event_id": claimed.id,
                        "aggregate_id": claimed.aggregate_id,
                        "broker_message_id": broker_message_id,
                    },
                )
                return "published"
            event.attempts += 1
            event.status = OutboxStatus.PUBLISHED
            event.published_at = now
            event.broker_message_id = broker_message_id
            event.last_error = None
            event.claimed_by = None
            event.claim_expires_at = None
            db.commit()
            return "published"
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _finalize_failure(
        self, claimed: ClaimedEvent, now: datetime, exc: Exception
    ) -> str:
        db: Session = self._sessions()
        try:
            event = self._owned_event(db, claimed)
            if event is None:
                db.rollback()
                return "failed"
            event.attempts += 1
            event.last_error = f"{type(exc).__name__}: {exc}"[:500]
            event.claimed_by = None
            event.claim_expires_at = None
            if event.attempts >= self._max_attempts:
                event.status = OutboxStatus.DEAD
                event.dead_at = now
                outcome = "dead"
            else:
                event.status = OutboxStatus.PENDING
                event.next_attempt_at = now + self._backoff(event.attempts)
                outcome = "failed"
            attempts = event.attempts
            db.commit()
            logger.warning(
                "publish failed",
                extra={
                    "event_id": claimed.id,
                    "aggregate_id": claimed.aggregate_id,
                    "event_type": claimed.event_type,
                    "attempts": attempts,
                },
            )
            return outcome
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
