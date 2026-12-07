import json
import logging
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.logging_config import correlation_id_var
from app.models import OrderProjection, ProcessedEvent

logger = logging.getLogger("outbox.consumer")

_aggregate_locks: dict[str, threading.Lock] = {}
_aggregate_locks_guard = threading.Lock()


@contextmanager
def _aggregate_lock(db: Session, aggregate_id: str):
    """Serialize processing per aggregate.

    PostgreSQL: transaction-scoped advisory lock (works across processes;
    released by the commit/rollback inside process_event_once, so callers
    must not commit again afterwards). Other dialects: in-process lock,
    which is what the SQLite test suite can prove. This serializes the
    projection transaction; it cannot order external side effects a
    handler performs outside the database transaction.
    """
    if db.bind is not None and db.bind.dialect.name == "postgresql":
        db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
            {"key": f"order-projection:{aggregate_id}"},
        )
        yield
        return
    with _aggregate_locks_guard:
        lock = _aggregate_locks.setdefault(aggregate_id, threading.Lock())
    with lock:
        yield


def process_event_once(
    db: Session,
    *,
    consumer_name: str,
    event_id: str,
    handler: Callable[[Session], None],
    broker_message_id: str | None = None,
    correlation_id: str | None = None,
) -> bool:
    """Apply an event exactly once per consumer, despite at-least-once
    delivery. Dedupe row (with broker id, correlation id and measured
    handler duration) and handler writes commit in one transaction."""
    started = time.perf_counter()
    row = ProcessedEvent(
        consumer_name=consumer_name,
        event_id=event_id,
        broker_message_id=broker_message_id,
        correlation_id=correlation_id,
    )
    db.add(row)
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        logger.info(
            "duplicate delivery ignored",
            extra={"event_id": event_id, "broker_message_id": broker_message_id},
        )
        return False
    try:
        handler(db)
        row.processing_duration_ms = (time.perf_counter() - started) * 1000
        db.commit()
    except Exception:
        db.rollback()
        raise
    return True


def apply_order_event(
    db: Session,
    *,
    event_id: str,
    sequence: int,
    payload: dict,
    broker_message_id: str | None = None,
    correlation_id: str | None = None,
) -> bool:
    """Example consumer: maintain an order read model idempotently.

    Publication order per aggregate does not imply processing-completion
    order when several consumers run concurrently, so processing is
    serialized per aggregate and stale sequences never rewind state.
    """

    def handler(session: Session) -> None:
        projection = session.get(OrderProjection, payload["order_id"])
        if projection is None:
            session.add(
                OrderProjection(
                    order_id=payload["order_id"],
                    status=payload["status"],
                    amount_cents=payload["amount_cents"],
                    last_sequence=sequence,
                )
            )
        elif sequence > projection.last_sequence:
            projection.status = payload["status"]
            projection.amount_cents = payload["amount_cents"]
            projection.last_sequence = sequence

    with _aggregate_lock(db, payload["order_id"]):
        return process_event_once(
            db,
            consumer_name="order-projection",
            event_id=event_id,
            handler=handler,
            broker_message_id=broker_message_id,
            correlation_id=correlation_id,
        )


class RedisStreamConsumer:
    """Consumer-group reader with Pending Entries List (PEL) recovery.

    Each poll first runs XAUTOCLAIM to take over messages delivered to
    (possibly dead) consumers but never ACKed once they have been idle
    for at least min_idle_ms, then reads new messages with ">".
    Recovered and new messages go through the same transactional dedupe
    flow; XACK happens only after that transaction commits, so a crash
    between commit and XACK redelivers and dedupe absorbs it.
    """

    def __init__(
        self,
        client,
        stream: str,
        group: str,
        consumer: str,
        sessions,
        *,
        min_idle_ms: int = 60_000,
        reclaim_batch: int = 50,
    ) -> None:
        if min_idle_ms < 0:
            raise ValueError("min_idle_ms must be >= 0")
        if reclaim_batch <= 0:
            raise ValueError("reclaim_batch must be > 0")
        self._client = client
        self._stream = stream
        self._group = group
        self._consumer = consumer
        self._sessions = sessions
        self._min_idle_ms = min_idle_ms
        self._reclaim_batch = reclaim_batch
        self.recovered_total = 0
        self.processed_total = 0
        self.last_processing_ms: float | None = None

    def ensure_group(self) -> None:
        try:
            self._client.xgroup_create(self._stream, self._group, id="0", mkstream=True)
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def pending_count(self) -> int:
        summary = self._client.xpending(self._stream, self._group)
        if isinstance(summary, dict):
            return int(summary.get("pending", 0))
        return int(summary[0])

    def _process(self, message_id, fields) -> None:
        correlation_id = fields.get("correlation_id") or "-"
        token = correlation_id_var.set(correlation_id)
        started = time.perf_counter()
        try:
            db = self._sessions()
            try:
                apply_order_event(
                    db,
                    event_id=fields["event_id"],
                    sequence=int(fields["sequence"]),
                    payload=json.loads(fields["payload"]),
                    broker_message_id=str(message_id),
                    correlation_id=correlation_id,
                )
            finally:
                db.close()
            self._client.xack(self._stream, self._group, message_id)
        finally:
            self.last_processing_ms = (time.perf_counter() - started) * 1000
            correlation_id_var.reset(token)
        self.processed_total += 1
        logger.info(
            "stream message processed",
            extra={
                "event_id": fields.get("event_id"),
                "aggregate_id": fields.get("aggregate_id"),
                "broker_message_id": str(message_id),
            },
        )

    def _recover_pending(self, budget: int) -> int:
        """Sweep the PEL with XAUTOCLAIM until the cursor wraps to 0-0.

        A page may claim nothing (every entry examined was still inside
        min_idle) yet return a non-zero cursor: more pages remain, so an
        empty page must NOT end the sweep or entries behind it wait for a
        later poll. Safeguards against a misbehaving server/fake: stop if
        the cursor repeats, and cap the number of pages per sweep (the
        next poll resumes from 0-0, so capping only delays recovery).
        """
        recovered = 0
        cursor = "0-0"
        seen_cursors = {cursor}
        max_pages = 1000
        for _page in range(max_pages):
            if recovered >= budget:
                break
            result = self._client.xautoclaim(
                self._stream,
                self._group,
                self._consumer,
                min_idle_time=self._min_idle_ms,
                start_id=cursor,
                count=min(self._reclaim_batch, budget - recovered),
            )
            cursor, messages = str(result[0]), result[1]
            for message_id, fields in messages or []:
                if fields:  # empty fields: entry deleted from stream
                    self._process(message_id, fields)
                    recovered += 1
                    self.recovered_total += 1
            if cursor == "0-0" or cursor in seen_cursors:
                break
            seen_cursors.add(cursor)
        return recovered

    def poll_once(self, count: int = 50, block_ms: int = 1000) -> int:
        applied = self._recover_pending(count)
        if applied >= count:
            return applied
        entries = self._client.xreadgroup(
            self._group,
            self._consumer,
            {self._stream: ">"},
            count=count - applied,
            block=block_ms,
        )
        for _stream, messages in entries or []:
            for message_id, fields in messages:
                self._process(message_id, fields)
                applied += 1
        return applied
