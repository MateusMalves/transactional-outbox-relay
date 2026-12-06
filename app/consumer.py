import json
import logging
from collections.abc import Callable

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import OrderProjection, ProcessedEvent

logger = logging.getLogger("outbox.consumer")


def process_event_once(
    db: Session,
    *,
    consumer_name: str,
    event_id: str,
    handler: Callable[[Session], None],
) -> bool:
    """Apply an event exactly once per consumer, despite at-least-once delivery.

    The dedupe row and the handler's writes commit in one transaction.
    Returns True if applied now, False if it was a duplicate delivery.
    """
    db.add(ProcessedEvent(consumer_name=consumer_name, event_id=event_id))
    try:
        db.flush()  # unique (consumer, event) is the dedupe guard
    except IntegrityError:
        db.rollback()
        logger.info("duplicate delivery ignored", extra={"event_id": event_id})
        return False
    try:
        handler(db)
        db.commit()
    except Exception:
        db.rollback()
        raise
    return True


def apply_order_event(
    db: Session, *, event_id: str, sequence: int, payload: dict
) -> bool:
    """Example consumer: maintain an order read model idempotently."""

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
        # sequence <= last_sequence: stale replay, projection already newer

    return process_event_once(
        db, consumer_name="order-projection", event_id=event_id, handler=handler
    )


class RedisStreamConsumer:
    """Reads the stream with a consumer group and ACKs after applying.

    ACK happens only after the dedupe+projection transaction commits, so a
    crash before ACK redelivers the message and dedupe absorbs it.
    """

    def __init__(
        self, client, stream: str, group: str, consumer: str, sessions
    ) -> None:
        self._client = client
        self._stream = stream
        self._group = group
        self._consumer = consumer
        self._sessions = sessions

    def ensure_group(self) -> None:
        try:
            self._client.xgroup_create(self._stream, self._group, id="0", mkstream=True)
        except Exception as exc:  # BUSYGROUP when it already exists
            if "BUSYGROUP" not in str(exc):
                raise

    def poll_once(self, count: int = 50, block_ms: int = 1000) -> int:
        entries = self._client.xreadgroup(
            self._group,
            self._consumer,
            {self._stream: ">"},
            count=count,
            block=block_ms,
        )
        applied = 0
        for _stream, messages in entries or []:
            for message_id, fields in messages:
                db = self._sessions()
                try:
                    apply_order_event(
                        db,
                        event_id=fields["event_id"],
                        sequence=int(fields["sequence"]),
                        payload=json.loads(fields["payload"]),
                    )
                finally:
                    db.close()
                self._client.xack(self._stream, self._group, message_id)
                applied += 1
        return applied
