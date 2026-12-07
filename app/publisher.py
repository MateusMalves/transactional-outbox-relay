import json
import logging
from typing import Protocol

logger = logging.getLogger("outbox.publisher")


class Publisher(Protocol):
    def publish(self, event) -> str:
        """Publish one event, return the broker message id. Raise on failure."""
        ...


class InMemoryPublisher:
    """Test/demo publisher. Records messages; can be told to fail."""

    def __init__(self, fail_times: int = 0) -> None:
        self.messages: list[dict] = []
        self.fail_times = fail_times

    def ping(self) -> bool:
        return True

    def publish(self, event) -> str:
        if self.fail_times > 0:
            self.fail_times -= 1
            raise ConnectionError("simulated broker failure")
        message_id = f"mem-{len(self.messages) + 1}"
        self.messages.append(
            {
                "message_id": message_id,
                "event_id": event.id,
                "aggregate_id": event.aggregate_id,
                "sequence": event.sequence,
                "event_type": event.event_type,
                "payload": dict(event.payload),
            }
        )
        return message_id


class RedisStreamsPublisher:
    """Publishes to a Redis Stream via XADD.

    The event id travels as a stream field so consumers can dedupe:
    delivery is at-least-once, so duplicates are expected, not exceptional.
    """

    def __init__(self, redis_url: str, stream: str, client=None) -> None:
        self.stream = stream
        if client is not None:
            self._client = client
        else:
            import redis  # lazy: tests never need a Redis server or client

            self._client = redis.Redis.from_url(redis_url, decode_responses=True)

    def ping(self) -> bool:
        return bool(self._client.ping())

    def publish(self, event) -> str:
        fields = {
            "event_id": event.id,
            "aggregate_type": event.aggregate_type,
            "aggregate_id": event.aggregate_id,
            "sequence": str(event.sequence),
            "event_type": event.event_type,
            "correlation_id": event.correlation_id,
            "payload": json.dumps(event.payload),
        }
        message_id = self._client.xadd(self.stream, fields)
        logger.info(
            "event published to stream",
            extra={
                "event_id": event.id,
                "aggregate_id": event.aggregate_id,
                "event_type": event.event_type,
                "broker_message_id": str(message_id),
            },
        )
        return str(message_id)
