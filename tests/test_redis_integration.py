import json
import os
import uuid

import pytest

from app.consumer import RedisStreamConsumer
from app.models import OrderProjection

pytestmark = [
    pytest.mark.redis,
    pytest.mark.skipif(
        not os.getenv("TEST_REDIS_URL"),
        reason="TEST_REDIS_URL not set (Redis integration suite)",
    ),
]


def test_real_redis_pel_recovery_with_xautoclaim(sessions):
    import redis

    client = redis.Redis.from_url(os.environ["TEST_REDIS_URL"], decode_responses=True)
    stream = f"orders.events.test-{uuid.uuid4()}"
    group = "g1"
    try:
        client.xadd(
            stream,
            {
                "event_id": "evt-real-1",
                "aggregate_type": "order",
                "aggregate_id": "order-real-1",
                "sequence": "1",
                "event_type": "order.created",
                "correlation_id": "corr-real",
                "payload": json.dumps(
                    {
                        "order_id": "order-real-1",
                        "customer_reference": "cust-real",
                        "amount_cents": 100,
                        "currency": "BRL",
                        "status": "created",
                        "version": 1,
                    }
                ),
            },
        )
        dead = RedisStreamConsumer(client, stream, group, "c-dead", sessions)
        dead.ensure_group()
        # Delivered to a consumer that dies without ACK: sits in the PEL.
        client.xreadgroup(group, "c-dead", {stream: ">"}, count=10)
        assert client.xpending(stream, group)["pending"] == 1

        survivor = RedisStreamConsumer(
            client, stream, group, "c2", sessions, min_idle_ms=0
        )
        assert survivor.poll_once() == 1
        assert survivor.recovered_total == 1
        assert client.xpending(stream, group)["pending"] == 0
        db = sessions()
        assert db.get(OrderProjection, "order-real-1").status == "created"
        db.close()
    finally:
        client.delete(stream)
