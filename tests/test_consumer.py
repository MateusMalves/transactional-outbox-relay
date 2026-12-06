import json

from sqlalchemy import func, select

from app.consumer import RedisStreamConsumer, apply_order_event
from app.models import OrderProjection, ProcessedEvent
from app.publisher import RedisStreamsPublisher
from app.services import create_order

PAYLOAD = {
    "order_id": "order-1",
    "customer_reference": "cust-1",
    "amount_cents": 5000,
    "currency": "BRL",
    "status": "created",
    "version": 1,
}


def test_consumer_dedupes_redelivery(sessions):
    db = sessions()
    assert apply_order_event(db, event_id="evt-1", sequence=1, payload=PAYLOAD) is True
    # At-least-once redelivery of the same event: applied zero extra times.
    assert apply_order_event(db, event_id="evt-1", sequence=1, payload=PAYLOAD) is False
    assert db.scalar(select(func.count()).select_from(ProcessedEvent)) == 1
    projection = db.get(OrderProjection, "order-1")
    assert projection.status == "created"
    assert projection.last_sequence == 1
    db.close()


def test_consumer_projection_advances_and_ignores_stale(sessions):
    db = sessions()
    apply_order_event(db, event_id="evt-1", sequence=1, payload=PAYLOAD)
    confirmed = {**PAYLOAD, "status": "confirmed", "version": 2}
    apply_order_event(db, event_id="evt-2", sequence=2, payload=confirmed)
    # A different event id carrying an old sequence must not rewind state.
    apply_order_event(db, event_id="evt-1-replay", sequence=1, payload=PAYLOAD)
    projection = db.get(OrderProjection, "order-1")
    assert projection.status == "confirmed"
    assert projection.last_sequence == 2
    db.close()


class FakeRedis:
    def __init__(self):
        self.stream = []
        self.acked = []
        self.groups = set()

    def xadd(self, stream, fields):
        message_id = f"{len(self.stream) + 1}-0"
        self.stream.append((message_id, fields))
        return message_id

    def xgroup_create(self, stream, group, id="0", mkstream=False):
        if group in self.groups:
            raise Exception("BUSYGROUP Consumer Group name already exists")
        self.groups.add(group)

    def xreadgroup(self, group, consumer, streams, count=50, block=1000):
        pending = [m for m in self.stream if m[0] not in self.acked]
        return [("orders.events", pending[:count])] if pending else []

    def xack(self, stream, group, message_id):
        self.acked.append(message_id)


def test_redis_publisher_and_stream_consumer_round_trip(sessions):
    db = sessions()
    order = create_order(db, customer_reference="cust-9", amount_cents=777)
    from app.models import OutboxEvent

    event = db.scalar(select(OutboxEvent))
    fake = FakeRedis()
    publisher = RedisStreamsPublisher("redis://unused", "orders.events", client=fake)
    message_id = publisher.publish(event)
    assert message_id == "1-0"
    fields = fake.stream[0][1]
    assert fields["event_id"] == event.id
    assert json.loads(fields["payload"])["order_id"] == order.id
    db.close()

    consumer = RedisStreamConsumer(fake, "orders.events", "g1", "c1", sessions)
    consumer.ensure_group()
    consumer.ensure_group()  # BUSYGROUP is tolerated
    assert consumer.poll_once() == 1
    assert fake.acked == ["1-0"]
    db = sessions()
    assert db.get(OrderProjection, order.id).status == "created"
    db.close()
