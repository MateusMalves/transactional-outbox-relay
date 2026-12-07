"""Faithful-enough Redis Streams fake for consumer-group PEL semantics.

Models what the old fake did not: a group only delivers new entries via
">", delivered-but-unacked entries sit in the Pending Entries List (PEL)
owned by the receiving consumer with an idle clock, XACK removes them,
and XAUTOCLAIM transfers entries idle >= min_idle_time to another
consumer (resetting idle time, bumping delivery count). XAUTOCLAIM
pages through the PEL: COUNT bounds entries examined per page and the
cursor only wraps to "0-0" when the scan is complete, so a page with
no eligible entries can still return a non-zero cursor. Time is manual:
advance() moves the clock, so tests are deterministic.
"""


class FakeRedis:
    def __init__(self, now_ms: int = 1_000_000):
        self.stream: list[tuple[str, dict]] = []
        self.acked: list[str] = []
        self.groups: dict[str, dict] = {}
        self.now_ms = now_ms
        self.fail_ack_times = 0

    def advance(self, ms: int) -> None:
        self.now_ms += ms

    def ping(self) -> bool:
        return True

    def xadd(self, stream, fields):
        message_id = f"{len(self.stream) + 1}-0"
        self.stream.append((message_id, dict(fields)))
        return message_id

    def xgroup_create(self, stream, group, id="0", mkstream=False):
        if group in self.groups:
            raise Exception("BUSYGROUP Consumer Group name already exists")
        # id="0": group sees the whole stream; "$" would see only new.
        start = 0 if id == "0" else len(self.stream)
        self.groups[group] = {"next_index": start, "pel": {}}

    def _group(self, group):
        if group not in self.groups:
            raise Exception("NOGROUP No such key or consumer group")
        return self.groups[group]

    def xreadgroup(self, group, consumer, streams, count=50, block=1000):
        state = self._group(group)
        stream = next(iter(streams))
        cursor = streams[stream]
        if cursor == ">":
            entries = self.stream[state["next_index"] : state["next_index"] + count]
            state["next_index"] += len(entries)
            for message_id, _fields in entries:
                state["pel"][message_id] = {
                    "consumer": consumer,
                    "delivered_at_ms": self.now_ms,
                    "delivery_count": 1,
                }
            return [(stream, list(entries))] if entries else []
        # Reading own pending history by id: no new PEL entries.
        own = [
            (mid, fields)
            for mid, fields in self.stream
            if mid in state["pel"] and state["pel"][mid]["consumer"] == consumer
        ]
        return [(stream, own[:count])] if own else []

    def xack(self, stream, group, message_id):
        if self.fail_ack_times > 0:
            self.fail_ack_times -= 1
            raise ConnectionError("simulated crash before XACK")
        state = self._group(group)
        if state["pel"].pop(message_id, None) is None:
            return 0
        self.acked.append(message_id)
        return 1

    def xpending(self, stream, group):
        state = self._group(group)
        pel = state["pel"]
        return {
            "pending": len(pel),
            "min": min(pel) if pel else None,
            "max": max(pel) if pel else None,
            "consumers": [
                {
                    "name": name,
                    "pending": sum(1 for e in pel.values() if e["consumer"] == name),
                }
                for name in {e["consumer"] for e in pel.values()}
            ],
        }

    def xautoclaim(
        self, stream, group, consumer, min_idle_time=0, start_id="0-0", count=50
    ):
        """Page through the PEL like real XAUTOCLAIM.

        COUNT bounds the entries *examined* in this page, eligible or
        not. The returned cursor is the last examined id when more PEL
        entries remain after it, else "0-0" (scan complete). A page can
        therefore claim nothing yet return a non-zero cursor when every
        entry it examined was still inside min_idle_time.
        """
        state = self._group(group)
        fields_by_id = dict(self.stream)

        def sort_key(message_id):
            major, _, minor = str(message_id).partition("-")
            return (int(major), int(minor or 0))

        pel_ids = sorted(state["pel"], key=sort_key)
        if str(start_id) != "0-0":
            pel_ids = [mid for mid in pel_ids if sort_key(mid) > sort_key(start_id)]
        page, remaining = pel_ids[:count], pel_ids[count:]
        claimed = []
        for message_id in page:
            entry = state["pel"][message_id]
            idle = self.now_ms - entry["delivered_at_ms"]
            if idle < min_idle_time:
                continue
            entry["consumer"] = consumer
            entry["delivered_at_ms"] = self.now_ms
            entry["delivery_count"] += 1
            claimed.append((message_id, fields_by_id.get(message_id, {})))
        cursor = page[-1] if page and remaining else "0-0"
        return [cursor, claimed, []]
