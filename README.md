# Transactional Outbox Relay

A working implementation of the **transactional outbox pattern**: an orders
service that writes each order and its domain event in **one database
transaction**, a lease-based relay worker that publishes to **Redis
Streams** without holding database locks across the network call, and an
idempotent consumer worker with **Pending Entries List (PEL) recovery**
that absorbs the resulting at-least-once delivery.

Stack: Python 3.12, FastAPI, SQLAlchemy 2, Alembic, PostgreSQL (Docker
Compose), Redis Streams, SQLite for fast tests, pytest, Ruff, GitHub
Actions.

## Why this pattern

Writing to a database and publishing to a broker are two systems with no
shared transaction (the dual-write problem). Publish-then-commit can emit
events for orders that roll back; commit-then-publish can lose events when
the process crashes in between. The outbox removes the window: the event is
a row in the same transaction as the order, and a relay delivers it later.

## Architecture

```mermaid
flowchart LR
    client["Client"] -->|"POST /orders"| api["FastAPI orders service"]
    api -->|"one transaction order row plus outbox row"| pg[("PostgreSQL")]
    relay["Relay worker lease claim"] -->|"claim pending events"| pg
    relay -->|"XADD"| redis[("Redis Stream orders.events")]
    consumer["Consumer worker"] -->|"XAUTOCLAIM then XREADGROUP"| redis
    consumer -->|"dedupe row plus projection then XACK"| pg
```

```mermaid
sequenceDiagram
    participant API
    participant DB as PostgreSQL
    participant Relay
    participant Redis
    participant Consumer
    API->>DB: insert order and outbox event in one transaction
    Relay->>DB: claim event with lease and commit
    Relay->>Redis: XADD orders.events
    Relay->>DB: mark published with broker message id
    Consumer->>Redis: XAUTOCLAIM idle pending messages
    Consumer->>Redis: XREADGROUP new messages
    Consumer->>DB: insert processed event and projection in one transaction
    Consumer->>Redis: XACK
```

## Guarantees — and what is NOT guaranteed

- **No lost events**: an order that commits always has its event row; the
  relay retries until published or dead-lettered.
- **Lease-based claiming**: the relay claims an event in a short
  transaction (`status=processing`, `claimed_by`, `claim_expires_at`,
  committed immediately), publishes to Redis **outside** any database
  transaction or row lock, then finalizes only if it still owns the lease.
  On PostgreSQL the claim select uses `FOR UPDATE SKIP LOCKED` for that
  short transaction only. A crash after claiming leaves an expired lease
  another relay reclaims; a crash after publishing but before finalizing
  republishes after lease expiry.
- **At-least-once delivery**: duplicates are expected, not exceptional.
  The consumer dedupes on `(consumer, event_id)` in the same transaction
  as its writes. **Not exactly-once** — that is not achievable across a
  database and a broker without distributed transactions.
- **PEL recovery**: reading only `">"` never redelivers messages that were
  delivered but not ACKed. Each consumer poll first runs `XAUTOCLAIM`
  (configurable `CONSUMER_MIN_IDLE_MS`, so a live consumer's in-flight
  message is not stolen) to take over pending entries from dead
  consumers, then reads new messages. Recovered messages go through the
  same transactional dedupe flow; XACK happens only after commit, so a
  crash between commit and XACK redelivers and dedupe absorbs it.
- **Per-aggregate ordering**: events carry a gapless `sequence` per order
  (unique constraint). The relay never claims sequence *n+1* while *n* is
  unpublished, so one order's events are **published** in order. There is
  no global ordering across aggregates. Publication order is not the same
  as processing-completion order when several consumers run concurrently,
  so the example consumer additionally serializes processing per
  aggregate (PostgreSQL advisory transaction lock; in-process lock on
  SQLite) and stale sequences never rewind the projection. That protects
  this database projection; it cannot order external side effects a real
  handler performs outside its transaction — those handlers must be
  idempotent and sequence-aware themselves.
- **Bounded retries with jitter**: exponential backoff with equal jitter
  (delay within `[capped/2, capped]`, randomness injectable for tests);
  after `RELAY_MAX_ATTEMPTS` the event is dead-lettered (`status=dead`,
  `dead_at`, `last_error` kept) for manual inspection/replay. A dead event
  blocks later sequences of the same aggregate (head-of-line), never
  other orders.
- **Idempotent order creation**: `POST /orders` accepts an
  `Idempotency-Key` header. The key row (with a payload fingerprint)
  commits atomically with the order and event; a retry with the same key
  and payload returns the original order (`Idempotency-Replayed: true`),
  the same key with a different payload returns 409.
- **Traceability**: the Redis message id is persisted as
  `broker_message_id` on the outbox event and on the consumer's dedupe
  row, together with `published_at`, `processed_at`, processing duration
  and the correlation id, which propagates into consumer logs.

## API

| Endpoint | Description |
| --- | --- |
| `POST /orders` | Create order + `order.created` event atomically (201); optional `Idempotency-Key` |
| `GET /orders/{id}` | Fetch an order |
| `POST /orders/{id}/confirm` / `/cancel` | Transition + sequenced event (409 on invalid transition) |
| `GET /outbox/events` | Cursor-paginated outbox inspection (`limit`, `cursor`, `status`, `aggregate_id`, `event_type`, `created_from`, `created_to`) |
| `POST /relay/run-once` | Demo/ops trigger for one relay poll |
| `GET /metrics` | Counts by status, oldest pending/dead age, publish attempts, dead-letter total, average publish latency, publish rate (last 60s), Redis pending count, consumer recovered/processed totals and processing time |
| `GET /health` | Liveness only |
| `GET /ready` | Readiness: PostgreSQL and Redis checks, 503 when a dependency is down |

Errors use one JSON shape: `{"error": {"code", "message", "correlation_id"}}`.
Every response carries `X-Correlation-ID` (echoed if sent); logs are
structured JSON with correlation, event and broker message ids.

## Run it

Full stack (PostgreSQL + Redis + migrations + API + relay worker +
consumer worker), so the whole flow API -> outbox -> relay -> Redis
Stream -> consumer -> projection runs end to end. Migrations are an
independent deployment step: the `migrate` service runs
`alembic upgrade head` to completion before the API and workers start;
none of them creates schema at startup. The consumer worker
(`python -m app.consumer_worker`) ensures its consumer group, then
loops XAUTOCLAIM recovery + XREADGROUP with error backoff;
SIGTERM/SIGINT finish the current batch before exiting. Give each
replica a unique `CONSUMER_NAME` when scaling.

```bash
docker compose up --build
curl -X POST localhost:8000/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-order-1' \
  -d '{"customer_reference": "demo-1", "amount_cents": 12990}'
curl localhost:8000/metrics
docker compose logs consumer
docker compose exec redis redis-cli XRANGE orders.events - +
```

Without Docker (SQLite demo):

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
DATABASE_URL=sqlite:///./outbox.db alembic upgrade head
DATABASE_URL=sqlite:///./outbox.db python -m scripts.seed_demo
DATABASE_URL=sqlite:///./outbox.db uvicorn app.main:app --reload
```

> Note: `app.main` wires the Redis publisher, so `/relay/run-once` needs a
> reachable Redis; the seed script uses the in-memory publisher instead
> (and `create_all` as an explicit demo convenience only).

## Indexes

The claim query filters claimable rows (`pending` and due, or `processing`
with an expired lease), excludes aggregates blocked by an earlier
unpublished sequence, and orders by creation time. Indexes kept/added,
with reasoning rather than a fabricated benchmark:

- `ix_outbox_claim (status, next_attempt_at, aggregate_id, sequence)` —
  original composite, kept.
- `ix_outbox_claimable (next_attempt_at, claim_expires_at, created_at)`
  partial on `status IN ('PENDING', 'PROCESSING')` — only rows a relay
  can still claim stay in the index as published history grows.
- `ix_outbox_published_at (published_at)` partial on published rows —
  backs publish-rate/latency metrics.
- No separate aggregate index: the unique constraint on
  `(aggregate_type, aggregate_id, sequence)` already indexes that prefix,
  which is what the blocked-aggregate check uses.

No `EXPLAIN ANALYZE` numbers are claimed: there is no production-sized
dataset here, and inventing one would prove nothing. Validate against
real volume before adding more indexes; each one taxes writes.

## Implemented / tested / planned

| Area | State |
| --- | --- |
| Atomic order + event, idempotency key | Implemented, tested incl. concurrent same-key |
| Lease claiming, publish outside transaction | Implemented, tested incl. crash windows |
| Consumer worker process + Compose service | Implemented, loop/shutdown/backoff tested with fakes; full stack runnable via Compose, not deployed anywhere |
| PEL recovery via XAUTOCLAIM | Implemented, tested against a PEL-faithful fake; real-Redis test gated by `TEST_REDIS_URL` runs in CI |
| Jittered backoff, dead-letter | Implemented, bounds tested |
| Per-aggregate consumer serialization | Implemented (advisory lock on PostgreSQL, in-process on SQLite), concurrent test |
| Metrics, readiness, cursor pagination | Implemented, tested |
| Alembic migrations | Implemented, upgrade/downgrade/upgrade cycle tested on SQLite; PostgreSQL cycle runs via CI integration services |
| Log-based CDC instead of polling | Planned only — lower latency, higher ops cost |
| Auth, payload schema registry/versioning | Not implemented — deployment concerns outside this demo |
| Dead-letter replay UI | Not implemented — replay is manual |

## Tests

```bash
python -m pytest -q -m "not postgres and not redis"   # SQLite suite
ruff check app tests scripts migrations
ruff format --check app tests scripts migrations
```

Covered: order+event atomicity, PEL recovery (dead consumer, crash after
commit before XACK, min-idle protection, empty XAUTOCLAIM page does not
end the sweep), lease claim/expiry/recovery,
crash between publish and finalize, concurrent relays and consumers,
jitter bounds, idempotency replay/conflict/concurrency, cursor
pagination and filters, readiness 503, expanded metrics (SQL
aggregates), config
validation, consumer worker loop/shutdown/error-backoff, Compose
consumer service wiring, Alembic cycle on SQLite and PostgreSQL,
README Mermaid syntax guard.

PostgreSQL and Redis integration tests are gated by `TEST_DATABASE_URL`
and `TEST_REDIS_URL` and run in CI with real services; they are skipped
locally without them. CI also lints, format-checks, and builds the
Docker image. Nothing is deployed anywhere and there is no cloud cost.

## Configuration

See `.env.example`: `DATABASE_URL`, `REDIS_URL`, `OUTBOX_STREAM`,
`RELAY_POLL_INTERVAL_SECONDS`, `RELAY_BATCH_SIZE`, `RELAY_MAX_ATTEMPTS`,
`RELAY_BACKOFF_BASE_SECONDS`, `RELAY_BACKOFF_CAP_SECONDS`,
`RELAY_LEASE_SECONDS`, `CONSUMER_GROUP`, `CONSUMER_NAME`,
`CONSUMER_POLL_INTERVAL_SECONDS`, `CONSUMER_BATCH_SIZE`,
`CONSUMER_MIN_IDLE_MS`, `CONSUMER_RECLAIM_BATCH`. Invalid values fail at
startup with a clear message.

## Limitations / honest scope

- Polling relay: delivery latency is bounded by the poll interval.
- The consumer example maintains one read-model projection; real
  consumers would each own their dedupe table in their own database.
- All data is fictional. No cloud deployment, no paid services.
