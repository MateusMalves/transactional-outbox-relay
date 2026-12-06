# Transactional Outbox Relay

A working implementation of the **transactional outbox pattern**: an orders
service that writes each order and its domain event in **one database
transaction**, a relay worker that polls the outbox and publishes to
**Redis Streams**, and an idempotent consumer example that absorbs the
resulting at-least-once delivery.

Stack: Python 3.12, FastAPI, SQLAlchemy 2, PostgreSQL (Docker Compose),
Redis Streams, SQLite for fast tests, pytest, Ruff, GitHub Actions.

## Why this pattern

Writing to a database and publishing to a broker are two systems with no
shared transaction (the dual-write problem). Publish-then-commit can emit
events for orders that roll back; commit-then-publish can lose events when
the process crashes in between. The outbox removes the window: the event is
a row in the same transaction as the order, and a relay delivers it later.

## Architecture

```mermaid
flowchart LR
    client[Client] -->|POST /orders| api[FastAPI orders service]
    api -->|one transaction:<br/>order row + outbox row| pg[(PostgreSQL)]
    relay[Relay worker<br/>poll, SKIP LOCKED] -->|claim pending events| pg
    relay -->|XADD| redis[(Redis Stream<br/>orders.events)]
    consumer[Consumer group] -->|XREADGROUP| redis
    consumer -->|dedupe row + projection<br/>one transaction, then XACK| pg
```

```mermaid
sequenceDiagram
    participant API
    participant DB as PostgreSQL
    participant Relay
    participant Redis
    participant Consumer
    API->>DB: BEGIN; INSERT order; INSERT outbox event; COMMIT
    Relay->>DB: SELECT ... FOR UPDATE SKIP LOCKED (due, unblocked)
    Relay->>Redis: XADD orders.events
    Relay->>DB: mark published; COMMIT
    Consumer->>Redis: XREADGROUP
    Consumer->>DB: INSERT processed_events + projection; COMMIT
    Consumer->>Redis: XACK
```

## Guarantees — and what is NOT guaranteed

- **No lost events**: an order that commits always has its event row; the
  relay retries until published or dead-lettered.
- **At-least-once delivery**: publish-then-mark means a crash after Redis
  accepts the message but before the relay commits republishes the event.
  Duplicates are expected; the consumer dedupes on `(consumer, event_id)`
  in the same transaction as its writes.
- **Not exactly-once**: that is not achievable across a database and a
  broker without distributed transactions, and this project does not claim
  it. Idempotent consumers are the other half of the pattern.
- **Per-aggregate ordering**: events carry a gapless `sequence` per order
  (unique constraint). The relay never publishes sequence *n+1* while *n*
  is unpublished, so one order's events arrive in order. There is **no
  global ordering** across aggregates, by design.
- **Safe relay replicas**: on PostgreSQL, claiming uses
  `FOR UPDATE SKIP LOCKED`, so several workers poll concurrently without
  double-claiming or blocking each other.
- **Bounded retries**: exponential backoff with a cap; after
  `RELAY_MAX_ATTEMPTS` the event is dead-lettered (`status=dead`,
  `last_error` kept) for manual inspection/replay. A dead event blocks
  later sequences of the same aggregate (head-of-line), never other orders.

## API

| Endpoint | Description |
| --- | --- |
| `POST /orders` | Create order + `order.created` event atomically (201) |
| `GET /orders/{id}` | Fetch an order |
| `POST /orders/{id}/confirm` / `/cancel` | Transition + sequenced event (409 on invalid transition) |
| `GET /outbox/events?status=pending` | Inspect the outbox |
| `POST /relay/run-once` | Demo/ops trigger for one relay poll |
| `GET /metrics` | Outbox counts by status, oldest pending age, order count |
| `GET /health` | Liveness |

Errors use one JSON shape: `{"error": {"code", "message", "correlation_id"}}`.
Every response carries `X-Correlation-ID` (echoed if sent); logs are
structured JSON with correlation and event ids.

## Run it

Full stack (PostgreSQL + Redis + API + worker):

```bash
docker compose up --build
curl -X POST localhost:8000/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_reference": "demo-1", "amount_cents": 12990}'
curl localhost:8000/metrics
docker compose exec redis redis-cli XRANGE orders.events - +
```

Without Docker (SQLite + in-memory publisher demo):

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
DATABASE_URL=sqlite:///./outbox.db python -m scripts.seed_demo
DATABASE_URL=sqlite:///./outbox.db uvicorn app.main:app --reload
```

> Note: `app.main` wires the Redis publisher, so `/relay/run-once` needs a
> reachable Redis; the seed script uses the in-memory publisher instead.

## Tests

```bash
python -m pytest -q            # SQLite suite
ruff check app tests scripts && ruff format --check app tests scripts
```

Covered: order+event atomicity (crash at commit rolls back both), relay
publishes pending only, retry with backoff and due-time gating,
dead-lettering after max attempts, per-aggregate ordering under failure,
`SKIP LOCKED` in the compiled PostgreSQL claim query, consumer dedupe on
redelivery, stale-sequence protection, Redis publisher/consumer round-trip
against a fake client, API flow, metrics, correlation ids, error shape.

PostgreSQL integration (real concurrent `SKIP LOCKED` claiming between two
relay sessions) is gated by `TEST_DATABASE_URL` and runs in CI with a
Postgres service; it is skipped locally without one. CI also lints,
format-checks, and builds the Docker image.

## Configuration

See `.env.example`: `DATABASE_URL`, `REDIS_URL`, `OUTBOX_STREAM`,
`RELAY_POLL_INTERVAL_SECONDS`, `RELAY_BATCH_SIZE`, `RELAY_MAX_ATTEMPTS`,
`RELAY_BACKOFF_BASE_SECONDS`, `RELAY_BACKOFF_CAP_SECONDS`.

## Limitations / honest scope

- Polling relay: delivery latency is bounded by the poll interval.
  Log-based CDC (e.g. Debezium) would lower latency at higher ops cost.
- Schema is created with `create_all` for demo purposes; a production
  service would use Alembic migrations.
- No authentication on the API and no schema registry/versioning for event
  payloads — both are deployment concerns outside this pattern demo.
- Dead-letter replay is manual (inspect `status=dead`, fix, reset to
  `pending`); there is no admin UI.
- The consumer example maintains one read-model projection; real consumers
  would each own their dedupe table in their own database.
- All data is fictional. No cloud deployment, no paid services.
