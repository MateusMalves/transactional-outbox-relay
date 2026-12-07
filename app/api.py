import base64
import json
import logging
from datetime import UTC, datetime, timedelta

from fastapi import Depends, FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.orm import Session
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import services
from app.logging_config import correlation_id_var, new_correlation_id
from app.models import Order, OrderStatus, OutboxEvent, OutboxStatus, ProcessedEvent
from app.schemas import OrderCreate, OrderOut, OutboxEventOut, OutboxEventPage

logger = logging.getLogger("outbox.api")


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "error": {
                "code": code,
                "message": message,
                "correlation_id": correlation_id_var.get(),
            }
        },
    )


def _aware(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:  # SQLite drops tzinfo
        return value.replace(tzinfo=UTC)
    return value


def _encode_cursor(event: OutboxEvent) -> str:
    raw = json.dumps([_aware(event.created_at).isoformat(), event.id]).encode()
    return base64.urlsafe_b64encode(raw).decode()


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        created_raw, event_id = json.loads(base64.urlsafe_b64decode(cursor.encode()))
        created = datetime.fromisoformat(created_raw)
        if created.tzinfo is None or not isinstance(event_id, str) or not event_id:
            raise ValueError
        return created, event_id
    except Exception as exc:
        raise ValueError("invalid cursor") from exc


def create_app(
    session_factory, relay=None, consumer=None, redis_client=None
) -> FastAPI:
    app = FastAPI(title="Transactional Outbox Relay", version="0.1.0")
    app.state.sessions = session_factory
    app.state.relay = relay
    app.state.consumer = consumer
    app.state.redis_client = redis_client

    @app.middleware("http")
    async def correlation(request: Request, call_next):
        cid = request.headers.get("X-Correlation-ID") or new_correlation_id()
        token = correlation_id_var.set(cid)
        try:
            response = await call_next(request)
        finally:
            correlation_id_var.reset(token)
        response.headers["X-Correlation-ID"] = cid
        return response

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request, exc: StarletteHTTPException):
        return _error(exc.status_code, "http_error", str(exc.detail))

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request, exc: RequestValidationError):
        return _error(422, "validation_error", str(exc.errors()[0]["msg"]))

    def get_db():
        db = session_factory()
        try:
            yield db
        finally:
            db.close()

    def order_out(order: Order) -> OrderOut:
        return OrderOut(
            id=order.id,
            customer_reference=order.customer_reference,
            amount_cents=order.amount_cents,
            currency=order.currency,
            status=order.status.value,
            version=order.version,
            created_at=order.created_at,
        )

    @app.get("/health")
    def health():
        """Liveness only: the process is up. Dependencies are /ready."""
        return {"status": "ok"}

    @app.get("/ready")
    def ready(db: Session = Depends(get_db)):
        checks = {"database": "ok", "redis": "not_configured"}
        ok = True
        try:
            db.execute(text("SELECT 1"))
        except Exception:
            checks["database"] = "unavailable"
            ok = False
        publisher = getattr(relay, "_publisher", None)
        ping = None
        if redis_client is not None:
            ping = redis_client.ping
        elif publisher is not None and hasattr(publisher, "ping"):
            ping = publisher.ping
        if ping is not None:
            try:
                checks["redis"] = "ok" if ping() else "unavailable"
            except Exception:
                checks["redis"] = "unavailable"
            ok = ok and checks["redis"] == "ok"
        return JSONResponse(
            status_code=200 if ok else 503,
            content={"status": "ready" if ok else "not_ready", "checks": checks},
        )

    @app.post("/orders", status_code=201, response_model=OrderOut)
    def create_order(
        payload: OrderCreate,
        response: Response,
        db: Session = Depends(get_db),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        if idempotency_key is not None and not (1 <= len(idempotency_key) <= 200):
            return _error(422, "validation_error", "Idempotency-Key length 1..200")
        try:
            order, replayed = services.create_order(
                db,
                customer_reference=payload.customer_reference,
                amount_cents=payload.amount_cents,
                currency=payload.currency,
                idempotency_key=idempotency_key,
            )
        except services.IdempotencyConflict:
            return _error(
                409,
                "idempotency_conflict",
                "Idempotency-Key already used with a different payload",
            )
        response.headers["Idempotency-Replayed"] = "true" if replayed else "false"
        return order_out(order)

    @app.get("/orders/{order_id}", response_model=OrderOut)
    def get_order(order_id: str, db: Session = Depends(get_db)):
        order = db.get(Order, order_id)
        if order is None:
            return _error(404, "order_not_found", "order not found")
        return order_out(order)

    def _transition(order_id: str, target: OrderStatus, db: Session):
        try:
            order = services.transition_order(db, order_id, target)
        except services.OrderNotFound:
            return _error(404, "order_not_found", "order not found")
        except services.InvalidTransition as exc:
            return _error(409, "invalid_transition", str(exc))
        return order_out(order)

    @app.post("/orders/{order_id}/confirm", response_model=OrderOut)
    def confirm_order(order_id: str, db: Session = Depends(get_db)):
        return _transition(order_id, OrderStatus.CONFIRMED, db)

    @app.post("/orders/{order_id}/cancel", response_model=OrderOut)
    def cancel_order(order_id: str, db: Session = Depends(get_db)):
        return _transition(order_id, OrderStatus.CANCELLED, db)

    @app.get("/outbox/events", response_model=OutboxEventPage)
    def list_events(
        status: OutboxStatus | None = None,
        aggregate_id: str | None = None,
        event_type: str | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
        cursor: str | None = None,
        limit: int = Query(default=50, ge=1, le=200),
        db: Session = Depends(get_db),
    ):
        """Cursor pagination over stable (created_at, id) order, no OFFSET."""
        stmt = select(OutboxEvent).order_by(OutboxEvent.created_at, OutboxEvent.id)
        if status is not None:
            stmt = stmt.where(OutboxEvent.status == status)
        if aggregate_id is not None:
            stmt = stmt.where(OutboxEvent.aggregate_id == aggregate_id)
        if event_type is not None:
            stmt = stmt.where(OutboxEvent.event_type == event_type)
        if created_from is not None:
            stmt = stmt.where(OutboxEvent.created_at >= created_from)
        if created_to is not None:
            stmt = stmt.where(OutboxEvent.created_at <= created_to)
        if cursor is not None:
            try:
                cursor_created, cursor_id = _decode_cursor(cursor)
            except ValueError:
                return _error(422, "invalid_cursor", "cursor is malformed")
            stmt = stmt.where(
                or_(
                    OutboxEvent.created_at > cursor_created,
                    and_(
                        OutboxEvent.created_at == cursor_created,
                        OutboxEvent.id > cursor_id,
                    ),
                )
            )
        events = db.scalars(stmt.limit(limit + 1)).all()
        page = events[:limit]
        return OutboxEventPage(
            items=[
                OutboxEventOut(
                    id=e.id,
                    aggregate_type=e.aggregate_type,
                    aggregate_id=e.aggregate_id,
                    sequence=e.sequence,
                    event_type=e.event_type,
                    status=e.status.value,
                    attempts=e.attempts,
                    last_error=e.last_error,
                    created_at=e.created_at,
                    published_at=e.published_at,
                    broker_message_id=e.broker_message_id,
                    correlation_id=e.correlation_id,
                )
                for e in page
            ],
            next_cursor=_encode_cursor(page[-1]) if len(events) > limit else None,
        )

    @app.post("/relay/run-once")
    def run_relay_once():
        if app.state.relay is None:
            return _error(503, "relay_unavailable", "relay not configured")
        stats = app.state.relay.poll_once()
        return {
            "published": stats.published,
            "failed": stats.failed,
            "dead": stats.dead,
            "recovered_leases": stats.recovered_leases,
        }

    @app.get("/metrics")
    def metrics(db: Session = Depends(get_db)):
        now = datetime.now(UTC)
        rows = db.execute(
            select(OutboxEvent.status, func.count()).group_by(OutboxEvent.status)
        ).all()
        counts = {status.value: count for status, count in rows}

        def age_of(value):
            value = _aware(value)
            return None if value is None else max(0.0, (now - value).total_seconds())

        oldest_pending = db.scalar(
            select(func.min(OutboxEvent.created_at)).where(
                OutboxEvent.status.in_([OutboxStatus.PENDING, OutboxStatus.PROCESSING])
            )
        )
        oldest_dead = db.scalar(
            select(func.min(OutboxEvent.dead_at)).where(
                OutboxEvent.status == OutboxStatus.DEAD
            )
        )
        # Aggregates in SQL: loading every published row to average in
        # Python made /metrics cost grow with the whole table history.
        # Latency is avg epoch difference; the expression is the only
        # dialect-specific part (PostgreSQL extract vs SQLite julianday).
        if db.bind is not None and db.bind.dialect.name == "postgresql":
            latency_seconds = func.extract(
                "epoch", OutboxEvent.published_at - OutboxEvent.created_at
            )
        else:
            latency_seconds = (
                func.julianday(OutboxEvent.published_at)
                - func.julianday(OutboxEvent.created_at)
            ) * 86400.0
        avg_latency = db.scalar(
            select(func.avg(latency_seconds)).where(
                OutboxEvent.status == OutboxStatus.PUBLISHED,
                OutboxEvent.published_at.is_not(None),
            )
        )
        recent = db.scalar(
            select(func.count()).where(
                OutboxEvent.status == OutboxStatus.PUBLISHED,
                OutboxEvent.published_at >= now - timedelta(seconds=60),
            )
        )
        redis_pending = None
        if consumer is not None:
            try:
                redis_pending = consumer.pending_count()
            except Exception:
                redis_pending = None
        return {
            "outbox_events": {
                "pending": counts.get("pending", 0),
                "processing": counts.get("processing", 0),
                "published": counts.get("published", 0),
                "dead": counts.get("dead", 0),
            },
            "oldest_pending_age_seconds": age_of(oldest_pending),
            "oldest_dead_age_seconds": age_of(oldest_dead),
            "publish_attempts_total": db.scalar(
                select(func.coalesce(func.sum(OutboxEvent.attempts), 0))
            )
            or 0,
            "dead_letter_total": counts.get("dead", 0),
            "avg_publish_latency_seconds": (
                float(avg_latency) if avg_latency is not None else None
            ),
            "publish_rate_last_60s_per_minute": recent or 0,
            "redis_pending_count": redis_pending,
            "consumer": {
                "recovered_total": getattr(consumer, "recovered_total", None),
                "processed_total": db.scalar(
                    select(func.count()).select_from(ProcessedEvent)
                )
                or 0,
                "avg_processing_ms": db.scalar(
                    select(func.avg(ProcessedEvent.processing_duration_ms))
                ),
                "last_processing_ms": getattr(consumer, "last_processing_ms", None),
            },
            "orders": db.scalar(select(func.count()).select_from(Order)) or 0,
        }

    return app
