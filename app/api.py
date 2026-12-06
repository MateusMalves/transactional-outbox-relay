import logging
from datetime import UTC, datetime

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import services
from app.logging_config import correlation_id_var, new_correlation_id
from app.models import Order, OrderStatus, OutboxEvent, OutboxStatus
from app.schemas import OrderCreate, OrderOut, OutboxEventOut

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


def create_app(session_factory, relay=None) -> FastAPI:
    app = FastAPI(title="Transactional Outbox Relay", version="0.1.0")
    app.state.sessions = session_factory
    app.state.relay = relay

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
        return {"status": "ok"}

    @app.post("/orders", status_code=201, response_model=OrderOut)
    def create_order(payload: OrderCreate, db: Session = Depends(get_db)):
        order = services.create_order(
            db,
            customer_reference=payload.customer_reference,
            amount_cents=payload.amount_cents,
            currency=payload.currency,
        )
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

    @app.get("/outbox/events", response_model=list[OutboxEventOut])
    def list_events(
        status: OutboxStatus | None = None,
        limit: int = Query(default=50, ge=1, le=200),
        db: Session = Depends(get_db),
    ):
        stmt = select(OutboxEvent).order_by(
            OutboxEvent.created_at, OutboxEvent.aggregate_id, OutboxEvent.sequence
        )
        if status is not None:
            stmt = stmt.where(OutboxEvent.status == status)
        events = db.scalars(stmt.limit(limit)).all()
        return [
            OutboxEventOut(
                id=e.id,
                aggregate_id=e.aggregate_id,
                sequence=e.sequence,
                event_type=e.event_type,
                status=e.status.value,
                attempts=e.attempts,
                last_error=e.last_error,
                created_at=e.created_at,
                published_at=e.published_at,
            )
            for e in events
        ]

    @app.post("/relay/run-once")
    def run_relay_once():
        """Demo/ops trigger; in production the worker loop does this."""
        if app.state.relay is None:
            return _error(503, "relay_unavailable", "relay not configured")
        stats = app.state.relay.poll_once()
        return {
            "published": stats.published,
            "failed": stats.failed,
            "dead": stats.dead,
        }

    @app.get("/metrics")
    def metrics(db: Session = Depends(get_db)):
        rows = db.execute(
            select(OutboxEvent.status, func.count()).group_by(OutboxEvent.status)
        ).all()
        counts = {status.value: count for status, count in rows}
        oldest_pending = db.scalar(
            select(func.min(OutboxEvent.created_at)).where(
                OutboxEvent.status == OutboxStatus.PENDING
            )
        )
        age = None
        if oldest_pending is not None:
            if oldest_pending.tzinfo is None:  # SQLite drops tzinfo
                oldest_pending = oldest_pending.replace(tzinfo=UTC)
            age = max(0.0, (datetime.now(UTC) - oldest_pending).total_seconds())
        return {
            "outbox_events": {
                "pending": counts.get("pending", 0),
                "published": counts.get("published", 0),
                "dead": counts.get("dead", 0),
            },
            "oldest_pending_age_seconds": age,
            "orders": db.scalar(select(func.count()).select_from(Order)) or 0,
        }

    return app
