import os
from dataclasses import dataclass


def _env_number(name: str, default: str, cast):
    raw = os.getenv(name, default)
    try:
        return cast(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///./outbox.db"
    redis_url: str = "redis://localhost:6379/0"
    stream: str = "orders.events"
    poll_interval_seconds: float = 1.0
    batch_size: int = 50
    max_attempts: int = 5
    backoff_base_seconds: float = 1.0
    backoff_cap_seconds: float = 60.0
    relay_lease_seconds: float = 30.0
    consumer_group: str = "order-projection"
    consumer_name: str = "consumer-1"
    consumer_poll_interval_seconds: float = 1.0
    consumer_batch_size: int = 50
    consumer_min_idle_ms: int = 60_000
    consumer_reclaim_batch: int = 50

    def __post_init__(self) -> None:
        problems: list[str] = []
        if not self.database_url.strip():
            problems.append("database_url must not be empty")
        if not self.redis_url.strip():
            problems.append("redis_url must not be empty")
        if not self.stream.strip():
            problems.append("stream must not be empty")
        if self.batch_size <= 0:
            problems.append("batch_size must be > 0")
        if self.max_attempts <= 0:
            problems.append("max_attempts must be > 0")
        if self.poll_interval_seconds <= 0:
            problems.append("poll_interval_seconds must be > 0")
        if self.backoff_base_seconds <= 0:
            problems.append("backoff_base_seconds must be > 0")
        if self.backoff_cap_seconds < self.backoff_base_seconds:
            problems.append("backoff_cap_seconds must be >= backoff_base_seconds")
        if self.relay_lease_seconds <= 0:
            problems.append("relay_lease_seconds must be > 0")
        if self.consumer_poll_interval_seconds <= 0:
            problems.append("consumer_poll_interval_seconds must be > 0")
        if self.consumer_batch_size <= 0:
            problems.append("consumer_batch_size must be > 0")
        if self.consumer_min_idle_ms < 0:
            problems.append("consumer_min_idle_ms must be >= 0")
        if self.consumer_reclaim_batch <= 0:
            problems.append("consumer_reclaim_batch must be > 0")
        if not self.consumer_group.strip():
            problems.append("consumer_group must not be empty")
        if not self.consumer_name.strip():
            problems.append("consumer_name must not be empty")
        if problems:
            raise ValueError("invalid settings: " + "; ".join(problems))

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            redis_url=os.getenv("REDIS_URL", cls.redis_url),
            stream=os.getenv("OUTBOX_STREAM", cls.stream),
            poll_interval_seconds=_env_number(
                "RELAY_POLL_INTERVAL_SECONDS", "1.0", float
            ),
            batch_size=_env_number("RELAY_BATCH_SIZE", "50", int),
            max_attempts=_env_number("RELAY_MAX_ATTEMPTS", "5", int),
            backoff_base_seconds=_env_number(
                "RELAY_BACKOFF_BASE_SECONDS", "1.0", float
            ),
            backoff_cap_seconds=_env_number("RELAY_BACKOFF_CAP_SECONDS", "60.0", float),
            relay_lease_seconds=_env_number("RELAY_LEASE_SECONDS", "30.0", float),
            consumer_group=os.getenv("CONSUMER_GROUP", cls.consumer_group),
            consumer_name=os.getenv("CONSUMER_NAME", cls.consumer_name),
            consumer_poll_interval_seconds=_env_number(
                "CONSUMER_POLL_INTERVAL_SECONDS", "1.0", float
            ),
            consumer_batch_size=_env_number("CONSUMER_BATCH_SIZE", "50", int),
            consumer_min_idle_ms=_env_number("CONSUMER_MIN_IDLE_MS", "60000", int),
            consumer_reclaim_batch=_env_number("CONSUMER_RECLAIM_BATCH", "50", int),
        )
