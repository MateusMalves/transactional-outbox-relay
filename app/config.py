import os
from dataclasses import dataclass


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

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            redis_url=os.getenv("REDIS_URL", cls.redis_url),
            stream=os.getenv("OUTBOX_STREAM", cls.stream),
            poll_interval_seconds=float(
                os.getenv("RELAY_POLL_INTERVAL_SECONDS", "1.0")
            ),
            batch_size=int(os.getenv("RELAY_BATCH_SIZE", "50")),
            max_attempts=int(os.getenv("RELAY_MAX_ATTEMPTS", "5")),
            backoff_base_seconds=float(os.getenv("RELAY_BACKOFF_BASE_SECONDS", "1.0")),
            backoff_cap_seconds=float(os.getenv("RELAY_BACKOFF_CAP_SECONDS", "60.0")),
        )
