import signal
import threading
from pathlib import Path

import pytest
import yaml

from app.config import Settings
from app.consumer_worker import build_consumer, install_signal_handlers, run_loop
from tests.fake_redis import FakeRedis


class StubConsumer:
    """Scripted poll results: ints are processed counts, exceptions raise."""

    def __init__(self, script, stop_event=None, stop_after=None):
        self.script = list(script)
        self.stop_event = stop_event
        self.stop_after = stop_after
        self.ensure_calls = 0
        self.poll_calls = 0
        self.recovered_total = 0

    def ensure_group(self):
        self.ensure_calls += 1

    def poll_once(self, count=50, block_ms=1000):
        self.poll_calls += 1
        result = self.script.pop(0) if self.script else 0
        if self.stop_after is not None and self.poll_calls >= self.stop_after:
            self.stop_event.set()
        if isinstance(result, Exception):
            raise result
        return result


def test_run_loop_processes_then_sleeps_when_idle():
    consumer = StubConsumer([3, 0, 0])
    sleeps = []
    total = run_loop(
        consumer,
        poll_interval_seconds=0.25,
        sleep=sleeps.append,
        max_iterations=3,
    )
    assert total == 3
    assert consumer.ensure_calls == 1  # group ensured once, not per poll
    # Backlog (3 processed) repolls immediately; idle polls sleep.
    assert sleeps == [0.25]


def test_run_loop_error_backoff_grows_caps_and_resets():
    consumer = StubConsumer(
        [
            ConnectionError("redis down"),
            ConnectionError("still down"),
            ConnectionError("still down"),
            2,
            ConnectionError("blip"),
            0,
        ]
    )
    sleeps = []
    total = run_loop(
        consumer,
        poll_interval_seconds=0.25,
        error_backoff_base_seconds=1.0,
        error_backoff_cap_seconds=3.0,
        sleep=sleeps.append,
        max_iterations=6,
    )
    assert total == 2
    # 1, 2, capped 3; success resets, so the next failure waits 1 again;
    # final idle poll is the last iteration, so no trailing sleep.
    assert sleeps == [1.0, 2.0, 3.0, 1.0]


def test_run_loop_retries_group_creation_after_startup_failure():
    class FlakyGroup(StubConsumer):
        def ensure_group(self):
            self.ensure_calls += 1
            if self.ensure_calls == 1:
                raise ConnectionError("redis not up yet")

    consumer = FlakyGroup([1])
    total = run_loop(
        consumer,
        poll_interval_seconds=0.1,
        error_backoff_base_seconds=0.5,
        sleep=lambda _s: None,
        max_iterations=2,
    )
    assert total == 1
    assert consumer.ensure_calls == 2


def test_run_loop_stops_after_current_batch_on_stop_event():
    stop = threading.Event()
    consumer = StubConsumer([5, 5, 5], stop_event=stop, stop_after=2)
    total = run_loop(
        consumer,
        poll_interval_seconds=0.1,
        stop_event=stop,
        sleep=lambda _s: None,
    )
    # Second batch finishes fully, third never starts.
    assert total == 10
    assert consumer.poll_calls == 2


def test_signal_handlers_set_stop_event(monkeypatch):
    handlers = {}
    monkeypatch.setattr(
        signal, "signal", lambda sig, handler: handlers.__setitem__(sig, handler)
    )
    stop = threading.Event()
    install_signal_handlers(stop)
    assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
    handlers[signal.SIGTERM](signal.SIGTERM, None)
    assert stop.is_set()


def test_build_consumer_wiring_smoke(sessions):
    settings = Settings(consumer_name="wired-1", consumer_min_idle_ms=1234)
    consumer = build_consumer(settings, client=FakeRedis(), sessions=sessions)
    total = run_loop(
        consumer,
        poll_interval_seconds=0.1,
        batch_size=settings.consumer_batch_size,
        sleep=lambda _s: None,
        max_iterations=1,
    )
    assert total == 0  # empty stream, group created, no crash


def test_compose_has_consumer_service_wired_like_relay():
    compose = yaml.safe_load(Path("docker-compose.yml").read_text())
    services = compose["services"]
    assert {"postgres", "redis", "migrate", "api", "worker", "consumer"} <= set(
        services
    )
    consumer = services["consumer"]
    assert consumer["command"] == ["python", "-m", "app.consumer_worker"]
    assert consumer["build"] == services["worker"]["build"]
    assert (
        consumer["environment"]["DATABASE_URL"]
        == services["worker"]["environment"]["DATABASE_URL"]
    )
    assert (
        consumer["environment"]["REDIS_URL"]
        == services["worker"]["environment"]["REDIS_URL"]
    )
    assert consumer["depends_on"] == services["worker"]["depends_on"]
    # Every service that talks to PostgreSQL must use its password.
    pg_password = services["postgres"]["environment"]["POSTGRES_PASSWORD"]
    for name in ("migrate", "api", "worker", "consumer"):
        assert pg_password in services[name]["environment"]["DATABASE_URL"], name


@pytest.mark.parametrize(
    "kwargs",
    [{"consumer_poll_interval_seconds": 0}, {"consumer_batch_size": 0}],
)
def test_consumer_settings_validation(kwargs):
    with pytest.raises(ValueError, match="invalid settings"):
        Settings(**kwargs)
