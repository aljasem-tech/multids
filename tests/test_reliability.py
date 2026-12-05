import asyncio

import pytest

from multids.errors import ConnectorConnectionError, ConnectorDependencyError
from multids.reliability import (
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
    Counter,
    DeadLetterQueue,
    Gauge,
    HealthStatus,
    MetricsCollector,
    RetryConfig,
    ShutdownCoordinator,
    TokenBucketRateLimiter,
    check_connector_health,
    circuit_breaker_sync_call,
    metrics,
    retry_async,
)


@pytest.mark.asyncio
async def test_circuit_breaker_closes_on_success():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=2, recovery_timeout=0.01))

    async def ok():
        return 1

    assert await breaker.call(ok) == 1
    assert breaker.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_circuit_breaker_opens_after_threshold_failures():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=2, recovery_timeout=60.0))

    async def fail():
        raise ConnectorConnectionError("boom")

    for _ in range(2):
        with pytest.raises(ConnectorConnectionError):
            await breaker.call(fail)

    assert breaker.state == CircuitState.OPEN
    assert breaker.failure_count == 2

    # while open, calls are rejected immediately without invoking operation
    called = False

    async def probe():
        nonlocal called
        called = True
        return 1

    with pytest.raises(ConnectorConnectionError, match="is open"):
        await breaker.call(probe)
    assert not called


@pytest.mark.asyncio
async def test_circuit_breaker_half_open_recovers_on_success():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=1, recovery_timeout=0.01))

    async def fail():
        raise ConnectorConnectionError("boom")

    with pytest.raises(ConnectorConnectionError):
        await breaker.call(fail)
    assert breaker.state == CircuitState.OPEN

    # wait for recovery timeout
    import asyncio as _asyncio

    await _asyncio.sleep(0.02)

    async def ok():
        return 1

    assert await breaker.call(ok) == 1
    assert breaker.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_circuit_breaker_half_open_reopens_on_failure():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=1, recovery_timeout=0.01))

    async def fail():
        raise ConnectorConnectionError("boom")

    with pytest.raises(ConnectorConnectionError):
        await breaker.call(fail)
    assert breaker.state == CircuitState.OPEN

    import asyncio as _asyncio

    await _asyncio.sleep(0.02)

    with pytest.raises(ConnectorConnectionError):
        await breaker.call(fail)
    assert breaker.state == CircuitState.OPEN


@pytest.mark.asyncio
async def test_circuit_breaker_unexpected_exception_does_not_open():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=1, recovery_timeout=60.0))

    async def unexpected():
        raise ValueError("not a connection error")

    with pytest.raises(ValueError):
        await breaker.call(unexpected)
    assert breaker.state == CircuitState.CLOSED


def test_circuit_breaker_sync_call():
    breaker = CircuitBreaker("test", CircuitBreakerConfig(failure_threshold=2, recovery_timeout=60.0))

    calls = {"n": 0}

    def op():
        calls["n"] += 1
        if calls["n"] < 2:
            raise ConnectorConnectionError("boom")
        return 42

    with pytest.raises(ConnectorConnectionError):
        circuit_breaker_sync_call(op, breaker=breaker)
    assert circuit_breaker_sync_call(op, breaker=breaker) == 42
    assert calls["n"] == 2


def test_dlq_add_and_list():
    dlq = DeadLetterQueue()

    import asyncio as _asyncio

    _asyncio.run(
        dlq.add("s3", "write", {"key": "k"}, ConnectorConnectionError("boom"))
    )
    entries = _asyncio.run(dlq.list())
    assert len(entries) == 1
    assert entries[0].backend == "s3"
    assert entries[0].operation == "write"
    assert entries[0].payload == {"key": "k"}
    assert entries[0].error == "boom"


def test_dlq_replay_success():
    dlq = DeadLetterQueue()

    import asyncio as _asyncio

    _asyncio.run(dlq.add("s3", "write", {"key": "k"}, ConnectorConnectionError("boom")))

    replayed = {"n": 0}

    async def handler(entry):
        replayed["n"] += 1
        return None

    count = _asyncio.run(dlq.replay(handler))
    assert count == 1
    assert replayed["n"] == 1
    assert len(dlq) == 0


def test_dlq_replay_failure_keeps_entry():
    dlq = DeadLetterQueue()

    import asyncio as _asyncio

    _asyncio.run(dlq.add("s3", "write", {"key": "k"}, ConnectorConnectionError("boom")))

    async def always_fail(entry):
        raise ConnectorConnectionError("still broken")

    count = _asyncio.run(dlq.replay(always_fail, max_retries=2))
    assert count == 0
    assert len(dlq) == 1


def test_dlq_filters_by_backend():
    dlq = DeadLetterQueue()

    import asyncio as _asyncio

    _asyncio.run(dlq.add("s3", "write", {"key": "a"}, ConnectorConnectionError("e1")))
    _asyncio.run(dlq.add("pg", "write", {"key": "b"}, ConnectorConnectionError("e2")))

    s3_entries = _asyncio.run(dlq.list(backend="s3"))
    assert len(s3_entries) == 1
    assert s3_entries[0].backend == "s3"


def test_token_bucket_rate_limiter_acquire():
    import asyncio as _asyncio

    limiter = TokenBucketRateLimiter(rate=100.0, capacity=1.0)

    async def run():
        start = _asyncio.get_event_loop().time()
        await limiter.acquire()
        await limiter.acquire()  # second token needs ~0.01s at 100/s
        elapsed = _asyncio.get_event_loop().time() - start
        return elapsed

    elapsed = _asyncio.run(run())
    assert elapsed >= 0.005


def test_token_bucket_invalid_rate():
    with pytest.raises(ValueError):
        TokenBucketRateLimiter(rate=0.0)


def test_health_status_dataclass():
    hs = HealthStatus(backend="pg", healthy=True, latency_seconds=0.1, details={"pool": {}})
    assert hs.backend == "pg"
    assert hs.healthy is True
    assert hs.latency_seconds == 0.1
    assert hs.error is None


@pytest.mark.asyncio
async def test_check_connector_health_captures_error():
    class FailingConnector:
        _BACKEND = "test"

        def ping(self):
            raise ConnectorConnectionError("down")

    hs = await check_connector_health(FailingConnector(), timeout=1.0)
    assert hs.healthy is False
    assert hs.backend == "test"
    assert hs.error == "ConnectorConnectionError"


@pytest.mark.asyncio
async def test_check_connector_health_async_ping():
    class AsyncConnector:
        _BACKEND = "async"

        async def ping(self):
            return True

    hs = await check_connector_health(AsyncConnector(), timeout=1.0)
    assert hs.healthy is True
    assert hs.latency_seconds is not None
    assert hs.latency_seconds >= 0


def test_metrics_counter_and_gauge():
    mc = MetricsCollector()

    import asyncio as _asyncio

    async def run():
        await mc.inc_counter("ops_total", amount=3, labels={"backend": "pg"})
        await mc.set_gauge("pool_size", 5.0, labels={"backend": "pg"})
        assert await mc.get_counter("ops_total", {"backend": "pg"}) == 3
        assert await mc.get_gauge("pool_size", {"backend": "pg"}) == 5.0
        assert await mc.get_counter("missing") == 0
        assert await mc.get_gauge("missing") == 0.0

    _asyncio.run(run())
    text = mc.prometheus_text()
    assert 'ops_total{backend="pg"} 3' in text
    assert 'pool_size{backend="pg"} 5.0' in text


def test_metrics_dataclasses():
    c = Counter(name="x", value=1, labels=(("k", "v"),))
    assert c.inc(2).value == 3
    g = Gauge(name="y", value=1.0)
    assert g.set(2.5).value == 2.5


def test_global_metrics_and_circuit_breaker():
    cb = metrics  # smoke test global instances
    assert isinstance(cb, MetricsCollector)
    from multids.reliability import get_circuit_breaker

    b1 = get_circuit_breaker("pg")
    b2 = get_circuit_breaker("pg")
    assert b1 is b2  # same backend returns same breaker
    assert b1.name == "pg"


@pytest.mark.asyncio
async def test_retry_async_retries_transient_errors_without_waiting(monkeypatch):
    attempts = 0

    async def operation():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectorConnectionError("temporary failure")
        return "ok"

    async def no_sleep(delay):
        assert delay >= 0

    monkeypatch.setattr("multids.reliability.asyncio.sleep", no_sleep)
    result = await retry_async(operation, config=RetryConfig(max_retries=2, backoff_factor=0.1), operation_name="test")

    assert result == "ok"
    assert attempts == 3


@pytest.mark.asyncio
async def test_correlation_id_context_manager():
    from multids.reliability import CorrelationID, get_correlation_id, reset_correlation_id, set_correlation_id

    assert get_correlation_id() is None

    token = set_correlation_id("req-1")
    try:
        assert get_correlation_id() == "req-1"
    finally:
        reset_correlation_id(token)

    assert get_correlation_id() is None

    async with CorrelationID("req-2"):
        assert get_correlation_id() == "req-2"

    assert get_correlation_id() is None

    with CorrelationID("req-3"):
        assert get_correlation_id() == "req-3"

    assert get_correlation_id() is None


@pytest.mark.asyncio
async def test_shutdown_coordinator_blocks_new_operations():
    coord = ShutdownCoordinator()

    async def op():
        await coord.begin_operation()
        try:
            await asyncio.sleep(0.01)
        finally:
            await coord.end_operation()

    await op()
    assert coord.in_flight == 0

    coord.request_shutdown()
    assert coord.is_shutting_down

    with pytest.raises(ConnectorConnectionError, match="shutting down"):
        await coord.begin_operation()


@pytest.mark.asyncio
async def test_shutdown_coordinator_waits_for_drain():
    coord = ShutdownCoordinator()

    async def slow_op():
        await coord.begin_operation()
        try:
            await asyncio.sleep(0.05)
        finally:
            await coord.end_operation()

    task = asyncio.create_task(slow_op())
    await asyncio.sleep(0.01)  # let it start

    assert not coord._drained.is_set()
    drained = await coord.wait_for_drain(timeout=5.0)
    assert drained
    await task
    assert coord.in_flight == 0


@pytest.mark.asyncio
async def test_opensearch_dependency_error_is_not_retried():
    from multids.connectors.opensearch import OpenSearchConnector

    connector = OpenSearchConnector("http://localhost:9200")
    connector._client = None
    with pytest.raises(ConnectorDependencyError):
        await connector._request("GET", "/")
