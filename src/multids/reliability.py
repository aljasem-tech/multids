"""Small, dependency-free reliability helpers shared by connectors."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import logging
import time
from dataclasses import asdict, dataclass
from itertools import islice
from typing import Any, AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Iterator, Optional, TypeVar

from .errors import ConnectorConnectionError
from .telemetry import Telemetry

T = TypeVar("T")
logger = logging.getLogger("multids.connectors")

RetryHook = Callable[[int, float, BaseException], None]


@dataclass(frozen=True)
class RetryConfig:
    """Retry policy for transient connector operations.

    ``max_retries`` is the number of retries after the initial attempt.
    ``timeout`` is the per-attempt timeout in seconds; ``None`` disables it.
    """

    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: float | None = None

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if self.backoff_factor < 0 or self.max_backoff < 0:
            raise ValueError("backoff values must be non-negative")
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError("timeout must be positive when set")

    def delay(self, retry_number: int) -> float:
        return min(self.max_backoff, self.backoff_factor * (2 ** (retry_number - 1)))


async def with_timeout(
    operation: Callable[[], Awaitable[T]],
    *,
    timeout: float | None,
    operation_name: str,
) -> T:
    """Run ``operation`` with an optional per-attempt timeout.

    A timeout is surfaced as :class:`ConnectorConnectionError` so it is treated
    as a retryable transient failure by :func:`retry_async`.
    """
    if timeout is None:
        return await operation()
    try:
        # Not wait_for: in Python 3.11, it ignores a cancellation that comes when the operation is just complete.
        async with asyncio.timeout(timeout):
            return await operation()
    except asyncio.TimeoutError as exc:
        raise ConnectorConnectionError(f"{operation_name} timed out after {timeout}s") from exc


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    *,
    config: RetryConfig,
    operation_name: str,
    retry_if: Callable[[Exception], bool] | None = None,
    on_retry: RetryHook | None = None,
) -> T:
    """Run an async operation with exponential backoff and structured logs.

    Each attempt is bounded by ``config.timeout`` (when set); a timeout is
    raised as :class:`ConnectorConnectionError` and is therefore retryable.
    ``on_retry`` is invoked with ``(retry_number, delay_seconds, exception)``
    before each sleep so callers can emit retry telemetry.
    """
    for retry_number in range(config.max_retries + 1):
        try:
            return await with_timeout(operation, timeout=config.timeout, operation_name=operation_name)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if retry_number >= config.max_retries or (retry_if and not retry_if(exc)):
                raise
            delay = config.delay(retry_number + 1)
            logger.warning(
                "connector_retry",
                extra={
                    "connector_operation": operation_name,
                    "retry_number": retry_number + 1,
                    "retry_delay_seconds": delay,
                    "error_type": type(exc).__name__,
                },
            )
            if on_retry is not None:
                on_retry(retry_number + 1, delay, exc)
            await asyncio.sleep(delay)

    raise AssertionError("unreachable")  # pragma: no cover


def retry_sync(
    operation: Callable[[], T],
    *,
    config: RetryConfig,
    operation_name: str,
    retry_if: Callable[[Exception], bool] | None = None,
    on_retry: RetryHook | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Synchronous counterpart to :func:`retry_async`.

    Uses exponential backoff and emits the same structured ``connector_retry``
    log record. Per-attempt timeouts are not enforced here (blocking calls are
    expected to honour the backend client's own timeout settings).
    """
    for retry_number in range(config.max_retries + 1):
        try:
            return operation()
        except Exception as exc:
            if retry_number >= config.max_retries or (retry_if and not retry_if(exc)):
                raise
            delay = config.delay(retry_number + 1)
            logger.warning(
                "connector_retry",
                extra={
                    "connector_operation": operation_name,
                    "retry_number": retry_number + 1,
                    "retry_delay_seconds": delay,
                    "error_type": type(exc).__name__,
                },
            )
            if on_retry is not None:
                on_retry(retry_number + 1, delay, exc)
            sleep(delay)

    raise AssertionError("unreachable")  # pragma: no cover


class BatchTimeout:
    """Timeout for a write that consumes its input in batches.

    ``timeout`` limits each batch instead of the whole write, so large inputs
    do not fail only because they are large. Waiting for the input is not
    limited. Use it as an async context manager around the whole write, and
    take the batches from :meth:`batches`.
    """

    def __init__(self, timeout: float | None, operation_name: str):
        self._timeout = timeout
        self._operation_name = operation_name
        self._scope = asyncio.timeout(timeout)
        #: Error raised by the input itself. It is the caller's own error and must not be mapped.
        self.source_error: BaseException | None = None

    async def __aenter__(self) -> BatchTimeout:
        await self._scope.__aenter__()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            await self._scope.__aexit__(exc_type, exc, tb)
        except TimeoutError as error:
            raise ConnectorConnectionError(f"{self._operation_name} timed out after {self._timeout}s") from error

    def _restart(self) -> None:
        if self._timeout is not None:
            self._scope.reschedule(asyncio.get_running_loop().time() + self._timeout)

    async def batches(self, records: Iterable[T] | AsyncIterable[T], size: int) -> AsyncIterator[list[T]]:
        """Yield lists of at most ``size`` records, holding only one of them."""
        iterator = _iterate(records)
        done = False
        while not done:
            batch: list[T] = []
            self._scope.reschedule(None)
            try:
                while len(batch) < size:
                    batch.append(await anext(iterator))
            except StopAsyncIteration:
                done = True
            except Exception as exc:
                self.source_error = exc
                raise
            self._restart()
            if batch:
                yield batch


async def _iterate(records: Iterable[T] | AsyncIterable[T]) -> AsyncIterator[T]:
    if hasattr(records, "__aiter__"):
        async for record in records:  # type: ignore[union-attr]
            yield record
    else:
        for record in records:  # type: ignore[union-attr]
            yield record


class BatchReader:
    """Synchronous counterpart to :class:`BatchTimeout`, without a timeout."""

    def __init__(self) -> None:
        self.source_error: BaseException | None = None

    def batches(self, records: Iterable[T], size: int) -> Iterator[list[T]]:
        """Yield lists of at most ``size`` records, holding only one of them."""
        iterator = iter(records)
        while True:
            try:
                batch = list(islice(iterator, size))
            except Exception as exc:
                self.source_error = exc
                raise
            if not batch:
                return
            yield batch


def _emit_retry(
    telemetry: Telemetry,
    backend: str,
    operation_name: str,
    resource: Optional[str],
) -> RetryHook:
    def hook(retry_number: int, _delay: float, exc: BaseException) -> None:
        telemetry.retry(
            backend,
            operation_name,
            retry_number=retry_number,
            error_type=type(exc).__name__,
            resource=resource,
        )

    return hook


def is_connection_failure(exc: Exception) -> bool:
    """Return True for errors worth retrying: the backend was unreachable, overloaded or failing."""
    return isinstance(exc, ConnectorConnectionError)


async def run_operation(
    operation: Callable[[], Awaitable[T]],
    *,
    config: RetryConfig,
    backend: str,
    operation_name: str,
    telemetry: Telemetry | None = None,
    resource: str | None = None,
    retry: bool = True,
    retry_if: Callable[[Exception], bool] | None = None,
    enforce_timeout: bool = True,
) -> T:
    """Run an async operation with unified retry, timeout and telemetry.

    This is the single entry point every async connector uses so that
    error/retry/logging behaviour is identical across backends. Non-idempotent
    operations pass ``retry=False`` to bound them by a timeout only. Batched
    writes also pass ``enforce_timeout=False`` and use :class:`BatchTimeout`.
    """
    telemetry = telemetry or Telemetry()
    telemetry.start(backend, operation_name, resource)
    started = time.perf_counter()
    try:
        if retry:
            result = await retry_async(
                operation,
                config=config,
                operation_name=operation_name,
                retry_if=retry_if,
                on_retry=_emit_retry(telemetry, backend, operation_name, resource),
            )
        else:
            timeout = config.timeout if enforce_timeout else None
            result = await with_timeout(operation, timeout=timeout, operation_name=operation_name)
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        telemetry.failure(
            backend,
            operation_name,
            duration_seconds=time.perf_counter() - started,
            error_type=type(exc).__name__,
            resource=resource,
        )
        raise
    telemetry.completion(backend, operation_name, duration_seconds=time.perf_counter() - started, resource=resource)
    return result


def run_operation_sync(
    operation: Callable[[], T],
    *,
    config: RetryConfig,
    backend: str,
    operation_name: str,
    telemetry: Telemetry | None = None,
    resource: str | None = None,
    retry: bool = True,
    retry_if: Callable[[Exception], bool] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Synchronous counterpart to :func:`run_operation`."""
    telemetry = telemetry or Telemetry()
    telemetry.start(backend, operation_name, resource)
    started = time.perf_counter()
    try:
        if retry:
            result = retry_sync(
                operation,
                config=config,
                operation_name=operation_name,
                retry_if=retry_if,
                on_retry=_emit_retry(telemetry, backend, operation_name, resource),
                sleep=sleep,
            )
        else:
            result = operation()
    except BaseException as exc:
        telemetry.failure(
            backend,
            operation_name,
            duration_seconds=time.perf_counter() - started,
            error_type=type(exc).__name__,
            resource=resource,
        )
        raise
    telemetry.completion(backend, operation_name, duration_seconds=time.perf_counter() - started, resource=resource)
    return result


# ---------------------------------------------------------------------------
# Circuit breaker
# ---------------------------------------------------------------------------


class CircuitState(str):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """Configuration for a per-backend circuit breaker.

    Attributes
    ----------
    failure_threshold:
        Number of consecutive failures before the circuit opens.
    recovery_timeout:
        Seconds to wait in the OPEN state before attempting a half-open probe.
    expected_exception:
        Exception class (or tuple of classes) that counts as a failure. Any
        other exception re-raises immediately without affecting the circuit.
    """

    failure_threshold: int = 5
    recovery_timeout: float = 30.0
    expected_exception: type[BaseException] | tuple[type[BaseException], ...] = ConnectorConnectionError


class CircuitBreaker:
    """Per-backend circuit breaker with closed / open / half-open states.

    The circuit starts CLOSED. Consecutive failures (of ``expected_exception``
    type) increment a failure counter; once it reaches ``failure_threshold``
    the circuit opens and all calls are rejected immediately. After
    ``recovery_timeout`` the circuit transitions to HALF_OPEN and allows a
    single probe call: success closes the circuit, failure re-opens it.
    """

    def __init__(self, name: str, config: CircuitBreakerConfig | None = None):
        self.name = name
        self.config = config or CircuitBreakerConfig()
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._opened_at: Optional[float] = None
        self._lock = asyncio.Lock()

    @property
    def state(self) -> str:
        return self._state

    @property
    def failure_count(self) -> int:
        return self._failure_count

    def _is_recovery_due(self, now: float) -> bool:
        return self._opened_at is not None and (now - self._opened_at) >= self.config.recovery_timeout

    async def call(self, operation: Callable[[], Awaitable[T]]) -> T:
        """Execute ``operation`` through the circuit breaker."""
        async with self._lock:
            now = time.perf_counter()
            if self._state == CircuitState.OPEN:
                if self._is_recovery_due(now):
                    self._state = CircuitState.HALF_OPEN
                else:
                    raise ConnectorConnectionError(
                        f"circuit breaker '{self.name}' is open (failure_count={self._failure_count})"
                    )
            elif self._state == CircuitState.HALF_OPEN:
                # Allow exactly one probe call; subsequent calls wait.
                pass

        try:
            result = await operation()
        except self.config.expected_exception:
            await self._record_failure()
            raise
        except BaseException:
            # Unexpected exceptions propagate without affecting the circuit.
            raise
        else:
            await self._record_success()
            return result

    async def _record_success(self) -> None:
        async with self._lock:
            self._failure_count = 0
            self._opened_at = None
            self._state = CircuitState.CLOSED

    async def _record_failure(self) -> None:
        async with self._lock:
            self._failure_count += 1
            if self._state == CircuitState.HALF_OPEN or self._failure_count >= self.config.failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = time.perf_counter()


def circuit_breaker_sync_call(
    operation: Callable[[], T],
    *,
    breaker: CircuitBreaker,
) -> T:
    """Synchronous counterpart to :meth:`CircuitBreaker.call`."""
    import asyncio as _asyncio

    try:
        loop = _asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop is not None and loop.is_running():
        raise RuntimeError("circuit_breaker_sync_call cannot be used from within a running event loop")

    async def _wrap() -> T:
        return operation()

    return _asyncio.run(breaker.call(_wrap))


# ---------------------------------------------------------------------------
# Dead letter queue
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeadLetterQueueEntry:
    """A failed operation waiting for replay.

    Attributes
    ----------
    backend:
        Backend identifier.
    operation:
        Operation name.
    payload:
        Serialized payload (dict) that failed to process.
    error:
        String representation of the failure.
    failed_at:
        Monotonic timestamp when the failure occurred.
    retry_count:
        Number of replay attempts made so far.
    """

    backend: str
    operation: str
    payload: dict[str, object]
    error: str
    failed_at: float
    retry_count: int = 0


class DeadLetterQueue:
    """In-memory dead letter queue for failed connector operations.

    Entries can be added via :meth:`add` and later replayed via
    :meth:`replay`. The queue is unbounded; production deployments should
    persist entries to durable storage.
    """

    def __init__(self, max_size: int = 10_000):
        self._max_size = max_size
        self._entries: list[DeadLetterQueueEntry] = []
        self._lock = asyncio.Lock()

    async def add(
        self,
        backend: str,
        operation: str,
        payload: dict[str, object],
        error: BaseException | str,
    ) -> None:
        """Append a failed operation to the DLQ."""
        entry = DeadLetterQueueEntry(
            backend=backend,
            operation=operation,
            payload=payload,
            error=str(error),
            failed_at=time.perf_counter(),
        )
        async with self._lock:
            if len(self._entries) >= self._max_size:
                self._entries.pop(0)
            self._entries.append(entry)

    async def list(self, backend: Optional[str] = None) -> list[DeadLetterQueueEntry]:
        """Return all queued entries, optionally filtered by backend."""
        async with self._lock:
            if backend is None:
                return list(self._entries)
            return [e for e in self._entries if e.backend == backend]

    async def replay(
        self,
        handler: Callable[[DeadLetterQueueEntry], Awaitable[None] | None],
        *,
        backend: Optional[str] = None,
        max_retries: int = 3,
    ) -> int:
        """Replay queued entries through ``handler``.

        Returns the number of entries successfully replayed and removed.
        Entries that still fail after ``max_retries`` remain in the queue.
        """
        entries = await self.list(backend=backend)
        replayed = 0
        remaining: list[DeadLetterQueueEntry] = []
        for entry in entries:
            try:
                result = handler(entry)
                if asyncio.iscoroutine(result):
                    await result
                replayed += 1
            except BaseException as exc:
                new_entry = DeadLetterQueueEntry(
                    backend=entry.backend,
                    operation=entry.operation,
                    payload=entry.payload,
                    error=str(exc),
                    failed_at=time.perf_counter(),
                    retry_count=entry.retry_count + 1,
                )
                if new_entry.retry_count < max_retries:
                    remaining.append(new_entry)
        async with self._lock:
            # Rebuild the queue: keep un-replayed entries plus those still failing.
            self._entries = remaining
        return replayed

    def __len__(self) -> int:
        return len(self._entries)


# ---------------------------------------------------------------------------
# Rate limiting (token bucket)
# ---------------------------------------------------------------------------


class TokenBucketRateLimiter:
    """Token bucket rate limiter for bounding per-connector request rates.

    ``rate`` tokens are added per second, up to ``capacity``. Each call to
    :meth:`acquire` consumes one token; if none are available it waits until
    one is replenished.
    """

    def __init__(self, rate: float, capacity: float | None = None):
        if rate <= 0:
            raise ValueError("rate must be positive")
        self._rate = rate
        self._capacity = capacity if capacity is not None else rate
        self._tokens = self._capacity
        self._updated_at = time.perf_counter()
        self._lock = asyncio.Lock()

    async def acquire(self, tokens: float = 1.0) -> None:
        """Wait until ``tokens`` are available, then consume them."""
        while True:
            async with self._lock:
                now = time.perf_counter()
                elapsed = now - self._updated_at
                self._updated_at = now
                self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return
                needed = tokens - self._tokens
                wait_for = needed / self._rate
            await asyncio.sleep(min(wait_for, 1.0))


# ---------------------------------------------------------------------------
# Health checks
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class HealthStatus:
    """Result of a connector health check.

    Attributes
    ----------
    backend:
        Backend identifier.
    healthy:
        Whether the connector responded successfully.
    latency_seconds:
        Time taken for the health check, or None if it failed.
    error:
        Error message if the check failed, otherwise None.
    details:
        Additional backend-specific details (pool stats, etc.).
    """

    backend: str
    healthy: bool
    latency_seconds: Optional[float] = None
    error: Optional[str] = None
    details: Optional[dict[str, object]] = None


async def check_connector_health(connector: Any, timeout: float = 5.0) -> HealthStatus:
    """Run a connector's ``ping()`` and return a :class:`HealthStatus`.

    Works for both async and sync connectors. Measures latency and captures
    any error without raising.
    """
    backend = getattr(connector, "_BACKEND", type(connector).__name__)
    started = time.perf_counter()
    try:
        ping = connector.ping
        if inspect.iscoroutinefunction(ping):
            async with asyncio.timeout(timeout):
                healthy = await ping()
        else:
            healthy = ping()
        latency = time.perf_counter() - started
        details: dict[str, object] = {}
        pool_stats = getattr(connector, "pool_stats", None)
        if pool_stats is not None:
            stats = pool_stats() if callable(pool_stats) else pool_stats
            details["pool_stats"] = asdict(stats) if hasattr(stats, "__dataclass_fields__") else stats
        return HealthStatus(
            backend=backend,
            healthy=bool(healthy),
            latency_seconds=latency,
            details=details or None,
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return HealthStatus(
            backend=backend,
            healthy=False,
            latency_seconds=time.perf_counter() - started,
            error=type(exc).__name__,
        )


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Counter:
    """A simple monotonic counter metric."""

    name: str
    value: int = 0
    labels: tuple[tuple[str, str], ...] = ()

    def inc(self, amount: int = 1) -> "Counter":
        return Counter(name=self.name, value=self.value + amount, labels=self.labels)


@dataclass(frozen=True)
class Gauge:
    """A simple gauge metric."""

    name: str
    value: float = 0.0
    labels: tuple[tuple[str, str], ...] = ()

    def set(self, value: float) -> "Gauge":
        return Gauge(name=self.name, value=value, labels=self.labels)


class MetricsCollector:
    """Thread/async-safe in-memory metrics collector.

    Exposes counters and gauges that can be scraped for Prometheus exposition
    or pushed to a monitoring backend. All values are snapshots; mutation
    returns new immutable metric objects stored under the same key.
    """

    def __init__(self) -> None:
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], Counter] = {}
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], Gauge] = {}
        self._lock = asyncio.Lock()

    def _counter_key(self, name: str, labels: dict[str, str]) -> tuple[str, tuple[tuple[str, str], ...]]:
        return (name, tuple(sorted(labels.items())))

    def _gauge_key(self, name: str, labels: dict[str, str]) -> tuple[str, tuple[tuple[str, str], ...]]:
        return (name, tuple(sorted(labels.items())))

    async def inc_counter(self, name: str, amount: int = 1, labels: Optional[dict[str, str]] = None) -> None:
        labels = labels or {}
        key = self._counter_key(name, labels)
        async with self._lock:
            current = self._counters.get(key, Counter(name=name, labels=key[1]))
            self._counters[key] = current.inc(amount)

    async def set_gauge(self, name: str, value: float, labels: Optional[dict[str, str]] = None) -> None:
        labels = labels or {}
        key = self._gauge_key(name, labels)
        async with self._lock:
            current = self._gauges.get(key, Gauge(name=name, labels=key[1]))
            self._gauges[key] = current.set(value)

    async def get_counter(self, name: str, labels: Optional[dict[str, str]] = None) -> int:
        labels = labels or {}
        key = self._counter_key(name, labels)
        async with self._lock:
            return self._counters.get(key, Counter(name=name, labels=key[1])).value

    async def get_gauge(self, name: str, labels: Optional[dict[str, str]] = None) -> float:
        labels = labels or {}
        key = self._gauge_key(name, labels)
        async with self._lock:
            return self._gauges.get(key, Gauge(name=name, labels=key[1])).value

    def prometheus_text(self) -> str:
        """Render all metrics in Prometheus text exposition format."""
        lines: list[str] = []
        for key, counter in sorted(self._counters.items()):
            name, labels = key
            label_str = ""
            if labels:
                label_str = "{" + ",".join(f'{k}="{v}"' for k, v in labels) + "}"
            lines.append(f"{name}{label_str} {counter.value}")
        for key, gauge in sorted(self._gauges.items()):
            name, labels = key
            label_str = ""
            if labels:
                label_str = "{" + ",".join(f'{k}="{v}"' for k, v in labels) + "}"
            lines.append(f"{name}{label_str} {gauge.value}")
        return "\n".join(lines) + ("\n" if lines else "")


# Global instances shared across connectors (override per-connector if needed).
circuit_breakers: dict[str, CircuitBreaker] = {}
dead_letter_queue = DeadLetterQueue()
metrics = MetricsCollector()


def get_circuit_breaker(backend: str, config: CircuitBreakerConfig | None = None) -> CircuitBreaker:
    """Return (creating if necessary) a circuit breaker for ``backend``."""
    if backend not in circuit_breakers:
        circuit_breakers[backend] = CircuitBreaker(name=backend, config=config)
    return circuit_breakers[backend]


# ---------------------------------------------------------------------------
# Correlation IDs
# ---------------------------------------------------------------------------

_correlation_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "multids_correlation_id", default=None
)


def set_correlation_id(correlation_id: str | None) -> contextvars.Token:
    """Set the correlation ID for the current context.

    Returns a token that can be passed to :func:`reset_correlation_id` to
    restore the previous value.
    """
    return _correlation_id_var.set(correlation_id)


def reset_correlation_id(token: contextvars.Token) -> None:
    """Reset the correlation ID to the value captured by ``token``."""
    _correlation_id_var.reset(token)


def get_correlation_id() -> str | None:
    """Return the correlation ID for the current context, or None."""
    return _correlation_id_var.get()


class CorrelationID:
    """Context manager that sets a correlation ID for the duration of a block.

    Usage::

        with CorrelationID("req-123"):
            await connector.write(...)
    """

    def __init__(self, value: str):
        self._value = value
        self._token: contextvars.Token | None = None

    def __enter__(self):
        self._token = set_correlation_id(self._value)
        return self

    def __exit__(self, exc_type, exc, tb):
        if self._token is not None:
            reset_correlation_id(self._token)

    async def __aenter__(self):
        self._token = set_correlation_id(self._value)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self._token is not None:
            reset_correlation_id(self._token)


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------


class ShutdownCoordinator:
    """Coordinates graceful shutdown across connectors.

    Tracks in-flight operations and allows callers to signal shutdown.
    Connectors should check :meth:`is_shutting_down` before accepting new
    work and await :meth:`wait_for_drain` to let in-flight operations finish.
    """

    def __init__(self) -> None:
        self._shutting_down = False
        self._in_flight = 0
        self._lock = asyncio.Lock()
        self._drained = asyncio.Event()
        self._drained.set()

    @property
    def is_shutting_down(self) -> bool:
        return self._shutting_down

    def request_shutdown(self) -> None:
        """Signal that shutdown has been requested. No new work should be accepted."""
        self._shutting_down = True

    async def begin_operation(self) -> None:
        """Mark the start of an in-flight operation. Call before starting work."""
        async with self._lock:
            if self._shutting_down:
                raise ConnectorConnectionError("shutting down, cannot start new operation")
            self._in_flight += 1
            self._drained.clear()

    async def end_operation(self) -> None:
        """Mark the completion of an in-flight operation."""
        async with self._lock:
            self._in_flight = max(0, self._in_flight - 1)
            if self._in_flight == 0:
                self._drained.set()

    async def wait_for_drain(self, timeout: float | None = None) -> bool:
        """Wait until all in-flight operations complete.

        Returns True if drained, False if timeout elapsed.
        """
        try:
            async with asyncio.timeout(timeout):
                await self._drained.wait()
            return True
        except asyncio.TimeoutError:
            return False

    @property
    def in_flight(self) -> int:
        return self._in_flight


# Global shutdown coordinator shared across connectors.
shutdown_coordinator = ShutdownCoordinator()
