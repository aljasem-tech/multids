"""Health endpoints and aggregated connector health checks (Phase 5 operability).

Provides :func:`aggregate_health` for checking many connectors at once, and
response data structures for ``/healthz`` and ``/ready`` HTTP endpoints.
Integrates with :class:`~multids.config.MultidsConfig` to check all configured
connectors and with :class:`~multids.reliability.MetricsCollector` for
Prometheus-format metric exposition.

All functions are dependency-free beyond the standard library and the existing
multids reliability module.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any

from .config import MultidsConfig, connector_from_config_section
from .reliability import HealthStatus, check_connector_health
from .reliability import metrics as metrics_collector

__all__ = [
    "HealthStatus",
    "AggregateHealth",
    "HealthzResponse",
    "ReadyResponse",
    "aggregate_health",
    "healthz",
    "ready",
    "prometheus_text",
    "metrics_collector",
]


# ---------------------------------------------------------------------------
# Aggregated health result
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AggregateHealth:
    """Aggregated health across multiple connectors.

    Attributes
    ----------
    healthy:
        True only if every connector is healthy.
    latency_seconds:
        Total time spent running all health checks.
    connectors:
        Per-connector :class:`HealthStatus` results keyed by connector name.
    """

    healthy: bool
    latency_seconds: float
    connectors: dict[str, HealthStatus] = field(default_factory=dict)

    @property
    def healthy_connectors(self) -> int:
        return sum(1 for s in self.connectors.values() if s.healthy)

    @property
    def unhealthy_connectors(self) -> int:
        return sum(1 for s in self.connectors.values() if not s.healthy)

    @property
    def total_connectors(self) -> int:
        return len(self.connectors)


# ---------------------------------------------------------------------------
# Endpoint response data
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class HealthzResponse:
    """Payload for a ``/healthz`` endpoint.

    ``/healthz`` reports overall service liveness — True if at least one
    connector is healthy (the service can still do useful work).
    """

    status: str
    healthy_connectors: int
    total_connectors: int
    latency_seconds: float
    connectors: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class ReadyResponse:
    """Payload for a ``/ready`` endpoint.

    ``/ready`` reports service readiness — True only if *all* connectors are
    healthy (the service can serve all configured backends).
    """

    status: str
    healthy_connectors: int
    total_connectors: int
    latency_seconds: float
    connectors: dict[str, dict[str, Any]]


def _status_dict(status: HealthStatus) -> dict[str, Any]:
    return {
        "healthy": status.healthy,
        "latency_seconds": status.latency_seconds,
        "error": status.error,
        "details": status.details,
    }


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------


async def aggregate_health(
    connectors: dict[str, Any],
    *,
    timeout: float = 5.0,
) -> AggregateHealth:
    """Run health checks on all connectors concurrently.

    Args
    ----
    connectors:
        Mapping of connector name to connector instance.
    timeout:
        Per-connector health check timeout in seconds.

    Returns
    -------
    AggregateHealth
        Aggregated results across all connectors.
    """
    started = time.perf_counter()

    async def _check(name: str, connector: Any) -> tuple[str, HealthStatus]:
        status = await check_connector_health(connector, timeout=timeout)
        return name, status

    results = await asyncio.gather(
        *(_check(name, conn) for name, conn in connectors.items()),
        return_exceptions=True,
    )

    connector_statuses: dict[str, HealthStatus] = {}
    for result in results:
        if isinstance(result, BaseException):
            # A connector check that raised unexpectedly (should not happen
            # because check_connector_health captures all exceptions).
            connector_statuses["unknown"] = HealthStatus(
                backend="unknown",
                healthy=False,
                latency_seconds=None,
                error=type(result).__name__,
            )
        else:
            name, status = result
            connector_statuses[name] = status

    healthy = all(s.healthy for s in connector_statuses.values())
    return AggregateHealth(
        healthy=healthy,
        latency_seconds=time.perf_counter() - started,
        connectors=connector_statuses,
    )


def aggregate_health_sync(
    connectors: dict[str, Any],
    *,
    timeout: float = 5.0,
) -> AggregateHealth:
    """Synchronous wrapper around :func:`aggregate_health`.

    Runs the event loop internally; safe to call from sync code.
    """
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    return loop.run_until_complete(aggregate_health(connectors, timeout=timeout))


# ---------------------------------------------------------------------------
# Config-driven health
# ---------------------------------------------------------------------------


async def health_from_config(
    config: MultidsConfig,
    *,
    timeout: float = 5.0,
) -> AggregateHealth:
    """Instantiate every connector in ``config`` and run health checks.

    Args
    ----
    config:
        A loaded :class:`~multids.config.MultidsConfig`.
    timeout:
        Per-connector health check timeout in seconds.

    Returns
    -------
    AggregateHealth
        Aggregated results across all configured connectors.
    """
    connectors: dict[str, Any] = {}
    for name, section in config.connectors.items():
        connectors[name] = connector_from_config_section(section.type, section.settings)
    return await aggregate_health(connectors, timeout=timeout)


def health_from_config_sync(
    config: MultidsConfig,
    *,
    timeout: float = 5.0,
) -> AggregateHealth:
    """Synchronous wrapper around :func:`health_from_config`."""
    return asyncio.run(health_from_config(config, timeout=timeout))


# ---------------------------------------------------------------------------
# Endpoint payloads
# ---------------------------------------------------------------------------


def healthz(aggregate: AggregateHealth) -> HealthzResponse:
    """Build a ``/healthz`` response from an :class:`AggregateHealth`.

    ``/healthz`` is live if at least one connector is healthy, or if there are
    no connectors configured (nothing to be unhealthy about).
    """
    return HealthzResponse(
        status="ok" if aggregate.healthy_connectors > 0 or aggregate.total_connectors == 0 else "unhealthy",
        healthy_connectors=aggregate.healthy_connectors,
        total_connectors=aggregate.total_connectors,
        latency_seconds=aggregate.latency_seconds,
        connectors={name: _status_dict(s) for name, s in aggregate.connectors.items()},
    )


def ready(aggregate: AggregateHealth) -> ReadyResponse:
    """Build a ``/ready`` response from an :class:`AggregateHealth`.

    ``/ready`` is ready only if every connector is healthy, or if there are no
    connectors configured (vacuously ready).
    """
    return ReadyResponse(
        status="ok" if aggregate.healthy or aggregate.total_connectors == 0 else "not_ready",
        healthy_connectors=aggregate.healthy_connectors,
        total_connectors=aggregate.total_connectors,
        latency_seconds=aggregate.latency_seconds,
        connectors={name: _status_dict(s) for name, s in aggregate.connectors.items()},
    )


# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------


def prometheus_text() -> str:
    """Render all metrics in Prometheus text exposition format."""
    return metrics_collector.prometheus_text()
