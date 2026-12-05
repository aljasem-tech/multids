"""Tests for multids health endpoints (Phase 5 operability)."""

from __future__ import annotations

import asyncio

import pytest

from multids.config import ConnectorConfig, MultidsConfig
from multids.health import (
    AggregateHealth,
    aggregate_health,
    aggregate_health_sync,
    health_from_config_sync,
    healthz,
    ready,
)
from multids.reliability import HealthStatus

# ---------------------------------------------------------------------------
# Fake connectors
# ---------------------------------------------------------------------------


class _HealthyConnector:
    _BACKEND = "test-healthy"

    def ping(self):
        return True


class _UnhealthyConnector:
    _BACKEND = "test-unhealthy"

    def ping(self):
        return False


class _FailingConnector:
    _BACKEND = "test-failing"

    def ping(self):
        raise ConnectionError("cannot connect")


class _AsyncHealthyConnector:
    _BACKEND = "async-healthy"

    async def ping(self):
        await asyncio.sleep(0.01)
        return True


class _AsyncUnhealthyConnector:
    _BACKEND = "async-unhealthy"

    async def ping(self):
        return False


# ---------------------------------------------------------------------------
# aggregate_health
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_aggregate_health_all_healthy():
    result = await aggregate_health({"a": _HealthyConnector(), "b": _AsyncHealthyConnector()})
    assert result.healthy is True
    assert result.healthy_connectors == 2
    assert result.unhealthy_connectors == 0
    assert result.latency_seconds >= 0
    assert set(result.connectors.keys()) == {"a", "b"}
    assert result.connectors["a"].healthy is True
    assert result.connectors["b"].healthy is True


@pytest.mark.asyncio
async def test_aggregate_health_some_unhealthy():
    result = await aggregate_health({"a": _HealthyConnector(), "b": _UnhealthyConnector(), "c": _FailingConnector()})
    assert result.healthy is False
    assert result.healthy_connectors == 1
    assert result.unhealthy_connectors == 2
    assert result.connectors["a"].healthy is True
    assert result.connectors["b"].healthy is False
    assert result.connectors["c"].healthy is False
    assert result.connectors["c"].error == "ConnectionError"


@pytest.mark.asyncio
async def test_aggregate_health_empty():
    result = await aggregate_health({})
    assert result.healthy is True
    assert result.healthy_connectors == 0
    assert result.total_connectors == 0


def test_aggregate_health_sync():
    result = aggregate_health_sync({"a": _HealthyConnector()})
    assert result.healthy is True
    assert result.healthy_connectors == 1


# ---------------------------------------------------------------------------
# healthz / ready responses
# ---------------------------------------------------------------------------


def test_healthz_all_healthy():
    agg = AggregateHealth(healthy=True, latency_seconds=0.1, connectors={})
    resp = healthz(agg)
    assert resp.status == "ok"
    assert resp.healthy_connectors == 0
    assert resp.total_connectors == 0


def test_healthz_some_unhealthy():
    agg = AggregateHealth(
        healthy=False,
        latency_seconds=0.2,
        connectors={
            "a": HealthStatus(backend="a", healthy=True),
            "b": HealthStatus(backend="b", healthy=False, error="ConnectionError"),
        },
    )
    resp = healthz(agg)
    assert resp.status == "ok"  # at least one healthy
    assert resp.healthy_connectors == 1
    assert resp.total_connectors == 2


def test_healthz_none_healthy():
    agg = AggregateHealth(
        healthy=False,
        latency_seconds=0.1,
        connectors={"a": HealthStatus(backend="a", healthy=False)},
    )
    resp = healthz(agg)
    assert resp.status == "unhealthy"
    assert resp.healthy_connectors == 0


def test_ready_all_healthy():
    agg = AggregateHealth(healthy=True, latency_seconds=0.1, connectors={})
    resp = ready(agg)
    assert resp.status == "ok"


def test_ready_some_unhealthy():
    agg = AggregateHealth(
        healthy=False,
        latency_seconds=0.1,
        connectors={
            "a": HealthStatus(backend="a", healthy=True),
            "b": HealthStatus(backend="b", healthy=False),
        },
    )
    resp = ready(agg)
    assert resp.status == "not_ready"
    assert resp.healthy_connectors == 1


# ---------------------------------------------------------------------------
# Config-driven health
# ---------------------------------------------------------------------------


def test_health_from_config_sync_empty():
    config = MultidsConfig()
    result = health_from_config_sync(config)
    assert result.healthy is True
    assert result.total_connectors == 0


def test_health_from_config_sync_with_connectors():
    config = MultidsConfig(
        connectors={
            "healthy_s3": ConnectorConfig(type="s3", settings={"region_name": "us-east-1"}),
            "healthy_local": ConnectorConfig(type="local", settings={"base_path": "/tmp"}),
        }
    )
    # These connectors don't actually connect to anything; ping() should
    # handle gracefully (S3 without a session will fail, Local may succeed).
    result = health_from_config_sync(config)
    assert result.total_connectors == 2
    # At minimum, no exceptions should be raised


# ---------------------------------------------------------------------------
# HealthStatus detail inclusion
# ---------------------------------------------------------------------------


def test_healthz_includes_details():
    agg = AggregateHealth(
        healthy=True,
        latency_seconds=0.05,
        connectors={
            "s3": HealthStatus(
                backend="s3",
                healthy=True,
                latency_seconds=0.03,
                details={"pool_stats": {"active": 2, "idle": 3}},
            )
        },
    )
    resp = healthz(agg)
    assert resp.connectors["s3"]["details"] == {"pool_stats": {"active": 2, "idle": 3}}
