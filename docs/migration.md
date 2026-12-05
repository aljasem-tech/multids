# Migration Guide: multids 1.1.0 → 2.0.0

This guide covers upgrading from multids 1.1.0 to 2.0.0. The 2.0.0 release is
backward-compatible: no existing APIs were removed or changed. All Phase 5
hardening features are additive.

## Summary of changes

| Area | Change | Breaking? |
|------|--------|-----------|
| Reliability | New `multids.reliability` module: circuit breakers, dead letter queue, token-bucket rate limiting, health checks, Prometheus metrics, correlation IDs, graceful shutdown coordinator | No |
| Configuration | `docker-compose.yml` added for local integration tests (MinIO, PostgreSQL, OpenSearch) | No |
| Packaging | Version bumped to 2.0.0 | No |

## What's new (additive, opt-in)

### Circuit breakers

Per-backend circuit breakers prevent cascading failures. Use `get_circuit_breaker(backend)` to obtain one, then wrap operations with `breaker.call(...)`:

```python
from multids.reliability import get_circuit_breaker

breaker = get_circuit_breaker("postgres")
await breaker.call(lambda: connector.write(records))
```

Configure thresholds via `CircuitBreakerConfig(failure_threshold=..., recovery_timeout=..., expected_exception=...)`.

### Dead letter queue

Failed operations can be queued for later replay:

```python
from multids.reliability import dead_letter_queue

await dead_letter_queue.add("s3", "write", {"key": "k"}, error)
count = await dead_letter_queue.replay(handler)
```

### Rate limiting

`TokenBucketRateLimiter` bounds per-connector request rates:

```python
from multids.reliability import TokenBucketRateLimiter

limiter = TokenBucketRateLimiter(rate=10.0)  # 10 ops/sec
await limiter.acquire()
```

### Health checks

`check_connector_health(connector)` runs `ping()` and returns a `HealthStatus` with latency and optional pool stats.

### Prometheus metrics

`metrics` is a global `MetricsCollector`. Render with `metrics.prometheus_text()` for Prometheus scraping.

### Correlation IDs

Trace operations across connectors using a context variable:

```python
from multids.reliability import CorrelationID

with CorrelationID("req-123"):
    await connector.write(records)
```

### Graceful shutdown

`shutdown_coordinator` tracks in-flight operations. Call `request_shutdown()` to stop accepting new work, then `wait_for_drain()` to let in-flight operations complete.

## Integration tests with Docker

Run the bundled services for local integration testing:

```bash
docker compose up -d
```

This starts MinIO (port 9000), PostgreSQL (port 5432), and OpenSearch (port 9200). Set `MULTIDS_POSTGRES_URL=postgresql://multids:multids@localhost:5432/multids` to run the opt-in PostgreSQL integration tests.

## Upgrade steps

1. `pip install --upgrade multids==2.0.0`
2. No code changes are required; existing code continues to work unchanged.
3. Optionally adopt the new reliability features above per-backend as needed.

## Deprecations

None in this release. All 1.x APIs remain supported.
