# multids

Async-first connectors for moving data across S3, Azure Blob Storage, Google Cloud Storage, OpenSearch, Athena, MySQL,
PostgreSQL, SQL Server, Redis, and local files — with a single, consistent API for streaming, bulk I/O, resumable uploads, and reliability hardening.

Install and run your first connector:

```bash
pip install multids
```

```python
import asyncio
from multids.connectors.local import LocalConnector


async def main():
    local = LocalConnector()
    await local.write_json({"message": "Hello", "lang": "你好"}, "data.json")
    print(await local.read_json("data.json"))


asyncio.run(main())
```

## Start here

- [Quickstart](quickstart.md) — install, then S3, OpenSearch, SQL, sync usage, and error handling
- [When to use multids](when-to-use.md) — good fits, poor fits, and alternatives
- [Usage](usage.md) — patterns for every backend, including multipart resume and pagination

## Guides

- [Transfer recipes](recipes.md) — complete programs for common transfers
- [Data workflows](workflows.md) — copy and transform data between connectors without buffering
- [Performance](performance.md) — batch sizes, connection pools and large files
- [Deployment](deployment.md) — a scheduled job with Docker Compose and Kubernetes
- [Reliability & Observability](observability.md) — retries, timeouts, telemetry, and the error hierarchy
- [Migration Guide](migration.md) — what to check when you upgrade
- [Write your own connector](plugins.md) — connect another backend
- [API reference](api.md) — method signatures, errors, contracts, and the sync connector table
- [Support & Compatibility](support.md) — Python versions, extras, CI coverage, and benchmark baselines

## Design notes

- [Retry Safety & Idempotency](phase2-contract.md) — which failures are retryable and which writes are idempotent
- [Hardening](phase5-hardening.md) — type checking, packaging, and release controls
