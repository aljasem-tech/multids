# multids

**Copy data between databases, search indexes, object storage and files with one Python API.**

```python
import asyncio

from multids import transfer
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://user:pass@localhost:3306/shop") as mysql,
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/warehouse") as postgres,
    ):
        result = await transfer(
            mysql,
            postgres,
            source_target="orders",
            destination_target="orders",
            create_table=True,  # creates the table with matching types
            write_mode="upsert",
        )
    print(f"Copied {result.records_copied} orders")


asyncio.run(main())
```

```bash
pip install 'multids[mysql,postgres]'
```

Every connector has an async and a sync version, typed errors, automatic retries and telemetry. Transfers can resume
after a failure.

It connects Amazon S3, Azure Blob Storage, Google Cloud Storage, OpenSearch, Athena, MySQL, PostgreSQL, SQL Server, Redis
and local files.

[Try it with two local databases in ten minutes](quickstart.md)

## Start here

- [Quickstart](quickstart.md) — copy a table from MySQL to PostgreSQL, and keep the copy up to date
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
