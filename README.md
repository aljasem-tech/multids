# multids

[![Docs](https://github.com/aljasem-tech/multids/actions/workflows/docs.yml/badge.svg)](https://aljasem-tech.github.io/multids/)
[![CI](https://github.com/aljasem-tech/multids/actions/workflows/ci.yml/badge.svg)](https://github.com/aljasem-tech/multids/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/multids)](https://pypi.org/project/multids/)
[![PyPI Downloads](https://static.pepy.tech/personalized-badge/multids?period=total&units=INTERNATIONAL_SYSTEM&left_color=BLACK&right_color=GREEN&left_text=downloads)](https://pepy.tech/projects/multids)
[![Python](https://img.shields.io/pypi/pyversions/multids)](https://pypi.org/project/multids/)
[![License](https://img.shields.io/github/license/aljasem-tech/multids)](https://github.com/aljasem-tech/multids/blob/main/LICENSE)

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

![A transfer is killed after 40,000 of 100,000 orders. The same command copies the other 60,000, and a comparison finds no differences.](https://raw.githubusercontent.com/aljasem-tech/multids/main/demo/multids-demo.gif)

[Watch the narrated video (2 minutes)](https://www.youtube.com/watch?v=2lv8x20XsgM) or
[run the programs yourself](https://github.com/aljasem-tech/multids/tree/main/demo)

[Try it with two local databases in ten minutes](https://aljasem-tech.github.io/multids/quickstart/)

Full documentation: **https://aljasem-tech.github.io/multids/**

---

## Connectors at a glance

| Backend      | Async | Sync | Install         | Good for                                  |
|--------------|:-----:|:----:|-----------------|-------------------------------------------|
| Local files  |  ✅   |  ✅  | `multids[local]`     | Local disk, temp workspaces, testing      |
| Amazon S3    |  ✅   |  ✅  | `multids[s3]`        | Object storage, data lakes, multipart     |
| Azure Blob Storage |  ✅   |  ✅  | `multids[azure]` | Object storage on Azure                |
| Google Cloud Storage |  ✅   |  ✅  | `multids[gcs]` | Object storage on Google Cloud        |
| OpenSearch   |  ✅   |  ✅  | `multids[opensearch]`| Search, indexing, analytics               |
| Athena       |  ✅   |  ✅  | `multids[s3]`        | Querying S3 data with SQL (read-only, experimental) |
| MySQL        |  ✅   |  ✅  | `multids[mysql]`     | Relational data via SQLAlchemy            |
| PostgreSQL   |  ✅   |  ✅  | `multids[postgres]`  | Relational data via asyncpg (COPY inserts) |
| SQL Server   |  ✅   |  ✅  | `multids[sqlserver]` | Relational data via ODBC                  |
| Redis        |  ✅   |  ✅  | `multids[redis]`     | Cached lookups and messages next to a transfer |

Files and object storage share the same operations — `read_stream`, `read_bytes`, `write_stream`, `write_bytes`,
`read_json`, `write_json` — so moving from S3 to Azure or Google Cloud changes only the connector. The other connectors
add methods for their backend, like `bulk_insert` (SQL) and `bulk_index` (OpenSearch).

---

## Installation

```bash
pip install multids
```

Install only the backends you need:

```bash
pip install 'multids[s3]'               # S3 + local files
pip install 'multids[azure]'            # Azure Blob Storage
pip install 'multids[gcs]'              # Google Cloud Storage
pip install 'multids[opensearch]'       # OpenSearch / Elasticsearch
pip install 'multids[mysql]'            # MySQL (asyncmy + SQLAlchemy)
pip install 'multids[postgres]'         # PostgreSQL (asyncpg + psycopg2)
pip install 'multids[sqlserver]'        # SQL Server (aioodbc + pyodbc)
pip install 'multids[redis]'            # Redis
pip install 'multids[local]'            # Local files (aiofiles)
pip install 'multids[parquet]'          # Parquet files, next to a storage extra

# Or install everything:
pip install 'multids[all]'
```

> **SQL Server note:** the `sqlserver` extra requires an ODBC driver on your system (e.g. *ODBC Driver 18 for SQL
> Server*).

---

## Quick start

To copy a table between two databases that one command starts on your computer, follow the
[Quickstart](https://aljasem-tech.github.io/multids/quickstart/). The examples below show single connectors.

### Async: upload to S3

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def main():
    s3 = S3Connector(region_name="eu-central-1")

    # Small payloads use a single PUT automatically
    await s3.write_bytes(b"hello world", "my-bucket", "greeting.txt")

    # Large streams use multipart upload automatically
    async def gen():
        for _ in range(100):
            yield b"x" * (1024 * 1024)  # 1 MiB chunks

    await s3.write_stream(gen(), "my-bucket", "large-file.bin")

    # Read back
    data = await s3.read_bytes("my-bucket", "greeting.txt")
    print(data)

    await s3.close()


asyncio.run(main())
```

### Sync: same API, blocking calls

Prefer synchronous code? Every core connector has a sync twin under `multids.connectors.sync`:

```python
from multids.connectors.sync.local import SyncLocalConnector
from multids.connectors.sync.s3 import SyncS3Connector

# Local files
local = SyncLocalConnector()
local.write_bytes(b"hello", "out.txt")
print(local.read_bytes("out.txt"))

# S3
s3 = SyncS3Connector(region_name="eu-central-1")
s3.write_bytes(b"hello from sync", "my-bucket", "sync.txt")
print(s3.read_bytes("my-bucket", "sync.txt"))
s3.close()
```

### Error handling

All connectors raise stable, typed errors from `multids.errors` — you never need to import a backend SDK's exception:

```python
import asyncio
from multids.errors import ConnectorConnectionError, ConnectorOperationError
from multids.connectors.s3 import S3Connector


async def main():
    s3 = S3Connector()
    try:
        await s3.read_bytes("my-bucket", "missing-key")
    except ConnectorOperationError:
        print("Backend rejected the request (e.g. 404, invalid input)")
    except ConnectorConnectionError:
        print("Backend unreachable after retries — check network/credentials")
    finally:
        await s3.close()


asyncio.run(main())
```

| Error                        | Meaning                                                         |
|------------------------------|-----------------------------------------------------------------|
| `ConnectorError`             | Base class for all connector errors                            |
| `ConnectorDependencyError`   | An optional dependency (driver) is not installed               |
| `ConnectorConnectionError`   | Backend unreachable or timed out after retries (safe to retry) |
| `ConnectorOperationError`    | Backend rejected a valid request                               |
| `ConnectorSchemaError`       | Request/result shape is wrong (subclass of `ConnectorOperationError`) |
| `ConnectorDataError`         | A row/document was rejected (subclass of `ConnectorOperationError`) |

---

## Large and resumable uploads

`write_stream()` of the S3, Azure and Google Cloud connectors sends large streams in parts. With `checkpoint_path`, an
interrupted upload can continue:

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def main():
    async def stream():
        for _ in range(20):
            yield b"x" * (1024 * 1024)

    async with S3Connector() as s3:
        # Run this again after an interruption. Pass the whole stream each time.
        await s3.write_stream(
            stream(),
            "my-bucket",
            "big-file.bin",
            checkpoint_path="big-file.checkpoint",
            resume=True,
        )


asyncio.run(main())
```

The connector compares the stream with the parts that are stored already, and sends only the missing ones. A stream with
other content raises `ValueError`.

---

## SQL connectors (MySQL, PostgreSQL, SQL Server)

SQL connectors provide `execute`, `fetch_rows`, `bulk_insert`, and record-streaming helpers. The MySQL
connectors use SQLAlchemy under the hood and create their engine lazily on first use.

```python
import asyncio
from multids.connectors.sql import MySQLConnector


async def main():
    mysql = MySQLConnector("mysql+asyncmy://user:pass@localhost:3306/db")

    rows = [{"id": i, "name": f"name-{i}"} for i in range(1000)]
    result = await mysql.bulk_insert("users", rows, chunk_size=200)
    print(f"Inserted {result.items_written} rows")

    async for row in mysql.fetch_rows("SELECT id, name FROM users LIMIT 10"):
        print(row)

    await mysql.close()


asyncio.run(main())
```

Sync equivalent:

```python
from multids.connectors.sync.sql import SyncMySQLConnector

mysql = SyncMySQLConnector("mysql+pymysql://user:pass@localhost:3306/db")
mysql.bulk_insert("users", [{"id": 1, "name": "alice"}], chunk_size=100)
rows = list(mysql.fetch_rows("SELECT id, name FROM users"))
mysql.close()
```

For SQL Server, use `MSSQLConnector` (async) or `SyncMSSQLConnector` (sync) with an ODBC connection string:

```python
import asyncio
from multids.connectors.mssql import MSSQLConnector


async def main():
    conn = MSSQLConnector(
        "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost,1433;DATABASE=master;UID=sa;PWD=YourPassword;TrustServerCertificate=yes"
    )
    await conn.connect_pool()
    rows = await conn.fetch_rows("SELECT id, name FROM users")
    await conn.close()


asyncio.run(main())
```

### PostgreSQL

`PostgreSQLConnector` uses `asyncpg` directly and supports native COPY-protocol bulk inserts for high-throughput
ingestion:

```python
import asyncio
from multids.connectors.postgres import PostgreSQLConnector


async def main():
    pg = PostgreSQLConnector("postgresql://user:pass@localhost:5432/db")

    # Bulk insert via COPY (fastest path)
    rows = [{"id": i, "name": f"name-{i}"} for i in range(10000)]
    result = await pg.bulk_insert("users", rows)
    print(f"Inserted {result.items_written} rows via COPY")

    # :name placeholders work on every SQL connector
    async for row in pg.fetch_rows("SELECT * FROM users WHERE id > :min_id", min_id=100):
        print(row)

    await pg.close()


asyncio.run(main())
```

Sync equivalent:

```python
from multids.connectors.sync.postgres import SyncPostgreSQLConnector

pg = SyncPostgreSQLConnector("postgresql://user:pass@localhost:5432/db")
pg.bulk_insert("users", [{"id": 1, "name": "alice"}])
rows = list(pg.fetch_rows("SELECT * FROM users WHERE id > :min_id", min_id=0))
pg.close()
```

---

## OpenSearch

`OpenSearchConnector` is an async, `httpx`-based client for indexing, searching, and scrolling OpenSearch /
Elasticsearch.

```python
import asyncio
from multids.connectors.opensearch import OpenSearchConnector


async def main():
    oc = OpenSearchConnector("http://localhost:9200")

    # Index a single document
    await oc.index_doc("my-index", {"name": "alice"})

    # Bulk index
    docs = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    await oc.bulk_index("my-index", docs, chunk_size=100)

    # Search
    result = await oc.search("my-index", {"query": {"match_all": {}}}, size=10)

    # Scroll over large result sets
    async for hit in oc.scroll("my-index", {"query": {"match_all": {}}}):
        print(hit)

    await oc.close()


asyncio.run(main())
```

Authentication:

```python
from multids.connectors.opensearch import OpenSearchConnector

# API key
oc = OpenSearchConnector("https://es.example.com", api_key="BASE64_API_KEY")

# Basic auth
oc = OpenSearchConnector("https://es.example.com", basic_auth=("user", "pass"))
```

Synchronous variant:

```python
from multids.connectors.sync.opensearch import SyncOpenSearchConnector

oc = SyncOpenSearchConnector("http://localhost:9200")

# Index a single document
oc.index_doc("my-index", {"name": "alice"})

# Bulk index
docs = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
oc.bulk_index("my-index", docs, chunk_size=100)

# Search
result = oc.search("my-index", {"query": {"match_all": {}}}, size=10)

# Scroll over large result sets
for hit in oc.scroll("my-index", {"query": {"match_all": {}}}):
    print(hit)

oc.close()
```

---

## Data workflows

`multids.workflows` connects two connectors without buffering the whole payload in memory:

```python
import asyncio
from multids.connectors.local import LocalConnector
from multids.connectors.s3 import S3Connector
from multids.workflows import copy_stream


async def main():
    local = LocalConnector(base_path="./exports")
    s3 = S3Connector(region_name="eu-central-1")

    result = await copy_stream(
        local,
        s3,
        source_args=("daily/events.jsonl",),
        destination_args=("my-bucket", "exports/events.jsonl"),
    )
    print(f"Copied {result.bytes_copied} bytes in {result.chunks_copied} chunks")

    await local.close()
    await s3.close()


asyncio.run(main())
```

More tools for moving data:

- `transfer()` copies a table or query to another database or to OpenSearch, and can resume after a failure.
  With `create_table=True`, it also creates the table in PostgreSQL, MySQL and SQL Server.
- `compare()` finds the records that are missing or different after a transfer.
- `sync_changes()` copies only the records that are new or changed since the last run, and `sync_deletions()` removes
  those that were deleted.
- `multids.jsonlines` and `multids.parquet` read and write files with records, in object storage or on disk.
- `multids.secret_providers` reads passwords from AWS Secrets Manager, Vault, files or environment variables, and picks up
  changed passwords without a restart.

See the complete programs in [Transfer recipes](https://aljasem-tech.github.io/multids/recipes/), the details in
[Data workflows](https://aljasem-tech.github.io/multids/workflows/) and [Jobs](https://aljasem-tech.github.io/multids/jobs/), and the
guides for [performance](https://aljasem-tech.github.io/multids/performance/) and
[deployment](https://aljasem-tech.github.io/multids/deployment/).

---

## CLI

Run transfers that are described in a file, without Python code. See [Jobs](https://aljasem-tech.github.io/multids/jobs/):

```bash
multids check jobs.yaml            # test the connections and tables
multids run jobs.yaml --dry-run    # read and convert, but change nothing
multids run jobs.yaml              # run all jobs, or one: multids run jobs.yaml orders
multids compare jobs.yaml          # find records that are missing or different
```

One job can copy [every table of a database](https://aljasem-tech.github.io/multids/jobs/#many-tables), add new
columns, and read or write Parquet and JSON Lines files.

Other commands work with local files:

```bash
multids ping --path ./data
multids copy ./data/input.jsonl ./out/input.jsonl
multids validate workflow.json
```

---

## Documentation

| Guide              | Description                                              |
|--------------------|----------------------------------------------------------|
| [Quickstart](https://aljasem-tech.github.io/multids/quickstart/)           | Install and run your first connector             |
| [When to use multids](https://aljasem-tech.github.io/multids/when-to-use/) | Good fits, poor fits, and alternatives            |
| [Transfer recipes](https://aljasem-tech.github.io/multids/recipes/)        | Complete programs for common transfers            |
| [Usage](https://aljasem-tech.github.io/multids/usage/)                     | Patterns for every backend, sync and async        |
| [API reference](https://aljasem-tech.github.io/multids/api/)               | Method signatures, errors, contracts              |
| [Data workflows](https://aljasem-tech.github.io/multids/workflows/)        | Copy, transform, and batch between connectors     |
| [Reliability](https://aljasem-tech.github.io/multids/observability/)       | Retries, timeouts, telemetry, error handling      |
| [Support matrix](https://aljasem-tech.github.io/multids/support/)          | Python versions, extras, CI coverage              |
| [Migration guide](https://aljasem-tech.github.io/multids/migration/)       | What to check when you upgrade                    |

---

## Give feedback

Your experience decides what comes next. You do not need a finished analysis, a few sentences help:

- [Report a problem](https://github.com/aljasem-tech/multids/issues/new?template=problem.yml), also if something was only slow or unclear
- [Ask for a feature](https://github.com/aljasem-tech/multids/issues/new?template=feature.yml) that you need in a project
- [Tell us about the quickstart](https://github.com/aljasem-tech/multids/issues/new?template=quickstart.yml), and where you got stuck

For a vulnerability, follow the [security policy](https://github.com/aljasem-tech/multids/blob/main/SECURITY.md) instead of opening an issue.

---

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](https://github.com/aljasem-tech/multids/blob/main/CONTRIBUTING.md) for development setup, testing, and the pull
request process.

## License

MIT — see [LICENSE](https://github.com/aljasem-tech/multids/blob/main/LICENSE).
