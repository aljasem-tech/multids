# Transfer recipes

Complete programs for common transfers. Change the addresses and names, and create the destination table first. CI runs
each program against real services.

## MySQL to PostgreSQL, with resume

If this program stops half-way, run it again. It continues after the last saved batch, and no row is lost or duplicated.

```sql
CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(100), total DECIMAL(10, 2), created_at TIMESTAMP);
```

```python
import asyncio

from multids import transfer
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://user:pass@localhost:3306/shop") as mysql,
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/shop") as postgres,
    ):
        result = await transfer(
            mysql,
            postgres,
            source_target="SELECT * FROM orders ORDER BY id",
            destination_target="orders",
            batch_size=1_000,
            checkpoint_path="orders.checkpoint.json",
            resume=True,
            write_mode="upsert",
        )
    print(f"Copied {result.records_copied} orders")


asyncio.run(main())
```

[Data movement workflows](workflows.md#transfer-a-table-and-resume-after-a-failure) explains why `ORDER BY`, `resume` and
`write_mode="upsert"` are all needed.

## PostgreSQL to OpenSearch

With `write_mode="upsert"`, the `id` of each row becomes the document `_id`. Running the program again updates the
documents instead of adding them a second time.

```python
import asyncio

from multids import transfer
from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.postgres import PostgreSQLConnector


async def main():
    async with (
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/shop") as postgres,
        OpenSearchConnector("http://localhost:9200") as opensearch,
    ):
        result = await transfer(
            postgres,
            opensearch,
            source_target="SELECT * FROM orders ORDER BY id",
            destination_target="orders",
            batch_size=500,
            write_mode="upsert",
        )
    print(f"Indexed {result.records_copied} orders")


asyncio.run(main())
```

If the key has another name, or consists of several columns, pass `destination_kwargs={"conflict_columns": [...]}`.

## A JSON Lines file into a database

The file is read line by line, so it can be larger than memory. Each batch is committed on its own.

```python
import asyncio
import json

from multids.connectors.postgres import PostgreSQLConnector
from multids.workflows import copy_records


def read_lines(path):
    with open(path, encoding="utf-8") as file:
        for line in file:
            if line.strip():
                yield json.loads(line)


async def main():
    async with PostgreSQLConnector("postgresql://user:pass@localhost:5432/shop") as postgres:

        async def write(batch):
            await postgres.upsert("events", batch, conflict_columns=["id"])

        summary = await copy_records(read_lines("events.jsonl"), write, batch_size=1_000)
    print(f"Loaded {summary.records_copied} events")


asyncio.run(main())
```

## Rename and change fields on the way

`schema_mapping` renames fields. `transform` runs afterwards, so it sees the new names. It can change, add or remove
fields.

```sql
CREATE TABLE customers (id INT PRIMARY KEY, full_name VARCHAR(100), email VARCHAR(100));
```

```python
import asyncio

from multids import transfer
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


def clean(customer):
    name = customer["full_name"].strip()
    return {**customer, "full_name": name, "email": f"{name.lower().replace(' ', '.')}@example.com"}


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://user:pass@localhost:3306/shop") as mysql,
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/shop") as postgres,
    ):
        result = await transfer(
            mysql,
            postgres,
            source_target="SELECT id, name FROM users ORDER BY id",
            destination_target="customers",
            schema_mapping={"name": "full_name"},
            transform=clean,
            write_mode="upsert",
        )
    print(f"Copied {result.records_copied} customers")


asyncio.run(main())
```

## Sync Azure Blob Storage and S3

This copies new and changed objects. Swap the two stores to copy in the other direction. Google Cloud Storage works the
same way with `GCSConnector`.

```python
import asyncio
import os

from multids.connectors.azure_blob import AzureBlobConnector
from multids.connectors.s3 import S3Connector
from multids.workflows import copy_stream


async def sync(source, source_bucket, destination, destination_bucket, prefix):
    existing = {item["Key"]: item async for item in destination.list_objects(destination_bucket, prefix)}
    copied = 0
    async for item in source.list_objects(source_bucket, prefix):
        key, copy = item["Key"], existing.get(item["Key"])
        if copy and copy["Size"] == item["Size"] and copy["LastModified"] >= item["LastModified"]:
            continue
        await copy_stream(
            source, destination, source_args=(source_bucket, key), destination_args=(destination_bucket, key)
        )
        copied += 1
    return copied


async def main():
    async with (
        AzureBlobConnector(os.environ["AZURE_STORAGE_CONNECTION_STRING"]) as azure,
        S3Connector() as s3,
    ):
        copied = await sync(azure, "my-container", s3, "my-bucket", "exports/")
    print(f"Copied {copied} objects")


asyncio.run(main())
```

Objects that were deleted in the source stay in the destination.

## Keep a copy up to date, including deletions

Run this on a schedule. `sync_changes` copies what is new or changed, and `sync_deletions` removes the rest:

```python
import asyncio

from multids import sync_changes, sync_deletions
from multids.connectors.mssql import MSSQLConnector
from multids.connectors.postgres import PostgreSQLConnector

SQL_SERVER = "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;DATABASE=shop;UID=user;PWD=pass"


async def main():
    async with (
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/db") as postgres,
        MSSQLConnector(SQL_SERVER) as mssql,
    ):
        tables = {"source_target": "orders", "destination_target": "orders"}
        changes = await sync_changes(
            postgres, mssql, cursor_field="created_at", state_path="orders.json", **tables
        )
        deletions = await sync_deletions(postgres, mssql, **tables)
    print(f"Copied {changes.records_copied} rows and deleted {deletions.deleted}")


asyncio.run(main())
```

If more than 10% of the rows would be deleted, `sync_deletions` raises an error instead. See
[Workflows](workflows.md#remove-what-was-deleted).

## Google Cloud Storage to OpenSearch, and back

`JsonLinesSource` reads a JSON Lines object record by record. The `id` of each record becomes the document `_id`.

```python
import asyncio

from multids import transfer
from multids.connectors.gcs import GCSConnector
from multids.connectors.opensearch import OpenSearchConnector
from multids.jsonlines import JsonLinesSource


async def main():
    async with GCSConnector() as gcs, OpenSearchConnector("http://localhost:9200") as opensearch:
        result = await transfer(
            JsonLinesSource(gcs, "my-gcs-data"),
            opensearch,
            source_target="exports/events.jsonl",
            destination_target="events",
            batch_size=500,
            write_mode="upsert",
        )
    print(f"Indexed {result.records_copied} events")


asyncio.run(main())
```

The other direction writes all documents of an index into one object:

```python
import asyncio

from multids.connectors.gcs import GCSConnector
from multids.connectors.opensearch import OpenSearchConnector
from multids.jsonlines import write_json_lines


async def main():
    async with GCSConnector() as gcs, OpenSearchConnector("http://localhost:9200") as opensearch:

        async def documents():
            async for hit in opensearch.scroll("my-index", {"query": {"match_all": {}}}):
                yield {"id": hit["_id"], **hit["_source"]}

        count = await write_json_lines(gcs, documents(), "my-gcs-data", "backup/my-index.jsonl")
    print(f"Saved {count} documents")


asyncio.run(main())
```

## Cache lookups in Redis, and announce the result

Each order needs the name of its customer. Redis keeps the names for five minutes, so the database is asked only once per
customer. At the end, other programs that are subscribed to the channel `transfers` get a message.

```python
import asyncio
import json

from multids import transfer
from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.redis import RedisConnector


async def main():
    async with (
        PostgreSQLConnector("postgresql://user:pass@localhost:5432/shop") as postgres,
        OpenSearchConnector("http://localhost:9200") as opensearch,
        RedisConnector("redis://localhost:6379/0") as redis,
    ):

        async def load_name(user_id):
            async for row in postgres.fetch_rows("SELECT name FROM users WHERE id = :id", id=user_id):
                return row["name"]

        async def add_user_name(order):
            user_id = order["user_id"]
            name = await redis.cached(f"user-name:{user_id}", lambda: load_name(user_id), ttl=300)
            return {**order, "user_name": name}

        result = await transfer(
            postgres,
            opensearch,
            source_target="SELECT id, user_id, total FROM orders ORDER BY id",
            destination_target="orders",
            transform=add_user_name,
            write_mode="upsert",
        )
        await redis.publish("transfers", json.dumps({"name": "orders", "records": result.records_copied}))


asyncio.run(main())
```

## Use another database

Only the connector changes; the rest of each program stays the same:

| Database   | Connector                                                                                |
|------------|------------------------------------------------------------------------------------------|
| MySQL      | `MySQLConnector("mysql+asyncmy://user:pass@host:3306/db")`                               |
| PostgreSQL | `PostgreSQLConnector("postgresql://user:pass@host:5432/db")`                             |
| SQL Server | `MSSQLConnector("DRIVER={ODBC Driver 18 for SQL Server};SERVER=host,1433;DATABASE=db;...")` |
