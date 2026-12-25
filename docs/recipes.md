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

## Use another database

Only the connector changes; the rest of each program stays the same:

| Database   | Connector                                                                                |
|------------|------------------------------------------------------------------------------------------|
| MySQL      | `MySQLConnector("mysql+asyncmy://user:pass@host:3306/db")`                               |
| PostgreSQL | `PostgreSQLConnector("postgresql://user:pass@host:5432/db")`                             |
| SQL Server | `MSSQLConnector("DRIVER={ODBC Driver 18 for SQL Server};SERVER=host,1433;DATABASE=db;...")` |
