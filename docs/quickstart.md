# Quickstart

Copy a table from MySQL to PostgreSQL in about ten minutes, and keep the copy up to date. Both databases run on your
computer. You need Python 3.11 or later, and [Docker](https://docs.docker.com/get-started/get-docker/).

## 1. Install multids

Create an empty directory, open a terminal in it, and install the package, preferably in a virtual environment:

```bash
pip install "multids[mysql,postgres]"
```

## 2. Start two databases

Save this as `compose.yaml`:

```yaml
services:
  mysql:
    image: mysql:8.0
    ports: [ "3307:3306" ]
    environment:
      MYSQL_DATABASE: shop
      MYSQL_USER: demo
      MYSQL_PASSWORD: demo
      MYSQL_RANDOM_ROOT_PASSWORD: "yes"
    configs: [ { source: orders, target: /docker-entrypoint-initdb.d/orders.sql } ]
    healthcheck:
      test: mysql -h 127.0.0.1 -udemo -pdemo shop -e "SELECT 1 FROM orders"
      interval: 3s
      retries: 40

  postgres:
    image: postgres:16
    ports: [ "5433:5432" ]
    environment:
      POSTGRES_DB: warehouse
      POSTGRES_USER: demo
      POSTGRES_PASSWORD: demo
    healthcheck:
      test: pg_isready -h 127.0.0.1 -U demo
      interval: 3s
      retries: 40

configs:
  orders:
    content: |
      CREATE TABLE orders (
        id INT PRIMARY KEY,
        customer VARCHAR(100) NOT NULL,
        total DECIMAL(10, 2),
        changed_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
      );
      INSERT INTO orders VALUES
        (1, 'Ada', 10.50, '2025-01-01 09:00:00'),
        (2, 'Grace', 20.00, '2025-01-02 09:00:00'),
        (3, 'Linus', 7.25, '2025-01-03 09:00:00');
```

This command starts both and waits until they are ready:

```bash
docker compose up -d --wait
```

MySQL now has a table with three orders. PostgreSQL is empty.

## 3. Describe the transfer

Save this as `jobs.yaml`:

```yaml
connectors:
  shop:
    type: mysql
    settings:
      url: mysql+asyncmy://demo:demo@127.0.0.1:3307/shop
  warehouse:
    type: postgres
    settings:
      dsn: postgresql://demo:demo@127.0.0.1:5433/warehouse

jobs:
  orders:
    type: sync_changes          # copy only what is new or changed
    source: shop
    destination: warehouse
    source_target: orders
    destination_target: orders
    cursor_field: changed_at    # grows with every change
    state_path: orders.state.json
    create_table: true          # create the table in PostgreSQL
```

Test the connections. If something is wrong, this command tells you what:

```bash
multids check jobs.yaml
```

```text
connector shop: ok
connector warehouse: ok
job orders: ok
```

## 4. Copy the table

```bash
multids run jobs.yaml
```

```text
orders: copied 3 records in 0.1 s
```

Look at the result in PostgreSQL. The table was created with matching types and the primary key:

```bash
docker compose exec -T postgres psql -U demo warehouse -c "SELECT id, customer, total FROM orders ORDER BY id"
```

```text
 id | customer | total
----+----------+-------
  1 | Ada      | 10.50
  2 | Grace    | 20.00
  3 | Linus    |  7.25
(3 rows)
```

## 5. Copy only the changes

Change an order in MySQL:

```bash
docker compose exec -T mysql mysql -udemo -pdemo shop -e "UPDATE orders SET total = 99 WHERE id = 1"
```

Run the job again:

```bash
multids run jobs.yaml
```

```text
orders: copied 2 records in 0.1 s
```

These are the changed order and order 3, which was the last one before. The last record is always read again, because
others with the same time could have been added. Nothing is stored twice:

```bash
docker compose exec -T postgres psql -U demo warehouse -c "SELECT id, customer, total FROM orders ORDER BY id"
```

```text
 id | customer | total
----+----------+-------
  1 | Ada      | 99.00
  2 | Grace    | 20.00
  3 | Linus    |  7.25
(3 rows)
```

That is all a scheduled job needs. See [Jobs](jobs.md) for all options, and [Deployment](deployment.md) for Docker and
Kubernetes.

## 6. The same in Python

In a program, you can also change records on the way.

Save this as `copy_orders.py`:

```python
import asyncio

from multids import transfer
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


def upper_case(record):
    return {**record, "customer": record["customer"].upper()}


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://demo:demo@127.0.0.1:3307/shop") as mysql,
        PostgreSQLConnector("postgresql://demo:demo@127.0.0.1:5433/warehouse") as postgres,
    ):
        result = await transfer(
            mysql,
            postgres,
            source_target="orders",
            destination_target="orders_upper",
            create_table=True,
            write_mode="upsert",
            transform=upper_case,
        )
    print(f"Copied {result.records_copied} orders")


asyncio.run(main())
```

```bash
python copy_orders.py
```

```text
Copied 3 orders
```

## 7. Clean up

```bash
docker compose down -v
```

<!-- end of the tested part -->

Did you get stuck, or was something unclear?
[Tell us where](https://github.com/aljasem-tech/multids/issues/new?template=quickstart.yml). That helps the next reader.

## Other connectors

Install the extras for the backends you need:

```bash
pip install 'multids[mysql]'          # MySQL (asyncmy + SQLAlchemy)
pip install 'multids[postgres]'       # PostgreSQL (asyncpg + psycopg2)
pip install 'multids[sqlserver]'      # SQL Server (requires an ODBC driver)
pip install 'multids[opensearch]'     # OpenSearch / Elasticsearch
pip install 'multids[s3]'             # Amazon S3 + local files
pip install 'multids[azure]'          # Azure Blob Storage
pip install 'multids[gcs]'            # Google Cloud Storage
pip install 'multids[redis]'          # Redis
pip install 'multids[parquet]'        # Parquet files, next to a storage extra
pip install 'multids[local]'          # local files (aiofiles)
pip install 'multids[sync]'           # the synchronous versions
pip install 'multids[all]'            # everything
```

[Usage](usage.md) has an example for each of them. Every connector also has a synchronous version with the same method
names, which needs no `asyncio`:

```python
from multids.connectors.sync.local import SyncLocalConnector

local = SyncLocalConnector()
local.write_bytes(b"hello", "out.txt")
print(local.read_bytes("out.txt"))
```

## Handle errors

All connectors raise typed errors from `multids.errors`. You never import a backend SDK's exception classes:

```python
import asyncio
from multids.errors import ConnectorConnectionError, ConnectorOperationError
from multids.connectors.s3 import S3Connector


async def main():
    s3 = S3Connector()
    try:
        await s3.read_bytes("my-bucket", "missing-key")
    except ConnectorOperationError:
        print("Backend rejected the request (e.g. 404)")
    except ConnectorConnectionError:
        print("Backend unreachable after retries")
    finally:
        await s3.close()


asyncio.run(main())
```

See [Reliability & Observability](observability.md) for the full error hierarchy, retry policy, and telemetry.

## Give feedback

Did something not work, or was it unclear? [Tell us about the quickstart](https://github.com/aljasem-tech/multids/issues/new?template=quickstart.yml),
[report a problem](https://github.com/aljasem-tech/multids/issues/new?template=problem.yml) or
[ask for a feature](https://github.com/aljasem-tech/multids/issues/new?template=feature.yml). A few sentences are enough.

## Next steps

- [Usage](usage.md) — deeper patterns for every backend, including multipart resume and pagination
- [Data workflows](workflows.md) — copy and transform data between connectors
- [API reference](api.md) — full method signatures and contracts
- [Support matrix](support.md) — Python versions, extras, and CI coverage
