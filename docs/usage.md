# Usage

This page covers patterns for each connector in `multids`, in both async and sync form. Every example is
self-contained.

## S3: multipart upload with resume and progress

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def run():
    s3 = S3Connector(region_name="eu-central-1")

    async def gen_bytes():
        for _ in range(10):
            yield b"x" * (1024 * 1024)  # 1 MiB chunks

    def progress(part_number, bytes_uploaded):
        print(f"part={part_number} bytes={bytes_uploaded}")

    await s3.write_stream(
        gen_bytes(),
        "my-bucket",
        "big-file.bin",
        checkpoint_path="./.s3-checkpoint.json",
        progress_callback=progress,
        force_multipart=True,
    )

    await s3.close()


asyncio.run(run())
```

If the upload is interrupted, call it again with `resume=True`, the same `checkpoint_path` and **the whole stream from its
beginning**. The connector compares it with the parts that are stored already and sends only the missing ones. If the
content is different, it raises `ValueError`:

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def resume():
    s3 = S3Connector(part_size=5 * 1024 * 1024)

    async def gen_bytes():
        for _ in range(10):
            yield b"x" * (1024 * 1024)

    await s3.write_stream(
        gen_bytes(),
        "my-bucket",
        "big-file.bin",
        checkpoint_path="./.s3-checkpoint.json",
        resume=True,
    )

    await s3.close()


asyncio.run(resume())
```

## S3: pagination and cleanup

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def run():
    s3 = S3Connector()

    # Iterate over every key under a prefix (pagination is handled for you)
    async for key in s3.list_keys("my-bucket", prefix="exports/"):
        print(key)

    await s3.delete_object("my-bucket", "exports/old-file.json")
    await s3.close()


asyncio.run(run())
```

Delete many objects at once with `delete_objects`. It takes any iterable of keys, including the result of `list_keys`:

```python
import asyncio
from multids.connectors.s3 import S3Connector


async def clean_up():
    async with S3Connector() as s3:
        result = await s3.delete_objects("my-bucket", s3.list_keys("my-bucket", prefix="exports/tmp/"))
        print(f"Deleted {result.items_written} objects")
        for failure in result.failed_items:
            print(failure["key"], failure["code"])


asyncio.run(clean_up())
```

## S3: sync usage

```python
from multids.connectors.sync.s3 import SyncS3Connector

s3 = SyncS3Connector(region_name="eu-central-1")

s3.write_bytes(b"hello", "my-bucket", "greeting.txt")
print(s3.read_bytes("my-bucket", "greeting.txt"))

for key in s3.list_keys("my-bucket", prefix="exports/"):
    print(key)

s3.close()
```

## Azure Blob Storage and Google Cloud Storage

Both connectors have the same methods as `S3Connector`. A `bucket` is called container on Azure.

```python
import asyncio
import os

from multids.connectors.azure_blob import AzureBlobConnector


async def main():
    async with AzureBlobConnector(os.environ["AZURE_STORAGE_CONNECTION_STRING"]) as azure:
        await azure.write_json({"message": "Hello"}, "my-container", "greeting.json")
        print(await azure.read_json("my-container", "greeting.json"))

        async for key in azure.list_keys("my-container", prefix="exports/"):
            print(key)


asyncio.run(main())
```

```python
import asyncio

from multids.connectors.gcs import GCSConnector


async def main():
    async def numbers():
        for number in range(1_000):
            yield f"{number}\n".encode()

    async with GCSConnector() as gcs:
        await gcs.write_stream(numbers(), "my-gcs-data", "numbers.txt")
        async for chunk in gcs.read_stream("my-gcs-data", "numbers.txt"):
            print(len(chunk))


asyncio.run(main())
```

An upload of any size needs only a few parts in memory, and the object appears when it is complete. If an upload fails, an
existing object keeps its content. If an object is replaced while it is read, the read fails instead of mixing both
versions.

**Resume** works as for S3, with `checkpoint_path` and `resume=True`, also in the sync connectors. Azure and Google keep
unfinished uploads for one week; after that, the upload starts from the beginning. Keep the checkpoint file of a Google
upload private: it contains an address with which anyone can continue the upload.

**Credentials**

| Backend | Options |
|---------|---------|
| Azure   | A connection string, or `account_url` with `credential`: an account key, a SAS token, or an object from `azure.identity.aio` (`azure.identity` for the sync connector) |
| Google  | The default credentials of the environment, `credentials_path` for a service account key file, or a `credentials` object |

**Presigned URLs** need an account key on Azure, and a service account key on Google. An upload to a URL from Azure must
send the header `x-ms-blob-type: BlockBlob`.

**Emulators:** use the connection string of Azurite, or set `STORAGE_EMULATOR_HOST` for `fake-gcs-server`.
`fake-gcs-server` cannot resume uploads; Google's `storage-testbench` can.

The sync versions are `SyncAzureBlobConnector` and `SyncGCSConnector` in `multids.connectors.sync`.

## Redis: values, cached lookups and messages

```python
import asyncio

from multids.connectors.redis import RedisConnector


async def load_settings():
    print("Loading...")  # only when the value is not cached
    return {"currency": "EUR"}


async def main():
    async with RedisConnector("redis://localhost:6379/0") as redis:
        await redis.set("last-run", "2026-01-01", ttl=3600)
        print(await redis.get("last-run"))

        for _ in range(2):
            print(await redis.cached("settings", load_settings, ttl=60))

        async with redis.subscribe("transfers") as messages:
            await redis.publish("transfers", "orders finished")
            async for message in messages:
                print(message.channel, message.data)
                break


asyncio.run(main())
```

- `cached()` returns the JSON form of the value, so a decimal or a date comes back as text, whether it was cached or not.
- Redis does not store messages. A program that is not connected misses them.
- `subscribe()` raises `ConnectorConnectionError` when the connection is lost, because messages may be missing.
- `publish()` is never repeated automatically, so no message is sent twice.

## OpenSearch: streaming search results

```python
import asyncio
from multids.connectors.opensearch import OpenSearchConnector


async def stream_search():
    oc = OpenSearchConnector("http://localhost:9200")

    # search() returns the raw OpenSearch response
    result = await oc.search("my-index", {"query": {"match_all": {}}}, size=100)

    # scroll() iterates over large result sets without loading everything at once
    async for hit in oc.scroll("my-index", {"query": {"match_all": {}}}):
        print(hit)

    await oc.close()


asyncio.run(stream_search())
```

### Read in sorted order and continue later

`scroll()` reads a fixed snapshot, but keeps it open on the server and must continue within a minute. `search_after()`
keeps nothing open, so the reader can be slow, or stop and continue later from the `sort` value of the last hit:

```python
import asyncio
from multids.connectors.opensearch import OpenSearchConnector


async def read_sorted():
    async with OpenSearchConnector("http://localhost:9200") as oc:
        if not await oc.index_exists("my-index"):
            return
        await oc.upsert("my-index", [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}])

        query = {"query": {"exists": {"field": "id"}}}
        position = None
        async for hit in oc.search_after("my-index", query, sort=["id"], after=position):
            print(hit["_source"])
            position = hit["sort"]  # save this to continue later

        result = await oc.bulk_delete("my-index", ["1", "2"])
        print(f"Deleted {result.items_written} documents")


asyncio.run(read_sorted())
```

The sort must be unique for every document, for example `["created_at", "id"]`. Otherwise documents would be skipped, so
`search_after` raises `ValueError` instead.

OpenSearch uses exponential backoff by default. Tune it with `max_retries`, `backoff_factor`, and `max_backoff`:

```python
from multids.connectors.opensearch import OpenSearchConnector

oc = OpenSearchConnector(
    "http://localhost:9200",
    max_retries=5,
    backoff_factor=0.5,
    max_backoff=30.0,
)
```

## MySQL: bulk insert and fetch

```python
import asyncio
from multids.connectors.sql import MySQLConnector


async def bulk_insert():
    mysql = MySQLConnector("mysql+asyncmy://user:pass@localhost:3306/db")

    rows = [{"id": i, "name": f"name-{i}"} for i in range(1000)]
    result = await mysql.bulk_insert("users", rows, chunk_size=200)
    print(f"Inserted {result.items_written} rows")

    async for row in mysql.fetch_rows("SELECT id, name FROM users LIMIT 10"):
        print(row)

    await mysql.close()


asyncio.run(bulk_insert())
```

Sync equivalent:

```python
from multids.connectors.sync.sql import SyncMySQLConnector

mysql = SyncMySQLConnector("mysql+pymysql://user:pass@localhost:3306/db")

mysql.bulk_insert("users", [{"id": 1, "name": "alice"}], chunk_size=100)
rows = list(mysql.fetch_rows("SELECT id, name FROM users"))
mysql.close()
```

## SQL Server

SQL Server uses `MSSQLConnector` (async) or `SyncMSSQLConnector` (sync) with an ODBC connection string. An ODBC
driver must be installed on the host.

```python
import asyncio
from multids.connectors.mssql import MSSQLConnector


async def run():
    conn = MSSQLConnector(
        "DRIVER={ODBC Driver 18 for SQL Server};"
        "SERVER=localhost,1433;"
        "DATABASE=master;"
        "UID=sa;"
        "PWD=YourPassword;"
        "TrustServerCertificate=yes"
    )
    await conn.connect_pool()
    rows = await conn.fetch_rows("SELECT id, name FROM users")
    await conn.close()


asyncio.run(run())
```

## Athena: query streaming

Athena is read-only. Queries stream rows as they become available:

```python
import asyncio
from multids.connectors.athena import AthenaConnector


async def run_query():
    ac = AthenaConnector(
        region_name="eu-central-1",
        database="default",
        output_location="s3://my-bucket/athena-results/",
    )
    async for row in ac.query_stream("SELECT * FROM sample_table"):
        print(row)

    await ac.close()


asyncio.run(run_query())
```

`output_location` is where Athena stores the results. It is not needed if the workgroup has one.

## Parquet files

`multids.parquet` works with S3, Azure Blob Storage, Google Cloud Storage and local files. Install `multids[parquet]`.

```python
import asyncio
import datetime

from multids.connectors.local import LocalConnector
from multids.parquet import read_parquet, write_parquet


async def main():
    local = LocalConnector()
    records = ({"id": number, "day": datetime.date(2026, 1, 1)} for number in range(100_000))
    await write_parquet(local, records, "days.parquet")

    async for row in read_parquet(local, "days.parquet", columns=["id"]):
        if row["id"] == 99_999:
            print(row)


asyncio.run(main())
```

For object storage, pass the bucket before the key: `write_parquet(s3, records, "my-bucket", "days.parquet")`.

The column types come from the first 10,000 records (`batch_size`). A later record that does not fit raises `ValueError`
and nothing is written. That happens, for example, if a column is empty in all of the first records, or has whole numbers
there and fractions later. Then pass the types as `schema`, a `pyarrow.Schema`. Values are never rounded or cut to fit,
and UUIDs are stored as text. When reading, nanoseconds are cut to microseconds, because Python has no smaller unit.

## Passwords that change

A connector accepts a provider in place of a password or connection string. It asks the provider for each new connection,
so a rotated password is used without a restart:

```python
import asyncio
from pathlib import Path

from multids.connectors.postgres import PostgreSQLConnector
from multids.secret_providers import FileSecret


async def main():
    Path("postgres_url").write_text("postgresql://user:pass@localhost:5432/db")

    async with PostgreSQLConnector(FileSecret("postgres_url")) as postgres:
        async for row in postgres.fetch_rows("SELECT 1 AS one"):
            print(row)


asyncio.run(main())
```

| Provider | Reads | Cached for |
|----------|-------|------------|
| `AWSSecret("prod/db")` | AWS Secrets Manager; needs `multids[s3]` or `multids[sync]` | 5 minutes |
| `VaultSecret("prod/db")` | The key-value engine (version 2) of HashiCorp Vault or OpenBao | 5 minutes |
| `FileSecret("/run/secrets/db")` | A file, such as a mounted secret of Docker or Kubernetes | 10 seconds |
| `EnvironmentSecret("DB_PASSWORD")` | An environment variable | Not cached |

- **Secrets with several fields:** `field="password"` returns one of them, and `template` builds a connection string:
  `AWSSecret("prod/db", template="postgresql://{username}:{password}@{host}:{port}/{dbname}")`. Special characters are
  escaped. A secret that is plain text has the field `value`.
- **Rotation:** when a connection fails, the connector reads the secret again, whatever its age, and tries once more if it
  has changed. Open connections stay in use, because databases check the password only at the start.
- **Your own source:** pass any function without arguments that returns the value. Async connectors accept `async`
  functions too.

| Connector | Parameter |
|-----------|-----------|
| PostgreSQL, SQL Server | `dsn` |
| MySQL | `url` |
| Redis | `password`; put the user name into the URL |
| OpenSearch | `api_key`, or `basic_auth` as `"name:password"` |

S3, Athena, Azure and Google Cloud use the credential systems of their own libraries, which renew credentials themselves.

In a configuration file, or a [file with jobs](jobs.md), write the provider as a mapping. It belongs to `dsn`, or to `url` for
MySQL:

```yaml
connectors:
  orders:
    type: postgres
    settings:
      dsn:
        secret: vault   # or aws, file, environment
        path: prod/db   # secret_id for aws, name for environment
        template: postgresql://{username}:{password}@db.example.com/orders
```

## Next steps

- [Data workflows](workflows.md) — copy and transform data between connectors without buffering
- [Reliability & Observability](observability.md) — retries, timeouts, telemetry, error handling
- [API reference](api.md) — full method signatures and contracts
