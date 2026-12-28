# API reference

## Errors

All connectors raise exceptions from `multids.errors`. Catch the base class to handle any connector failure, or a
specific subclass for targeted handling.

| Exception                    | Base                    | When it is raised                                             |
|------------------------------|-------------------------|---------------------------------------------------------------|
| `ConnectorError`             | `Exception`             | Base class for every connector error                          |
| `ConnectorDependencyError`   | `ConnectorError`        | An optional dependency (driver) is not installed              |
| `ConnectorConnectionError`   | `ConnectorError`        | Backend unreachable or timed out after retries (safe to retry)|
| `ConnectorOperationError`    | `ConnectorError`        | Backend rejected a valid request                              |
| `ConnectorSchemaError`       | `ConnectorOperationError`| Request or result shape is wrong                             |
| `ConnectorDataError`         | `ConnectorOperationError`| A row or document was rejected by the backend                |

```python
from multids.errors import ConnectorError, ConnectorConnectionError

try:
    ...
except ConnectorConnectionError:
    ...  # transient; safe to retry
except ConnectorError:
    ...  # any other connector failure
```

## Core interfaces

Every connector implements one or more of these protocols from `multids.interfaces`:

| Protocol            | Methods                                              |
|---------------------|------------------------------------------------------|
| `Readable`          | `read_stream(...)`, `read_bytes(...)`                |
| `Writable`          | `write_stream(stream, ...)`, `write_bytes(data, ...)`|
| `Connector`         | `close()`, `ping()`                                  |
| `SyncReadable`      | `read_stream(...)`, `read_bytes(...)` (sync)         |
| `SyncWritable`      | `write_stream(...)`, `write_bytes(...)` (sync)       |
| `SyncConnector`     | `close()`, `ping()` (sync)                           |

All connectors support `async with` (async) or `with` (sync) as appropriate. `close()` is idempotent.

## Typed contracts

`multids.contracts` defines the capability protocols and result types:

| Contract / type                          | Purpose                                                            |
|------------------------------------------|--------------------------------------------------------------------|
| `ObjectRef`, `ObjectInfo`, `ObjectPage`  | Portable object metadata and cursor pagination                     |
| `AsyncObjectStorage` / `SyncObjectStorage`| `read_object`, `write_object`, `list_object_page`, `delete_object_ref` |
| `AsyncRecordReader` / `AsyncRecordWriter`| `stream_records`, `write_records` (and sync equivalents)           |
| `WriteResult`                            | Reports `items_written`, `bytes_written`, `failed_items`, checkpoint |
| `BulkWriteResult`                        | Bulk-operation summary with per-item failures and continuation     |

## Connector constructors and key methods

### LocalConnector (async)

```text
LocalConnector(base_path=None)
```

| Method                                                        | Description                              |
|---------------------------------------------------------------|------------------------------------------|
| `read_stream(path, chunk_size=65536)`                         | Yield file bytes in chunks               |
| `read_bytes(path)`                                            | Read a whole file                        |
| `write_stream(stream, path)`                                  | Write a byte stream to a file            |
| `write_bytes(data, path)`                                     | Write bytes to a file                    |
| `read_json(path)` / `write_json(data, path, indent=2)`        | JSON helpers (Unicode preserved)         |
| `list_keys(prefix="", recursive=True)`                        | Yield file paths under a prefix          |
| `delete_object(path, missing_ok=False)`                       | Delete a file                            |

### S3Connector (async)

```text
S3Connector(
    aws_region=None, region_name=None, endpoint_url=None,
    part_size=8388608, max_concurrency=4,
    min_multipart_upload_size=5242880,
    enforce_min_part_size=False, spill_to_disk_threshold=33554432,
    max_retries=3, backoff_factor=0.5, max_backoff=30.0, timeout=300.0,
    telemetry=None, pool_config=None,
)
```

| Method                                                                     | Description                                     |
|----------------------------------------------------------------------------|-------------------------------------------------|
| `read_stream(bucket, key)` / `read_bytes(bucket, key)`                     | Streaming / full reads                          |
| `write_stream(stream, bucket, key, *, checkpoint_path=None, resume=False, force_multipart=False, progress_callback=None)` | Multipart upload with optional resume |
| `write_bytes(data, bucket, key)`                                           | Single PUT or multipart (automatic)             |
| `write_json(data, bucket, key)` / `read_json(bucket, key)`                 | JSON helpers                                    |
| `list_keys(bucket, prefix="")`                                             | Paginated key listing                           |
| `delete_object(bucket, key)`                                               | Delete an object                                |
| `delete_objects(bucket, keys)`                                             | Delete many objects; reports refused keys       |
| `generate_presigned_url(bucket, key, expiration=3600, method="GET")`       | Temporary URL for a download or upload (`PUT`)  |

### AzureBlobConnector and GCSConnector (async)

```text
AzureBlobConnector(
    connection_string=None, *, account_url=None, credential=None,
    part_size=8388608, max_concurrency=4,
    max_retries=3, backoff_factor=0.5, max_backoff=30.0, timeout=300.0, telemetry=None,
)
GCSConnector(
    project=None, *, credentials=None, credentials_path=None, endpoint_url=None,
    part_size=8388608, max_concurrency=4,
    max_retries=3, backoff_factor=0.5, max_backoff=30.0, timeout=300.0, telemetry=None,
)
```

Both have the methods of `S3Connector`. `write_stream` accepts `checkpoint_path` and `resume`, but no progress callback.
`bucket` is the container on Azure. See [Usage](usage.md#azure-blob-storage-and-google-cloud-storage) for credentials.

`bulk_write(prefix, records, bucket=...)` and `upsert(...)` store one object per record, named by its `key` or `id`, so
the connectors can be the destination of `transfer()`. A record without a key raises `ValueError`.

### RedisConnector (async)

```text
RedisConnector(
    url="redis://localhost:6379/0",
    *, password=None, max_retries=3, backoff_factor=0.5, max_backoff=30.0, timeout=30.0, telemetry=None, pool_config=None,
)
```

| Method                                              | Description                              |
|-----------------------------------------------------|------------------------------------------|
| `get(key)` / `set(key, value, ttl=None)`            | Read and store bytes; `ttl` is in seconds |
| `get_json(key)` / `set_json(key, value, ttl=None)`  | JSON helpers                             |
| `get_many(keys, batch_size=1000)` / `set_many(values, ttl=None, batch_size=1000)` | Many keys with few requests |
| `delete_keys(keys)` / `list_keys(prefix="")`        | Delete and list keys                     |
| `cached(key, load, ttl=None)`                       | Return the cached value, or call `load` and store its result |
| `publish(channel, message)`                         | Send a message; returns the number of receivers |
| `subscribe(*channels)`                              | Async-iterate over messages with `channel` and `data` |

### OpenSearchConnector (async)

```text
OpenSearchConnector(
    base_url, api_key=None, basic_auth=None,
    timeout=30.0, max_retries=3, backoff_factor=0.5, max_backoff=30.0,
    telemetry=None, pool_config=None,
)
```

| Method                                              | Description                              |
|-----------------------------------------------------|------------------------------------------|
| `index_doc(index, doc)`                             | Index a single document                  |
| `bulk_index(index, docs, chunk_size=500)`           | Bulk index with per-item failure reporting|
| `search(index, query, size=10)`                     | Search; returns the raw response         |
| `scroll(index, query, scroll="1m")`                 | Async-iterate over a fixed snapshot of the results |
| `search_after(index, query, sort, after=None, page_size=1000)` | Async-iterate in sorted order; can stop and continue later |
| `upsert(index, docs)`                               | Insert or replace documents by id        |
| `delete(index, id)` / `bulk_delete(index, ids)`     | Delete one or many documents by id       |
| `index_exists(index)`, `create_index(index, ...)`, `delete_index(index)` | Manage indices |

### SQLConnectorBase / MySQLConnector (async)

```text
MySQLConnector(url, *, max_retries=3, backoff_factor=0.5, max_backoff=30.0, timeout=30.0, telemetry=None, pool_config=None)
```

| Method                                              | Description                              |
|-----------------------------------------------------|------------------------------------------|
| `execute(statement, **params)`                      | Run a statement; returns `WriteResult`   |
| `fetch_rows(query, **params)`                       | Fetch rows as dicts                      |
| `bulk_insert(table, rows, chunk_size=1000)`         | Bulk insert; returns `BulkWriteResult`   |
| `stream_records(query)` / `write_records(table, records)` | Record-reader/writer contract     |

### PostgreSQLConnector (async)

```text
PostgreSQLConnector(dsn, ...)
```

It has the methods of `MySQLConnector`. `bulk_insert` and `write_records` use COPY.

### MSSQLConnector (async)

```text
MSSQLConnector(dsn, ..., max_retries=3, telemetry=None, pool_config=None)
```

| Method              | Description                          |
|---------------------|--------------------------------------|
| `connect_pool()`    | Create the ODBC connection pool; optional |
| `fetch_rows(query, **params)` | Fetch rows as dicts; use `await` or `async for` |
| `execute(statement, **params)` | Run a statement; returns `WriteResult` |
| `bulk_insert(table, rows, chunk_size=1000)` | Bulk insert; returns `BulkWriteResult` |
| `stream_records(query)` / `write_records(table, records)` | Record-reader/writer contract |
| `close()`           | Close the pool                       |

### Connection pools and passwords

| Name | Purpose |
|------|---------|
| `pool_config=PoolConfig(...)` | Limits of the connection pool; see [Performance](performance.md#connections) |
| `pool_stats` | `active`, `idle` and `max_size` of a SQL or OpenSearch connector |
| `multids.secret_providers` | `AWSSecret`, `VaultSecret`, `FileSecret`, `EnvironmentSecret`; see [Passwords that change](usage.md#passwords-that-change) |

### Query parameters

Every SQL connector accepts `:name` placeholders, filled from keyword arguments of the same name:

```python
async for row in postgres.fetch_rows("SELECT * FROM orders WHERE id > :min_id", min_id=2):
    print(row)
```

Always pass values this way instead of formatting them into the query. The placeholders of each driver still work:

| Connector              | Driver style   | Values                                     |
|------------------------|----------------|--------------------------------------------|
| PostgreSQL (async)     | `$1`           | Keyword arguments, in the order of the query |
| PostgreSQL (sync)      | `%s`, `%(name)s` | A sequence or mapping as second argument |
| SQL Server             | `?`            | A sequence as second argument              |

### Upsert

`upsert(target, records, conflict_columns=[...])` inserts new records and updates existing ones. Without
`conflict_columns`, the primary key of the table is used; OpenSearch uses `_id` or `id`.

### AthenaConnector (async, read-only)

```text
AthenaConnector(
    region_name=None, workgroup=None, poll_interval=1.0, max_wait=300.0, ...,
    database=None, output_location=None,
)
```

| Method                                              | Description                              |
|-----------------------------------------------------|------------------------------------------|
| `query_stream(sql, database=None)`                  | Async-iterate over result rows           |

## Sync connectors

Sync twins live under `multids.connectors.sync` and mirror the async API with blocking calls:

| Sync connector          | Async counterpart     |
|-------------------------|-----------------------|
| `SyncLocalConnector`    | `LocalConnector`      |
| `SyncS3Connector`       | `S3Connector`         |
| `SyncAzureBlobConnector` | `AzureBlobConnector` |
| `SyncGCSConnector`      | `GCSConnector`        |
| `SyncOpenSearchConnector` | `OpenSearchConnector` |
| `SyncPostgreSQLConnector` | `PostgreSQLConnector` |
| `SyncMySQLConnector`    | `MySQLConnector`      |
| `SyncMSSQLConnector`    | `MSSQLConnector`      |
| `SyncAthenaConnector`   | `AthenaConnector`     |
| `SyncRedisConnector`    | `RedisConnector`      |


## Workflows

`multids.workflows` provides connector-agnostic orchestration:

| Helper                                        | Purpose                                                        |
|-----------------------------------------------|----------------------------------------------------------------|
| `copy_stream(source, dest, ...)`              | Stream bytes between two connectors without buffering          |
| `copy_records(records, write_batch, ...)`     | Batch records to a destination writer with a summary           |
| `map_records(records, fn, concurrency=N)`     | Transform records (sync or async fn), order-preserving         |
| `filter_records(records, predicate)`          | Filter records                                                 |
| `batch_records(records, size=N)`              | Group records into batches                                     |
| `transfer(source, destination, ...)`          | Copy records with type conversion, checkpoints and resume      |
| `create_table(source, destination, ...)`      | Create a table like the one in another database; import it from `multids` |
| `add_columns(source, destination, ...)`       | Add the columns that the destination table does not have; import it from `multids` |
| `sync_changes(source, destination, ...)`      | Copy only new and changed records; import it from `multids`    |
| `compare(source, destination, ...)`          | Find missing, extra and different records; import it from `multids` |
| `sync_deletions(source, destination, ...)`    | Delete the records that are no longer in the source; import it from `multids` |
| `stream_transfer(source, destination, ...)`   | Like `transfer`, but yields the progress after each batch      |

`multids.jsonlines` reads and writes JSON Lines in object storage and local files, holding only a small part in memory:

| Helper                                        | Purpose                                                        |
|-----------------------------------------------|----------------------------------------------------------------|
| `read_json_lines(connector, bucket, key)`     | Yield the value of each line                                   |
| `write_json_lines(connector, records, bucket, key)` | Write records as one object; returns their number        |
| `JsonLinesSource(connector, bucket)`          | Source for `transfer()`, with the key as `source_target`       |

`multids.parquet` does the same for Parquet files, through a temporary file on disk:

| Helper                                        | Purpose                                                        |
|-----------------------------------------------|----------------------------------------------------------------|
| `read_parquet(connector, bucket, key, columns=None, batch_size=10_000)` | Yield each row as a dictionary       |
| `write_parquet(connector, records, bucket, key, schema=None, compression="snappy")` | Write records as one file; returns their number |
| `ParquetSource(connector, bucket, columns=None)` | Source for `transfer()`, with the key as `source_target`    |

Leave out `bucket` for local files.

## Telemetry

`multids.telemetry.Telemetry` provides structured events. Inject it into any connector via `telemetry=`:

```python
from multids.connectors.s3 import S3Connector
from multids.telemetry import Telemetry, TelemetryEvent

def tracer(event: TelemetryEvent) -> None:
    ...  # forward to your tracing backend

conn = S3Connector(telemetry=Telemetry(tracer=tracer))
```

See [Reliability & Observability](observability.md) for the event schema and redaction guarantees.
