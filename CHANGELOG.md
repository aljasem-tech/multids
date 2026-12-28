# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.11.0] - 2026-12-28

### Added

- **New columns in the source:** `on_new_column` of `transfer()`, `sync_changes()` and jobs decides whether a column that the destination does not have is an error, is ignored, or is added. `add_columns()` does the same separately. `multids check` names columns that differ or have become too small.
- **Many tables in one job:** `tables: ["*"]` with names or patterns, and `exclude`, copies, syncs, compares or checks all of them. Each table has its own state, lock, retries and line in the output. `multids run --parallel N` copies several at once.
- **JSON Lines files in jobs:** a `transfer` job reads and writes `.jsonl` and `.ndjson` files, like Parquet files.
- `multids check` also finds tables without a primary key, and types that `create_table` does not know, before the first run.
- Python 3.14 and 3.15.

### Changed

- **Newer versions of other packages can be installed next to multids:** SQLAlchemy 2.1, httpx 0.28 and later, aiofiles 24 and later. The oldest and newest versions are now tested every week.
- Some minimum versions were too low to work and are now correct: pydantic 2.4, asyncmy 0.2.17, greenlet 2.0.1, psycopg2-binary 2.9.5 and pyarrow 17. aioboto3 11.3 and boto3 1.28.17 are required because older ones ignore `AWS_ENDPOINT_URL`.

### Fixed

- **The async PostgreSQL connector could not read a table that was changed while it was connected**, for example after a column was added. The first read on each connection failed.
- Names of tables that need quotes, such as `"Order"` or `` `my table` ``, did not work in `transfer()`, `create_table()` and other functions that look up the columns.
- **`read()` that is closed early, for example when a job is stopped, kept its connection** until Python cleaned it up. This affected the async MySQL, PostgreSQL, SQL Server and OpenSearch connectors, and `read_json_lines()`. Closing an async MySQL stream early now also closes the connection, instead of first reading all remaining rows.

## [1.10.0] - 2026-12-28

### Added

- **Prove that a copy is right:** `compare()` reads source and destination, and reports records that are missing, extra, different or stored more than once. It works for SQL databases and OpenSearch, and changes nothing. `multids compare jobs.yaml` does it for the jobs of a file.
- **Parquet files in jobs:** a `transfer` job can load a Parquet file from S3, Azure, Google Cloud or disk into a database, and write a table or query to one. A failed export keeps the old file.
- **Jobs that run unattended:** `timeout` and `retries` for each job, and `--output json` for monitoring. A job that is still running cannot be started a second time.
- `create_table()` and `create_table=True` accept a `ParquetSource` as source.
- MariaDB is supported with the MySQL connector. Older and newer versions of each database are tested every week; see the support page.

### Fixed

- **On Python 3.11, a cancellation could be lost**, so a job sometimes went on after `SIGTERM`, Ctrl+C or a timeout, instead of stopping. `check_connector_health()` ignored a cancellation on every version of Python.
- `TIME` values of MySQL could not be written to OpenSearch.
- When OpenSearch rejects documents, the error names the reason and the field.
- `multids` commands could stop with an error on Windows if a message contained characters that the console cannot show.
- The benchmark table of the support page showed the speed of upserts from before 1.8.0.

## [1.9.0] - 2026-12-28

### Added

- **Create the destination table:** `create_table()` creates a table with the columns, types and primary key of a table in another database, for PostgreSQL, MySQL and SQL Server. `dry_run=True` returns the statement. `transfer()` and `sync_changes()` do the same with `create_table=True`. An existing table is never changed.
- **Jobs without Python code:** `multids run jobs.yaml` runs `transfer`, `sync_changes` and `sync_deletions` jobs from a file, with `--dry-run`. `multids check jobs.yaml` tests the connections and tables and explains what is wrong.
- Configuration files support MySQL, SQL Server and Athena, including secret providers.
- `discover_schema()` also reports `length`, `precision`, `scale` and `unsigned` for the columns of SQL databases.
- `transfer()` accepts the name of a table as `source_target`, not only a query, and sync connectors as destination.
- `SyncS3Connector.write_stream()` accepts `checkpoint_path` and `resume`, like the other object store connectors, and the constructor accepts `part_size`.

### Changed

- The quickstart copies a table between two databases on your computer, and the deployment example uses a file with jobs instead of a Python program.

### Fixed

- MySQL queries with a colon inside a string, a quoted name or a comment, such as `'x :name'`, failed because it was taken for a placeholder.
- **SQL Server stored times with an offset wrongly:** the offset was dropped, so `10:30+02:00` was stored as 10:30 UTC. Such times are now converted to UTC. Times in UTC or without an offset were stored correctly. **If you wrote other times with an offset to SQL Server, check them.**
- SQL Server columns of the type `DATETIMEOFFSET` could not be read.
- Records could not be written to MySQL columns with names such as `unit price`.

## [1.8.0] - 2026-12-25

### Added

- **Deleted records:** `sync_deletions()` removes the records from a SQL table or an OpenSearch index that are no longer in the source. It has a preview, and refuses to delete more than a share of the records that you can set.
- `AthenaConnector` and `SyncAthenaConnector` accept `database` and `output_location`, so `query_stream()` works with a workgroup that has no output location.

### Changed

- **Faster upserts** for PostgreSQL and SQL Server: records are sent in blocks instead of one by one. In our benchmark, they are more than ten times as fast.

### Fixed

- **OpenSearch results could be incomplete without an error:** `scroll()`, `search_after()` and `read()` now raise `ConnectorOperationError` if OpenSearch could not search every shard or timed out. **If you copied data out of OpenSearch with an earlier version, compare the number of records with the source**, and copy again if some are missing.
- Athena results lost a row at the start of a page if its first value was the name of the first column.

## [1.7.0] - 2026-12-25

### Added

- **Incremental sync:** `sync_changes()` copies only the records that are new or changed since the last run.
- **Parquet:** `multids.parquet` reads and writes Parquet files in S3, Azure Blob Storage, Google Cloud Storage and local directories. `ParquetSource` makes them a source for `transfer()`. Install `multids[parquet]`.
- **Uploads to Azure Blob Storage and Google Cloud Storage can continue after an interruption:** `write_stream()` accepts `checkpoint_path` and `resume`, as for S3.
- **Changing passwords:** the connection string of the SQL connectors, `password` of the Redis connectors, and `api_key` and `basic_auth` of the OpenSearch connectors accept a function or a provider from `multids.secret_providers`: `AWSSecret`, `VaultSecret`, `FileSecret` and `EnvironmentSecret`. A rotated password is used without creating the connector again.
- Guides for [performance](https://aljasem-tech.github.io/multids/performance/) and [deployment](https://aljasem-tech.github.io/multids/deployment/), with an example job for Docker Compose and Kubernetes.
- **Connection pools:** every connector for SQL databases, S3 and Redis accepts `pool_config`, and the SQL connectors report `pool_stats`. `PoolConfig` has the new setting `max_lifetime`, and configuration files accept `pool_max_size` and related settings.

### Changed

- `SyncPostgreSQLConnector` and `SyncMSSQLConnector` use a pool of up to 10 connections instead of one connection, so threads can share a connector. One thread still uses one connection, except while it reads a stream.
- `S3Connector` keeps its client and connections open between operations until `close()`. Before, it created a client for each operation.
- The async PostgreSQL connector needs asyncpg 0.30 or later.
- `PoolConfig` rejects a `max_size` below 1 and a `min_size` above `max_size`.

### Fixed

- **Resuming an S3 upload could write a wrong object:** `write_stream(resume=True)` added the whole stream after the parts that were already stored. Now it compares the stream with those parts, sends only the missing ones, and raises `ValueError` if the stream has other content. **Check objects that were written with `resume=True`.** A checkpoint file from an older version is ignored, and the upload starts from the beginning.
- S3 multipart uploads have parts of exactly `part_size`, and a failed or cancelled upload leaves no requests running.
- The async SQL Server connector reports a lost connection as `ConnectorConnectionError` and tries again. Before, an error of aioodbc hid the real one.
- SQLAlchemy-based connectors ignored `max_overflow` and `pool_timeout`, and `pool_stats.active` showed the size of the pool instead of the connections in use.
- `fetch_rows()` of the MySQL connectors and `fetch_iter()` of the SQL Server connectors open another connection when the server closed the first one. Before, async MySQL tried again on the closed connection, and the others did not try again.
- Errors while reading rows from the async MySQL connector are raised as `ConnectorError` types.

## [1.6.0] - 2026-12-25

### Added

- **Azure Blob Storage:** `AzureBlobConnector` and `SyncAzureBlobConnector`, with the methods of the S3 connector. Install `multids[azure]`.
- **Google Cloud Storage:** `GCSConnector` and `SyncGCSConnector`, with the methods of the S3 connector. Install `multids[gcs]`.
- **Redis:** `RedisConnector` and `SyncRedisConnector` for values with an expiry, cached lookups with `cached()`, and messages with `publish()` and `subscribe()`. Install `multids[redis]`.
- **`multids.jsonlines`** reads and writes JSON Lines objects as records. `JsonLinesSource` makes them a source for `transfer()`.

### Changed

- S3 and Athena no longer retry requests that the service rejected, such as a missing object. They now fail at once.
- S3 and Athena raise `ConnectorConnectionError` for throttling and server errors, instead of `ConnectorOperationError`.
- S3 and local `bulk_write()` raise `ValueError` for a record without a `key` or `id`.
- Local `bulk_write()`, `upsert()` and `delete()` use the directory `target`. Before, it was ignored, and files were written to the base directory.
- S3 and local `bulk_write()` store a record that has other fields next to `data` completely, instead of only `data`.

### Fixed

- **S3 and local `bulk_write()` could overwrite objects and files:** records without a `key` or `id` were numbered from zero in every call, so each batch of a `transfer()` replaced the objects of the batch before.
- S3 and local `bulk_write()` accept dates, decimals, UUIDs and bytes in records.
- S3 `upsert()` accepts `bucket`. Before, every call failed.
- **Sync S3 `write_stream()` could store an incomplete object:** after an error in the middle of an upload, the retry sent only the rest of the stream. It is no longer retried.
- Sync S3 `read_json()` raises the errors of `multids.errors`, and is retried after a connection error.

## [1.5.0] - 2026-12-25

### Added

- **S3 `delete_objects()`** deletes many objects with up to 1,000 keys per request, and reports the keys that S3 refused to delete.
- **OpenSearch `bulk_delete()`** deletes documents by id and reports failures.
- **OpenSearch `search_after()`** reads all hits in sorted order without keeping a scroll open, and can continue later. It raises `ValueError` when the sort is not unique, instead of skipping documents.
- **OpenSearch `index_exists()`**.

### Changed

- OpenSearch `delete()` returns `items_written=0` when the document does not exist.

### Fixed

- Async S3 `generate_presigned_url()` returned a coroutine instead of the URL.
- OpenSearch `delete()` reported success when the server refused the request.
- OpenSearch document ids with characters such as `/` or `?` work in `index_doc()` and `delete()`.

## [1.4.0] - 2026-12-25

### Added

- **Resume without duplicates:** `transfer()` and `stream_transfer()` accept `write_mode="upsert"`. A batch that was committed just before a crash is then written again harmlessly on resume.
- **Streaming reads from PostgreSQL:** `stream_records()`, async and sync, reads with a server-side cursor. `read()` and `transfer()` use it, so large results no longer have to fit in memory.
- JSON columns accept dictionaries and lists on every SQL connector, and lists also work for PostgreSQL arrays.
- **Named placeholders:** every SQL connector accepts `:name` placeholders filled from keyword arguments. The placeholders of each driver still work.
- **SQL Server `bulk_insert()`** accepts records as dictionaries, like the other connectors. The form with separate columns and rows still works.
- **SQL Server on Python 3.12 and 3.13.**
- Rows of the async SQL Server `fetch_rows()` can be read with `async for` as well as `await`.
- Documentation: a "When to use multids" page, complete transfer recipes, and a migration guide for the real releases. CI runs every Python example against real services.
- A guide to writing and publishing your own connector.
- Benchmarks for inserts and upserts on PostgreSQL, MySQL and SQL Server.

### Changed

- **Large writes use bounded memory:** `write_records()` and `bulk_insert()` on PostgreSQL and SQL Server now honour `batch_size`/`chunk_size` instead of loading all input first. All batches still share one transaction.
- The timeout of async bulk writes now applies to each batch instead of the whole write, so large inputs no longer fail after 30 seconds.
- `transfer()` without `resume=True` deletes an existing checkpoint file, and a damaged checkpoint raises `ValueError`. Previously the transfer silently started again from the first record.
- Errors raised by the caller's own record source are no longer wrapped in a `ConnectorError` by the SQL connectors.
- Sync PostgreSQL `write_records()` and `bulk_insert()` quote column names, like the async connector. Reserved words now work, but names must match the case used in the database.
- `delete()` and `execute()` on PostgreSQL and SQL Server report the real number of rows.
- `pyodbc` 5.0.1 and `aioodbc` 0.5 or newer are required for SQL Server.
- OpenSearch `upsert()` needs a document id: from `conflict_columns`, `_id` or `id`. A record without one raises `ValueError`.
- MySQL upserts send up to 1,000 rows per statement and are much faster.
- Async SQL Server bulk inserts send rows in blocks, like the sync connector.
- The Athena connector is labelled experimental, because it is not tested against AWS in CI.

### Fixed

- **Sync PostgreSQL value handling:** bytes, dictionaries, lists and enums were converted with `str()` and rejected, or stored wrongly in text columns.
- **Sync PostgreSQL lost writes:** rows written through `fetch_rows("INSERT ... RETURNING ...")` were never committed. The same is fixed for `INSERT ... OUTPUT` on sync SQL Server.
- **Sync PostgreSQL and SQL Server:** a failed query no longer makes the following ones fail.
- **Type conversion in transfers:** dates were converted to text and rejected by PostgreSQL, binary values from sync PostgreSQL were stored as `<memory at ...>`, decimals given as text lost digits, fractions were cut off for integer columns, and unknown boolean words became `False`.
- **Checkpoints:** the file is now replaced atomically, so a crash while saving cannot damage it.
- **Concurrent transfers:** after an error, other batches no longer keep writing in the background.
- Async PostgreSQL accepts `schema.table` names in bulk writes.
- SQL Server `TIME` values keep their fractional seconds, which the driver dropped silently.
- **OpenSearch duplicates:** `upsert()` never sent a document id, so each call added new documents. Retried bulk requests could also index a document twice.
- OpenSearch `discover_schema()` always returned an empty schema. Transfers now convert values such as MySQL's `0` and `1` for boolean fields.
- OpenSearch accepts decimals, dates and binary values, and `bulk_write()` counts documents instead of requests.
- MySQL errors about invalid values are reported as `ConnectorDataError` instead of `ConnectorConnectionError`, so they are no longer retried.
- Async PostgreSQL and SQL Server no longer open several pools when their first operations start at the same time.

### Deprecated

- `ConflictResolution.CUSTOM`, which no connector ever supported, will be removed in 2.0.

## [1.3.0] - 2026-12-25

### Added

- **Universal transfer API:** `transfer()` now supports explicit `source_target`/`destination_target`, field renaming (`schema_mapping`), per-record `transform`, `progress` callbacks, cancellation (`cancel_event`), and concurrent batch writes (`concurrency`). `transfer`, `TransferResult`, `TransferCursor`, and `stream_transfer` are exported from `multids`.
- **Streaming transfers:** `stream_transfer()` yields a `TransferProgress` snapshot after each batch. Both transfer functions can store a cursor value in the checkpoint (`cursor_field`).
- **Type conversion and validation:** `TypeConverter`, `convert_type()`, and `validate_records()` in `multids.schema`, plus `auto_convert`, `field_types`, and `validation_mode` (`strict`/`permissive`) for transfers.
- **Typed models:** `multids.models` converts records to and from Pydantic models and dataclasses, with `TypedRecordReader` and `TypedRecordWriter` wrappers. `transfer()` and `stream_transfer()` accept `source_model` and `destination_model`, and report invalid records through `records_skipped` and `validation_errors`.
- **Upsert strategies:** `upsert()` accepts `upsert_mode` and `conflict_resolution` (see `UpsertMode` and `ConflictResolution` in `multids.contracts`), including native upserts for PostgreSQL, MySQL, SQL Server, and SQLite. Records with different fields can be mixed; each one only writes the fields it contains.
- **Configuration files:** `multids.config` loads and saves YAML/JSON connector configuration with environment variable substitution.
- **Health endpoints:** `multids.health` aggregates connector health and builds `/healthz` and `/ready` responses.
- **S3:** `list_buckets()` and `generate_presigned_url()`, async and sync.
- **OpenSearch:** query builders (`build_match_query()`, `build_term_query()`, `build_range_query()`, `build_bool_query()`, `build_match_all()`) and index, alias, and settings management, async and sync.
- `PostgreSQLConnector` is now exported from `multids.connectors`.

### Changed

- `transfer()` returns a `TransferResult` instead of a `RecordCopyResult`. `records_copied` and `batches_written` are unchanged; `checkpoint` is no longer available on the result.
- `transfer()` converts values to the destination's types when its schema can be discovered. Pass `auto_convert=False` to keep the previous behaviour.
- `transfer(concurrency=...)` now writes batches in parallel. Earlier versions accepted the option but ran sequentially.
- `upsert()` on the PostgreSQL, MySQL, and SQL Server connectors now updates existing rows. It previously fell back to a plain bulk insert.
- `pydantic` and `pyyaml` are now required dependencies.

### Fixed

- **Transfer resume:** resuming the same transfer more than once no longer copies records again.
- **Bulk inserts with mixed fields:** `bulk_insert()`, `write_records()`, and PostgreSQL `copy_records_to_table()` now write each record with the fields it contains, so omitted columns get their database default. Previously only the first record's fields were used: extra fields were dropped silently, and missing ones became `NULL` or raised an error.
- **SQL Server (sync):** a failed bulk insert is now rolled back completely. Earlier batches used to stay committed.
- **Schema discovery:** `discover_schema()` now works on async PostgreSQL and MySQL 8, reports primary keys on PostgreSQL and SQL Server, accepts `schema.table` names, and only looks in the current database on MySQL.
- **Documentation:** removed references to the deleted `multids.ai` module and corrected the MySQL and PostgreSQL `fetch_rows` examples.

## [1.2.0] - 2026-12-05

### Added

- **Reliability hardening:** `multids.reliability` module with circuit breakers (`CircuitBreaker`/`CircuitBreakerConfig`), dead letter queue (`DeadLetterQueue` with replay and `max_retries`), token-bucket rate limiting (`TokenBucketRateLimiter`), health checks (`check_connector_health` → `HealthStatus`), Prometheus metrics (`MetricsCollector` → `prometheus_text()`), correlation IDs (`CorrelationID` context manager via `contextvars`), and graceful shutdown (`ShutdownCoordinator`).
- **Centralized schema type mapping:** `multids.schema` module with canonical `map_sql_type()` and `map_opensearch_type()` functions, plus `validate_record()` and `coerce_record()` helpers. All SQL (SQL Server/PostgreSQL/MySQL, async + sync) and OpenSearch connectors now delegate to these shared functions.
- **Docker Compose:** `docker-compose.yml` for local integration tests (MinIO, PostgreSQL, OpenSearch).
- **Migration guide:** `docs/migration.md` for upgrading to multids 2.0.0.

### Removed

- **AI hook module:** Deleted `multids.ai` (`AIClientInterface`, `OpenAIClient`) and `tests/test_ai_hooks.py`; removed `ai` extra and `openai` optional dependency from `pyproject.toml`.

### Changed

- Package version bumped to `1.2.0` (minor, backward-compatible additions).

## [1.1.0] - 2026-12-05

### Added

- **Connector capability detection:** `Capabilities` dataclass (`read`, `write`, `streaming`, `bulk_write`, `transactions`, `upsert`) exposed via `connector.capabilities` on all 14 built-in connectors (async + sync).
- **Unified read/write API:** `read()`, `write()`, `bulk_write()`, `delete()`, `upsert()` on `Connector` and `SyncConnector` protocols, implemented across local, S3, Athena, OpenSearch, SQL, MySQL, PostgreSQL, and SQL Server connectors.
- **Schema discovery + type conversion:** `discover_schema(target)` on all connectors with `SchemaDescription`/`SchemaField`; native→multids type mapping via `_map_sql_type()` (SQL) and `_map_opensearch_type()` (OpenSearch).
- **Resumable transfer API:** `transfer()` in `multids.workflows` with batching, `FileCheckpointStore` JSON persistence, and `resume=True` to skip already-copied records after interruption.
- **Pluggable connector architecture:** `PluginRegistry` + `ConnectorPlugin`, `multids.connectors` entry-point discovery, `register_connector` decorator, `get_connector`/`get_sync_connector`/`create_connector`/`create_sync_connector` factories; built-in connectors pre-registered.
- **Connection pooling:** `PoolConfig`/`PoolStats` dataclasses; `pool_config` parameter and `pool_stats` property on SQL connectors (SQLAlchemy QueuePool) and OpenSearch connectors (httpx limits), async + sync.

### Changed

- Package version bumped to `1.1.0` (minor, backward-compatible additions).

## [1.0.0] - 2026-11-30

First stable release. All Phase 1–5 exit criteria pass: contract conformance,
retry safety, observability parity, real-service validation, packaging, and
benchmark baselines.

### Added

- **PostgreSQL connector** (async + sync): `PostgreSQLConnector` (asyncpg) and `SyncPostgreSQLConnector` (psycopg2)
  with standard record operations (`fetch_rows`, `execute`, `bulk_insert`, `write_records`) plus native COPY-protocol
  bulk inserts via `copy_records_to_table` for high-throughput ingestion. Supports transactions, rollback, and
  schema-qualified tables. Install with `pip install multids[postgres]`.
- `map_postgres_error` in `multids.error_mapping` for normalizing asyncpg/psycopg2 exceptions.
- **Sync OpenSearch connector:** `SyncOpenSearchConnector` (`multids.connectors.sync.opensearch`) completes the sync
  matrix. Mirrors the async `OpenSearchConnector` API — `index_doc`, `bulk_index`, `search`, `scroll`, `write_records`,
  `ping` — using a synchronous `httpx.Client`, with retry/timeout parity and API-key / basic-auth support.
- **Workflow recipe tests:** `tests/test_workflow_recipes.py` exercises all four documented cross-connector flows
  (local-to-S3, S3-to-OpenSearch, Athena-to-SQL, SQL-to-OpenSearch) with explicit cancellation, partial-failure,
  and checkpoint semantics against in-memory fakes.
- CI: PostgreSQL integration tests against a `postgres:16` container on Python 3.11–3.13.
- CI: `postgres` extra added to the packaging job matrix.

### Fixed

- Benchmark: updated `opensearch_bulk` baseline to 8274.2 docs/s after httpx 0.24 -> 0.27 dependency bump; no code
  regression in connector or benchmark (unchanged since baseline commit 9256e8d).

## [1.0.0rc2] - 2026-11-30

### Added

- **PostgreSQL connector** (async + sync): `PostgreSQLConnector` (asyncpg) and `SyncPostgreSQLConnector` (psycopg2)
  with standard record operations (`fetch_rows`, `execute`, `bulk_insert`, `write_records`) plus native COPY-protocol
  bulk inserts via `copy_records_to_table` for high-throughput ingestion. Supports transactions, rollback, and
  schema-qualified tables. Install with `pip install multids[postgres]`.
- `map_postgres_error` in `multids.error_mapping` for normalizing asyncpg/psycopg2 exceptions.
- **Sync OpenSearch connector:** `SyncOpenSearchConnector` (`multids.connectors.sync.opensearch`) completes the sync
  matrix. Mirrors the async `OpenSearchConnector` API — `index_doc`, `bulk_index`, `search`, `scroll`, `write_records`,
  `ping` — using a synchronous `httpx.Client`, with retry/timeout parity and API-key / basic-auth support.
- **Workflow recipe tests:** `tests/test_workflow_recipes.py` exercises all four documented cross-connector flows
  (local-to-S3, S3-to-OpenSearch, Athena-to-SQL, SQL-to-OpenSearch) with explicit cancellation, partial-failure,
  and checkpoint semantics against in-memory fakes.
- CI: PostgreSQL integration tests against a `postgres:16` container on Python 3.11–3.13.
- CI: `postgres` extra added to the packaging job matrix.

### Fixed

- Benchmark: updated `opensearch_bulk` baseline to 8274.2 docs/s after httpx 0.24 -> 0.27 dependency bump; no code
  regression in connector or benchmark (unchanged since baseline commit 9256e8d).

## [1.0.0rc1] - 2026-11-22

First release candidate for 1.0.0. All Phase 1–5 exit criteria pass in CI:
contract conformance, retry safety, observability parity, real-service
validation, and packaging/hardening. This RC is published for feedback from
real workloads; only correctness, security, packaging, documentation, and
performance-regression fixes will be accepted during the stabilization window.

### Added

- **Retry safety and idempotency (Phase 2):** `RetryConfig` with per-operation timeouts, `retry_async`/`retry_sync`,
  and `run_operation`/`run_operation_sync` helpers. Non-idempotent writes (`bulk_insert`, `write_records`) are bounded
  by a timeout but never retried, preventing duplicate rows. S3 multipart abort/resume and workflow `checkpoint`
  callbacks let callers persist resume offsets.
- **Observability (Phase 3):** shared telemetry with a closed event schema (`start`/`completion`/`retry`/`failure`),
  backend-exception mapping to `multids.errors` (`map_sqlalchemy_error`, `map_botocore_error`, `map_pyodbc_error`),
  and optional `tracer`/`metrics` callbacks. Telemetry carries no payloads, SQL, or credentials.
- **Real-service validation (Phase 4):** opt-in CI suites for S3 (MinIO), MySQL, SQL Server, OpenSearch, and Athena,
  covering auth, pagination, large streams, Unicode, cleanup, and failure recovery. Reproducible benchmarks with
  recorded baselines for SQL batch, S3 transfer, and OpenSearch bulk.
- **Hardening (Phase 5):** mypy configuration and CI type-check, `py.typed` marker, build + twine verification,
  `greenlet` declared as an optional dependency, and `docs/phase5-hardening.md`.
- Contract-conformance tests covering every async/sync connector against the object-storage and record reader/writer
  protocols, including context-manager and idempotent-close behaviour.
- `write_records` and `bulk_insert` on `SQLConnectorBase` and `SyncSQLConnectorBase`, returning real affected-row and
  bulk counts; `execute` / `execute_statement` now return a populated `WriteResult`.

### Changed

- SQL connectors create their SQLAlchemy engine lazily on first use instead of at construction, so optional DBAPI
  drivers are only imported when an operation actually runs.
- Documentation rewritten for public users: accurate runnable examples, sync coverage, error handling, and a complete
  API reference.

### Fixed

- SQL connectors no longer fail to import when only the synchronous SQLAlchemy layer is available: `text` is imported
  independently of the asyncio layer, and a clear `ConnectorDependencyError` is raised on first use if greenlet /
  asyncio support is missing. Added `greenlet` to the `mysql` and `all` extras.
- S3 `complete_multipart_upload` no longer sends the internal `size` field, which botocore rejects.
- S3 stream cleanup handles both sync and async `StreamingBody.close()` across aiobotocore versions.
- Replaced the withdrawn `minio/minio` Docker image with the `pgsty/silo` drop-in fork in CI workflows.

## [0.2.1] - 2026-08-15

### Added

- Typed connector capability contracts and explicit operation result types.
- Data-movement workflows for byte streams and record pipelines.
- A local-file CLI with `ping`, `copy`, and configuration validation commands.
- Optional dependency extras, a support matrix, compatibility policy, opt-in real-service integration checks, and
  benchmark helpers.

### Changed

- Aligned local and S3 object operations, added cursor-pagination helpers, and introduced consistent connector
  lifecycles.
- Added OpenSearch retry/backoff, structured retry logs, and typed errors.
- Made backend dependencies optional and updated documentation examples and CI validation.

## [0.1.0] - 2025-12-06

### Added

- Initial release of `multids`.
- Async connectors for:
    - AWS S3 (multipart upload support, resumable uploads).
    - OpenSearch (using `httpx`).
    - AWS Athena (using `aiobotocore`/`aioboto3`).
    - SQL: MySQL (`asyncmy`), SQL Server (`aioodbc`), Generic SQLAlchemy support.
    - Local filesystem.
- Abstractions for `Connector`, `FileStorage`, `VectorDatabase`.
- Integrations with OpenAI for AI hooks.
- JSON support: `read_json` and `write_json` methods in `LocalConnector` and `S3Connector` with proper Unicode handling.
- Unicode support: `OpenSearchConnector` explicitly preserves non-ASCII characters (e.g., German, Chinese) during
  indexing.
