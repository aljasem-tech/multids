# Migration guide

What to check when you upgrade `multids`. Find your current version and read every section above it. The
[changelog](https://github.com/aljasem-tech/multids/blob/main/CHANGELOG.md) lists all changes.

## From 1.10 to 1.11

No code and no job file has to change.

| Area | What changed | What to do |
|------|--------------|------------|
| Packages | At least pydantic 2.4, asyncmy 0.2.17, greenlet 2.0.1, psycopg2-binary 2.9.5 and pyarrow 17 are required, because older versions did not work, and aioboto3 11.3 and boto3 1.28.17, because older ones ignore `AWS_ENDPOINT_URL`. | Nothing, `pip` installs them. |
| `multids check` | It fails for jobs that would fail when they run: the destination lacks a column, or `create_table` finds no primary key or no type. | Correct the job, or set [`on_new_column`](workflows.md#when-the-source-gets-a-new-column). |

## From 1.9 to 1.10

No code has to change. If you run jobs from a file:

| Area | What changed | What to do |
|------|--------------|------------|
| `multids run`, overlapping runs | A job that is still running cannot be started a second time. The second run fails with the exit code 1. | Nothing. If you used `flock`, you can remove it. |
| `multids run`, new files | There is a small `.lock` file next to each state or checkpoint file. | Nothing. It can stay. |

If you wrote times to SQL Server with a version before 1.9, or copied data out of OpenSearch with one before 1.8,
[`compare`](workflows.md#compare-source-and-destination) finds the records that are wrong or missing.

## From 1.8 to 1.9

**If you wrote times with an offset other than UTC to SQL Server, check them.** Earlier versions dropped the offset, so
`10:30+02:00` was stored as 10:30 UTC. Times in UTC or without an offset are not affected.

| Area | What changed | What to do |
|------|--------------|------------|
| SQL Server, times with an offset | They are converted to UTC, as `transfer()` already did for `DATETIME2`. This also applies to parameters of queries. | If you relied on the local time in a `DATETIME` or `DATETIME2` column, remove the offset first: `value.replace(tzinfo=None)`. |

## From 1.7 to 1.8

**If you copied data out of OpenSearch with an earlier version, compare the number of records with the
source**, and copy again if some are missing.

| Area | What changed | What to do |
|------|--------------|------------|
| OpenSearch `scroll()`, `search_after()` and `read()` | If OpenSearch could search only some shards, or timed out, they raise `ConnectorOperationError`. Before, the other records were missing without a notice. | Nothing, or handle the error like any other failed search. |
| Upserts on SQL Server | A block of records is written with an `UPDATE` and an `INSERT` instead of one pair per record. | If triggers of the table expect single rows, check that they handle several. |

## From 1.6 to 1.7

**If you used `resume=True` for uploads to S3, check those objects.** Earlier versions added the whole stream after the
parts that were already stored, so the object could contain data twice. Compare its size with the source.

| Area | What changed | What to do |
|------|--------------|------------|
| S3 `write_stream(resume=True)` | Pass the whole stream from its beginning, as the documentation always showed. Other content raises `ValueError`. | If you passed only the rest of the stream, pass all of it. |
| S3 checkpoint files | They have a new format. A file from an older version is ignored, and the upload starts again. | Remove unfinished uploads of older versions, for example with a lifecycle rule. |
| `S3Connector` | It keeps its connections open until `close()`. | Call `close()` or use `async with`. Otherwise Python can warn about unclosed connections. |
| Sync PostgreSQL and SQL Server | They use a pool of up to 10 connections, so threads can share a connector. Session settings, such as `SET search_path`, apply to one connection only. | For one connection as before, pass `pool_config=PoolConfig(max_size=1)`, and do not run statements while you read a stream. Put session settings into the connection string. |
| asyncpg | The async PostgreSQL connector needs version 0.30 or later. | Update it if you pin an older version. |
| `PoolConfig` | `max_size` must be at least 1, and `min_size` not above `max_size`. MySQL uses `max_overflow` and `pool_timeout`, which were ignored. | Check your values. |

## From 1.5 to 1.6

No API was removed.

| Area | What changed | What to do |
|------|--------------|------------|
| S3 and Athena retries | Rejected requests, such as a missing object or denied access, fail at once. Before, they were sent four times. Throttling and server errors are still retried. | Nothing, unless you relied on retries to wait until an object exists. |
| S3 and Athena error types | Throttling and server errors raise `ConnectorConnectionError` instead of `ConnectorOperationError`. | Check code that catches `ConnectorOperationError` for them. |
| S3 and local `bulk_write()` | A record without a `key` or `id` raises `ValueError`. Before, it was named by its position in the call, so later calls replaced the objects of earlier ones. | Add a `key` or `id` to each record, for example with `transform`. |
| Local `bulk_write()`, `upsert()` and `delete()` | They use the directory `target`. Before, files were written to the base directory. | Look for the files in `target`, or pass `""` to keep them in the base directory. |
| `bulk_write()` records with `data` | Only records with nothing but `key`, `id` and `data` store `data` itself. Others are stored completely, as JSON; before, the other fields were lost. | Remove the other fields if you want only `data`. |
| Sync S3 `write_stream()` | It is no longer repeated after an error, because the stream is already used up. | Catch the error and call it again with a new stream. |

## From 1.4 to 1.5

| Area | What changed | What to do |
|------|--------------|------------|
| OpenSearch `delete()` | It raises an error when the server refuses the request, and returns `items_written=0` for a missing document. Both were reported as success before. | Check code that relies on the result. |
| OpenSearch document ids | `index_doc()` and `delete()` escape ids in the URL. | Pass ids unescaped. |

## From 1.3 to 1.4

No API was removed. Check these points:

| Area | What changed | What to do |
|------|--------------|------------|
| `transfer()` checkpoints | Without `resume=True`, an existing checkpoint is deleted. A damaged one raises `ValueError` instead of starting again. | Pass `resume=True` to continue a transfer. |
| Sync PostgreSQL | Column names are quoted in `write_records()` and `bulk_insert()`. | Use the same upper and lower case as in the table. |
| Record sources | An error from your own generator is raised unchanged, not wrapped in `ConnectorError`. | Catch your own exception type. |
| `delete()` and `execute()` on PostgreSQL and SQL Server | They report the real number of rows. `delete()` of a missing row returns 0. | Check code that compares `items_written`. |
| OpenSearch `upsert()` | It uses `conflict_columns`, `_id` or `id` as the document `_id`. A record without one raises `ValueError`. Before, every call added new documents. | Add a key to each record. Remove duplicates that earlier versions created. |
| OpenSearch `bulk_write()` | `items_written` counts documents, not requests. | Check code that uses the number. |
| SQL Server drivers | `pyodbc` 5.0.1 and `aioodbc` 0.5 or newer are required. They also support Python 3.12 and 3.13. | Reinstall `multids[sqlserver]`. |
| `ConflictResolution.CUSTOM` | Deprecated, because no connector ever supported it. | Use `LATEST_WINS`, or change the records before the upsert. |

New and optional: `:name` placeholders work on every SQL connector, SQL Server's `bulk_insert()` accepts dictionaries,
and `transfer(write_mode="upsert")` makes a resumed transfer free of duplicates.

## From 1.2 to 1.3

| Area | What changed | What to do |
|------|--------------|------------|
| `transfer()` result | It returns a `TransferResult`. `records_copied` and `batches_written` are unchanged; `checkpoint` is gone. | Pass `checkpoint_path` to store the position. |
| Type conversion | `transfer()` converts values to the types of the destination. | Pass `auto_convert=False` for the old behaviour. |
| Concurrency | `transfer(concurrency=...)` really writes in parallel; it was ignored before. | Use `1` if the order of the writes matters. |
| `upsert()` on SQL connectors | It updates existing rows; it was a plain insert before. | Make sure that the table has a primary key, or pass `conflict_columns`. |
| Dependencies | `pydantic` and `pyyaml` are always installed. | Check version conflicts with your own pins. |

## From 1.1 to 1.2

- **`multids.ai` was removed**, together with the `ai` extra. Call your AI provider's library directly.
- The additions, such as circuit breakers and rate limiting, are optional. See
  [Reliability & Observability](observability.md).

## About version 2.0.0

Earlier copies of this page described an upgrade to 2.0.0. That version was never released; its changes are part of 1.2.
