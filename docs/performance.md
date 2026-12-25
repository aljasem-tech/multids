# Performance

What to change when a transfer is too slow or uses too much memory. The numbers on this page come from 30,000 small rows
with both databases on one laptop. They show which settings matter; measure with your own data and network.

## Start here

1. **Find the slow side.** Read the source without writing (`async for row in mysql.fetch_rows(...)`), and compare the
   time with the whole transfer.
2. **Prefer inserts for a first load.** From MySQL to PostgreSQL, inserts copied about 27,500 rows per second and upserts
   about 13,700.
3. **Only copy what has changed.** After the first load, use
   [`sync_changes()`](workflows.md#copy-only-what-has-changed).

## Settings of `transfer()`

| Setting | Effect | Measured |
|---------|--------|----------|
| `batch_size` (1,000) | Larger batches need fewer requests and more memory. | 100: 17,800 rows/s. 1,000: 27,500 rows/s. 5,000: 29,200 rows/s. |
| `concurrency` (1) | Writes this many batches at the same time, in any order. It helps when the destination is slow or far away. | Upserts with 4: 23,800 instead of 13,700 rows/s. Inserts: no gain, because reading was the limit. |
| `auto_convert` (`True`) | Converts each value to the type of the destination. | No clear difference. Leave it on. |

For memory, count `batch_size` × (`concurrency` + 1) records.

## Connections

Create one connector for each database and share it. A new connector for each request opens a new connection each time.

```python
import asyncio
from multids.connectors.postgres import PostgreSQLConnector
from multids.contracts import PoolConfig


async def main():
    config = PoolConfig(max_size=20, pool_timeout=10, max_lifetime=1800)
    async with PostgreSQLConnector("postgresql://user:pass@localhost:5432/db", pool_config=config) as postgres:
        async for row in postgres.fetch_rows("SELECT 1 AS one"):
            print(row, postgres.pool_stats)


asyncio.run(main())
```

| Setting | Meaning | Used by |
|---------|---------|---------|
| `max_size` (10) | Most connections at the same time | SQL connectors, S3, Redis |
| `min_size` (1) | Connections that are opened at the start | Async PostgreSQL and SQL Server |
| `max_overflow` (10) | More connections for short peaks, on top of `max_size` | MySQL |
| `pool_timeout` (30) | Seconds to wait for a free connection | SQL connectors except async SQL Server, Redis |
| `max_lifetime` (none) | Replace connections after this many seconds. Set it below the idle limit of a firewall or of the server | All SQL connectors except async PostgreSQL |
| `max_keepalive`, `keepalive_expiry` | Idle connections to keep, and for how long | OpenSearch |

- **How many?** At least one for each task or thread that works at the same time. With 10 threads and a query of 20 ms,
  1 connection ran 30 queries per second, 4 ran 113, and 10 ran 217. The server has a limit for all programs together
  (PostgreSQL: 100 by default), so count every process.
- **Threads:** the sync connectors can be shared between threads. In async code, use one connector for each event loop.
- **Is it full?** `pool_stats` shows `active`, `idle` and `max_size`. If `active` is always at the limit, increase
  `max_size`, or look for iterators that are not read to the end: they keep their connection.
- **Azure, Google Cloud and Athena** have no pool settings. `max_concurrency` limits parallel requests to Azure and
  Google Cloud.
- **SQL Server:** the ODBC driver manager has a pool of its own. Set `pyodbc.pooling = False` before the first connection
  if closed connections must disappear from the server at once.

In a configuration file, the settings are `pool_max_size`, `pool_min_size`, `pool_timeout` and `pool_max_lifetime`.

## Large files

| Setting | Effect |
|---------|--------|
| `part_size` (8 MiB) | An upload holds up to `part_size` × (`max_concurrency` + 2) in memory. S3 allows 10,000 parts and Azure 50,000, so use at least 100 MiB for a 1 TB object in S3. |
| `max_concurrency` (4) | Parts that are sent at the same time. Increase it on a fast network. Google Cloud and the sync Azure connector send one part after the other. |
| `checkpoint_path` | Lets an upload continue after an interruption. It costs the time to compute a SHA-256 digest of each part. |

Parquet files are read and written through a temporary file, so the disk needs space for one whole file. Pass `columns`
to read only what you need: skipped columns are not converted. `batch_size` is the number of rows in memory.

## Upserts

- PostgreSQL and SQL Server receive records in blocks. Records with the same fields in the same call form a block, so
  records with changing sets of fields are slower.
- Two cases are written one by one: on SQL Server, `conflict_resolution="skip"`, and a block in which the database finds
  the same key twice, for example `a` and `A` with a collation that ignores case.

## Large results

- PostgreSQL and SQL Server: use `stream_records()` instead of `fetch_rows()`, which loads all rows first. `transfer()`
  does this for a whole table and for queries.
- OpenSearch: `scroll()` and `search_after()` read page by page.

## Measure

`transfer()` returns the number of records, and `progress` reports each batch. For single requests, inject
[telemetry](observability.md#structured-telemetry), which has the duration and the number of attempts of every operation.
