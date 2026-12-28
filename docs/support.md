# Support matrix and compatibility

## Supported Python versions

`multids` supports Python 3.11 to 3.15. The project follows semantic versioning: breaking public API changes are
released only in a new major version; supported APIs receive a deprecation notice for at least one minor release before
removal.

## Connector support

| Backend     | Async | Sync | Install extra    | Contracts                                                              | Notes                                                    |
|-------------|-------|------|------------------|------------------------------------------------------------------------|----------------------------------------------------------|
| Local files | Yes   | Yes  | `local`          | `Async/SyncObjectStorage`                                              | Async mode uses `aiofiles`.                              |
| Amazon S3   | Yes   | Yes  | `s3`             | `Async/SyncObjectStorage`                                              | Both versions can resume uploads.                        |
| Azure Blob Storage | Yes | Yes | `azure`       | `Async/SyncObjectStorage`                                              | Same methods as S3; both versions can resume uploads.    |
| Google Cloud Storage | Yes | Yes | `gcs`       | `Async/SyncObjectStorage`                                              | Same methods as S3; both versions can resume uploads. Google's library is synchronous, so async mode uses threads. |
| OpenSearch  | Yes   | Yes  | `opensearch`     | `Async/SyncRecordReader`, `Async/SyncRecordWriter`                     | Compatible with Elasticsearch-style APIs.                |
| Athena (experimental) | Yes | Yes | `s3` / `sync`    | `Async/SyncRecordReader`                                               | Read-only; requires AWS credentials and an output location. |
| MySQL       | Yes   | Yes  | `mysql` / `sync` | `Async/SyncRecordReader`, `Async/SyncRecordWriter`                     | Uses SQLAlchemy plus asyncmy or PyMySQL.                 |
| PostgreSQL  | Yes   | Yes  | `postgres`       | `Async/SyncRecordReader`, `Async/SyncRecordWriter`                     | Uses asyncpg (async) / psycopg2 (sync); native COPY bulk insert. |
| SQL Server  | Yes   | Yes  | `sqlserver`      | `Async/SyncRecordReader`, `Async/SyncRecordWriter`                     | Requires an OS ODBC driver.                              |
| Redis       | Yes   | Yes  | `redis`          | `Async/SyncObjectStorage`                                              | Values, cached lookups, publish/subscribe. Not meant for bulk transfers. |

The `parquet` extra adds [Parquet files](usage.md#parquet-files) to S3, Azure, Google Cloud and local files.

Athena is **experimental**: its unit tests use a fake client, and it has not been tested against AWS. All other
connectors are tested against a real service, or an emulator for S3, Azure and Google Cloud, on every change.

The Azure Blob Storage and Google Cloud Storage connectors have only been tested against emulators, not against the real
clouds. Try them with your own account before you rely on them.

### Tested versions

| Database | Tested on every change | Tested every week and before a release |
|----------|------------------------|----------------------------------------|
| PostgreSQL | 16 | 15, 19 |
| MySQL | 8.0 | 8.4, 9.7, and the latest release |
| MariaDB, with the MySQL connector | | 10.11, 12.3 |
| SQL Server | 2022 | 2017, 2019, 2025 |
| OpenSearch | 2.9 | the latest 2.x and 3.x |

Versions in between should work, too. The weekly tests cover all value types, upserts, `create_table()`, transfers, incremental
syncs, deletions and comparisons. MariaDB has no JSON type of its own, so its JSON columns are treated as text.

### Tested packages

Every week and before a release, the unit tests and the live tests of the databases, S3 and OpenSearch run with the oldest
versions of the drivers that `multids` allows, on Python 3.11, and with the newest ones, on Python 3.14 and 3.15.

Every connector conforms to the capability protocols in `multids.contracts`: object-storage connectors implement
`read_object`, `write_object`, `list_object_page`, and `delete_object_ref`; record connectors implement `stream_records`
and/or `write_records`. All connectors support `async with` / `with` as appropriate and expose idempotent `close()`
methods. See `docs/api.md` for the full contract reference.

## CLI

Run transfers that are described in a file, without Python code. See [Jobs](jobs.md):

```bash
multids check jobs.yaml            # test the connections and tables
multids run jobs.yaml --dry-run    # read and convert, but change nothing
multids run jobs.yaml              # run all jobs, or one: multids run jobs.yaml orders
multids compare jobs.yaml          # find records that are missing or different
```

Other commands work with local files:

```bash
multids ping --path ./data
multids copy ./data/input.jsonl ./out/input.jsonl
multids validate workflow.json
```

`validate` accepts a JSON object with `command` set to `ping` or `copy`. Copy configurations must declare local source
and destination paths.

## Integration tests and benchmarks

Normal CI runs deterministic unit tests (including contract-conformance tests that verify every connector against the
capability protocols), documentation-example validation, and formatting/lint checks.

The `Real Service Integration` workflow runs a backend matrix against disposable
services:

| Backend    | Service                                   | Python versions | Notes                                    |
| ---------- | ----------------------------------------- | --------------- | ---------------------------------------- |
| S3         | MinIO (S3-compatible)                     | 3.11–3.15       | Auth, Unicode, multipart, pagination, cleanup, resume |
| MySQL      | `mysql:8.0` container                     | 3.11–3.15       | Unicode, pagination, large streams, failure recovery |
| PostgreSQL | `postgres:16` container                    | 3.11–3.15       | Unicode, COPY bulk insert, NULL handling, streaming |
| SQL Server | `mssql/server:2022-latest` container      | 3.11–3.15       | ODBC driver installed in CI              |
| Azure Blob Storage | Azurite (emulator)                | 3.11–3.15       | Every size, failed and cancelled uploads, replaced objects, presigned URLs |
| Google Cloud Storage | `fake-gcs-server` (emulator), and Google's `storage-testbench` for resume | 3.11–3.15 | As Azure; presigned URLs are checked offline |
| Redis      | `redis:7` container                       | 3.11–3.15       | Expiry, listing, cached lookups, messages, lost connections |
| OpenSearch | `opensearchproject/opensearch:2.9.0`      | 3.11–3.15       | Bulk, scroll pagination, large loads, failure recovery |
| Secrets    | Vault in development mode, `moto` for AWS | 3.11–3.15       | Reading and rotation; each database is also tested with a changed password |
| Transfers  | PostgreSQL, MySQL and SQL Server together | 3.11            | Every value type in each direction, killed and resumed transfers |
| Comparisons and files | PostgreSQL, MySQL, SQL Server, OpenSearch and MinIO together | 3.11 | Planted differences in each direction, many tables in one job, Parquet and JSON Lines files, jobs that are started twice, killed or time out |
| Documentation | All of the above except Athena         | 3.11            | Runs every Python example of the README and docs, and the Docker Compose example |

The `Database Versions` and `Dependency Versions` workflows test the other [versions](#tested-versions) every week.

The `Cloud Tests` workflow runs the tests for S3, Athena, AWS Secrets Manager, Azure and Google Cloud against real
accounts. It is prepared, but no account is connected yet; see [Cloud tests](cloud-tests.md).

Integration tests live in `tests/integration/` and are marked `real_integration`.
They skip cleanly when the required environment variables are not set, so they
never fail a local or PR run.

### Benchmarks

Reproducible benchmarks for S3 transfer, inserts and upserts on each database, and OpenSearch bulk
indexing live in `benchmarks/`, driven by `tools/benchmarks.py`:

```bash
# Record results (SQL/SQLite runs offline; the others run when configured)
python tools/benchmarks.py --output benchmarks/results.json

# Compare against the committed baseline and fail on material regressions
python tools/benchmarks.py --compare benchmarks/baseline.json --tolerance 0.25
```

`benchmarks/baseline.json` records the committed results:

| Benchmark          | Throughput     | Service            |
| ------------------ | -------------- | ------------------ |
| `sql_batch_sqlite` | 408,313 rows/s | SQLite (stdlib)    |
| `s3_transfer`      | ~96.3 MiB/s    | MinIO (pgsty/silo) |
| `opensearch_bulk`  | 8,274 docs/s   | OpenSearch 2.9.0   |

Rows per second with the async connectors, for 20,000 small rows, measured on 28 December 2026:

| Database   | `bulk_insert` | `upsert` of existing rows |
| ---------- | ------------- | ------------------------- |
| PostgreSQL | 316,473       | 123,422                   |
| MySQL      | 119,203       | 185,791                   |
| SQL Server | 99,687        | 52,030                    |

The databases run in containers on the same machine as the test, so there is almost no network delay. Expect lower
numbers over a network.

The SQL/SQLite baseline is reproducible on any machine with SQLAlchemy; the other entries are recorded by the
`Benchmarks` workflow. A throughput regression beyond `--tolerance` (default
25%) fails the benchmark job.
