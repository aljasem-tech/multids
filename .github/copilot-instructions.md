# Copilot Instructions for multids

## Project Overview

**multids** is an async multi-data-source connector library (Python 3.11+) providing pluggable I/O primitives for S3,
Azure Blob Storage, Google Cloud Storage, OpenSearch, Athena, MySQL, PostgreSQL, SQL Server, Redis, and local files. It emphasizes:

- **Async-first design** with streaming reads/writes, plus a `Sync*` twin for every connector
- **Protocol-based architecture** for extensibility
- **Optional drivers**: the package and all connector modules import without any extras installed
- **Resumable uploads** to S3, Azure and Google Cloud via checkpoint files

## Architecture & Key Components

### Core Interfaces (`src/multids/interfaces.py`)

The library defines its interfaces as Protocols, which the built-in connectors subclass explicitly:

- **`Readable`**: Methods `read_stream()` → `AsyncByteIterator`, `read_bytes()` → bytes
- **`Writable`**: Methods `write_stream(stream, ...)`, `write_bytes(data, ...)`
- **`Connector`**: Base protocol with required `close()` async method and optional `ping()`; also declares the
  unified `read()`, `write()`, `bulk_write()`, `delete()`, `upsert()`, and `discover_schema()` methods
- **`SyncConnector`**, **`SyncReadable`**, **`SyncWritable`**: Synchronous equivalents

Implementations combine these (e.g., `S3Connector(AsyncConnectorContext, Connector, Readable, Writable)`). Shared result
and capability types live in `src/multids/contracts.py`.

### Connector Implementations (`src/multids/connectors/`)

Each connector is in its own module and must implement `close()`. Sync twins live in `connectors/sync/`; keep both in
step when changing behaviour.

- **`S3Connector`**: Multipart uploads with configurable `part_size` (8 MiB default), `min_multipart_upload_size` (5 MiB
  default), checkpoint-based resume via `checkpoint_path` parameter
- **`AzureBlobConnector`** / **`GCSConnector`**: The S3 methods, implemented once in `_object_store.py`; each backend adds
  only its own requests
- **`_uploads.py`**: Checkpoints and parallel parts, shared by the S3 and object-store connectors
- **`_secret.py`** and **`sync/_pool.py`**: Changing passwords, and the pool of the sync PostgreSQL and SQL Server connectors
- **`RedisConnector`**: Values, cached lookups and publish/subscribe
- **`LocalConnector`**: File I/O using `aiofiles` with a 64 KiB default read chunk size
- **`SQLConnectorBase`** / **`MySQLConnector`**: Bulk operations via SQLAlchemy 2.0
- **`PostgreSQLConnector`**: Uses `asyncpg` directly, with COPY-based bulk inserts (sync: `psycopg2`)
- **`MSSQLConnector`**: Uses `aioodbc` directly (sync: `pyodbc`)
- **`OpenSearchConnector`**: Bulk indexing, scroll-based search, retry logic
- **`AthenaConnector`**: Query execution via AWS Athena

**Import pattern**: Import from the specific module (e.g., `from multids.connectors.s3 import S3Connector`). The async
connectors are also exported from `multids.connectors`, and the sync ones from `multids.connectors.sync`.

## Developer Workflows

### Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e .[all]
```

### Testing

```powershell
pytest                          # Run all tests; integration tests skip when services are not configured
pytest tests/integration        # Run only integration tests (require external services)
pytest tests/test_postgres.py   # Run a specific test file
```

**Test structure**: Unit tests mock clients (see `DummyClient` in `test_s3_multipart.py`). Integration tests in
`tests/integration/` require live services, configured through environment variables. Most are marked
`@pytest.mark.real_integration`; some OpenSearch tests use `@pytest.mark.integration`.

### Code Quality

- **Formatter**: Black (119 char line length)
- **Linter**: Ruff (E, F, W, C90, N rules)
- **Import sorter**: isort
- **Type checker**: mypy (`mypy src/multids`)
- Run via pre-commit or manually: `black .`, `ruff check .`, `isort .`

### Examples

Located in `examples/`: Run directly with `python examples/s3_multipart_example.py`. Use these to validate connector
behavior and as integration test references.

## Project-Specific Patterns

### Async Generators for Streaming

`read_stream()` yields bytes in chunks, and record methods such as `fetch_rows()` usually yield dictionaries. Prefer
streaming over reading entire payloads into memory:

```python
async def read_stream(self, ...):
    async with resource:
        while True:
            chunk = await get_chunk()
            if not chunk:
                break
            yield chunk
```

### Optional Dependencies

Importing a connector module must never fail because a driver is missing. Guard the import, either at module level or in
`__init__`:

```python
try:
    import asyncpg
except ImportError:
    asyncpg = None
```

Raise `ConnectorDependencyError` with the install hint when the driver is first needed:

```python
if asyncpg is None:
    raise ConnectorDependencyError("asyncpg is required; install it with `pip install multids[postgres]`")
```

### Errors and Retries

- Backend failures must surface as the types in `src/multids/errors.py`. Convert backend exceptions with the helpers in
  `src/multids/error_mapping.py` and use `raise ... from exc`.
- Re-raise `asyncio.CancelledError` before any generic `except Exception`.
- Wrap backend calls in `run_operation` / `run_operation_sync` (`src/multids/reliability.py`) for retries, timeouts, and
  telemetry. Pass `retry=False` for non-idempotent operations.

### S3 Checkpoint Format (JSON)

For resumable multipart uploads, checkpoints record:

```json
{
  "bucket": "...",
  "key": "...",
  "upload_id": "...",
  "parts": [
    {
      "PartNumber": 1,
      "ETag": "...",
      "size": 5242880
    }
  ]
}
```

File is removed on successful completion.

### Configuration Parameters

Connectors use sensible defaults. Common patterns:

- **`part_size`**: Defaults to 8 MiB; used for chunked reads and multipart uploads
- **`max_concurrency`**: Limits concurrent operations (e.g., S3 part uploads)
- **`min_multipart_upload_size`**: Threshold before switching from PUT to multipart (5 MiB)

## Documentation & Examples

- **`README.md`**: Overview, examples for each backend, S3 resume semantics
- **`docs/quickstart.md`**: Installation, basic examples
- **`docs/usage.md`**: Advanced patterns (S3 resume, OpenSearch scroll, MySQL bulk insert, SQL Server, Athena)
- **`docs/api.md`**: Method signatures, errors, contracts
- **`examples/`**: Demos for local files, S3, MySQL, and OpenSearch

Docs are built with MkDocs (`mkdocs.yml`). Check Python snippets with `python tools/validate_docs.py`.

## Common Tasks

### Adding a New Connector

1. Create `src/multids/connectors/newconnector.py` and its twin in `src/multids/connectors/sync/`
2. Implement the `Connector` / `SyncConnector` protocols (must have `close()`) and the `capabilities` property
3. Optionally implement the `Readable` and/or `Writable` protocols
4. Export both classes from the `__init__.py` files in `connectors/` and `connectors/sync/`
5. Register them in `src/multids/plugins.py` and add their settings to `src/multids/config.py`
6. Add the driver as an extra in `pyproject.toml`, including `all`
7. Create unit tests (mock the external client) and extend `tests/test_contract_conformance.py`
8. Optional: Add an integration test in `tests/integration/`
9. Update `README.md`, `docs/`, and `CHANGELOG.md`

### Extending S3 Connector Features

S3 code is in `src/multids/connectors/s3.py`. Key features to preserve:

- Multipart upload concurrency via `asyncio` tasks bounded by `max_concurrency`
- Checkpoint-based resume logic
- Spill-to-disk for large parts (see `spill_to_disk_threshold`)
- Progress callbacks at part and overall level

### Debugging Tests

- Use `pytest -vv` for verbose output
- Mock clients (like `DummyClient`) allow offline testing
- Integration tests require live services; skip with
  `-m "not integration and not real_integration"`

## Key Files Reference

| File                                   | Purpose                                           |
|----------------------------------------|---------------------------------------------------|
| `src/multids/interfaces.py`            | Connector protocols, async and sync               |
| `src/multids/contracts.py`             | Shared result, capability, and schema types       |
| `src/multids/errors.py`                | Public error types                                |
| `src/multids/error_mapping.py`         | Backend exception mapping                         |
| `src/multids/reliability.py`           | Retries, timeouts, circuit breaker, health checks |
| `src/multids/schema.py`                | Type mapping, validation, and coercion            |
| `src/multids/workflows.py`             | Copy and resumable transfer between connectors    |
| `src/multids/plugins.py`               | Connector registry and factories                  |
| `src/multids/config.py`                | YAML/JSON configuration                           |
| `src/multids/connectors/s3.py`         | S3 with multipart and resume (most complex)       |
| `src/multids/connectors/sql.py`        | SQLAlchemy-based SQL connectors                   |
| `src/multids/connectors/postgres.py`   | PostgreSQL via asyncpg                            |
| `src/multids/connectors/opensearch.py` | OpenSearch with scroll and bulk                   |
| `examples/basic_usage.py`              | Minimal async connector example                   |
| `tests/test_contract_conformance.py`   | Protocol checks for the built-in connectors       |
| `pytest.ini`                           | Test markers and config                           |
| `pyproject.toml`                       | Poetry config, extras, and tool settings          |
