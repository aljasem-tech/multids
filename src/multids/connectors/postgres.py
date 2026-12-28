from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import Any, AsyncGenerator, AsyncIterator, Callable, Iterable, Mapping, cast

from ..contracts import (
    BulkWriteResult,
    Capabilities,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    WriteResult,
    check_conflict_resolution,
)
from ..error_mapping import map_postgres_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import BatchTimeout, RetryConfig, run_operation
from ..schema import describe_column, dump_json, group_by_columns, split_table_name
from ..sql_params import NUMERIC, bind_params
from ..telemetry import Telemetry
from ._secret import Secret

try:
    import asyncpg
except ImportError:  # pragma: no cover - exercised in minimal installations
    asyncpg = None

_BACKEND = "postgres"
_PREFETCH_ROWS = 1_000


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


async def _aiter(records: Iterable[Any] | AsyncIterator[Any]) -> AsyncIterator[Any]:
    """Normalize a sync or async record source into an async iterator."""
    if hasattr(records, "__aiter__"):
        async for record in records:  # type: ignore[union-attr]
            yield record
    else:
        for record in records:  # type: ignore[union-attr]
            yield record


async def _stream(conn: Any, query: str, values: Iterable[Any]) -> AsyncGenerator[Any, None]:
    """Yield the rows of a query from a cursor."""
    started = False
    try:
        async with conn.transaction():
            async for row in conn.cursor(query, *values, prefetch=_PREFETCH_ROWS):
                started = True
                yield row
        return
    except Exception as exc:
        # The connection remembers the columns of a table that was changed since. asyncpg handles this only outside
        # of a transaction, but a cursor needs one.
        if started or type(exc).__name__ != "InvalidCachedStatementError":
            raise
    async with conn.transaction():
        statement = await conn.prepare(query)
        async for row in statement.cursor(*values, prefetch=_PREFETCH_ROWS):
            yield row


def _encode_json(value: Any) -> bytes:
    """Encode a JSON parameter. A string is sent as it is, because it already holds JSON text."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return (value if isinstance(value, str) else dump_json(value)).encode("utf-8")


async def _init_connection(conn: Any) -> None:
    """Accept mappings and lists for JSON columns. Reading them still returns text."""
    await conn.set_type_codec(
        "json", schema="pg_catalog", format="binary", encoder=_encode_json, decoder=lambda data: bytes(data).decode()
    )
    await conn.set_type_codec(
        "jsonb",
        schema="pg_catalog",
        format="binary",
        # The binary format of jsonb starts with a version byte.
        encoder=lambda value: b"\x01" + _encode_json(value),
        decoder=lambda data: bytes(data)[1:].decode(),
    )


def _affected_rows(result: str) -> int:
    """Parse asyncpg's command-tag string (e.g. 'INSERT 0 5') into a row count."""
    if not result:
        return 0
    parts = result.split()
    if parts and parts[-1].isdigit():
        return int(parts[-1])
    return 1


class PostgreSQLConnector(AsyncConnectorContext, Connector):
    """Async PostgreSQL connector using the asyncpg driver directly.

    Supports standard record operations (``fetch_rows``, ``execute``,
    ``bulk_insert``, ``write_records``) plus a native COPY-style bulk insert
    via :meth:`copy_records_to_table` for high-throughput ingestion.

    Queries can use ``:name`` placeholders, like every multids SQL connector,
    or asyncpg's ``$1``, ``$2``, ... Pass values as keyword arguments; for
    ``$1`` they must be in the same order as in the query.

    Example::

        conn = PostgreSQLConnector("postgresql://user:pass@localhost:5432/db")
        rows = [{"id": 1, "name": "alice"}]
        await conn.bulk_insert("users", rows)          # uses COPY internally
        async for row in conn.fetch_rows("SELECT * FROM users WHERE id > :min_id", min_id=0):
            print(row)
        await conn.close()
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        dsn: str | Callable[[], Any],
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._dsn = dsn
        self._secret = Secret(dsn)
        self._pool: Any = None
        self._pool_config = pool_config or PoolConfig()
        # Waiting for a free connection is part of the operation, which has its own timeout.
        self._acquire_options = {"timeout": pool_config.pool_timeout} if pool_config else {}
        self._pool_lock = asyncio.Lock()
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(
            read=True,
            write=True,
            streaming=True,
            bulk_write=True,
            transactions=True,
            upsert=True,
        )

    async def _connect(self, dsn: Any = None, **options: Any) -> Any:
        """Open a connection of the pool with the current value of the provider."""
        return await self._secret.aconnect(lambda value: asyncpg.connect(value, **options))

    async def _get_pool(self) -> Any:
        """Return the asyncpg pool, creating it (and importing asyncpg) on first use."""
        if self._pool is None:
            if asyncpg is None:
                raise ConnectorDependencyError("asyncpg is required; install it with `pip install multids[postgres]`")
            async with self._pool_lock:
                if self._pool is None:
                    dynamic = {"connect": self._connect} if self._secret.dynamic else {}
                    self._pool = await asyncpg.create_pool(
                        None if dynamic else self._secret.get(),
                        init=_init_connection,
                        min_size=self._pool_config.min_size,
                        max_size=self._pool_config.max_size,
                        **dynamic,
                    )
        return self._pool

    @property
    def pool_stats(self) -> PoolStats:
        """Current connection pool statistics."""
        size, idle = (0, 0) if self._pool is None else (self._pool.get_size(), self._pool.get_idle_size())
        return PoolStats(backend=_BACKEND, active=size - idle, idle=idle, max_size=self._pool_config.max_size)

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a PostgreSQL identifier with double quotes."""
        return '"' + name.replace('"', '""') + '"'

    async def fetch_rows(self, query: str, /, **params: Any) -> AsyncIterator[dict]:
        """Yield rows from a query as dictionaries.

        All rows are loaded before the first one is returned. Use
        :meth:`stream_records` for large results.

        asyncpg uses ``$1``, ``$2`` ... placeholders. Pass parameters as
        keyword arguments in the same order they appear in the query, or use
        ``:name`` placeholders, which are filled by name.
        """
        query, values = bind_params(query, None, params, NUMERIC)

        async def run() -> list:
            try:
                pool = await self._get_pool()
                async with pool.acquire(**self._acquire_options) as conn:
                    return await conn.fetch(query, *values)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.fetch_rows") from exc

        rows = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.fetch_rows",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        for row in rows:
            yield dict(row)

    async def stream_records(self, query: str, /, **params: Any) -> AsyncIterator[dict]:
        """Stream rows from a ``SELECT`` as dictionaries, using a server-side cursor.

        Only a few rows are held in memory. A connection stays in use until the
        iterator is finished or closed. Parameters work as in :meth:`fetch_rows`.
        """
        query, values = bind_params(query, None, params, NUMERIC)

        async def acquire() -> tuple[Any, Any]:
            try:
                pool = await self._get_pool()
                return pool, await pool.acquire(**self._acquire_options)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.stream_records") from exc

        pool, conn = await run_operation(
            acquire,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.stream_records",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        try:
            async with aclosing(_stream(conn, query, values)) as rows:
                async for row in rows:
                    yield dict(row)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise map_postgres_error(exc, operation="postgres.stream_records") from exc
        finally:
            await pool.release(conn)

    async def execute(self, statement: str, /, **params: Any) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE/DDL) and report affected rows.

        Parameters work as in :meth:`fetch_rows`.
        """
        statement, values = bind_params(statement, None, params, NUMERIC)

        async def run() -> WriteResult:
            try:
                pool = await self._get_pool()
                async with pool.acquire(**self._acquire_options) as conn:
                    async with conn.transaction():
                        result = await conn.execute(statement, *values)
                    return WriteResult(items_written=_affected_rows(result))
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.execute") from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    async def bulk_insert(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]],
        chunk_size: int = 1000,
    ) -> BulkWriteResult:
        """Insert mapping rows using the native COPY protocol for speed.

        Rows are sent in batches of ``chunk_size``, all in a single transaction.
        """
        if chunk_size <= 0:
            raise ValueError("chunk_size must be greater than zero")
        return await self.copy_records_to_table(table, rows, batch_size=chunk_size)

    async def copy_records_to_table(
        self,
        table: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterator[Mapping[str, Any]],
        *,
        columns: list[str] | None = None,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Bulk-insert records using PostgreSQL's native COPY protocol.

        This is the fastest way to load large datasets into PostgreSQL. Only
        one batch is held in memory, and the connector's timeout applies to
        each batch.

        Parameters
        ----------
        table:
            Target table name (optionally schema-qualified, e.g.
            ``"myschema.users"``).
        records:
            Iterable or async iterator of mapping records.
        columns:
            Column names to insert for every record; missing fields become
            ``NULL``. If ``None``, each record is written with only the fields
            it contains, using one COPY per run of records with the same
            fields. All records are written in a single transaction.
        batch_size:
            Number of records per COPY.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        operation = "postgres.copy_records_to_table"
        schema_name, table_name = split_table_name(table)
        # asyncpg's default schema is the connection's search path.
        location = {"schema_name": schema_name} if schema_name else {}

        async def run() -> int:
            written = 0
            async with BatchTimeout(self.retry_config.timeout, operation) as timeout:
                try:
                    pool = await self._get_pool()
                    async with pool.acquire(**self._acquire_options) as conn, conn.transaction():
                        async for batch in timeout.batches(records, batch_size):
                            for cols, group in [(columns, batch)] if columns else group_by_columns(batch):
                                tuples = [tuple(record.get(col) for col in cols) for record in group]
                                await conn.copy_records_to_table(table_name, records=tuples, columns=cols, **location)
                            written += len(batch)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if exc is timeout.source_error:
                        raise
                    raise map_postgres_error(exc, operation=operation) from exc
            return written

        # COPY is not idempotent; do not retry (would duplicate rows).
        written = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name=operation,
            telemetry=self.telemetry,
            resource=table,
            retry=False,
            enforce_timeout=False,
        )
        return BulkWriteResult(items_written=written)

    async def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterator[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Insert mapping records under the backend-neutral record-writer contract.

        Uses the COPY protocol via :meth:`copy_records_to_table` for
        performance. All batches are written in a single transaction.
        """
        return await self.copy_records_to_table(target, records, batch_size=batch_size)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            pool = await self._get_pool()
            async with pool.acquire(**self._acquire_options) as conn:
                await conn.fetchval("SELECT 1")
            return True
        except Exception:
            return False

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        async with aclosing(cast(Any, self.stream_records(target, **params))) as rows:
            async for row in rows:
                yield row

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write a single record to ``target`` table."""
        if isinstance(data, Mapping):
            data = [data]
        result = await self.write_records(target, data, **kwargs)
        return WriteResult(items_written=result.items_written)

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Bulk-write records to ``target`` table via COPY."""
        return await self.write_records(target, records, **kwargs)

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the record identified by ``id`` from ``target``."""
        where = kwargs.pop("where", "id = :id")
        return await self.execute(f"DELETE FROM {target} WHERE {where}", id=id)

    async def upsert(  # noqa: C901
        self,
        target: str,
        records: Iterable[Mapping[str, Any]],
        /,
        **kwargs: Any,
    ) -> BulkWriteResult:
        """Insert or update records using PostgreSQL ``ON CONFLICT``.

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            ``replace`` behaves like ``insert_or_update`` for PostgreSQL since
            ``ON CONFLICT ... DO UPDATE`` overwrites all non-key columns.
        conflict_columns : list[str]
            Columns forming the conflict target (the unique/primary key).
            Defaults to the discovered primary key, or all columns if none
            found.
        conflict_resolution : str
            ``"latest_wins"`` (default) or ``"skip"``. ``skip`` does not
            overwrite existing non-key column values on conflict.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        check_conflict_resolution(conflict_resolution)

        records_list: list[dict] = []
        async for record in _aiter(records):
            records_list.append(dict(record))
        if not records_list:
            return BulkWriteResult(items_written=0)

        if not conflict_columns:
            schema = await self.discover_schema(target)
            conflict_columns = list(schema.primary_key)

        def _build_insert(cols: list[str]) -> str:
            quoted_cols = [self._quote_identifier(c) for c in cols]
            quoted_conflict = [self._quote_identifier(c) for c in conflict_columns or cols]
            non_key_cols = [c for c in cols if c not in (conflict_columns or cols)]
            placeholders = ", ".join(f"${i + 1}" for i in range(len(cols)))
            cols_sql = ", ".join(quoted_cols)
            # With only key columns there is nothing to update on conflict.
            if upsert_mode == "ignore" or not non_key_cols:
                return (
                    f"INSERT INTO {target} ({cols_sql}) VALUES ({placeholders}) "
                    f"ON CONFLICT ({', '.join(quoted_conflict)}) DO NOTHING"
                )
            set_clauses = ", ".join(
                f"{self._quote_identifier(c)} = EXCLUDED.{self._quote_identifier(c)}" for c in non_key_cols
            )
            if conflict_resolution == "skip":
                # Only update columns that are NULL in the existing row.
                set_clauses = ", ".join(
                    f"{self._quote_identifier(c)} = COALESCE("
                    f"existing.{self._quote_identifier(c)}, EXCLUDED.{self._quote_identifier(c)})"
                    for c in non_key_cols
                )
            return (
                f"INSERT INTO {target} AS existing ({cols_sql}) VALUES ({placeholders}) "
                f"ON CONFLICT ({', '.join(quoted_conflict)}) DO UPDATE SET {set_clauses}"
            )

        groups = group_by_columns(records_list)

        async def run() -> BulkWriteResult:
            written = 0
            try:
                pool = await self._get_pool()
                async with pool.acquire(**self._acquire_options) as conn, conn.transaction():
                    for cols, rows in groups:
                        # One execution per record, sent together. RETURNING gives one result per written row.
                        values = [tuple(row[col] for col in cols) for row in rows]
                        written += len(await conn.fetchmany(f"{_build_insert(cols)} RETURNING 1", values))
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.upsert") from exc
            return BulkWriteResult(items_written=written)

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.upsert",
            telemetry=self.telemetry,
            retry=False,
            resource=target,
        )

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Discover the schema of ``target`` table via information_schema."""
        default_schema, table = split_table_name(target, "public")
        schema = params.pop("schema", default_schema)
        sql = """
            SELECT c.column_name AS column_name, c.data_type AS data_type, c.is_nullable AS is_nullable,
                c.character_maximum_length AS character_maximum_length, c.numeric_precision AS numeric_precision,
                c.numeric_scale AS numeric_scale, c.datetime_precision AS datetime_precision,
                EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                    JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY (i.indkey)
                    WHERE i.indisprimary
                        AND n.nspname = c.table_schema
                        AND t.relname = c.table_name
                        AND a.attname = c.column_name
                ) AS is_primary_key
            FROM information_schema.columns c
            WHERE c.table_name = $1 AND c.table_schema = $2
            ORDER BY c.ordinal_position
        """
        fields: list[SchemaField] = []
        async for row in self.fetch_rows(sql, target=table, schema=schema):
            fields.append(describe_column(row, primary_key=bool(row.get("is_primary_key", False))))
        pk = tuple(f.name for f in fields if f.primary_key)
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=pk)
