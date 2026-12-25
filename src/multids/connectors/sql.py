from __future__ import annotations

import asyncio
from itertools import chain, islice
from typing import Any, AsyncIterator, Iterable, Mapping, TypeVar

from ..contracts import (
    BulkWriteResult,
    Capabilities,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    WriteResult,
)
from ..error_mapping import map_sqlalchemy_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, run_operation
from ..schema import group_by_columns, map_sql_type, split_table_name
from ..telemetry import Telemetry

try:
    from sqlalchemy import text
except ImportError:  # pragma: no cover - exercised in minimal installations
    text = None

try:
    from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
except ImportError:  # pragma: no cover - exercised in minimal installations
    AsyncEngine = Any  # type: ignore[misc]
    create_async_engine = None

T = TypeVar("T")

_BACKEND = "sql"


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


async def _aiter(records: Iterable[T] | AsyncIterator[T]) -> AsyncIterator[T]:
    """Normalize a sync or async record source into an async iterator."""
    if hasattr(records, "__aiter__"):
        async for record in records:  # type: ignore[union-attr]
            yield record
    else:
        for record in records:  # type: ignore[union-attr]
            yield record


def _affected_rows(result: Any) -> int:
    """Return a statement rowcount, defaulting to 1 when it is unavailable."""
    try:
        rowcount = result.rowcount
    except Exception:
        return 1
    if rowcount is None or rowcount < 0:
        return 1
    return int(rowcount)


def _is_mysql_duplicate(exc: Exception) -> bool:
    """Return True when ``exc`` is MySQL's duplicate-key error (1062)."""
    args: Any = getattr(getattr(exc, "orig", None), "args", ())
    return bool(args) and args[0] == 1062


class SQLConnectorBase(AsyncConnectorContext, Connector):
    """
    Base SQL connector using SQLAlchemy async engine.

    The `url` should be an async-enabled SQLAlchemy URL (for MySQL: `mysql+asyncmy://...`).
    """

    # Identifier quote character; MySQL overrides this with a backtick.
    _quote_char = '"'

    # Class-level default so instances created without __init__ still emit telemetry.
    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        url: str,
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._url = url
        # Engine is created lazily so constructing a connector does not import the
        # optional DBAPI driver until the first real operation (see _get_engine).
        self._engine = None
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()
        self._pool_config = pool_config or PoolConfig()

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

    @property
    def pool_stats(self) -> PoolStats:
        """Current connection pool statistics for the SQL engine."""
        engine = self._engine
        if engine is None:
            return PoolStats(backend=_BACKEND, active=0, idle=0, max_size=self._pool_config.max_size)
        pool = engine.pool
        return PoolStats(
            backend=_BACKEND,
            active=pool.size() if hasattr(pool, "size") else 0,
            idle=pool.checkedin() if hasattr(pool, "checkedin") else 0,
            max_size=self._pool_config.max_size,
        )

    def _get_engine(self) -> AsyncEngine:
        """Return the async engine, creating it (and importing the driver) on first use."""
        if self._engine is None:
            if create_async_engine is None:
                raise ConnectorDependencyError(
                    "SQLAlchemy asyncio support is required; install it with `pip install multids[mysql]` "
                    "(requires SQLAlchemy and greenlet)"
                )
            self._engine = create_async_engine(
                self._url,
                future=True,
                pool_size=self._pool_config.max_size,
            )
        return self._engine

    def _quote_identifier(self, name: str) -> str:
        """Quote a single SQL identifier (never interpolate it raw)."""
        if not name:
            raise ValueError("identifier must not be empty")
        quote = self._quote_char
        return f"{quote}{name.replace(quote, quote + quote)}{quote}"

    def _insert_statement(self, table: str, columns: list[str]) -> Any:
        """Build a parameterised INSERT statement for the given columns."""
        column_list = ", ".join(self._quote_identifier(column) for column in columns)
        placeholders = ", ".join(f":{column}" for column in columns)
        return text(f"INSERT INTO {table} ({column_list}) VALUES ({placeholders})")

    async def fetch_rows(self, query: str, /, **params: Any) -> AsyncIterator[dict]:
        """Stream rows from a query as dictionaries (uses SQLAlchemy streaming API)."""
        engine = self._get_engine()

        async def connect() -> Any:
            try:
                return await engine.connect().__aenter__()
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.fetch_rows.connect") from exc

        conn = await run_operation(
            connect,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.fetch_rows.connect",
            telemetry=self.telemetry,
        )
        try:

            async def stream() -> Any:
                try:
                    return await conn.stream(text(query), params)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_sqlalchemy_error(exc, operation="sql.fetch_rows.stream") from exc

            result = await run_operation(
                stream,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="sql.fetch_rows.stream",
                telemetry=self.telemetry,
            )
            async for row in result.mappings():
                yield dict(row)
        finally:
            await conn.close()

    async def execute(self, statement: str, /, **params: Any) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE) and report affected rows."""

        async def run() -> WriteResult:
            try:
                async with self._get_engine().begin() as conn:  # type: ignore
                    result = await conn.execute(text(statement), params)
                    return WriteResult(items_written=_affected_rows(result))
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.execute") from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    async def execute_statement(self, statement: str, /, **params: Any) -> WriteResult:
        """Execute a statement using the normalized write-result contract."""
        return await self.execute(statement, **params)

    stream_records = fetch_rows

    async def execute_many(self, statement: str, params_iter: Iterable[dict]) -> WriteResult:
        """
        Execute the same statement multiple times with different parameters.

        The parameter iterator is consumed once, so this operation is not retried
        (a retry would see an exhausted iterator). Drivers or more advanced
        techniques (COPY, bulk insert) may be added for performance.
        """
        total = 0

        async def run() -> int:
            nonlocal total
            total = 0
            try:
                async with self._get_engine().begin() as conn:  # type: ignore
                    for params in params_iter:
                        result = await conn.execute(text(statement), params)
                        total += _affected_rows(result)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.execute_many") from exc
            return total

        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.execute_many",
            telemetry=self.telemetry,
            retry=False,
        )
        return WriteResult(items_written=total)

    async def _insert_batch(self, conn: Any, table: str, records: Iterable[Mapping[str, Any]]) -> None:
        """Insert records on ``conn``, writing each one with only the fields it contains."""
        for columns, group in group_by_columns(records):
            await conn.execute(self._insert_statement(table, columns), group)

    async def bulk_insert(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]],
        chunk_size: int = 1000,
    ) -> BulkWriteResult:
        """Insert mapping rows in batches and return a backend-neutral summary.

        Each row is written with only the fields it contains. All rows are
        written in a single transaction.
        """
        if chunk_size <= 0:
            raise ValueError("chunk_size must be greater than zero")

        iterator = iter(rows)
        try:
            first_row = next(iterator)
        except StopIteration:
            return BulkWriteResult(items_written=0)

        rows_iter = chain([first_row], iterator)

        written = 0

        async def run() -> int:
            nonlocal written
            written = 0
            try:
                async with self._get_engine().begin() as conn:  # type: ignore
                    while True:
                        chunk = list(islice(rows_iter, chunk_size))
                        if not chunk:
                            break
                        await self._insert_batch(conn, table, chunk)
                        written += len(chunk)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.bulk_insert") from exc
            return written

        # Bulk inserts are not idempotent; do not retry (would duplicate rows).
        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.bulk_insert",
            telemetry=self.telemetry,
            resource=table,
            retry=False,
        )
        return BulkWriteResult(items_written=written)

    async def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterator[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Insert mapping records under the backend-neutral record-writer contract."""
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")

        written = 0
        batch: list[dict[str, Any]] = []

        async def run() -> int:
            nonlocal written, batch
            written = 0
            batch = []
            try:
                async with self._get_engine().begin() as conn:  # type: ignore
                    async for record in _aiter(records):
                        batch.append(dict(record))
                        if len(batch) >= batch_size:
                            await self._insert_batch(conn, target, batch)
                            written += len(batch)
                            batch = []
                    if batch:
                        await self._insert_batch(conn, target, batch)
                        written += len(batch)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.write_records") from exc

            return written

        # Record inserts are not idempotent; do not retry (would duplicate rows).
        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.write_records",
            telemetry=self.telemetry,
            resource=target,
            retry=False,
        )
        return BulkWriteResult(items_written=written)

    async def close(self) -> None:
        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None

    async def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            async with self._get_engine().connect() as conn:  # type: ignore
                await conn.execute(text("SELECT 1"))
            return True
        except Exception:
            return False

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        async for row in self.stream_records(target, **params):
            yield row

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write a single record to ``target`` table."""
        if isinstance(data, Mapping):
            data = [data]
        result = await self.write_records(target, data, **kwargs)
        return WriteResult(items_written=result.items_written)

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Bulk-write records to ``target`` table."""
        return await self.write_records(target, records, **kwargs)

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the record identified by ``id`` from ``target``."""
        where = kwargs.pop("where", "id = :id")
        await self.execute(f"DELETE FROM {target} WHERE {where}", id=id)
        return WriteResult(items_written=1)

    async def upsert(  # noqa: C901
        self,
        target: str,
        records: Iterable[Mapping[str, Any]],
        /,
        **kwargs: Any,
    ) -> BulkWriteResult:
        """Insert or update records using dialect-specific upsert syntax.

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            MySQL uses ``ON DUPLICATE KEY UPDATE``, or a plain insert that skips
            duplicate-key errors for ``ignore``;
            SQLite uses ``ON CONFLICT DO UPDATE`` / ``INSERT OR IGNORE``, and
            ``INSERT OR REPLACE`` for ``replace``, which resets columns that
            are not supplied.
        conflict_columns : list[str]
            Key columns to leave out of the update. Defaults to the discovered
            primary key. MySQL always detects conflicts on any unique key.
            SQLite does so when this is omitted, which needs SQLite 3.35+.
        conflict_resolution : str
            ``"latest_wins"`` (default) or ``"skip"``. ``skip`` keeps existing
            non-key column values on conflict.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")

        records_list: list[dict] = []
        async for record in _aiter(records):
            records_list.append(dict(record))
        if not records_list:
            return BulkWriteResult(items_written=0)

        is_mysql = "mysql" in self._url
        if not conflict_columns and is_mysql:
            schema = await self.discover_schema(target)
            conflict_columns = list(schema.primary_key)

        def _build_sql(cols: list[str]) -> str:  # noqa: C901
            quoted_cols = [self._quote_identifier(c) for c in cols]
            non_key_cols = [c for c in cols if c not in (conflict_columns or ())]

            if is_mysql:
                if upsert_mode == "ignore":
                    # Duplicates are skipped below. INSERT IGNORE would hide other errors too.
                    sql = (
                        f"INSERT INTO {target} ({', '.join(quoted_cols)}) VALUES ({', '.join(f':{c}' for c in cols)})"
                    )
                else:
                    if conflict_resolution == "skip":
                        set_clauses = ", ".join(
                            f"{self._quote_identifier(c)} = IFNULL("
                            f"{self._quote_identifier(c)}, VALUES({self._quote_identifier(c)}))"
                            for c in non_key_cols
                        )
                    else:
                        set_clauses = ", ".join(
                            f"{self._quote_identifier(c)} = VALUES({self._quote_identifier(c)})" for c in non_key_cols
                        )
                    if not non_key_cols:
                        # Only key columns: keep the existing row unchanged.
                        set_clauses = f"{quoted_cols[0]} = {quoted_cols[0]}"
                    sql = (
                        f"INSERT INTO {target} ({', '.join(quoted_cols)}) "
                        f"VALUES ({', '.join(f':{c}' for c in cols)}) "
                        f"ON DUPLICATE KEY UPDATE {set_clauses}"
                    )
            else:
                # SQLite
                if upsert_mode == "ignore":
                    sql = (
                        f"INSERT OR IGNORE INTO {target} ({', '.join(quoted_cols)}) "
                        f"VALUES ({', '.join(f':{c}' for c in cols)})"
                    )
                elif upsert_mode == "replace" and conflict_resolution == "latest_wins":
                    # Replaces the whole row, so omitted columns are reset.
                    sql = (
                        f"INSERT OR REPLACE INTO {target} ({', '.join(quoted_cols)}) "
                        f"VALUES ({', '.join(f':{c}' for c in cols)})"
                    )
                else:
                    if conflict_resolution == "skip":
                        updates = [
                            f"{c} = COALESCE(existing.{c}, excluded.{c})"
                            for c in map(self._quote_identifier, non_key_cols)
                        ]
                    else:
                        updates = [f"{c} = excluded.{c}" for c in map(self._quote_identifier, non_key_cols)]
                    # Without a conflict target, SQLite applies the update to any unique key.
                    key = f"({', '.join(map(self._quote_identifier, conflict_columns))}) " if conflict_columns else ""
                    action = f"DO UPDATE SET {', '.join(updates)}" if updates else "DO NOTHING"
                    sql = (
                        f"INSERT INTO {target} AS existing ({', '.join(quoted_cols)}) "
                        f"VALUES ({', '.join(f':{c}' for c in cols)}) "
                        f"ON CONFLICT {key}{action}"
                    )
            return sql

        statements = [(_build_sql(cols), dict(row)) for cols, rows in group_by_columns(records_list) for row in rows]

        async def run() -> BulkWriteResult:
            engine = self._get_engine()
            written = 0
            try:
                async with engine.begin() as conn:  # type: ignore
                    for sql, params in statements:
                        try:
                            result = await conn.execute(text(sql), params)
                        except Exception as exc:
                            if is_mysql and upsert_mode == "ignore" and _is_mysql_duplicate(exc):
                                continue
                            raise
                        # MySQL reports 2 affected rows when it updates an existing row.
                        written += min(result.rowcount or 0, 1)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_sqlalchemy_error(exc, operation="sql.upsert") from exc
            return BulkWriteResult(items_written=written)

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.upsert",
            telemetry=self.telemetry,
            retry=False,
            resource=target,
        )

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Discover the schema of ``target`` table via information_schema."""
        default_schema, table = split_table_name(target)
        schema = params.pop("schema", default_schema)
        where = "table_name = :target"
        bind: dict[str, Any] = {"target": table}
        if schema:
            where += " AND table_schema = :schema"
            bind["schema"] = schema
        elif "mysql" in self._url:
            where += " AND table_schema = DATABASE()"
        # MySQL 8 returns these names in upper case unless they are aliased.
        sql = f"""
            SELECT column_name AS column_name, data_type AS data_type,
                is_nullable AS is_nullable, column_key AS column_key
            FROM information_schema.columns
            WHERE {where}
            ORDER BY ordinal_position
        """
        fields: list[SchemaField] = []
        async for row in self.stream_records(sql, **bind):
            fields.append(
                SchemaField(
                    name=str(row["column_name"]),
                    type=str(row["data_type"]),
                    multids_type=map_sql_type(str(row["data_type"])),
                    nullable=str(row.get("is_nullable", "YES")).upper() == "YES",
                    primary_key=str(row.get("column_key", "")).upper() == "PRI",
                )
            )
        pk = tuple(f.name for f in fields if f.primary_key)
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=pk)


class MySQLConnector(SQLConnectorBase):
    """
    MySQL connector convenience wrapper.

    Example URL: `mysql+asyncmy://user:password@host:3306/dbname`
    """

    _quote_char = "`"
