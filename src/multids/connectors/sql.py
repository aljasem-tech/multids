from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import Any, AsyncIterator, Callable, Iterable, Mapping, TypeVar, cast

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
from ..error_mapping import map_sqlalchemy_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import BatchTimeout, RetryConfig, run_operation
from ..schema import describe_column, group_by_columns, split_table_name, to_sql_params
from ..sql_params import escape_colons, placeholder, placeholder_rows
from ..telemetry import Telemetry
from ._secret import Secret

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

#: Rows per upsert statement on MySQL.
_UPSERT_ROWS = 1_000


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


def connect_to_url(dialect: Any, url: str) -> Any:
    """Open a driver connection to a SQLAlchemy URL."""
    from sqlalchemy.engine import make_url

    args, options = dialect.create_connect_args(make_url(url))
    return dialect.connect(*args, **options)


def engine_pool_options(url: Any, config: PoolConfig) -> dict[str, Any]:
    """Return the SQLAlchemy engine options for a pool configuration."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.pool import QueuePool

    parsed = make_url(url)
    options: dict[str, Any] = {"pool_recycle": -1 if config.max_lifetime is None else config.max_lifetime}
    # An in-memory SQLite database lives in one connection, so its pool takes no limits.
    if issubclass(parsed.get_dialect().get_pool_class(parsed), QueuePool):
        options.update(pool_size=config.max_size, max_overflow=config.max_overflow, pool_timeout=config.pool_timeout)
    return options


def _reads_to_the_end(engine: Any) -> bool:
    """Tell whether the driver reads all remaining rows before a connection can be used again (MySQL).

    That can be a whole table, and some driver versions fail instead. Closing the connection is cheaper.
    """
    return getattr(getattr(engine, "dialect", None), "name", None) in ("mysql", "mariadb")


class SQLConnectorBase(AsyncConnectorContext, Connector):
    """
    Base SQL connector using SQLAlchemy async engine.

    The `url` should be an async-enabled SQLAlchemy URL (for MySQL: `mysql+asyncmy://...`).
    """

    # Identifier quote character; MySQL overrides this with a backtick.
    _quote_char = '"'

    #: The driver to use when the URL comes from a provider, because it has to be known before the first connection.
    _driver_url: Any = None

    # Class-level default so instances created without __init__ still emit telemetry.
    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        url: str | Callable[[], Any],
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._secret = Secret(url)
        if self._secret.dynamic and self._driver_url is None:
            raise ValueError(f"{type(self).__name__} needs _driver_url to accept a function as the URL")
        self._url: Any = self._driver_url if self._secret.dynamic else url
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
            active=pool.checkedout() if hasattr(pool, "checkedout") else 0,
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
                **engine_pool_options(self._url, self._pool_config),
            )
            if self._secret.dynamic:
                from sqlalchemy import event

                event.listen(self._engine.sync_engine, "do_connect", self._connect)
        return self._engine

    def _connect(self, dialect: Any, record: Any, args: Any, options: Any) -> Any:
        """Open a connection of the pool with the current value of the provider."""
        from sqlalchemy.util import await_only

        value = await_only(self._secret.aget())
        try:
            return connect_to_url(dialect, value)
        except Exception:
            value = await_only(self._secret.arenew(value))
            if value is None:
                raise
        return connect_to_url(dialect, value)

    def _quote_identifier(self, name: str) -> str:
        """Quote a single SQL identifier (never interpolate it raw)."""
        if not name:
            raise ValueError("identifier must not be empty")
        quote = self._quote_char
        return f"{quote}{name.replace(quote, quote + quote)}{quote}"

    def _text(self, query: str) -> Any:
        """Return a statement whose placeholders are only those outside of strings and comments."""
        return text(escape_colons(query, mysql=self._quote_char == "`"))

    def _insert_statement(self, table: str, columns: list[str]) -> Any:
        """Build a parameterised INSERT statement for the given columns."""
        column_list = ", ".join(self._quote_identifier(column) for column in columns)
        placeholders = ", ".join(f":{placeholder(column)}" for column in columns)
        return self._text(f"INSERT INTO {table} ({column_list}) VALUES ({placeholders})")

    async def fetch_rows(self, query: str, /, **params: Any) -> AsyncIterator[dict]:
        """Stream rows from a query as dictionaries (uses SQLAlchemy streaming API)."""
        engine = self._get_engine()

        async def start() -> tuple[Any, Any]:
            conn = None
            try:
                conn = await engine.connect().__aenter__()
                return conn, await conn.stream(self._text(query), to_sql_params(params))
            except BaseException as exc:
                # The next attempt takes another connection, because this one may be lost.
                if conn is not None:
                    await conn.close()
                if isinstance(exc, ConnectorDependencyError) or not isinstance(exc, Exception):
                    raise
                raise map_sqlalchemy_error(exc, operation="sql.fetch_rows") from exc

        conn, result = await run_operation(
            start,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="sql.fetch_rows",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        finished = False
        try:
            async for row in result.mappings():
                yield dict(row)
            finished = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise map_sqlalchemy_error(exc, operation="sql.fetch_rows") from exc
        finally:
            if not finished and _reads_to_the_end(engine):
                await conn.invalidate()
            await conn.close()

    async def execute(self, statement: str, /, **params: Any) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE) and report affected rows."""

        async def run() -> WriteResult:
            try:
                async with self._get_engine().begin() as conn:  # type: ignore
                    result = await conn.execute(self._text(statement), to_sql_params(params))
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
                        result = await conn.execute(self._text(statement), to_sql_params(params))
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
            params = placeholder_rows(columns, [to_sql_params(record) for record in group])
            await conn.execute(self._insert_statement(table, columns), params)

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

        return await self._insert_records(table, rows, chunk_size, "sql.bulk_insert")

    async def _insert_records(
        self,
        table: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterator[Mapping[str, Any]],
        batch_size: int,
        operation: str,
    ) -> BulkWriteResult:
        """Insert records in batches and a single transaction. The timeout applies to each batch."""

        async def run() -> int:
            written = 0
            async with BatchTimeout(self.retry_config.timeout, operation) as timeout:
                try:
                    async with self._get_engine().begin() as conn:  # type: ignore
                        async for batch in timeout.batches(records, batch_size):
                            await self._insert_batch(conn, table, batch)
                            written += len(batch)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if exc is timeout.source_error:
                        raise
                    raise map_sqlalchemy_error(exc, operation=operation) from exc
            return written

        # Inserts are not idempotent; do not retry (would duplicate rows).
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

        Records are sent in batches of ``batch_size``, all in a single
        transaction. Only one batch is held in memory.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")

        return await self._insert_records(target, records, batch_size, "sql.write_records")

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
        """Bulk-write records to ``target`` table."""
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
        check_conflict_resolution(conflict_resolution)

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
            values = ", ".join(f":{placeholder(c)}" for c in cols)
            non_key_cols = [c for c in cols if c not in (conflict_columns or ())]

            if is_mysql:
                if upsert_mode == "ignore":
                    # Duplicates are skipped below. INSERT IGNORE would hide other errors too.
                    sql = f"INSERT INTO {target} ({', '.join(quoted_cols)}) VALUES ({values})"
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
                        f"VALUES ({values}) "
                        f"ON DUPLICATE KEY UPDATE {set_clauses}"
                    )
            else:
                # SQLite
                if upsert_mode == "ignore":
                    sql = f"INSERT OR IGNORE INTO {target} ({', '.join(quoted_cols)}) " f"VALUES ({values})"
                elif upsert_mode == "replace" and conflict_resolution == "latest_wins":
                    # Replaces the whole row, so omitted columns are reset.
                    sql = f"INSERT OR REPLACE INTO {target} ({', '.join(quoted_cols)}) " f"VALUES ({values})"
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
                        f"VALUES ({values}) "
                        f"ON CONFLICT {key}{action}"
                    )
            return sql

        # MySQL sends many rows in one statement, except for "ignore", which handles duplicates row by row.
        size = _UPSERT_ROWS if is_mysql and upsert_mode != "ignore" else 1
        statements = [
            (_build_sql(cols), placeholder_rows(cols, [to_sql_params(row) for row in rows]))
            for cols, rows in group_by_columns(records_list)
        ]

        async def run() -> BulkWriteResult:
            engine = self._get_engine()
            written = 0
            try:
                async with engine.begin() as conn:  # type: ignore
                    for sql, rows in statements:
                        statement = self._text(sql)
                        for start in range(0, len(rows), size):
                            batch = rows[start : start + size]
                            try:
                                result = await conn.execute(statement, batch if size > 1 else batch[0])
                            except Exception as exc:
                                if is_mysql and upsert_mode == "ignore" and _is_mysql_duplicate(exc):
                                    continue
                                raise
                            # MySQL counts an updated row twice, and every row of a batch is inserted or updated.
                            written += len(batch) if size > 1 else min(result.rowcount or 0, 1)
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
                is_nullable AS is_nullable, column_key AS column_key, column_type AS column_type,
                character_maximum_length AS character_maximum_length, numeric_precision AS numeric_precision,
                numeric_scale AS numeric_scale, datetime_precision AS datetime_precision
            FROM information_schema.columns
            WHERE {where}
            ORDER BY ordinal_position
        """
        fields: list[SchemaField] = []
        async for row in self.stream_records(sql, **bind):
            fields.append(describe_column(row, primary_key=str(row.get("column_key", "")).upper() == "PRI"))
        pk = tuple(f.name for f in fields if f.primary_key)
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=pk)


class MySQLConnector(SQLConnectorBase):
    """
    MySQL connector convenience wrapper.

    Example URL: `mysql+asyncmy://user:password@host:3306/dbname`
    """

    _quote_char = "`"
    _driver_url = "mysql+asyncmy://"
