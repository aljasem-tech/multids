from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from typing import (
    Any,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Coroutine,
    Dict,
    Generator,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
)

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
from ..error_mapping import map_pyodbc_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import BatchTimeout, RetryConfig, run_operation
from ..schema import (
    group_by_columns,
    map_sql_type,
    rows_by_columns,
    split_bulk_insert_args,
    split_table_name,
    to_mssql_param,
    to_sql_param,
)
from ..sql_params import QMARK, bind_params
from ..telemetry import Telemetry
from ._secret import Secret

_BACKEND = "mssql"


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


def _bind(sql: str, params: Sequence[Any] | Mapping[str, Any] | None, named: Mapping[str, Any]) -> tuple[str, list]:
    sql, values = bind_params(sql, params, named, QMARK)
    return sql, [to_mssql_param(value) for value in values]


class _Rows:
    """Query result that supports both ``async for`` and ``await``."""

    def __init__(self, load: Callable[[], Coroutine[Any, Any, List[Dict[str, Any]]]]):
        self._load = load

    def __await__(self) -> Generator[Any, None, List[Dict[str, Any]]]:
        return self._load().__await__()

    async def __aiter__(self) -> AsyncIterator[Dict[str, Any]]:
        for row in await self._load():
            yield row


def _enable_fast_executemany(cursor: Any) -> Callable[[Any], Any]:
    """Send rows in blocks instead of one by one, and return the matching value converter.

    aioodbc does not expose this pyodbc option, so it is set on the wrapped cursor.
    In this mode, pyodbc keeps the fractions of time values and needs no text for them.
    """
    try:
        cursor._impl.fast_executemany = True
    except AttributeError:
        return to_mssql_param
    return to_sql_param


@asynccontextmanager
async def _open_cursor(conn: Any) -> AsyncIterator[Any]:
    """Lend a cursor. aioodbc commits afterwards, or rolls back after an error."""
    manager = conn.cursor()
    cursor = await manager.__aenter__()
    try:
        yield cursor
    except BaseException as exc:
        try:
            await manager.__aexit__(type(exc), exc, exc.__traceback__)
        except Exception:  # Without a connection there is nothing to roll back, and the first error says why.
            pass
        raise
    await manager.__aexit__(None, None, None)


class MSSQLConnector(AsyncConnectorContext, Connector):
    """
    Async SQL Server connector using aioodbc.

    Notes:
    - Requires an ODBC driver for SQL Server on the host (e.g. Microsoft ODBC Driver for SQL Server).
    - Install `aioodbc` as an extra (e.g. `pip install multids[sqlserver]`).
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        dsn: str | Callable[[], Any] | None = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._dsn = dsn
        self._secret = Secret(dsn)
        self._pool_dsn: Any = None
        self._closing: set[asyncio.Future] = set()
        self._user = user
        self._password = password
        self._host = host
        self._port = port
        self._database = database
        self._loop = loop
        self._pool: Any = None
        self._pool_config = pool_config or PoolConfig()
        self._pool_lock = asyncio.Lock()
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()

        # lazy import
        try:
            import aioodbc as _aioodbc

            self._aioodbc = _aioodbc
        except Exception:
            self._aioodbc = None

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

    async def connect_pool(self, minsize: Optional[int] = None, maxsize: Optional[int] = None) -> None:
        """Open the pool. This is optional: every operation does it. The sizes replace those of ``pool_config``."""
        if self._aioodbc is None:
            raise ConnectorDependencyError("aioodbc is required; install multids[sqlserver]")

        conn_str = self._dsn
        if conn_str is None:
            # build a simple DSN if not provided
            parts = []
            if self._host:
                parts.append(f"Server={self._host}")
            if self._port:
                parts.append(f"Port={self._port}")
            if self._database:
                parts.append(f"Database={self._database}")
            if self._user:
                parts.append(f"UID={self._user}")
            if self._password:
                parts.append(f"PWD={self._password}")
            conn_str = ";".join(parts)

        async def open_pool(dsn: Any) -> Any:
            pool = await self._aioodbc.create_pool(
                dsn=dsn,
                minsize=self._pool_config.min_size if minsize is None else minsize,
                maxsize=self._pool_config.max_size if maxsize is None else maxsize,
                pool_recycle=-1 if self._pool_config.max_lifetime is None else self._pool_config.max_lifetime,
                loop=self._loop,
            )
            self._pool_dsn = dsn
            return pool

        async def run() -> Any:
            return await (self._secret.aconnect(open_pool) if self._secret.dynamic else open_pool(conn_str))

        pool = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.connect_pool",
            telemetry=self.telemetry,
        )
        self._pool = pool

    @property
    def pool_stats(self) -> PoolStats:
        """Current connection pool statistics."""
        pool = self._pool
        size, idle, maximum = (
            (0, 0, self._pool_config.max_size) if pool is None else (pool.size, pool.freesize, pool.maxsize)
        )
        return PoolStats(backend=_BACKEND, active=size - idle, idle=idle, max_size=maximum)

    async def _ensure_pool(self) -> None:
        """Create the pool once, also when several operations start together."""
        if self._pool is None:
            async with self._pool_lock:
                if self._pool is None:
                    await self.connect_pool()
        if self._secret.dynamic and await self._secret.aget() != self._pool_dsn:
            async with self._pool_lock:
                if self._pool is not None and await self._secret.aget() != self._pool_dsn:
                    old = self._pool
                    await self.connect_pool()
                    # Operations that still run keep their connections until they finish.
                    old.close()
                    task = asyncio.ensure_future(old.wait_closed())
                    self._closing.add(task)
                    task.add_done_callback(self._closing.discard)

    @asynccontextmanager
    async def _acquire(self) -> AsyncIterator[Any]:
        """Lend a connection. When none can be opened and the provider has another value, use that."""
        await self._ensure_pool()
        async with AsyncExitStack() as stack:
            try:
                conn = await stack.enter_async_context(self._pool.acquire())
            except Exception:
                if await self._secret.arenew(self._pool_dsn) is None:
                    raise
                await self._ensure_pool()
                conn = await stack.enter_async_context(self._pool.acquire())
            yield conn

    async def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            await self._pool.wait_closed()
        self._pool = None

    async def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            await self._ensure_pool()
            async with self._acquire() as conn:
                async with _open_cursor(conn) as cur:
                    await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    async def execute(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> WriteResult:
        bound = _bind(sql, params, named)
        await self._ensure_pool()

        async def run() -> WriteResult:
            try:
                async with self._acquire() as conn:
                    async with _open_cursor(conn) as cur:
                        await cur.execute(*bound)
                        rowcount = getattr(cur, "rowcount", -1)
                        return WriteResult(items_written=1 if rowcount is None or rowcount < 0 else rowcount)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.execute") from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    async def execute_statement(
        self, statement: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> WriteResult:
        return await self.execute(statement, params, **named)

    def fetch_rows(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any) -> _Rows:
        """Return rows as dictionaries, with ``async for`` or ``await`` (which gives a list).

        All rows are loaded before the first one is returned. Use
        :meth:`fetch_iter` for large results.
        """
        return _Rows(lambda: self._load_rows(_bind(sql, params, named)))

    async def _load_rows(self, bound: tuple[str, list]) -> List[Dict[str, Any]]:
        await self._ensure_pool()

        async def run() -> List[Dict[str, Any]]:
            try:
                async with self._acquire() as conn:
                    async with _open_cursor(conn) as cur:
                        await cur.execute(*bound)
                        cols = [c[0] for c in cur.description]
                        rows = []
                        async for r in cur:
                            rows.append({k: v for k, v in zip(cols, r)})
                        return rows
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.fetch_rows") from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.fetch_rows",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    async def fetch_iter(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> AsyncIterator[Dict[str, Any]]:
        """Stream rows as dictionaries."""
        bound = _bind(sql, params, named)
        await self._ensure_pool()

        async def start() -> tuple[AsyncExitStack, Any]:
            try:
                async with AsyncExitStack() as stack:
                    conn = await stack.enter_async_context(self._acquire())
                    cur = await stack.enter_async_context(_open_cursor(conn))
                    await cur.execute(*bound)
                    return stack.pop_all(), cur
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.fetch_iter") from exc

        stack, cur = await run_operation(
            start,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.fetch_iter",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        try:
            async with stack:
                cols = [c[0] for c in cur.description]
                async for r in cur:
                    yield {k: v for k, v in zip(cols, r)}
        except ConnectorDependencyError:
            raise
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise map_pyodbc_error(exc, operation="mssql.fetch_iter") from exc

    stream_records = fetch_iter

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a column name with brackets. Names that already have them are kept."""
        return name if name.startswith("[") and name.endswith("]") else "[" + name.replace("]", "]]") + "]"

    async def bulk_insert(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]] | Sequence[str],
        *args: Any,
        chunk_size: int = 1000,
        **kwargs: Any,
    ) -> BulkWriteResult:
        """Insert mapping rows in batches of ``chunk_size``, all in a single transaction.

        Each row is written with only the fields it contains, as with the other
        SQL connectors: ``bulk_insert("users", [{"id": 1, "name": "a"}])``.

        The older form with separate column names also works:
        ``bulk_insert("users", ["id", "name"], [[1, "a"]], batch_size=1000)``.
        """
        columns, values, size = split_bulk_insert_args(rows, args, kwargs, chunk_size)
        if columns is None:
            written = await self._insert_batches(table, values, size, rows_by_columns)
        else:
            written = await self._insert_batches(table, values, size, lambda batch: [(columns, batch)])
        return BulkWriteResult(items_written=written)

    async def _insert_batches(
        self,
        table: str,
        records: Iterable[Any] | AsyncIterable[Any],
        batch_size: int,
        group: Callable[[list[Any]], Iterable[tuple[Sequence[str], Sequence[Sequence[Any]]]]],
    ) -> int:
        """Insert records in batches and a single transaction. The timeout applies to each batch.

        ``group`` splits a batch into ``(columns, rows)`` pairs.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        operation = "mssql.bulk_insert"
        await self._ensure_pool()

        async def run() -> int:
            written = 0
            async with BatchTimeout(self.retry_config.timeout, operation) as timeout:
                try:
                    async with self._acquire() as conn:
                        async with _open_cursor(conn) as cur:
                            to_param = _enable_fast_executemany(cur)
                            async for batch in timeout.batches(records, batch_size):
                                for columns, rows in group(batch):
                                    placeholders = ",".join("?" for _ in columns)
                                    names = ",".join(map(self._quote_identifier, columns))
                                    sql = f"INSERT INTO {table} ({names}) VALUES ({placeholders})"
                                    await cur.executemany(sql, [tuple(map(to_param, row)) for row in rows])
                                written += len(batch)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if exc is timeout.source_error:
                        raise
                    raise map_pyodbc_error(exc, operation=operation) from exc
            return written

        # Bulk inserts are not idempotent; do not retry (would duplicate rows).
        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name=operation,
            telemetry=self.telemetry,
            resource=table,
            retry=False,
            enforce_timeout=False,
        )

    async def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Insert mapping records, writing each one with only the fields it contains.

        Records are sent in batches of ``batch_size``, all in a single
        transaction. Only one batch is held in memory.
        """
        written = await self._insert_batches(target, records, batch_size, rows_by_columns)
        return BulkWriteResult(items_written=written)

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        async for row in self.stream_records(target, **params):
            yield row

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write a single record to ``target``."""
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
        params = kwargs.pop("params", None)
        if params is None and "?" in where:
            params = (id,)
        named = {} if params else {"id": id}
        return await self.execute(f"DELETE FROM {target} WHERE {where}", params, **named)

    async def upsert(  # noqa: C901
        self,
        target: str,
        records: Iterable[Mapping[str, Any]],
        /,
        **kwargs: Any,
    ) -> BulkWriteResult:
        """Insert or update records using MSSQL per-row UPDATE-then-INSERT.

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            ``replace`` behaves like ``insert_or_update``.
        conflict_columns : list[str]
            Columns forming the unique/primary key. Defaults to discovered
            primary key, or all columns if none found.
        conflict_resolution : str
            ``"latest_wins"`` (default) or ``"skip"``.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        check_conflict_resolution(conflict_resolution)

        records_list: list[dict] = [dict(record) for record in records]
        if not records_list:
            return BulkWriteResult(items_written=0)

        if not conflict_columns:
            schema = await self.discover_schema(target)
            conflict_columns = list(schema.primary_key)

        groups = group_by_columns(records_list)
        written = 0

        async def run() -> None:  # noqa: C901
            nonlocal written
            await self._ensure_pool()
            try:
                async with self._acquire() as conn:
                    async with _open_cursor(conn) as cur:
                        for cols, rows in groups:
                            key_cols = conflict_columns or cols
                            non_key_cols = [c for c in cols if c not in key_cols]
                            pk_eq = " AND ".join(f"{self._quote_identifier(c)} = ?" for c in key_cols)
                            if conflict_resolution == "skip":
                                # Only fill columns that are NULL in the existing row.
                                set_clause = ", ".join(
                                    f"{c} = ISNULL({c}, ?)" for c in map(self._quote_identifier, non_key_cols)
                                )
                            else:
                                set_clause = ", ".join(f"{self._quote_identifier(c)} = ?" for c in non_key_cols)
                            # With only key columns there is nothing to update on conflict.
                            insert_only = upsert_mode == "ignore" or not non_key_cols
                            insert_cols = ", ".join(map(self._quote_identifier, cols))
                            insert_placeholders = ", ".join("?" for _ in cols)

                            for record in rows:
                                record = {column: to_mssql_param(value) for column, value in record.items()}
                                values = [record[c] for c in cols]
                                if insert_only:
                                    # Just attempt insert; pyodbc will raise on conflict.
                                    # To truly ignore we check existence first.
                                    await cur.execute(
                                        f"SELECT 1 FROM {target} WHERE {pk_eq}",
                                        [record[c] for c in key_cols],
                                    )
                                    if await cur.fetchone():
                                        written += 0
                                        continue
                                    await cur.execute(
                                        f"INSERT INTO {target} ({insert_cols}) VALUES ({insert_placeholders})",
                                        values,
                                    )
                                    written += cur.rowcount or 0
                                else:
                                    update_values = [record[c] for c in non_key_cols] + [record[c] for c in key_cols]
                                    await cur.execute(
                                        f"UPDATE {target} SET {set_clause} WHERE {pk_eq}",
                                        update_values,
                                    )
                                    if cur.rowcount and cur.rowcount > 0:
                                        written += cur.rowcount
                                    else:
                                        await cur.execute(
                                            f"INSERT INTO {target} ({insert_cols}) VALUES ({insert_placeholders})",
                                            values,
                                        )
                                        written += cur.rowcount or 0
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.upsert") from exc

        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.upsert",
            telemetry=self.telemetry,
            retry=False,
            resource=target,
        )
        return BulkWriteResult(items_written=written)

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Discover the schema of ``target`` table via information_schema."""
        default_schema, table = split_table_name(target, "dbo")
        schema = params.pop("schema", default_schema)
        sql = """
            SELECT c.column_name AS column_name, c.data_type AS data_type, c.is_nullable AS is_nullable,
                CASE WHEN EXISTS (
                    SELECT 1
                    FROM information_schema.table_constraints tc
                    JOIN information_schema.key_column_usage k
                        ON k.constraint_name = tc.constraint_name
                        AND k.table_schema = tc.table_schema
                        AND k.table_name = tc.table_name
                    WHERE tc.constraint_type = 'PRIMARY KEY'
                        AND tc.table_schema = c.table_schema
                        AND tc.table_name = c.table_name
                        AND k.column_name = c.column_name
                ) THEN 1 ELSE 0 END AS is_primary_key
            FROM information_schema.columns c
            WHERE c.table_name = ? AND c.table_schema = ?
            ORDER BY c.ordinal_position
        """
        fields: list[SchemaField] = []
        async for row in self.fetch_iter(sql, (table, schema)):
            fields.append(
                SchemaField(
                    name=str(row["column_name"]),
                    type=str(row["data_type"]),
                    multids_type=map_sql_type(str(row["data_type"])),
                    nullable=str(row.get("is_nullable", "YES")).upper() == "YES",
                    primary_key=bool(row.get("is_primary_key", False)),
                )
            )
        pk = tuple(f.name for f in fields if f.primary_key)
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=pk)
