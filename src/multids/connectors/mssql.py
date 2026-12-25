from __future__ import annotations

import asyncio
from typing import Any, AsyncIterable, AsyncIterator, Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from ..contracts import BulkWriteResult, Capabilities, SchemaDescription, SchemaField, WriteResult
from ..error_mapping import map_pyodbc_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import BatchTimeout, RetryConfig, run_operation
from ..schema import group_by_columns, map_sql_type, rows_by_columns, split_table_name, to_mssql_param
from ..telemetry import Telemetry

_BACKEND = "mssql"


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


def _params(params: Sequence[Any] | None) -> list[Any]:
    return [to_mssql_param(value) for value in params or ()]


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
        dsn: Optional[str] = None,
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
    ):
        self._dsn = dsn
        self._user = user
        self._password = password
        self._host = host
        self._port = port
        self._database = database
        self._loop = loop
        self._pool: Any = None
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

    async def connect_pool(self, minsize: int = 1, maxsize: int = 10) -> None:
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

        async def run() -> Any:
            return await self._aioodbc.create_pool(dsn=conn_str, minsize=minsize, maxsize=maxsize, loop=self._loop)

        pool = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.connect_pool",
            telemetry=self.telemetry,
        )
        self._pool = pool

    async def _ensure_pool(self) -> None:
        """Create the pool once, also when several operations start together."""
        if self._pool is None:
            async with self._pool_lock:
                if self._pool is None:
                    await self.connect_pool()

    async def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            await self._pool.wait_closed()
        self._pool = None

    async def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            await self._ensure_pool()
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    async def execute(self, sql: str, params: Optional[Sequence[Any]] = None) -> WriteResult:
        await self._ensure_pool()

        async def run() -> WriteResult:
            try:
                async with self._pool.acquire() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(sql, _params(params))
                        rowcount = getattr(cur, "rowcount", -1)
                        return WriteResult(items_written=rowcount if rowcount and rowcount > 0 else 1)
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

    async def execute_statement(self, statement: str, params: Optional[Sequence[Any]] = None) -> WriteResult:
        return await self.execute(statement, params)

    async def fetch_rows(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        await self._ensure_pool()

        async def run() -> List[Dict[str, Any]]:
            try:
                async with self._pool.acquire() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(sql, _params(params))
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

    async def fetch_iter(self, sql: str, params: Optional[Sequence[Any]] = None) -> AsyncIterator[Dict[str, Any]]:
        await self._ensure_pool()
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(sql, _params(params))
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

    async def bulk_insert(
        self, table: str, columns: Sequence[str], rows: Sequence[Sequence[Any]], batch_size: int = 1000
    ) -> None:
        """
        Bulk insert rows into a table using executemany in batches.

        Note: For very large bulk loads consider using bcp / BULK INSERT or SSIS outside of Python.
        """
        await self._insert_batches(table, rows, batch_size, lambda batch: [(columns, batch)])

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
                    async with self._pool.acquire() as conn:
                        async with conn.cursor() as cur:
                            async for batch in timeout.batches(records, batch_size):
                                for columns, rows in group(batch):
                                    placeholders = ",".join("?" for _ in columns)
                                    sql = f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})"
                                    await cur.executemany(
                                        sql, [tuple(to_mssql_param(value) for value in row) for row in rows]
                                    )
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
        where = kwargs.pop("where", "id = ?")
        params = kwargs.pop("params", (id,))
        await self.execute(f"DELETE FROM {target} WHERE {where}", params)
        return WriteResult(items_written=1)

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
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")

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
                async with self._pool.acquire() as conn:
                    async with conn.cursor() as cur:
                        for cols, rows in groups:
                            key_cols = conflict_columns or cols
                            non_key_cols = [c for c in cols if c not in key_cols]
                            pk_eq = " AND ".join(f"{c} = ?" for c in key_cols)
                            if conflict_resolution == "skip":
                                # Only fill columns that are NULL in the existing row.
                                set_clause = ", ".join(f"{c} = ISNULL({c}, ?)" for c in non_key_cols)
                            else:
                                set_clause = ", ".join(f"{c} = ?" for c in non_key_cols)
                            # With only key columns there is nothing to update on conflict.
                            insert_only = upsert_mode == "ignore" or not non_key_cols
                            insert_cols = ", ".join(cols)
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
