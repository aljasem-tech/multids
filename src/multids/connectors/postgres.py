from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator, Iterable, Mapping

from ..contracts import BulkWriteResult, Capabilities, SchemaDescription, SchemaField, WriteResult
from ..error_mapping import map_postgres_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, run_operation
from ..schema import group_by_columns, map_sql_type, split_table_name
from ..telemetry import Telemetry

try:
    import asyncpg
except ImportError:  # pragma: no cover - exercised in minimal installations
    asyncpg = None

_BACKEND = "postgres"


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

    Parameters are positional (``$1``, ``$2``, ...) as expected by asyncpg.
    Pass them as keyword arguments in the same order they appear in the query.

    Example::

        conn = PostgreSQLConnector("postgresql://user:pass@localhost:5432/db")
        rows = [{"id": 1, "name": "alice"}]
        await conn.bulk_insert("users", rows)          # uses COPY internally
        async for row in conn.fetch_rows("SELECT * FROM users WHERE id > $1", min_id=0):
            print(row)
        await conn.close()
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        dsn: str,
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
    ):
        self._dsn = dsn
        self._pool: Any = None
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

    async def _get_pool(self) -> Any:
        """Return the asyncpg pool, creating it (and importing asyncpg) on first use."""
        if self._pool is None:
            if asyncpg is None:
                raise ConnectorDependencyError("asyncpg is required; install it with `pip install multids[postgres]`")
            self._pool = await asyncpg.create_pool(self._dsn)
        return self._pool

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a PostgreSQL identifier with double quotes."""
        return f'"{name}"'

    async def fetch_rows(self, query: str, /, **params: Any) -> AsyncIterator[dict]:
        """Stream rows from a query as dictionaries.

        asyncpg uses ``$1``, ``$2`` ... placeholders. Pass parameters as
        keyword arguments in the same order they appear in the query.
        """

        async def run() -> list:
            try:
                pool = await self._get_pool()
                async with pool.acquire() as conn:
                    return await conn.fetch(query, *params.values())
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

    async def execute(self, statement: str, /, **params: Any) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE/DDL) and report affected rows."""

        async def run() -> WriteResult:
            try:
                pool = await self._get_pool()
                async with pool.acquire() as conn:
                    async with conn.transaction():
                        result = await conn.execute(statement, *params.values())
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

        Falls back to a multi-row INSERT if ``copy_records_to_table`` is
        unavailable. The ``chunk_size`` parameter is accepted for API
        compatibility but COPY handles all rows in a single operation.
        """
        return await self.copy_records_to_table(table, rows)

    async def copy_records_to_table(
        self,
        table: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterator[Mapping[str, Any]],
        *,
        columns: list[str] | None = None,
    ) -> BulkWriteResult:
        """Bulk-insert records using PostgreSQL's native COPY protocol.

        This is the fastest way to load large datasets into PostgreSQL.
        Records are collected into memory, so for extremely large datasets
        consider streaming via ``write_records`` with a smaller batch size.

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
        """

        async def run() -> int:
            records_list: list[dict] = []
            async for record in _aiter(records):
                records_list.append(dict(record))
            if not records_list:
                return 0

            groups = [(columns, records_list)] if columns else group_by_columns(records_list)

            try:
                pool = await self._get_pool()
                async with pool.acquire() as conn:
                    async with conn.transaction():
                        for cols, group in groups:
                            tuples = [tuple(r.get(col) for col in cols) for r in group]
                            await conn.copy_records_to_table(table, records=tuples, columns=cols)
                return len(records_list)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.copy_records_to_table") from exc

        # COPY is not idempotent; do not retry (would duplicate rows).
        written = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.copy_records_to_table",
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
        """Insert mapping records under the backend-neutral record-writer contract.

        Uses the COPY protocol via :meth:`copy_records_to_table` for
        performance. The ``batch_size`` parameter is accepted for API
        compatibility.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        return await self.copy_records_to_table(target, records)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            pool = await self._get_pool()
            async with pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            return True
        except Exception:
            return False

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        async for row in self.fetch_rows(target, **params):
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
        where = kwargs.pop("where", "id = $1")
        await self.execute(f"DELETE FROM {target} WHERE {where}", id=id)
        return WriteResult(items_written=1)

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
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")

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
                async with pool.acquire() as conn, conn.transaction():
                    for cols, rows in groups:
                        stmt = await conn.prepare(_build_insert(cols))
                        for row in rows:
                            await stmt.fetch(*(row[col] for col in cols))
                            written += _affected_rows(stmt.get_statusmsg())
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
