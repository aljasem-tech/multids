from __future__ import annotations

import io
import uuid
from collections.abc import Mapping as MappingABC
from datetime import timedelta
from enum import Enum
from typing import Any, Callable, Iterable, Iterator, Mapping

from ...contracts import (
    BulkWriteResult,
    Capabilities,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    WriteResult,
    check_conflict_resolution,
)
from ...error_mapping import map_postgres_error
from ...errors import ConnectorDependencyError
from ...interfaces import SyncConnector, SyncConnectorContext
from ...reliability import BatchReader, RetryConfig, run_operation_sync
from ...schema import describe_column, dump_json, group_by_columns, split_table_name
from ...sql_params import FORMAT, bind_params
from ...telemetry import Telemetry
from .._secret import Secret
from ._pool import SyncPool

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:  # pragma: no cover - exercised in minimal installations
    psycopg2 = None
    execute_values = None

_BACKEND = "postgres"
_PREFETCH_ROWS = 1_000
_UPSERT_ROWS = 500
#: SQLSTATE of an upsert that contains the same key more than once.
_REPEATED_KEY = "21000"

#: Type OIDs of json and jsonb.
_JSON_OIDS = frozenset({114, 3802})


def _is_connection_error(exc: Exception) -> bool:
    from ...errors import ConnectorConnectionError

    return isinstance(exc, ConnectorConnectionError)


def _affected_rows(rowcount: int) -> int:
    if rowcount is None or rowcount < 0:
        return 1
    return int(rowcount)


def _has_list(records: Iterable[Mapping[str, Any]]) -> bool:
    """Lists can go to an array or a JSON column, which need different text in a COPY."""
    return any(isinstance(value, (list, tuple)) for record in records for value in record.values())


def _array_literal(values: Iterable[Any]) -> str:
    """Format a list as a PostgreSQL array, for example ``{"a",NULL}``."""
    items = []
    for value in values:
        if value is None:
            items.append("NULL")
        elif isinstance(value, (list, tuple)):
            items.append(_array_literal(value))
        else:
            text = _to_text(value, is_json=False)
            items.append('"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"')
    return "{" + ",".join(items) + "}"


def _to_text(value: Any, *, is_json: bool) -> str:
    """Return the PostgreSQL text form of a value that is not None."""
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if is_json or isinstance(value, MappingABC):
        return dump_json(dict(value) if isinstance(value, MappingABC) else value)
    if isinstance(value, (list, tuple)):
        return _array_literal(value)
    if isinstance(value, timedelta):
        return f"{value.days} days {value.seconds}.{value.microseconds:06d} seconds"
    return str(value)


def _query_param(value: Any, is_json: bool) -> Any:
    """Convert a value that psycopg2 does not accept as a query parameter."""
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, MappingABC) or (is_json and isinstance(value, (list, tuple))):
        return dump_json(dict(value) if isinstance(value, MappingABC) else value)
    if isinstance(value, uuid.UUID):
        return str(value)
    return list(value) if isinstance(value, tuple) else value


def _end(conn: Any, cursor: Any = None) -> bool:
    """Close the cursor and end the transaction. Return True when the connection is lost."""
    try:
        conn.rollback()
        if cursor is not None:
            cursor.close()
            conn.commit()
        return False
    except Exception:
        return True


def _upsert_rows(cursor: Any, statement: str, rows: list[tuple]) -> int:
    """Write all rows with one statement. ``VALUES %s`` in the statement stands for the rows."""
    cursor.execute("SAVEPOINT multids_upsert")
    try:
        execute_values(cursor, statement, rows, page_size=len(rows))
    except Exception as exc:
        if getattr(exc, "pgcode", None) != _REPEATED_KEY:
            raise
        # One statement cannot update a row twice, so records with the same key are written one after the other.
        cursor.execute("ROLLBACK TO SAVEPOINT multids_upsert")
        placeholders = ", ".join(["%s"] * len(rows[0]))
        cursor.executemany(statement.replace("VALUES %s ", f"VALUES ({placeholders}) ", 1), rows)
    return cursor.rowcount or 0


def _bind(query: str, params: Any, named: Mapping[str, Any]) -> tuple[str, Any]:
    query, values = bind_params(query, params, named, FORMAT)
    if isinstance(values, MappingABC):
        return query, {name: _query_param(value, False) for name, value in values.items()}
    if isinstance(values, (list, tuple)):
        return query, [_query_param(value, False) for value in values]
    return query, values


def _copy_buffer(
    columns: list[str], records: Iterable[Mapping[str, Any]], json_columns: Iterable[str] = ()
) -> io.StringIO:
    """Format records for COPY: tab-separated, ``\\N`` for NULL, special characters escaped."""
    buffer = io.StringIO()
    for record in records:
        values = []
        for column in columns:
            value = record.get(column)
            if value is None:
                values.append("\\N")
            else:
                s = _to_text(value, is_json=column in json_columns)
                s = s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
                values.append(s)
        buffer.write("\t".join(values) + "\n")
    buffer.seek(0)
    return buffer


class SyncPostgreSQLConnector(SyncConnectorContext, SyncConnector):
    """Synchronous PostgreSQL connector using psycopg2 directly.

    Supports standard record operations plus a native COPY-style bulk insert
    via :meth:`copy_records_to_table`.

    Queries can use ``:name`` placeholders, like every multids SQL connector,
    or psycopg2's ``%s`` and ``%(name)s``.

    Example::

        conn = SyncPostgreSQLConnector("postgresql://user:pass@localhost:5432/db")
        result = conn.execute("INSERT INTO users (name) VALUES (%s)", ("alice",))
        rows = list(conn.fetch_rows("SELECT * FROM users WHERE id > :min_id", min_id=0))
        conn.close()
    """

    telemetry: Telemetry = Telemetry()

    #: psycopg2 returns JSON as Python objects, and the other drivers as text.
    _decodes_json = True

    def __init__(
        self,
        dsn: str | Callable[[], Any],
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        if psycopg2 is None:
            raise ConnectorDependencyError("psycopg2 is required; install it with `pip install multids[postgres]`")
        self._dsn = dsn
        self._secret = Secret(dsn)
        self._pool = SyncPool(self._connect, pool_config or PoolConfig(), is_open=lambda conn: not conn.closed)
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff)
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

    def _connect(self) -> Any:
        connection = self._secret.connect(psycopg2.connect)
        connection.autocommit = False
        return connection

    @property
    def pool_stats(self) -> PoolStats:
        """Current connection pool statistics."""
        return self._pool.stats(_BACKEND)

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a PostgreSQL identifier with double quotes."""
        return '"' + name.replace('"', '""') + '"'

    def _json_columns(self, cur: Any, table: str, columns: list[str]) -> set[str]:
        """Return which of ``columns`` have a JSON type."""
        cur.execute(f"SELECT {', '.join(map(self._quote_identifier, columns))} FROM {table} LIMIT 0")
        return {name for name, column in zip(columns, cur.description) if column[1] in _JSON_OIDS}

    def fetch_rows(self, query: str, params: Any = None, **named: Any) -> Iterator[dict]:
        """Yield rows from a query as dictionaries.

        All rows are loaded before the first one is returned, and the
        transaction is committed. Use :meth:`stream_records` for large results.

        Use ``:name`` placeholders with keyword arguments or a dict, or
        psycopg2's ``%s`` with a tuple and ``%(name)s`` with a dict.
        """
        query, params = _bind(query, params, named)

        def run() -> list[dict]:
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(query, params)
                        rows = []
                        if cur.description is not None:
                            cols = [d[0] for d in cur.description]
                            rows = [dict(zip(cols, row)) for row in cur.fetchall()]
                    conn.commit()
                    return rows
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.fetch_rows") from exc

        rows = run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.fetch_rows",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        yield from rows

    def stream_records(self, query: str, params: Any = None, **named: Any) -> Iterator[dict]:
        """Stream rows from a ``SELECT`` as dictionaries, using a server-side cursor.

        Only a few rows are held in memory. Other operations can run on this
        connector while the rows are read. Parameters work as in :meth:`fetch_rows`.
        """
        query, params = _bind(query, params, named)

        def open_cursor() -> Any:
            try:
                conn = self._pool.acquire()
                try:
                    # WITH HOLD keeps the cursor open after the transaction ends.
                    cur = conn.cursor(name=f"multids_{uuid.uuid4().hex}", withhold=True)
                    cur.execute(query, params)
                    conn.commit()
                    return cur
                except BaseException:
                    self._pool.release(conn, broken=_end(conn))
                    raise
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.stream_records") from exc

        cur = run_operation_sync(
            open_cursor,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.stream_records",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        conn = cur.connection
        try:
            while True:
                try:
                    rows = cur.fetchmany(_PREFETCH_ROWS)
                    conn.commit()
                except Exception as exc:
                    raise map_postgres_error(exc, operation="postgres.stream_records") from exc
                if not rows:
                    return
                cols = [d[0] for d in cur.description]
                for row in rows:
                    yield dict(zip(cols, row))
        finally:
            self._pool.release(conn, broken=_end(conn, cur))

    def execute(self, statement: str, params: Any = None, **named: Any) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE/DDL) and report affected rows.

        Parameters work as in :meth:`fetch_rows`.
        """
        statement, params = _bind(statement, params, named)

        def run() -> WriteResult:
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(statement, params)
                        count = _affected_rows(cur.rowcount)
                    conn.commit()
                    return WriteResult(items_written=count)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.execute") from exc

        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    def bulk_insert(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]],
        chunk_size: int = 1000,
    ) -> BulkWriteResult:
        """Insert mapping rows using COPY, in batches of ``chunk_size`` and a single transaction."""
        if chunk_size <= 0:
            raise ValueError("chunk_size must be greater than zero")
        return self.copy_records_to_table(table, rows, batch_size=chunk_size)

    def copy_records_to_table(
        self,
        table: str,
        records: Iterable[Mapping[str, Any]],
        *,
        columns: list[str] | None = None,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Bulk-insert records using PostgreSQL's native COPY protocol.

        This is the fastest way to load large datasets into PostgreSQL.

        With ``columns``, every record is written with those columns and missing
        fields become ``NULL``. Without it, each record is written with only the
        fields it contains, using one COPY per run of records with the same
        fields. Each COPY holds up to ``batch_size`` records, and all records
        are written in a single transaction.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        reader = BatchReader()

        def run() -> int:
            written = 0
            json_columns: dict[tuple[str, ...], set[str]] = {}
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        for batch in reader.batches(records, batch_size):
                            for cols, group in [(columns, batch)] if columns else group_by_columns(batch):
                                key = tuple(cols)
                                if key not in json_columns and _has_list(group):
                                    json_columns[key] = self._json_columns(cur, table, cols)
                                col_list = ", ".join(map(self._quote_identifier, cols))
                                cur.copy_expert(
                                    f"COPY {table} ({col_list}) FROM STDIN",
                                    _copy_buffer(cols, group, json_columns.get(key, ())),
                                )
                            written += len(batch)
                    conn.commit()
                    return written
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                if exc is reader.source_error:
                    raise
                raise map_postgres_error(exc, operation="postgres.copy_records_to_table") from exc

        # COPY is not idempotent; do not retry (would duplicate rows).
        written = run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.copy_records_to_table",
            telemetry=self.telemetry,
            resource=table,
            retry=False,
        )
        return BulkWriteResult(items_written=written)

    def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Insert mapping records under the backend-neutral record-writer contract.

        Uses COPY via :meth:`copy_records_to_table` for performance. All
        batches are written in a single transaction.
        """
        return self.copy_records_to_table(target, records, batch_size=batch_size)

    def close(self) -> None:
        """Close all connections. The connector opens new ones when it is used again."""
        self._pool.close()

    def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.commit()
                return True
        except Exception:
            return False

    def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        yield from self.stream_records(target, **params)

    def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write a single record to ``target`` table."""
        if isinstance(data, Mapping):
            data = [data]
        result = self.write_records(target, data, **kwargs)
        return WriteResult(items_written=result.items_written)

    def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Bulk-write records to ``target`` table via COPY."""
        return self.write_records(target, records, **kwargs)

    def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the record identified by ``id`` from ``target``."""
        where = kwargs.pop("where", "id = :id")
        if "%s" in where:
            return self.execute(f"DELETE FROM {target} WHERE {where}", (id,))
        return self.execute(f"DELETE FROM {target} WHERE {where}", id=id)

    def upsert(  # noqa: C901
        self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any
    ) -> BulkWriteResult:
        """Insert or update records using PostgreSQL ``ON CONFLICT``.

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            ``replace`` behaves like ``insert_or_update``.
        conflict_columns : list[str]
            Columns forming the conflict target (unique/primary key).
            Defaults to the discovered primary key, or all columns if none.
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
            schema = self.discover_schema(target)
            conflict_columns = list(schema.primary_key)

        def _build_insert(cols: list[str]) -> str:
            non_key_cols = [c for c in cols if c not in (conflict_columns or cols)]
            quoted_cols = [self._quote_identifier(c) for c in cols]
            quoted_conflict = [self._quote_identifier(c) for c in conflict_columns or cols]
            cols_sql = ", ".join(quoted_cols)
            # With only key columns there is nothing to update on conflict.
            if upsert_mode == "ignore" or not non_key_cols:
                return (
                    f"INSERT INTO {target} ({cols_sql}) VALUES %s "
                    f"ON CONFLICT ({', '.join(quoted_conflict)}) DO NOTHING"
                )
            if conflict_resolution == "skip":
                # Only update columns that are NULL in the existing row.
                set_clauses = ", ".join(
                    f"{self._quote_identifier(c)} = COALESCE("
                    f"existing.{self._quote_identifier(c)}, EXCLUDED.{self._quote_identifier(c)})"
                    for c in non_key_cols
                )
            else:
                set_clauses = ", ".join(
                    f"{self._quote_identifier(c)} = EXCLUDED.{self._quote_identifier(c)}" for c in non_key_cols
                )
            return (
                f"INSERT INTO {target} AS existing ({cols_sql}) VALUES %s "
                f"ON CONFLICT ({', '.join(quoted_conflict)}) DO UPDATE SET {set_clauses}"
            )

        groups = group_by_columns(records_list)

        def run() -> BulkWriteResult:
            written = 0
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        for cols, rows in groups:
                            json_columns = self._json_columns(cur, target, cols) if _has_list(rows) else set()
                            values = [
                                tuple(_query_param(row[col], col in json_columns) for col in cols) for row in rows
                            ]
                            for start in range(0, len(values), _UPSERT_ROWS):
                                written += _upsert_rows(cur, _build_insert(cols), values[start : start + _UPSERT_ROWS])
                    conn.commit()
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_postgres_error(exc, operation="postgres.upsert") from exc
            return BulkWriteResult(items_written=written)

        written = run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="postgres.upsert",
            telemetry=self.telemetry,
            retry=False,
            resource=target,
        )
        return BulkWriteResult(items_written=written.items_written)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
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
            WHERE c.table_name = %s AND c.table_schema = %s
            ORDER BY c.ordinal_position
        """
        fields: list[SchemaField] = []
        for row in self.fetch_rows(sql, (table, schema)):
            fields.append(describe_column(row, primary_key=bool(row.get("is_primary_key", False))))
        pk = tuple(f.name for f in fields if f.primary_key)
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=pk)
