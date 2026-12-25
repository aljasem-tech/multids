from contextlib import ExitStack, contextmanager
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence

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
from ...error_mapping import map_pyodbc_error
from ...errors import ConnectorConnectionError, ConnectorDependencyError
from ...interfaces import SyncConnector, SyncConnectorContext
from ...reliability import BatchReader, RetryConfig, run_operation_sync
from ...schema import (
    group_by_columns,
    map_sql_type,
    rows_by_columns,
    split_bulk_insert_args,
    split_table_name,
    to_mssql_param,
    to_sql_param,
)
from ...sql_params import QMARK, bind_params
from ...telemetry import Telemetry
from .._secret import Secret
from ._pool import SyncPool

try:
    import pyodbc
except ImportError:
    pyodbc = None

_BACKEND = "mssql"


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


def _bind(sql: str, params: Sequence[Any] | Mapping[str, Any] | None, named: Mapping[str, Any]) -> tuple[str, list]:
    sql, values = bind_params(sql, params, named, QMARK)
    return sql, [to_mssql_param(value) for value in values]


class SyncMSSQLConnector(SyncConnectorContext, SyncConnector):
    """
    Synchronous SQL Server connector using pyodbc.

    Requires an ODBC driver for SQL Server installed on the system.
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
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._dsn = dsn
        self._secret = Secret(dsn)
        self._user = user
        self._password = password
        self._host = host
        self._port = port
        self._database = database
        self._pool = SyncPool(self._connect, pool_config or PoolConfig())
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff)
        self.telemetry = telemetry or Telemetry()

        if pyodbc is None:
            raise ConnectorDependencyError(
                "pyodbc is required for SyncMSSQLConnector. Install with `pip install multids[sync]`"
            )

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
        """Current connection pool statistics."""
        return self._pool.stats(_BACKEND)

    def _connect(self) -> Any:
        conn_str = self._dsn
        if conn_str is None:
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

            # Usually pyodbc needs a Driver spec too unless DSN is configured.
            # Assume user knows what they are doing or DSN is provided.
            conn_str = ";".join(parts)
        try:
            if self._secret.dynamic:
                return self._secret.connect(pyodbc.connect)
            return pyodbc.connect(conn_str)
        except Exception as exc:
            raise map_pyodbc_error(exc, operation="mssql.connect") from exc

    @contextmanager
    def _cursor(self) -> Iterator[tuple[Any, Any]]:
        """Lend a connection and its cursor. The cursor is closed before another thread can get the connection."""
        with self._pool.connection() as conn:
            cursor = conn.cursor()
            try:
                yield conn, cursor
            finally:
                try:
                    cursor.close()
                except Exception:  # The connection is lost, and the pool notices that.
                    pass

    def connect(self) -> None:
        """Make sure that a connection can be opened. This is optional: every operation connects by itself."""
        run_operation_sync(
            lambda: self._pool.release(self._pool.acquire()),
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.connect",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    def close(self) -> None:
        """Close all connections. The connector opens new ones when it is used again."""
        self._pool.close()

    def ping(self) -> bool:
        try:
            with self._cursor() as (conn, cursor):
                cursor.execute("SELECT 1")
                cursor.fetchone()
                conn.commit()
            return True
        except Exception:
            return False

    def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any) -> WriteResult:
        """Execute a statement and report affected rows."""
        bound = _bind(sql, params, named)

        def run() -> WriteResult:
            try:
                with self._cursor() as (conn, cursor):
                    cursor.execute(*bound)
                    rowcount = cursor.rowcount
                    conn.commit()
                    known = isinstance(rowcount, int) and rowcount >= 0
                    return WriteResult(items_written=rowcount if known else 1)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.execute") from exc

        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    def execute_statement(
        self, statement: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> WriteResult:
        return self.execute(statement, params, **named)

    def fetch_rows(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> List[Dict[str, Any]]:
        return list(self.fetch_iter(sql, params, **named))

    def fetch_iter(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, **named: Any
    ) -> Iterator[Dict[str, Any]]:
        """Stream rows as dictionaries."""
        bound = _bind(sql, params, named)

        def start() -> tuple[ExitStack, Any, Any]:
            try:
                with ExitStack() as stack:
                    conn, cursor = stack.enter_context(self._cursor())
                    cursor.execute(*bound)
                    return stack.pop_all(), conn, cursor
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.fetch_iter") from exc

        stack, conn, cursor = run_operation_sync(
            start,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.fetch_iter",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )
        try:
            with stack:
                cols = [c[0] for c in cursor.description]
                for row in cursor:
                    yield {k: v for k, v in zip(cols, row)}
                # Rows can also come from a write, for example INSERT ... OUTPUT.
                conn.commit()
        except ConnectorDependencyError:
            raise
        except Exception as exc:
            raise map_pyodbc_error(exc, operation="mssql.fetch_iter") from exc

    stream_records = fetch_iter

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a column name with brackets. Names that already have them are kept."""
        return name if name.startswith("[") and name.endswith("]") else "[" + name.replace("]", "]]") + "]"

    def bulk_insert(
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
            written = self._insert_batches(table, values, size, rows_by_columns)
        else:
            written = self._insert_batches(table, values, size, lambda batch: [(columns, batch)])
        return BulkWriteResult(items_written=written)

    def _insert_batches(
        self,
        table: str,
        records: Iterable[Any],
        batch_size: int,
        group: Callable[[list[Any]], Iterable[tuple[Sequence[str], Sequence[Sequence[Any]]]]],
    ) -> int:
        """Insert records in batches and a single transaction.

        ``group`` splits a batch into ``(columns, rows)`` pairs.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        self.connect()
        reader = BatchReader()

        def run() -> int:
            written = 0
            try:
                with self._cursor() as (conn, cursor):

                    # pyodbc's executemany is reasonably fast if fast_executemany is enabled
                    # which depends on the driver, but typically used.
                    try:
                        cursor.fast_executemany = True
                    except Exception:
                        pass

                    for batch in reader.batches(records, batch_size):
                        for columns, rows in group(batch):
                            placeholders = ",".join("?" for _ in columns)
                            names = ",".join(map(self._quote_identifier, columns))
                            sql = f"INSERT INTO {table} ({names}) VALUES ({placeholders})"
                            # fast_executemany keeps the fractions of time values, so to_sql_param is enough.
                            cursor.executemany(sql, [tuple(to_sql_param(value) for value in row) for row in rows])
                        written += len(batch)
                    conn.commit()
                    return written
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                if exc is reader.source_error:
                    raise
                raise map_pyodbc_error(exc, operation="mssql.bulk_insert") from exc

        # Bulk inserts are not idempotent; do not retry (would duplicate rows).
        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.bulk_insert",
            telemetry=self.telemetry,
            resource=table,
            retry=False,
        )

    def write_records(
        self, target: str, records: Iterable[Mapping[str, Any]], *, batch_size: int = 1_000
    ) -> BulkWriteResult:
        """Insert mapping records, writing each one with only the fields it contains.

        Records are sent in batches of ``batch_size``, all in a single
        transaction. Only one batch is held in memory.
        """
        return BulkWriteResult(items_written=self._insert_batches(target, records, batch_size, rows_by_columns))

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
        """Bulk-write records to ``target`` table."""
        return self.write_records(target, records, **kwargs)

    def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the record identified by ``id`` from ``target``."""
        where = kwargs.pop("where", "id = :id")
        if "?" in where:
            return self.execute(f"DELETE FROM {target} WHERE {where}", (id,))
        return self.execute(f"DELETE FROM {target} WHERE {where}", id=id)

    def upsert(  # noqa: C901
        self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any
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
            schema = self.discover_schema(target)
            conflict_columns = list(schema.primary_key)

        groups = group_by_columns(records_list)
        written = 0

        def run() -> None:  # noqa: C901
            nonlocal written
            try:
                with self._cursor() as (conn, cursor):
                    try:
                        cursor.fast_executemany = True
                    except Exception:
                        pass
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
                                cursor.execute(
                                    f"SELECT 1 FROM {target} WHERE {pk_eq}",
                                    [record[c] for c in key_cols],
                                )
                                if cursor.fetchone():
                                    continue
                                cursor.execute(
                                    f"INSERT INTO {target} ({insert_cols}) VALUES ({insert_placeholders})",
                                    values,
                                )
                                written += cursor.rowcount or 0
                            else:
                                update_values = [record[c] for c in non_key_cols] + [record[c] for c in key_cols]
                                cursor.execute(
                                    f"UPDATE {target} SET {set_clause} WHERE {pk_eq}",
                                    update_values,
                                )
                                if cursor.rowcount and cursor.rowcount > 0:
                                    written += cursor.rowcount
                                else:
                                    cursor.execute(
                                        f"INSERT INTO {target} ({insert_cols}) VALUES ({insert_placeholders})",
                                        values,
                                    )
                                    written += cursor.rowcount or 0
                    conn.commit()
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.upsert") from exc

        run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.upsert",
            telemetry=self.telemetry,
            retry=False,
            resource=target,
        )
        return BulkWriteResult(items_written=written)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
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
        for row in self.fetch_iter(sql, (table, schema)):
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
