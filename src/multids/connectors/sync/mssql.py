from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence

from ...contracts import BulkWriteResult, Capabilities, SchemaDescription, SchemaField, WriteResult
from ...error_mapping import map_pyodbc_error
from ...errors import ConnectorConnectionError, ConnectorDependencyError
from ...interfaces import SyncConnector, SyncConnectorContext
from ...reliability import BatchReader, RetryConfig, run_operation_sync
from ...schema import group_by_columns, map_sql_type, rows_by_columns, split_table_name, to_mssql_param, to_sql_param
from ...telemetry import Telemetry

try:
    import pyodbc
except ImportError:
    pyodbc = None

_BACKEND = "mssql"


def _is_connection_error(exc: Exception) -> bool:
    return isinstance(exc, ConnectorConnectionError)


def _params(params: Sequence[Any] | None) -> list[Any]:
    return [to_mssql_param(value) for value in params or ()]


class SyncMSSQLConnector(SyncConnectorContext, SyncConnector):
    """
    Synchronous SQL Server connector using pyodbc.

    Requires an ODBC driver for SQL Server installed on the system.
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
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
    ):
        self._dsn = dsn
        self._user = user
        self._password = password
        self._host = host
        self._port = port
        self._database = database
        self._conn = None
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

    def connect(self) -> None:  # noqa: C901
        if self._conn is not None:
            return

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

        def run() -> Any:
            try:
                return pyodbc.connect(conn_str)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_pyodbc_error(exc, operation="mssql.connect") from exc

        self._conn = run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.connect",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None

    def _rollback(self) -> None:
        """End a failed transaction, so the connection can be used again."""
        if self._conn is not None:
            try:
                self._conn.rollback()
            except Exception:  # The connection is lost, which also ends the transaction.
                self._conn = None

    def ping(self) -> bool:
        try:
            if self._conn is None:
                self.connect()
            cursor = self._conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            return True
        except Exception:
            return False

    def execute(self, sql: str, params: Optional[Sequence[Any]] = None) -> None:
        if self._conn is None:
            self.connect()

        def run() -> None:
            if self._conn is None:  # Lost during an earlier attempt.
                self.connect()
            try:
                cursor = self._conn.cursor()
                cursor.execute(sql, _params(params))
                self._conn.commit()
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                self._rollback()
                raise map_pyodbc_error(exc, operation="mssql.execute") from exc

        run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="mssql.execute",
            telemetry=self.telemetry,
            retry_if=_is_connection_error,
        )

    def execute_statement(self, statement: str, params: Optional[Sequence[Any]] = None) -> WriteResult:
        self.execute(statement, params)
        return WriteResult(items_written=1)

    def fetch_rows(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        return list(self.fetch_iter(sql, params))

    def fetch_iter(self, sql: str, params: Optional[Sequence[Any]] = None) -> Iterator[Dict[str, Any]]:
        if self._conn is None:
            self.connect()
        try:
            cursor = self._conn.cursor()
            cursor.execute(sql, _params(params))

            cols = [c[0] for c in cursor.description]
            for row in cursor:
                yield {k: v for k, v in zip(cols, row)}
            # Rows can also come from a write, for example INSERT ... OUTPUT.
            self._conn.commit()
        except ConnectorDependencyError:
            raise
        except Exception as exc:
            self._rollback()
            raise map_pyodbc_error(exc, operation="mssql.fetch_iter") from exc

    stream_records = fetch_iter

    def bulk_insert(
        self, table: str, columns: Sequence[str], rows: Sequence[Sequence[Any]], batch_size: int = 1000
    ) -> None:
        """
        Bulk insert rows using executemany.
        """
        self._insert_batches(table, rows, batch_size, lambda batch: [(columns, batch)])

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
        if self._conn is None:
            self.connect()
        reader = BatchReader()

        def run() -> int:
            written = 0
            try:
                cursor = self._conn.cursor()

                # pyodbc's executemany is reasonably fast if fast_executemany is enabled
                # which depends on the driver, but typically used.
                try:
                    cursor.fast_executemany = True
                except Exception:
                    pass

                for batch in reader.batches(records, batch_size):
                    for columns, rows in group(batch):
                        placeholders = ",".join("?" for _ in columns)
                        sql = f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})"
                        # fast_executemany keeps the fractions of time values, so to_sql_param is enough.
                        cursor.executemany(sql, [tuple(to_sql_param(value) for value in row) for row in rows])
                    written += len(batch)
                self._conn.commit()
                return written
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                self._rollback()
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
        where = kwargs.pop("where", "id = ?")
        self.execute(f"DELETE FROM {target} WHERE {where}", (id,))
        return WriteResult(items_written=1)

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
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")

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
            if self._conn is None:
                self.connect()
            try:
                cursor = self._conn.cursor()
                try:
                    cursor.fast_executemany = True
                except Exception:
                    pass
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
                self._conn.commit()
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                self._rollback()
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
