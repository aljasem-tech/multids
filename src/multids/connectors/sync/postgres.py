from __future__ import annotations

import io
from typing import Any, Iterable, Iterator, Mapping

from ...contracts import BulkWriteResult, Capabilities, SchemaDescription, SchemaField, WriteResult
from ...error_mapping import map_postgres_error
from ...errors import ConnectorDependencyError
from ...interfaces import SyncConnector, SyncConnectorContext
from ...reliability import RetryConfig, run_operation_sync
from ...schema import group_by_columns, map_sql_type, split_table_name
from ...telemetry import Telemetry

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:  # pragma: no cover - exercised in minimal installations
    psycopg2 = None
    execute_values = None

_BACKEND = "postgres"


def _is_connection_error(exc: Exception) -> bool:
    from ...errors import ConnectorConnectionError

    return isinstance(exc, ConnectorConnectionError)


def _affected_rows(rowcount: int) -> int:
    if rowcount is None or rowcount < 0:
        return 1
    return int(rowcount)


def _copy_buffer(columns: list[str], records: Iterable[Mapping[str, Any]]) -> io.StringIO:
    """Format records for COPY: tab-separated, ``\\N`` for NULL, special characters escaped."""
    buffer = io.StringIO()
    for record in records:
        values = []
        for column in columns:
            value = record.get(column)
            if value is None:
                values.append("\\N")
            else:
                s = str(value)
                s = s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
                values.append(s)
        buffer.write("\t".join(values) + "\n")
    buffer.seek(0)
    return buffer


class SyncPostgreSQLConnector(SyncConnectorContext, SyncConnector):
    """Synchronous PostgreSQL connector using psycopg2 directly.

    Supports standard record operations plus a native COPY-style bulk insert
    via :meth:`copy_records_to_table`.

    Parameters use ``%s`` placeholders (psycopg2 style). Pass them as a
    tuple or dict.

    Example::

        conn = SyncPostgreSQLConnector("postgresql://user:pass@localhost:5432/db")
        result = conn.execute("INSERT INTO users (name) VALUES (%s)", ("alice",))
        rows = list(conn.fetch_rows("SELECT * FROM users WHERE id > %s", (0,)))
        conn.close()
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        dsn: str,
        *,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
    ):
        if psycopg2 is None:
            raise ConnectorDependencyError("psycopg2 is required; install it with `pip install multids[postgres]`")
        self._dsn = dsn
        self._conn: Any = None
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

    def _get_conn(self) -> Any:
        """Return the psycopg2 connection, creating it on first use."""
        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(self._dsn)
            self._conn.autocommit = False
        return self._conn

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a PostgreSQL identifier with double quotes."""
        return f'"{name}"'

    def fetch_rows(self, query: str, params: Any = None) -> Iterator[dict]:
        """Stream rows from a query as dictionaries.

        Parameters use ``%s`` placeholders. Pass a tuple or dict.
        """

        def run() -> list[dict]:
            try:
                conn = self._get_conn()
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    if cur.description is None:
                        return []
                    cols = [d[0] for d in cur.description]
                    return [dict(zip(cols, row)) for row in cur.fetchall()]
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

    def execute(self, statement: str, params: Any = None) -> WriteResult:
        """Execute a statement (INSERT/UPDATE/DELETE/DDL) and report affected rows."""

        def run() -> WriteResult:
            try:
                conn = self._get_conn()
                with conn.cursor() as cur:
                    cur.execute(statement, params)
                    count = _affected_rows(cur.rowcount)
                conn.commit()
                return WriteResult(items_written=count)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                conn = self._conn
                if conn is not None and not conn.closed:
                    conn.rollback()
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
        """Insert mapping rows using COPY for speed."""
        return self.copy_records_to_table(table, rows)

    def copy_records_to_table(
        self,
        table: str,
        records: Iterable[Mapping[str, Any]],
        *,
        columns: list[str] | None = None,
    ) -> BulkWriteResult:
        """Bulk-insert records using PostgreSQL's native COPY protocol.

        This is the fastest way to load large datasets into PostgreSQL.

        With ``columns``, every record is written with those columns and missing
        fields become ``NULL``. Without it, each record is written with only the
        fields it contains, using one COPY per run of records with the same
        fields. All records are written in a single transaction.
        """

        def run() -> int:
            records_list = [dict(r) for r in records]
            if not records_list:
                return 0

            groups = [(columns, records_list)] if columns else group_by_columns(records_list)

            try:
                conn = self._get_conn()
                with conn.cursor() as cur:
                    for cols, group in groups:
                        col_list = ", ".join(cols)
                        cur.copy_expert(
                            f"COPY {table} ({col_list}) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')",
                            _copy_buffer(cols, group),
                        )
                conn.commit()
                return len(records_list)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                conn = self._conn
                if conn is not None and not conn.closed:
                    conn.rollback()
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

        Uses COPY via :meth:`copy_records_to_table` for performance.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        return self.copy_records_to_table(target, records)

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
            self._conn = None

    def ping(self) -> bool:
        """Check connection by running a simple query."""
        try:
            conn = self._get_conn()
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        yield from self.fetch_rows(target, **params)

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
        where = kwargs.pop("where", "id = %s")
        self.execute(f"DELETE FROM {target} WHERE {where}", (id,))
        return WriteResult(items_written=1)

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
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")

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
            placeholders = ", ".join(["%s"] * len(cols))
            cols_sql = ", ".join(quoted_cols)
            # With only key columns there is nothing to update on conflict.
            if upsert_mode == "ignore" or not non_key_cols:
                return (
                    f"INSERT INTO {target} ({cols_sql}) VALUES ({placeholders}) "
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
                f"INSERT INTO {target} AS existing ({cols_sql}) VALUES ({placeholders}) "
                f"ON CONFLICT ({', '.join(quoted_conflict)}) DO UPDATE SET {set_clauses}"
            )

        groups = group_by_columns(records_list)

        def run() -> BulkWriteResult:
            written = 0
            try:
                conn = self._get_conn()
                with conn.cursor() as cur:
                    for cols, rows in groups:
                        cur.executemany(_build_insert(cols), [tuple(row[col] for col in cols) for row in rows])
                        written += cur.rowcount or 0
                conn.commit()
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                conn = self._conn
                if conn is not None and not conn.closed:
                    conn.rollback()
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
