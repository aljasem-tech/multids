"""Tests for upsert/conflict resolution strategies (Phase 4)."""

from __future__ import annotations

import pytest

from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import SQLConnectorBase
from multids.connectors.sync._pool import SyncPool
from multids.connectors.sync.mssql import SyncMSSQLConnector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector
from multids.connectors.sync.postgres import SyncPostgreSQLConnector
from multids.connectors.sync.sql import SyncSQLConnectorBase
from multids.contracts import BulkWriteResult, ConflictResolution, PoolConfig, UpsertMode
from multids.errors import ConnectorError
from multids.schema import group_by_columns

# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


def test_upsert_modes():
    assert UpsertMode.INSERT_OR_UPDATE == "insert_or_update"
    assert UpsertMode.REPLACE == "replace"
    assert UpsertMode.IGNORE == "ignore"


def test_conflict_resolutions():
    assert ConflictResolution.LATEST_WINS == "latest_wins"
    assert ConflictResolution.CUSTOM == "custom"
    assert ConflictResolution.SKIP == "skip"


# ---------------------------------------------------------------------------
# PostgreSQL upsert (async) - validates SQL generation via mock pool
# ---------------------------------------------------------------------------


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def __len__(self):
        return len(self._rows)


class _FakeConn:
    def __init__(self):
        self.statements = []

    async def fetchmany(self, stmt, args):
        self.statements.append(stmt)
        return [(1,) for _ in args]

    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakePool:
    def __init__(self):
        self.conn = _FakeConn()

    def acquire(self):
        return self.conn


@pytest.mark.asyncio
async def test_postgres_upsert_insert_or_update():
    conn = PostgreSQLConnector("postgresql://localhost:5432/db")
    conn._pool = _FakePool()
    records = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    result = await conn.upsert("users", records, upsert_mode="insert_or_update", conflict_columns=["id"])
    assert isinstance(result, BulkWriteResult)
    assert result.items_written == 2
    stmt = conn._pool.conn.statements[0]
    assert "ON CONFLICT" in stmt
    assert "DO UPDATE SET" in stmt
    assert '"name" = EXCLUDED."name"' in stmt


@pytest.mark.asyncio
async def test_postgres_upsert_ignore():
    conn = PostgreSQLConnector("postgresql://localhost:5432/db")
    conn._pool = _FakePool()
    records = [{"id": 1, "name": "a"}]
    await conn.upsert("users", records, upsert_mode="ignore", conflict_columns=["id"])
    stmt = conn._pool.conn.statements[0]
    assert "DO NOTHING" in stmt


@pytest.mark.asyncio
async def test_postgres_upsert_skip():
    conn = PostgreSQLConnector("postgresql://localhost:5432/db")
    conn._pool = _FakePool()
    records = [{"id": 1, "name": "a"}]
    await conn.upsert(
        "users", records, upsert_mode="insert_or_update", conflict_resolution="skip", conflict_columns=["id"]
    )
    stmt = conn._pool.conn.statements[0]
    assert "COALESCE(" in stmt


@pytest.mark.asyncio
async def test_postgres_upsert_empty():
    conn = PostgreSQLConnector("postgresql://localhost:5432/db")
    result = await conn.upsert("users", [])
    assert result.items_written == 0


@pytest.mark.asyncio
async def test_postgres_upsert_invalid_mode():
    conn = PostgreSQLConnector("postgresql://localhost:5432/db")
    with pytest.raises(ValueError, match="invalid upsert_mode"):
        await conn.upsert("users", [{"id": 1}], upsert_mode="bogus")


# ---------------------------------------------------------------------------
# SQL connector upsert (async) - validates SQL generation via mock engine
# ---------------------------------------------------------------------------


class _FakeSyncResult:
    def __init__(self, rowcount):
        self.rowcount = rowcount


class _FakeAsyncConn:
    def __init__(self):
        self.statements = []

    async def execute(self, stmt, params=None):
        self.statements.append((str(stmt), params))
        return _FakeSyncResult(1)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakeAsyncEngine:
    def __init__(self):
        self.conn = _FakeAsyncConn()

    def begin(self):
        return self.conn

    def connect(self):
        return self.conn


@pytest.mark.asyncio
async def test_sql_upsert_mysql():
    conn = SQLConnectorBase("mysql+asyncmy://user:pass@localhost/db")
    conn._engine = _FakeAsyncEngine()
    records = [{"id": 1, "name": "a"}]
    result = await conn.upsert("users", records, upsert_mode="insert_or_update", conflict_columns=["id"])
    assert result.items_written == 1
    stmt = conn._engine.conn.statements[0][0]
    assert "ON DUPLICATE KEY UPDATE" in stmt


@pytest.mark.asyncio
async def test_sql_upsert_sqlite():
    conn = SQLConnectorBase("sqlite+aiosqlite:///./test.db")
    conn._engine = _FakeAsyncEngine()
    records = [{"id": 1, "name": "a"}]
    result = await conn.upsert("users", records, upsert_mode="replace", conflict_columns=["id"])
    assert result.items_written == 1
    stmt = conn._engine.conn.statements[0][0]
    assert "INSERT OR REPLACE" in stmt


@pytest.mark.asyncio
async def test_sql_upsert_invalid_mode():
    conn = SQLConnectorBase("sqlite+aiosqlite:///./test.db")
    with pytest.raises(ValueError, match="invalid upsert_mode"):
        await conn.upsert("users", [{"id": 1}], upsert_mode="bogus")


# ---------------------------------------------------------------------------
# OpenSearch upsert validation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_opensearch_upsert_ignore_raises():
    conn = OpenSearchConnector("http://localhost:9200")
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        await conn.upsert("idx", [{"_id": 1, "name": "a"}], upsert_mode="ignore")


def test_sync_opensearch_upsert_ignore_raises():
    conn = SyncOpenSearchConnector("http://localhost:9200")
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        conn.upsert("idx", [{"_id": 1, "name": "a"}], upsert_mode="ignore")


# ---------------------------------------------------------------------------
# S3 upsert validation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_s3_upsert_ignore_raises():
    from multids.connectors.s3 import S3Connector

    conn = S3Connector()
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        await conn.upsert("bucket", [{"key": "k", "data": b"x"}], upsert_mode="ignore")


def test_sync_s3_upsert_ignore_raises():
    from multids.connectors.sync.s3 import SyncS3Connector

    conn = SyncS3Connector()
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        conn.upsert("bucket", [{"key": "k", "data": b"x"}], upsert_mode="ignore")


# ---------------------------------------------------------------------------
# Local upsert validation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_local_upsert_ignore_raises():
    from multids.connectors.local import LocalConnector

    conn = LocalConnector.__new__(LocalConnector)
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        await conn.upsert("dir", [{"key": "k", "data": b"x"}], upsert_mode="ignore")


def test_sync_local_upsert_ignore_raises():
    from multids.connectors.sync.local import SyncLocalConnector

    conn = SyncLocalConnector.__new__(SyncLocalConnector)
    with pytest.raises(ValueError, match="does not support upsert_mode 'ignore'"):
        conn.upsert("dir", [{"key": "k", "data": b"x"}], upsert_mode="ignore")


# ---------------------------------------------------------------------------
# Sync PostgreSQL upsert
# ---------------------------------------------------------------------------


class _FakeSyncPgCursor:
    def __init__(self):
        self.rowcount = 2
        self.executed = []

    def execute(self, stmt, params=None):
        self.executed.append((stmt, params))

    executemany = execute

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class _FakeSyncPgConn:
    def __init__(self):
        self._cursor_obj = _FakeSyncPgCursor()
        self.closed = False
        self.committed = False
        self.rolled_back = False

    def cursor(self):
        return self._cursor_obj

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def _run_sync_postgres_upsert(monkeypatch, error=None):
    from multids.connectors.sync import postgres

    fake = _FakeSyncPgConn()

    def execute_values(cursor, stmt, rows, page_size):
        cursor.executed.append((stmt, rows))
        if error is not None:
            raise error

    monkeypatch.setattr(postgres, "execute_values", execute_values)
    conn = SyncPostgreSQLConnector("postgresql://localhost:5432/db")
    conn._pool = SyncPool(lambda: fake, PoolConfig())
    records = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    result = conn.upsert("users", records, upsert_mode="insert_or_update", conflict_columns=["id"])
    assert result.items_written == 2
    return [stmt for stmt, _ in fake.cursor().executed]


def test_sync_postgres_upsert(monkeypatch):
    savepoint, stmt = _run_sync_postgres_upsert(monkeypatch)
    assert savepoint.startswith("SAVEPOINT")
    assert "VALUES %s ON CONFLICT" in stmt
    assert "DO UPDATE SET" in stmt


def test_sync_postgres_upsert_writes_repeated_keys_one_by_one(monkeypatch):
    class RepeatedKeyError(Exception):
        pgcode = "21000"

    *_, rollback, stmt = _run_sync_postgres_upsert(monkeypatch, RepeatedKeyError())
    assert rollback.startswith("ROLLBACK TO SAVEPOINT")
    assert "VALUES (%s, %s) ON CONFLICT" in stmt


def test_sync_postgres_upsert_invalid_mode():
    conn = SyncPostgreSQLConnector("postgresql://localhost:5432/db")
    with pytest.raises(ValueError, match="invalid upsert_mode"):
        conn.upsert("users", [{"id": 1}], upsert_mode="bogus")


# ---------------------------------------------------------------------------
# Sync SQL upsert
# ---------------------------------------------------------------------------


class _FakeSyncSQLResult:
    def __init__(self, rowcount):
        self.rowcount = rowcount


class _FakeSyncSQLConn:
    def __init__(self):
        self.statements = []

    def execute(self, stmt, params=None):
        self.statements.append((str(stmt), params))
        return _FakeSyncSQLResult(1)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class _FakeSyncSQLEngine:
    def __init__(self):
        self.conn = _FakeSyncSQLConn()

    def begin(self):
        return self.conn

    def connect(self):
        return self.conn


def test_sync_sql_upsert_mysql():
    conn = SyncSQLConnectorBase("mysql+pymysql://user:pass@localhost/db")
    conn._engine = _FakeSyncSQLEngine()
    records = [{"id": 1, "name": "a"}]
    result = conn.upsert("users", records, upsert_mode="insert_or_update", conflict_columns=["id"])
    assert result.items_written == 1
    stmt = conn._engine.conn.statements[0][0]
    assert "ON DUPLICATE KEY UPDATE" in stmt


def test_sync_sql_upsert_sqlite_ignore():
    conn = SyncSQLConnectorBase("sqlite:///./test.db")
    conn._engine = _FakeSyncSQLEngine()
    records = [{"id": 1, "name": "a"}]
    result = conn.upsert("users", records, upsert_mode="ignore", conflict_columns=["id"])
    assert result.items_written == 1
    stmt = conn._engine.conn.statements[0][0]
    assert "INSERT OR IGNORE" in stmt


def test_sync_sql_upsert_invalid_mode():
    conn = SyncSQLConnectorBase("sqlite:///./test.db")
    with pytest.raises(ValueError, match="invalid upsert_mode"):
        conn.upsert("users", [{"id": 1}], upsert_mode="bogus")


# ---------------------------------------------------------------------------
# SQL Server upsert
# ---------------------------------------------------------------------------


class _FakeMssqlCursor:
    """Reports ``existing`` as the number of rows matched by UPDATE and SELECT."""

    def __init__(self, existing=0, error=None):
        self.existing = existing
        self.error = error
        self.rowcount = -1
        self.executed = []

    def execute(self, sql, params=None):
        if self.error is not None:
            raise self.error
        self.executed.append((sql, list(params or [])))
        self.rowcount = 1 if sql.startswith("INSERT") else self.existing

    def fetchone(self):
        return (1,) if self.existing else None


class _FakeMssqlConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


@pytest.fixture
def mssql(monkeypatch):
    """Build a sync SQL Server connector on a fake connection, without needing pyodbc."""
    monkeypatch.setattr("multids.connectors.sync.mssql.pyodbc", object())

    def build(existing=0, error=None):
        connector = SyncMSSQLConnector(dsn="fake")
        conn = _FakeMssqlConn(_FakeMssqlCursor(existing, error))
        connector._pool = SyncPool(lambda: conn, PoolConfig())
        return connector, conn

    return build


def test_sync_mssql_upsert_updates_existing_row(mssql):
    connector, conn = mssql(existing=1)
    result = connector.upsert("users", [{"id": 1, "name": "a"}], conflict_columns=["id"])
    assert result.items_written == 1
    assert conn.cursor().executed == [("UPDATE users SET [name] = ? WHERE [id] = ?", ["a", 1])]
    assert conn.committed


@pytest.mark.parametrize("resolution", ["latest_wins", "skip"])
def test_sync_mssql_upsert_inserts_missing_row(mssql, resolution):
    connector, conn = mssql(existing=0)
    result = connector.upsert(
        "users", [{"id": 1, "name": "a"}], conflict_columns=["id"], conflict_resolution=resolution
    )
    assert result.items_written == 1
    assert conn.cursor().executed[-1] == ("INSERT INTO users ([id], [name]) VALUES (?, ?)", [1, "a"])


def test_sync_mssql_upsert_skip_keeps_existing_values(mssql):
    connector, conn = mssql(existing=1)
    connector.upsert("users", [{"id": 1, "name": "a"}], conflict_columns=["id"], conflict_resolution="skip")
    assert conn.cursor().executed[0][0] == "UPDATE users SET [name] = ISNULL([name], ?) WHERE [id] = ?"


def test_sync_mssql_upsert_rolls_back_on_error(mssql):
    connector, conn = mssql(error=RuntimeError("boom"))
    with pytest.raises(ConnectorError):
        connector.upsert("users", [{"id": 1, "name": "a"}], conflict_columns=["id"])
    assert conn.rolled_back
    assert not conn.committed


def test_sync_mssql_upsert_writes_only_the_fields_each_record_contains(mssql):
    connector, conn = mssql(existing=1)
    connector.upsert("users", [{"id": 1, "name": "a"}, {"id": 2, "qty": 5}], conflict_columns=["id"])
    assert conn.cursor().executed == [
        ("UPDATE users SET [name] = ? WHERE [id] = ?", ["a", 1]),
        ("UPDATE users SET [qty] = ? WHERE [id] = ?", [5, 2]),
    ]


def test_group_by_columns_keeps_order_and_ignores_field_order():
    records = [{"a": 1, "b": 2}, {"b": 3, "a": 4}, {"a": 5}, {"a": 6, "b": 7}]
    assert group_by_columns(records) == [(["a", "b"], records[:2]), (["a"], records[2:3]), (["a", "b"], records[3:])]
