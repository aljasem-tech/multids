"""The statements of a SQL Server upsert, run on SQLite with small translations."""

from __future__ import annotations

import re
import sqlite3
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import pytest

from multids.connectors._mssql_upsert import upsert_steps
from multids.connectors.mssql import MSSQLConnector
from multids.connectors.sync.mssql import SyncMSSQLConnector
from multids.errors import ConnectorError


class Cursor:
    """A pyodbc cursor on SQLite. ``fail_many`` makes blocks fail, as an unsuitable value would."""

    def __init__(self, database: sqlite3.Connection, log: list[str], fail_many: bool = False):
        self._cursor = database.cursor()
        self._log = log
        self._fail_many = fail_many
        self.fast_executemany = False

    @staticmethod
    def _translate(sql: str) -> str:
        sql = sql.replace(" WITH (UPDLOCK)", "").replace("ISNULL(", "IFNULL(")
        sql = sql.replace("ROLLBACK TRANSACTION", "ROLLBACK TO")
        return re.sub("^SAVE TRANSACTION", "SAVEPOINT", sql)

    def execute(self, sql: str, params: Any = ()) -> None:
        assert len(params) <= 2100
        self._log.append(sql.split()[0] if "COUNT(*)" not in sql else "LOOKUP")
        self._cursor.execute(self._translate(sql), params)

    def executemany(self, sql: str, rows: Any) -> None:
        self._log.append("MANY " + sql.split()[0])
        self._cursor.executemany(self._translate(sql), rows)
        if self._fail_many:
            raise ValueError("cannot send these values together")

    def fetchall(self) -> list[Any]:
        return self._cursor.fetchall()

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount


class AsyncCursor(Cursor):
    async def execute(self, sql: str, params: Any = ()) -> None:  # type: ignore[override]
        super().execute(sql, params)

    async def executemany(self, sql: str, rows: Any) -> None:  # type: ignore[override]
        super().executemany(sql, rows)

    async def fetchall(self) -> list[Any]:  # type: ignore[override]
        return super().fetchall()


class Database:
    """Run upserts of either connector on one SQLite table."""

    def __init__(self, mode: str, columns: str, fail_many: bool = False):
        self.mode = mode
        self.log: list[str] = []
        self.fail_many = fail_many
        self.sqlite = sqlite3.connect(":memory:", isolation_level=None)
        self.sqlite.execute(f"CREATE TABLE t ({columns})")

    @contextmanager
    def _transaction(self) -> Any:
        self.sqlite.execute("BEGIN")
        try:
            yield
        except BaseException:
            self.sqlite.execute("ROLLBACK")
            raise
        self.sqlite.execute("COMMIT")

    async def upsert(self, records: list[dict[str, Any]], **options: Any) -> int:
        options.setdefault("conflict_columns", ["id"])
        self.log.clear()
        if self.mode == "sync":
            connector = SyncMSSQLConnector("dsn")

            @contextmanager
            def cursor() -> Any:
                with self._transaction():
                    yield self, Cursor(self.sqlite, self.log, self.fail_many)

            connector._cursor = cursor  # type: ignore[method-assign]
            return connector.upsert("t", records, **options).items_written

        async_connector = MSSQLConnector("dsn")
        database = self

        class Connection:
            @asynccontextmanager
            async def cursor(self) -> Any:
                with database._transaction():
                    yield AsyncCursor(database.sqlite, database.log, database.fail_many)

        @asynccontextmanager
        async def acquire() -> Any:
            yield Connection()

        async def ensure() -> None: ...

        async_connector._acquire = acquire  # type: ignore[method-assign]
        async_connector._ensure_pool = ensure  # type: ignore[method-assign]
        return (await async_connector.upsert("t", records, **options)).items_written

    def commit(self) -> None:
        """The transaction ends in ``_transaction``."""

    def rows(self) -> list[tuple[Any, ...]]:
        return self.sqlite.execute("SELECT * FROM t ORDER BY 1").fetchall()


@pytest.fixture(autouse=True)
def without_a_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """The sync connector only checks that pyodbc is there; the tests do not use it."""
    monkeypatch.setattr("multids.connectors.sync.mssql.pyodbc", object())


pytestmark = [pytest.mark.asyncio, pytest.mark.parametrize("mode", ["async", "sync"])]
COLUMNS = "id INTEGER PRIMARY KEY, name TEXT, qty INTEGER"


async def test_new_and_existing_rows_are_written_in_blocks(mode: str):
    database = Database(mode, COLUMNS)
    assert await database.upsert([{"id": i, "name": "old", "qty": i} for i in range(0, 2500, 2)]) == 1250
    assert await database.upsert([{"id": i, "name": "new", "qty": -i} for i in range(2500)]) == 2500
    assert database.rows() == [(i, "new", -i) for i in range(2500)]
    assert database.log.count("MANY UPDATE") == database.log.count("MANY INSERT") == 3
    assert database.log.count("LOOKUP") == 25
    assert set(database.log) == {"LOOKUP", "SAVE", "MANY UPDATE", "MANY INSERT"}


@pytest.mark.parametrize("fail_many", [False, True])
async def test_the_last_record_of_a_key_wins(mode: str, fail_many: bool):
    database = Database(mode, COLUMNS, fail_many)
    records = [{"id": i % 4, "name": f"n{i}", "qty": i} for i in range(11)]
    assert await database.upsert(records) == 11
    assert database.rows() == [(0, "n8", 8), (1, "n9", 9), (2, "n10", 10), (3, "n7", 7)]
    assert ("ROLLBACK" in database.log) is fail_many


@pytest.mark.parametrize("fail_many", [False, True])
async def test_ignore_keeps_the_first_record_of_a_key(mode: str, fail_many: bool):
    database = Database(mode, COLUMNS, fail_many)
    await database.upsert([{"id": 1, "name": "old", "qty": 1}])
    records = [{"id": i % 4, "name": f"n{i}", "qty": i} for i in range(11)]
    assert await database.upsert(records, upsert_mode="ignore") == 3
    assert database.rows() == [(0, "n0", 0), (1, "old", 1), (2, "n2", 2), (3, "n3", 3)]


async def test_skip_only_fills_missing_values(mode: str):
    database = Database(mode, COLUMNS)
    await database.upsert([{"id": i, "name": "old", "qty": None} for i in range(5)])
    await database.upsert([{"id": i, "name": "new", "qty": i} for i in range(6)], conflict_resolution="skip")
    assert database.rows() == [(i, "old", i) for i in range(5)] + [(5, "new", 5)]


async def test_keys_that_only_the_database_considers_equal(mode: str):
    database = Database(mode, "id TEXT COLLATE NOCASE PRIMARY KEY, name TEXT")
    records = [{"id": key, "name": key} for key in ("a", "b", "A", "c")]
    assert await database.upsert(records) == 4
    assert database.rows() == [("a", "A"), ("b", "b"), ("c", "c")]
    assert "ROLLBACK" in database.log


async def test_an_invalid_record_changes_nothing(mode: str):
    database = Database(mode, "id INTEGER PRIMARY KEY, name TEXT NOT NULL")
    records: list[dict[str, Any]] = [{"id": i, "name": "x"} for i in range(1500)]
    records[1200]["name"] = None
    with pytest.raises(ConnectorError):
        await database.upsert(records)
    assert database.rows() == []


async def test_composite_keys_stay_below_the_parameter_limit(mode: str):
    names = [f"k{i}" for i in range(30)]
    database = Database(mode, ", ".join(f"{n} INTEGER" for n in names) + ", v INTEGER")
    records = [{**dict.fromkeys(names, i), "v": i} for i in range(150)]
    assert await database.upsert(records, conflict_columns=names) == 150
    assert await database.upsert(records[:80], conflict_columns=names) == 80
    assert len(database.rows()) == 150


async def test_only_key_columns(mode: str):
    database = Database(mode, "id INTEGER PRIMARY KEY")
    await database.upsert([{"id": 1}, {"id": 2}])
    assert await database.upsert([{"id": i} for i in range(5)]) == 3
    assert database.rows() == [(i,) for i in range(5)]


async def test_a_lost_transaction_is_not_continued(mode: str):
    """After a deadlock, SQL Server has undone everything, so writing the rest would lose the first records."""
    steps = upsert_steps(
        "t",
        [{"id": i, "v": i} for i in range(5)],
        ["id"],
        insert_only=False,
        keep_existing=False,
        quote=str,
        convert=lambda value: value,
    )
    assert next(steps).kind == "rows"
    assert steps.send([(i, 0) for i in range(5)]).sql.startswith("SAVE")
    assert steps.send(-1).kind == "many"
    assert steps.throw(RuntimeError("deadlock")).sql.startswith("ROLLBACK")
    with pytest.raises(RuntimeError, match="deadlock"):
        steps.throw(RuntimeError("no savepoint"))
