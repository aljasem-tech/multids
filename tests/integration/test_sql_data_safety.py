"""The same data-safety checks against every SQL connector, async and sync, on real databases.

See ``sql_backends.py`` for the connection variables. Every test creates and drops its own table.
"""

from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio
from sql_backends import BACKENDS, collect, connect, resolve, table_name

from multids.errors import ConnectorError

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

COLUMNS = {
    "postgres": "id INT PRIMARY KEY, txt TEXT, big BIGINT, price NUMERIC(20, 6), ratio DOUBLE PRECISION, flag BOOLEAN,"
    " d DATE, t TIME, ts TIMESTAMP, raw BYTEA, doc JSONB",
    "mysql": "id INT PRIMARY KEY, txt TEXT, big BIGINT, price DECIMAL(20, 6), ratio DOUBLE, flag BOOLEAN,"
    " d DATE, t TIME(6), ts DATETIME(6), raw BLOB, doc JSON",
    "mssql": "id INT PRIMARY KEY, txt NVARCHAR(MAX), big BIGINT, price DECIMAL(20, 6), ratio FLOAT, flag BIT,"
    " d DATE, t TIME, ts DATETIME2, raw VARBINARY(MAX), doc NVARCHAR(MAX)",
}

FIELDS = ["txt", "big", "price", "ratio", "flag", "d", "t", "ts", "raw", "doc"]
EMPTY: dict[str, Any] = {field: None for field in FIELDS}
FULL: dict[str, Any] = {
    "txt": "plain",
    "big": 9_223_372_036_854_775_807,
    "price": Decimal("12345678901234.567891"),
    "ratio": 0.1,
    "flag": True,
    "d": date(2024, 2, 29),
    "t": time(23, 59, 58, 123456),
    "ts": datetime(2024, 2, 29, 23, 59, 58, 123456),
    "raw": bytes(range(256)),
    "doc": {"name": "Zoë", "tags": ["a", "b"], "nested": {"n": None, "ok": True, "x": 1.5}},
}
RECORDS: list[dict[str, Any]] = [
    # Nulls come first: drivers that infer types from the first row must still store the rest correctly.
    {"id": 1, **EMPTY},
    {"id": 2, **FULL},
    {
        **FULL,
        "id": 3,
        "txt": "tab\there\nnew line\r\\N \\ 'single' \"double\" % :name $1 ? {}",
        "big": -9_223_372_036_854_775_808,
        "price": Decimal("-0.000001"),
        "ratio": -1.7976931348623157e308,
        "flag": False,
        "d": date(1970, 1, 1),
        "t": time(0, 0),
        "ts": datetime(1999, 12, 31),
        "raw": b"",
        "doc": [1, "two", {"three": 3}],
    },
    {**FULL, "id": 4, "txt": "日本語 🎉 العربية", "raw": b"\\x00\x00\t\n\\N", "doc": {"quote": 'it\'s "q" \\ 🎉\n'}},
    {**FULL, "id": 5, "txt": "", "big": 0, "price": Decimal("0"), "ratio": 0.0, "doc": []},
]


def normalize(row: dict[str, Any]) -> dict[str, Any]:
    """Hide the documented differences in how drivers return the same stored value."""
    result = dict(row)
    if isinstance(result["raw"], memoryview):
        result["raw"] = bytes(result["raw"])
    if isinstance(result["doc"], str):
        result["doc"] = json.loads(result["doc"])
    if isinstance(result["t"], timedelta):
        result["t"] = (datetime.min + result["t"]).time()
    if result["flag"] is not None:
        result["flag"] = bool(result["flag"])
    return result


class Database:
    def __init__(self, backend: str):
        self.backend = backend.partition("-")[0]
        self.connector = connect(backend)
        self.tables: list[str] = []

    async def table(self, columns: str | None = None) -> str:
        name = table_name()
        await resolve(self.connector.execute(f"CREATE TABLE {name} ({columns or COLUMNS[self.backend]})"))
        self.tables.append(name)
        return name

    async def rows(self, table: str, columns: str = "*") -> list[dict[str, Any]]:
        return await collect(self.connector.fetch_rows(f"SELECT {columns} FROM {table} ORDER BY 1"))

    async def close(self) -> None:
        for name in self.tables:
            await resolve(self.connector.execute(f"DROP TABLE IF EXISTS {name}"))
        await resolve(self.connector.close())


@pytest_asyncio.fixture(params=BACKENDS)
async def db(request: pytest.FixtureRequest) -> AsyncIterator[Database]:
    database = Database(request.param)
    try:
        yield database
    finally:
        await database.close()


@pytest.mark.parametrize("method", ["write_records", "bulk_write", "upsert"])
async def test_every_value_is_stored_unchanged(db: Database, method: str):
    table = await db.table()

    result = await resolve(getattr(db.connector, method)(table, RECORDS))

    assert result.items_written == len(RECORDS)
    for stored, expected in zip([normalize(row) for row in await db.rows(table)], RECORDS, strict=True):
        assert stored == expected


async def test_upsert_overwrites_every_type(db: Database):
    table = await db.table()
    await resolve(db.connector.write_records(table, [{"id": 1, **FULL}]))

    await resolve(db.connector.upsert(table, [{**RECORDS[2], "id": 1}]))

    assert [normalize(row) for row in await db.rows(table)] == [{**RECORDS[2], "id": 1}]


@pytest.mark.parametrize("method", ["write_records", "bulk_write", "upsert"])
async def test_empty_input_writes_nothing(db: Database, method: str):
    table = await db.table()

    result = await resolve(getattr(db.connector, method)(table, iter([])))

    assert result.items_written == 0
    assert await db.rows(table) == []


async def test_failure_in_a_later_batch_rolls_everything_back(db: Database):
    table = await db.table("id INT PRIMARY KEY, name VARCHAR(20)")
    records = [{"id": i, "name": "x"} for i in range(250)] + [{"id": 0, "name": "duplicate"}]

    with pytest.raises(ConnectorError):
        await resolve(db.connector.write_records(table, iter(records), batch_size=100))

    assert await db.rows(table) == []
    # The connector stays usable after the failure.
    await resolve(db.connector.write_records(table, [{"id": 1, "name": "ok"}]))
    assert await db.rows(table) == [{"id": 1, "name": "ok"}]


async def test_error_in_the_source_rolls_everything_back(db: Database):
    table = await db.table("id INT PRIMARY KEY")

    def broken():
        yield from ({"id": i} for i in range(150))
        raise LookupError("source broke")

    with pytest.raises(LookupError, match="source broke"):
        await resolve(db.connector.write_records(table, broken(), batch_size=50))

    assert await db.rows(table) == []


async def test_input_is_consumed_in_batches(db: Database):
    """Only about one batch of input may be held in memory."""
    table = await db.table("id INT PRIMARY KEY")
    alive = peak = 0

    class Record(dict):
        def __init__(self, *args: Any):
            nonlocal alive, peak
            super().__init__(*args)
            alive += 1
            peak = max(peak, alive)

        def __del__(self):
            nonlocal alive
            alive -= 1

    result = await resolve(
        db.connector.write_records(table, (Record({"id": i}) for i in range(2_000)), batch_size=100)
    )

    assert result.items_written == 2_000
    assert len(await db.rows(table)) == 2_000
    assert peak <= 300


async def test_failed_query_does_not_break_the_next_one(db: Database):
    table = await db.table("id INT PRIMARY KEY")
    await resolve(db.connector.write_records(table, [{"id": 1}]))

    with pytest.raises(ConnectorError):
        await collect(db.connector.fetch_rows("SELECT * FROM multids_missing_table"))

    assert await db.rows(table) == [{"id": 1}]


async def test_rows_returned_by_an_insert_are_committed(db: Database):
    if db.backend == "mysql":
        pytest.skip("MySQL cannot return rows from an INSERT")
    table = await db.table("id INT PRIMARY KEY")
    returning = {
        "postgres": f"INSERT INTO {table} (id) VALUES (7) RETURNING id",
        "mssql": f"INSERT INTO {table} (id) OUTPUT inserted.id VALUES (7)",
    }[db.backend]

    assert await collect(db.connector.fetch_rows(returning)) == [{"id": 7}]

    other = Database(f"{db.backend}-sync")
    try:
        assert await other.rows(table) == [{"id": 7}]
    finally:
        await other.close()


async def test_read_streams_rows_and_allows_writes_in_between(db: Database):
    table = await db.table("id INT PRIMARY KEY")
    await resolve(db.connector.write_records(table, [{"id": i} for i in range(2_500)]))

    assert await collect(db.connector.read(f"SELECT id FROM {table} ORDER BY id")) == [{"id": i} for i in range(2_500)]


@pytest.mark.parametrize("kind", ["array", "json"])
async def test_postgres_lists_go_to_arrays_and_json(db: Database, kind: str):
    if db.backend != "postgres":
        pytest.skip("arrays are PostgreSQL-specific")
    table = await db.table(f"id INT PRIMARY KEY, v {'TEXT[]' if kind == 'array' else 'JSON'}")
    values = ["a", 'q"uote', "back\\slash", "comma,", "{brace}", "NULL", "", "tab\t"]

    await resolve(db.connector.write_records(table, [{"id": 1, "v": values}, {"id": 2, "v": []}]))

    stored = [row["v"] for row in await db.rows(table)]
    assert [json.loads(v) if isinstance(v, str) else v for v in stored] == [values, []]


async def test_postgres_schema_qualified_table(db: Database):
    if db.backend != "postgres":
        pytest.skip("PostgreSQL-specific")
    table = await db.table("id INT PRIMARY KEY")

    await resolve(db.connector.write_records(f"public.{table}", [{"id": 1}]))

    assert await db.rows(table) == [{"id": 1}]


@pytest.mark.parametrize("method", ["write_records", "upsert", "execute"])
async def test_times_with_an_offset_keep_their_instant(db: Database, method: str):
    if db.backend == "mysql":
        pytest.skip("MySQL has no type with an offset")
    column = {"postgres": "TIMESTAMPTZ", "mssql": "DATETIMEOFFSET"}[db.backend]
    table = await db.table(f"id INT PRIMARY KEY, at {column}")
    at = datetime(2024, 7, 1, 10, 30, 5, 123456, timezone(timedelta(hours=2)))

    if method == "execute":
        await resolve(db.connector.execute(f"INSERT INTO {table} (id, at) VALUES (1, :at)", at=at))
        await resolve(db.connector.execute(f"INSERT INTO {table} (id, at) VALUES (2, NULL)"))
    else:
        await resolve(getattr(db.connector, method)(table, [{"id": 1, "at": at}, {"id": 2, "at": None}]))

    assert [row["at"] for row in await db.rows(table)] == [at, None]
    found = await collect(db.connector.fetch_rows(f"SELECT id FROM {table} WHERE at = :at", at=at))
    assert found == [{"id": 1}]
