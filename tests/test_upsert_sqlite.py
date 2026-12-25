"""Upsert and bulk insert tests against a real SQLite database file, async and sync."""

import inspect

import pytest

from multids.connectors.sql import SQLConnectorBase
from multids.connectors.sync.sql import SyncSQLConnectorBase
from multids.errors import ConnectorError

pytest.importorskip("sqlalchemy")

COLUMNS = "id INTEGER PRIMARY KEY, name TEXT, qty INTEGER DEFAULT 7"


async def _resolve(value):
    return await value if inspect.isawaitable(value) else value


class Database:
    def __init__(self, connector):
        self.connector = connector

    async def execute(self, sql):
        await _resolve(self.connector.execute(sql))

    async def upsert(self, records, **kwargs):
        return (await _resolve(self.connector.upsert("items", records, **kwargs))).items_written

    async def rows(self):
        found = self.connector.fetch_rows("SELECT * FROM items ORDER BY 1")
        rows = [row async for row in found] if hasattr(found, "__aiter__") else list(found)
        return [tuple(row.values()) for row in rows]


@pytest.fixture(params=["async", "sync"])
def database(request, tmp_path):
    path = (tmp_path / "test.db").as_posix()
    if request.param == "async":
        pytest.importorskip("aiosqlite")
        return Database(SQLConnectorBase(f"sqlite+aiosqlite:///{path}"))
    return Database(SyncSQLConnectorBase(f"sqlite:///{path}"))


@pytest.fixture(params=[{}, {"conflict_columns": ["id"]}], ids=["default_key", "explicit_key"])
def key(request):
    return request.param


@pytest.mark.asyncio
async def test_upsert_keeps_omitted_columns(database, key):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    await database.upsert([{"id": 1, "name": "old", "qty": 1}], **key)

    written = await database.upsert([{"id": 1, "name": "new"}, {"id": 2, "name": "added"}], **key)

    assert await database.rows() == [(1, "new", 1), (2, "added", 7)]
    assert written == 2
    await _resolve(database.connector.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["insert_or_update", "replace"])
async def test_upsert_skip_only_fills_missing_values(database, key, mode):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    await database.upsert([{"id": 1, "name": "old", "qty": None}], **key)

    await database.upsert(
        [{"id": 1, "name": "new", "qty": 5}, {"id": 2, "name": "added", "qty": 6}],
        conflict_resolution="skip",
        upsert_mode=mode,
        **key,
    )

    assert await database.rows() == [(1, "old", 5), (2, "added", 6)]
    await _resolve(database.connector.close())


@pytest.mark.asyncio
async def test_upsert_writes_only_the_fields_each_record_contains(database, key):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    await database.upsert([{"id": 1, "name": "one", "qty": 1}, {"id": 2, "name": "two", "qty": 2}], **key)

    written = await database.upsert(
        [{"id": 1, "name": "new"}, {"id": 2, "qty": 20}, {"qty": 30, "id": 3, "name": "three"}, {"id": 1, "qty": 10}],
        **key,
    )

    assert await database.rows() == [(1, "new", 10), (2, "two", 20), (3, "three", 30)]
    assert written == 4
    await _resolve(database.connector.close())


@pytest.mark.asyncio
async def test_replace_mode_replaces_the_whole_row(database, key):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    await database.upsert([{"id": 1, "name": "old", "qty": 1}], **key)

    await database.upsert([{"id": 1, "name": "new"}], upsert_mode="replace", **key)

    assert await database.rows() == [(1, "new", 7)]
    await _resolve(database.connector.close())


@pytest.mark.asyncio
async def test_upsert_with_only_key_columns(database, key):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    await database.upsert([{"id": 1, "name": "old", "qty": 1}], **key)

    await database.upsert([{"id": 1}, {"id": 2}], **key)

    assert await database.rows() == [(1, "old", 1), (2, None, 7)]
    await _resolve(database.connector.close())


@pytest.mark.asyncio
async def test_failed_upsert_writes_nothing(database, key):
    await database.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

    with pytest.raises(ConnectorError):
        await database.upsert([{"id": 1, "name": "valid"}, {"id": 2, "name": None}], **key)

    assert await database.rows() == []
    await _resolve(database.connector.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("method, size", [("bulk_insert", "chunk_size"), ("write_records", "batch_size")])
@pytest.mark.parametrize("batch", [2, 1000])
async def test_insert_writes_only_the_fields_each_record_contains(database, method, size, batch):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")
    records = [{"id": 1, "name": "one"}, {"id": 2, "name": "two", "qty": 2}, {"qty": None, "id": 3}, {"id": 4}]

    result = await _resolve(getattr(database.connector, method)("items", records, **{size: batch}))

    assert await database.rows() == [(1, "one", 7), (2, "two", 2), (3, None, None), (4, None, 7)]
    assert result.items_written == 4
    await _resolve(database.connector.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("method, size", [("bulk_insert", "chunk_size"), ("write_records", "batch_size")])
async def test_failed_insert_with_mixed_fields_writes_nothing(database, method, size):
    await database.execute(f"CREATE TABLE items ({COLUMNS})")

    with pytest.raises(ConnectorError):
        await _resolve(
            getattr(database.connector, method)("items", [{"id": 1, "name": "a"}, {"id": 1, "qty": 2}], **{size: 1})
        )

    assert await database.rows() == []
    await _resolve(database.connector.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["write_records", "upsert"])
async def test_columns_with_unusual_names(database, method):
    await database.execute('CREATE TABLE items (id INTEGER PRIMARY KEY, "unit price" INT, "a:b" TEXT, "größe-%" TEXT)')
    records = [{"id": 1, "unit price": 5, "a:b": "x", "größe-%": "ü"}, {"id": 2, "unit price": None}]

    await _resolve(getattr(database.connector, method)("items", records))

    assert await database.rows() == [(1, 5, "x", "ü"), (2, None, None, None)]
    await _resolve(database.connector.close())
