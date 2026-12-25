"""The same code on every SQL connector: only the connection differs."""

from __future__ import annotations

import pytest
import pytest_asyncio
from sql_backends import BACKENDS, collect, resolve
from test_sql_data_safety import Database

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


@pytest_asyncio.fixture(params=BACKENDS)
async def db(request: pytest.FixtureRequest):
    database = Database(request.param)
    try:
        yield database
    finally:
        await database.close()


async def test_the_same_code_runs_on_every_connector(db: Database):
    connector = db.connector
    table = await db.table("id INT PRIMARY KEY, name VARCHAR(50), qty INT")
    rows = [{"id": i, "name": f"name {i}", "qty": i % 3} for i in range(1, 11)]

    assert (await resolve(connector.bulk_insert(table, rows, chunk_size=4))).items_written == 10

    query = f"SELECT id, name FROM {table} WHERE id > :low AND id <= :high AND name <> ':low' ORDER BY id"
    expected = [{"id": 4, "name": "name 4"}, {"id": 5, "name": "name 5"}]
    for method in ("fetch_rows", "stream_records", "read"):
        assert await collect(getattr(connector, method)(query, low=3, high=5)) == expected

    update = f"UPDATE {table} SET name = :name WHERE qty = :qty OR (qty = :qty AND name LIKE '100%')"
    assert (await resolve(connector.execute(update, name="50% :x", qty=0))).items_written == 3
    assert (await resolve(connector.execute(update, name="x", qty=99))).items_written == 0

    assert (await resolve(connector.delete(table, 3))).items_written == 1
    assert (await resolve(connector.delete(table, 3))).items_written == 0
    assert (await resolve(connector.delete(table, 2, where="qty = :id"))).items_written == 3

    [row] = await collect(connector.fetch_rows(f"SELECT name FROM {table} WHERE id = :id", id=6))
    assert row == {"name": "50% :x"}


async def test_reserved_words_work_as_column_names(db: Database):
    quoted = {"mysql": ("`order`", "`Group`"), "postgres": ('"order"', '"Group"'), "mssql": ("[order]", "[Group]")}
    order, group = quoted[db.backend]
    table = await db.table(f"id INT PRIMARY KEY, {order} INT, {group} VARCHAR(10)")

    await resolve(db.connector.write_records(table, [{"id": 1, "order": 1, "Group": "a"}]))
    await resolve(
        db.connector.upsert(table, [{"id": 1, "order": 2, "Group": "b"}, {"id": 2, "order": 3, "Group": "c"}])
    )

    assert await db.rows(table) == [
        {"id": 1, "order": 2, "Group": "b"},
        {"id": 2, "order": 3, "Group": "c"},
    ]


async def test_json_parameters(db: Database):
    column = {"postgres": "JSONB", "mysql": "JSON", "mssql": "NVARCHAR(MAX)"}[db.backend]
    table = await db.table(f"id INT PRIMARY KEY, doc {column}")

    await resolve(db.connector.execute(f"INSERT INTO {table} (id, doc) VALUES (:id, :doc)", id=1, doc={"a": "é"}))

    [row] = await db.rows(table)
    assert "é" in str(row["doc"])


async def test_large_upsert_updates_and_inserts(db: Database):
    table = await db.table("id INT PRIMARY KEY, name VARCHAR(50)")
    await resolve(db.connector.write_records(table, [{"id": i, "name": "old"} for i in range(0, 2_400, 2)]))

    result = await resolve(db.connector.upsert(table, [{"id": i, "name": f"new {i}"} for i in range(2_400)]))

    assert result.items_written == 2_400
    assert await db.rows(table) == [{"id": i, "name": f"new {i}"} for i in range(2_400)]
