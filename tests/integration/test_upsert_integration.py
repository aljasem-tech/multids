"""Opt-in upsert, bulk insert and schema discovery coverage for the SQL connectors against real databases.

Each backend runs when its connection variable is set and is skipped otherwise:
``MULTIDS_POSTGRES_URL``, ``MULTIDS_MYSQL_URL`` and ``MULTIDS_MSSQL_DSN``. See the
per-backend integration tests for the expected formats. Every test creates and
drops its own uniquely-named table.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

import pytest
from sql_backends import connect, resolve

from multids.errors import ConnectorError
from multids.workflows import transfer

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


class Table:
    """A temporary table on one backend, hiding the async/sync differences."""

    def __init__(self, connector: Any):
        self.connector = connector
        self.name = f"multids_it_{uuid.uuid4().hex[:12]}"

    async def create(self, columns: str) -> None:
        await resolve(self.connector.execute(f"CREATE TABLE {self.name} ({columns})"))

    async def upsert(self, records: list[dict[str, Any]], **kwargs: Any) -> int:
        result = await resolve(self.connector.upsert(self.name, records, **kwargs))
        return result.items_written

    async def insert(self, records: list[dict[str, Any]], **kwargs: Any) -> int:
        result = await resolve(self.connector.write_records(self.name, records, **kwargs))
        return result.items_written

    async def rows(self, columns: str = "id, name, qty") -> list[tuple[Any, ...]]:
        found = self.connector.fetch_rows(f"SELECT {columns} FROM {self.name} ORDER BY 1")
        if hasattr(found, "__aiter__"):
            rows = [row async for row in found]
        else:
            rows = list(await resolve(found))
        return [tuple(row.values()) for row in rows]

    async def drop(self) -> None:
        try:
            await resolve(self.connector.execute(f"DROP TABLE IF EXISTS {self.name}"))
        finally:
            await resolve(self.connector.close())


BACKENDS = ["postgres-async", "postgres-sync", "mysql-async", "mysql-sync", "mssql-async", "mssql-sync"]
ITEM_COLUMNS = "id INT PRIMARY KEY, name VARCHAR(50) NULL, qty INT NULL"

all_backends = pytest.mark.parametrize("backend", BACKENDS)


@all_backends
async def test_discover_schema_reports_fields_and_primary_key(backend):
    table = Table(connect(backend))
    try:
        await table.create("a INT NOT NULL, b INT NOT NULL, note VARCHAR(50) NULL, PRIMARY KEY (a, b)")

        schema = await resolve(table.connector.discover_schema(table.name))

        assert [(f.name, f.multids_type, f.nullable, f.primary_key) for f in schema.fields] == [
            ("a", "integer", False, True),
            ("b", "integer", False, True),
            ("note", "string", True, False),
        ]
        assert schema.primary_key == ("a", "b")
    finally:
        await table.drop()


@pytest.mark.parametrize("backend", [b for b in BACKENDS if b.endswith("-async")])
async def test_transfer_converts_values_to_the_discovered_types(backend):
    source, destination = Table(connect(backend)), Table(connect(backend))
    try:
        await source.create("id INT PRIMARY KEY, name VARCHAR(50) NULL, qty VARCHAR(10) NULL")
        await destination.create(ITEM_COLUMNS)
        await source.upsert([{"id": 1, "name": "a", "qty": "10"}, {"id": 2, "name": None, "qty": None}])

        result = await transfer(
            source.connector,
            destination.connector,
            source_target=f"SELECT id, name, qty FROM {source.name} ORDER BY id",
            destination_target=destination.name,
        )

        assert result.records_copied == 2
        assert await destination.rows() == [(1, "a", 10), (2, None, None)]
    finally:
        await source.drop()
        await destination.drop()


@all_backends
@pytest.mark.parametrize("mode", ["insert_or_update", "replace"])
async def test_upsert_inserts_new_and_updates_existing_rows(backend, mode):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        assert await table.upsert([{"id": 1, "name": "old", "qty": 1}]) == 1

        written = await table.upsert(
            [{"id": 1, "name": "new", "qty": 10}, {"id": 2, "name": "added", "qty": 20}], upsert_mode=mode
        )

        assert await table.rows() == [(1, "new", 10), (2, "added", 20)]
        assert written == 2
    finally:
        await table.drop()


@all_backends
async def test_upsert_keeps_columns_that_are_not_supplied(backend):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        await table.upsert([{"id": 1, "name": "keep", "qty": 1}])

        await table.upsert([{"id": 1, "qty": 2}])

        assert await table.rows() == [(1, "keep", 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_writes_only_the_fields_each_record_contains(backend):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        await table.upsert([{"id": 1, "name": "one", "qty": 1}, {"id": 2, "name": "two", "qty": 2}])

        written = await table.upsert(
            [
                {"id": 1, "name": "new"},
                {"id": 2, "qty": 20},
                {"qty": 30, "id": 3, "name": "three"},
                {"id": 1, "qty": 10},
            ]
        )

        assert await table.rows() == [(1, "new", 10), (2, "two", 20), (3, "three", 30)]
        assert written == 4
    finally:
        await table.drop()


@all_backends
async def test_upsert_with_mixed_fields_writes_nothing_when_one_fails(backend):
    table = Table(connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, qty INT NULL")

        with pytest.raises(ConnectorError):
            await table.upsert([{"id": 1, "name": "valid"}, {"id": 2, "name": None, "qty": 2}])

        assert await table.rows() == []
    finally:
        await table.drop()


@all_backends
async def test_upsert_ignore_leaves_existing_rows_alone(backend):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        await table.upsert([{"id": 1, "name": "old", "qty": 1}])

        written = await table.upsert(
            [{"id": 1, "name": "new", "qty": 10}, {"id": 2, "name": "added", "qty": 20}], upsert_mode="ignore"
        )

        assert await table.rows() == [(1, "old", 1), (2, "added", 20)]
        assert written == 1
    finally:
        await table.drop()


@all_backends
async def test_upsert_skip_only_fills_missing_values(backend):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        await table.upsert([{"id": 1, "name": "old", "qty": None}])

        await table.upsert(
            [{"id": 1, "name": "new", "qty": 10}, {"id": 2, "name": "added", "qty": 20}], conflict_resolution="skip"
        )

        assert await table.rows() == [(1, "old", 10), (2, "added", 20)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_with_explicit_conflict_columns(backend):
    table = Table(connect(backend))
    try:
        await table.create("code VARCHAR(20) NOT NULL UNIQUE, name VARCHAR(50) NULL, qty INT NULL")
        await table.upsert([{"code": "a", "name": "old", "qty": 1}], conflict_columns=["code"])

        await table.upsert([{"code": "a", "name": "new", "qty": 2}], conflict_columns=["code"])

        assert await table.rows("code, name, qty") == [("a", "new", 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_when_every_column_is_part_of_the_key(backend):
    table = Table(connect(backend))
    try:
        await table.create("a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b)")
        await table.upsert([{"a": 1, "b": 1}])

        await table.upsert([{"a": 1, "b": 1}, {"a": 1, "b": 2}])

        assert await table.rows("a, b") == [(1, 1), (1, 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_failure_raises_connector_error_and_writes_nothing(backend):
    table = Table(connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NOT NULL")

        with pytest.raises(ConnectorError):
            await table.upsert([{"id": 1, "name": "valid"}, {"id": 2, "name": None}])

        assert await table.rows("id, name") == []
    finally:
        await table.drop()


@all_backends
@pytest.mark.parametrize("batch_size", [2, 1000])
async def test_insert_writes_only_the_fields_each_record_contains(backend, batch_size):
    table = Table(connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NULL, qty INT DEFAULT 7")

        written = await table.insert(
            [
                {"id": 1, "name": "one"},
                {"id": 2, "name": "two", "qty": 20},
                {"qty": None, "id": 3, "name": "three"},
                {"id": 4},
                {"id": 5, "qty": 50},
            ],
            batch_size=batch_size,
        )

        assert await table.rows() == [
            (1, "one", 7),
            (2, "two", 20),
            (3, "three", None),
            (4, None, 7),
            (5, None, 50),
        ]
        assert written == 5
    finally:
        await table.drop()


@all_backends
async def test_insert_with_mixed_fields_writes_nothing_when_one_fails(backend):
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)

        with pytest.raises(ConnectorError):
            await table.insert([{"id": 1, "name": "valid"}, {"id": 1, "qty": 2}], batch_size=1)

        assert await table.rows() == []

        assert await table.insert([{"id": 1, "name": "valid"}]) == 1
        assert await table.rows() == [(1, "valid", None)]
    finally:
        await table.drop()


@pytest.mark.parametrize("backend", [b for b in BACKENDS if b.startswith("postgres")])
async def test_copy_with_explicit_columns_writes_null_for_missing_fields(backend):
    table = Table(connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NULL, qty INT DEFAULT 7")

        await resolve(
            table.connector.copy_records_to_table(
                table.name, [{"id": 1, "name": "one"}, {"id": 2, "qty": 2}], columns=["id", "qty"]
            )
        )

        assert await table.rows() == [(1, None, None), (2, None, 2)]
    finally:
        await table.drop()


@all_backends
@pytest.mark.parametrize("mode", ["insert_or_update", "ignore"])
async def test_upsert_of_many_rows_with_repeated_keys(backend, mode):
    """Rows are sent in blocks, but the result is that of writing one after the other."""
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        existing = {i: (i, "old", None) for i in range(0, 3000, 3)}
        await table.insert([{"id": i, "name": name, "qty": qty} for i, name, qty in existing.values()])

        records = [{"id": i % 2700, "name": f"n{i}", "qty": None if i % 7 == 0 else i} for i in range(3100)]
        written = await table.upsert(records, upsert_mode=mode)

        expected: dict[Any, tuple[Any, ...]] = dict(existing)
        for record in records:
            if mode == "insert_or_update" or record["id"] not in expected:
                expected[record["id"]] = tuple(record.values())
        assert await table.rows() == sorted(expected.values())
        if not backend.startswith("mysql"):  # MySQL counts an updated row twice.
            assert written == (3100 if mode == "insert_or_update" else len(expected) - len(existing))
    finally:
        await table.drop()


@all_backends
async def test_upsert_with_keys_that_only_the_database_considers_equal(backend):
    table = Table(connect(backend))
    try:
        await table.create("id VARCHAR(20) PRIMARY KEY, qty INT")
        await table.upsert([{"id": key, "qty": number} for number, key in enumerate(["a", "b", "A", "c", "ü"])])

        rows = dict(await table.rows("id, qty"))
        if backend.startswith("postgres"):
            assert rows == {"a": 0, "b": 1, "A": 2, "c": 3, "ü": 4}
        else:  # MySQL and SQL Server ignore the case by default.
            assert {key.lower(): qty for key, qty in rows.items()} == {"a": 2, "b": 1, "c": 3, "ü": 4}
    finally:
        await table.drop()


@pytest.mark.parametrize("backend", [name for name in BACKENDS if name.endswith("-async")])
async def test_upserts_of_the_same_new_rows_at_the_same_time(backend):
    """Every upsert succeeds, or fails completely, and no row is lost."""
    table = Table(connect(backend))
    try:
        await table.create(ITEM_COLUMNS)

        async def write(name: str) -> bool:
            try:
                await table.upsert([{"id": i, "name": name, "qty": i} for i in range(500)])
                return True
            except ConnectorError:
                return False

        succeeded = await asyncio.gather(*(write(f"writer {number}") for number in range(4)))

        assert any(succeeded)
        rows = await table.rows()
        assert [(id, qty) for id, _, qty in rows] == [(i, i) for i in range(500)]
        assert {name for _, name, _ in rows} <= {f"writer {n}" for n, done in enumerate(succeeded) if done}
    finally:
        await table.drop()


@all_backends
async def test_upsert_of_many_rows_keeps_every_type(backend):
    name = backend.partition("-")[0]
    binary = {"postgres": "BYTEA", "mysql": "VARBINARY(20)", "mssql": "VARBINARY(20)"}[name]
    moment = {"postgres": "TIMESTAMP", "mysql": "DATETIME(6)", "mssql": "DATETIME2(6)"}[name]
    text = {"postgres": "TEXT", "mysql": "TEXT", "mssql": "NVARCHAR(MAX)"}[name]
    clock = {"postgres": "TIME", "mysql": "VARCHAR(20)", "mssql": "TIME(6)"}[name]
    table = Table(connect(backend))
    columns = "id, price, at, day, raw, words, clock"
    try:
        await table.create(
            f"id INT PRIMARY KEY, price DECIMAL(12, 4), at {moment}, day DATE, "
            f"raw {binary}, words {text}, clock {clock}"
        )
        start = datetime(2026, 1, 1, 12, 0, 0, 123456)
        records = [
            {
                "id": i,
                "price": Decimal(i) / 16 if i % 5 else None,
                "at": start + timedelta(microseconds=i),
                "day": date(2026, 1, 1 + i % 28),
                "raw": bytes([i % 256, 0, 255]) if i % 3 else None,
                "words": "ü€😀" * (i % 40),
                "clock": time(1, 2, 3, i) if name != "mysql" else f"01:02:03.{i}",
            }
            for i in range(1200)
        ]
        await table.upsert(records[:700])
        await table.upsert(records)

        rows = await table.rows(columns)
        assert [(*row[:4], row[4] and bytes(row[4]), *row[5:]) for row in rows] == [tuple(r.values()) for r in records]
    finally:
        await table.drop()
