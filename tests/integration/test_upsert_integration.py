"""Opt-in upsert, bulk insert and schema discovery coverage for the SQL connectors against real databases.

Each backend runs when its connection variable is set and is skipped otherwise:
``MULTIDS_POSTGRES_URL``, ``MULTIDS_MYSQL_URL`` and ``MULTIDS_MSSQL_DSN``. See the
per-backend integration tests for the expected formats. Every test creates and
drops its own uniquely-named table.
"""

from __future__ import annotations

import inspect
import os
import uuid
from typing import Any

import pytest

from multids.errors import ConnectorError
from multids.workflows import transfer

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


def _connect(backend: str) -> Any:
    """Create the connector for ``backend``, or skip when it is not configured."""
    name, _, mode = backend.partition("-")
    variable = {"postgres": "MULTIDS_POSTGRES_URL", "mysql": "MULTIDS_MYSQL_URL", "mssql": "MULTIDS_MSSQL_DSN"}[name]
    address = os.environ.get(variable)
    if not address:
        pytest.skip(f"Set {variable} to run {name} write integration tests")

    if backend == "postgres-async":
        from multids.connectors.postgres import PostgreSQLConnector

        return PostgreSQLConnector(address)
    if backend == "postgres-sync":
        from multids.connectors.sync.postgres import SyncPostgreSQLConnector

        return SyncPostgreSQLConnector(address)
    if backend == "mysql-async":
        from multids.connectors.sql import MySQLConnector

        return MySQLConnector(address)
    if backend == "mysql-sync":
        pytest.importorskip("pymysql")
        from multids.connectors.sync.sql import SyncMySQLConnector

        return SyncMySQLConnector(address.replace("+asyncmy", "+pymysql"))
    if backend == "mssql-async":
        from multids.connectors.mssql import MSSQLConnector

        return MSSQLConnector(dsn=address)
    from multids.connectors.sync.mssql import SyncMSSQLConnector

    return SyncMSSQLConnector(dsn=address)


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


class Table:
    """A temporary table on one backend, hiding the async/sync differences."""

    def __init__(self, connector: Any):
        self.connector = connector
        self.name = f"multids_it_{uuid.uuid4().hex[:12]}"

    async def create(self, columns: str) -> None:
        await _resolve(self.connector.execute(f"CREATE TABLE {self.name} ({columns})"))

    async def upsert(self, records: list[dict[str, Any]], **kwargs: Any) -> int:
        result = await _resolve(self.connector.upsert(self.name, records, **kwargs))
        return result.items_written

    async def insert(self, records: list[dict[str, Any]], **kwargs: Any) -> int:
        result = await _resolve(self.connector.write_records(self.name, records, **kwargs))
        return result.items_written

    async def rows(self, columns: str = "id, name, qty") -> list[tuple[Any, ...]]:
        found = self.connector.fetch_rows(f"SELECT {columns} FROM {self.name} ORDER BY 1")
        if hasattr(found, "__aiter__"):
            rows = [row async for row in found]
        else:
            rows = list(await _resolve(found))
        return [tuple(row.values()) for row in rows]

    async def drop(self) -> None:
        try:
            await _resolve(self.connector.execute(f"DROP TABLE IF EXISTS {self.name}"))
        finally:
            await _resolve(self.connector.close())


BACKENDS = ["postgres-async", "postgres-sync", "mysql-async", "mysql-sync", "mssql-async", "mssql-sync"]
ITEM_COLUMNS = "id INT PRIMARY KEY, name VARCHAR(50) NULL, qty INT NULL"

all_backends = pytest.mark.parametrize("backend", BACKENDS)


@all_backends
async def test_discover_schema_reports_fields_and_primary_key(backend):
    table = Table(_connect(backend))
    try:
        await table.create("a INT NOT NULL, b INT NOT NULL, note VARCHAR(50) NULL, PRIMARY KEY (a, b)")

        schema = await _resolve(table.connector.discover_schema(table.name))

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
    source, destination = Table(_connect(backend)), Table(_connect(backend))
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
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
    try:
        await table.create(ITEM_COLUMNS)
        await table.upsert([{"id": 1, "name": "keep", "qty": 1}])

        await table.upsert([{"id": 1, "qty": 2}])

        assert await table.rows() == [(1, "keep", 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_writes_only_the_fields_each_record_contains(backend):
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, qty INT NULL")

        with pytest.raises(ConnectorError):
            await table.upsert([{"id": 1, "name": "valid"}, {"id": 2, "name": None, "qty": 2}])

        assert await table.rows() == []
    finally:
        await table.drop()


@all_backends
async def test_upsert_ignore_leaves_existing_rows_alone(backend):
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
    try:
        await table.create("code VARCHAR(20) NOT NULL UNIQUE, name VARCHAR(50) NULL, qty INT NULL")
        await table.upsert([{"code": "a", "name": "old", "qty": 1}], conflict_columns=["code"])

        await table.upsert([{"code": "a", "name": "new", "qty": 2}], conflict_columns=["code"])

        assert await table.rows("code, name, qty") == [("a", "new", 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_when_every_column_is_part_of_the_key(backend):
    table = Table(_connect(backend))
    try:
        await table.create("a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b)")
        await table.upsert([{"a": 1, "b": 1}])

        await table.upsert([{"a": 1, "b": 1}, {"a": 1, "b": 2}])

        assert await table.rows("a, b") == [(1, 1), (1, 2)]
    finally:
        await table.drop()


@all_backends
async def test_upsert_failure_raises_connector_error_and_writes_nothing(backend):
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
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
    table = Table(_connect(backend))
    try:
        await table.create("id INT PRIMARY KEY, name VARCHAR(50) NULL, qty INT DEFAULT 7")

        await _resolve(
            table.connector.copy_records_to_table(
                table.name, [{"id": 1, "name": "one"}, {"id": 2, "qty": 2}], columns=["id", "qty"]
            )
        )

        assert await table.rows() == [(1, None, None), (2, None, 2)]
    finally:
        await table.drop()
