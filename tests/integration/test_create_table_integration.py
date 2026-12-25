"""Tables that multids creates, for every pair of databases, async and sync."""

from __future__ import annotations

import json
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio
from sql_backends import ASYNC_BACKENDS, BACKENDS, SYNC_BACKENDS, collect, connect, resolve, table_name

from multids import create_table, sync_changes, transfer
from multids.errors import ConnectorError

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

COMMON: dict[str, Any] = {
    "small": -32_768,
    "num": -2_147_483_648,
    "big": 9_223_372_036_854_775_807,
    "price": Decimal("12345678901234.567891"),
    "exact": Decimal("-0.0001"),
    "ratio": 0.1,
    "single": 0.5,
    "flag": True,
    "short": "🎉" * 20,
    "txt": "Zoë 日本語 :name % ' \\ \n" * 4_000,
    "raw": bytes(range(256)) * 300,
    "d": date(2024, 2, 29),
    "t": time(23, 59, 58, 123456),
    "ts": datetime(2024, 2, 29, 23, 59, 58, 123456),
    "Mixed Case": "x",
}
INSTANT = datetime(2024, 7, 1, 10, 30, 0, 123456, tzinfo=timezone(timedelta(hours=2)))
GUID = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")
SHARED = "small SMALLINT, num INT, big BIGINT, price DECIMAL(20, 6), exact DECIMAL(4, 4), d DATE"
#: The columns of a source table, and the values of the types that only some databases have.
SOURCES: dict[str, tuple[str, dict[str, Any]]] = {
    "postgres": (
        f"{SHARED}, code VARCHAR(20) PRIMARY KEY, ratio DOUBLE PRECISION, single REAL, flag BOOLEAN NOT NULL,"
        " short VARCHAR(20), txt TEXT, raw BYTEA, t TIME, ts TIMESTAMP,"
        ' "Mixed Case" CHAR(1), doc JSONB, plain JSON, instant TIMESTAMPTZ, guid UUID',
        {"doc": {"a": [1, None, "ü"]}, "plain": [1, 2], "instant": INSTANT, "guid": GUID},
    ),
    "mysql": (
        f"{SHARED}, code VARCHAR(20) COLLATE utf8mb4_bin PRIMARY KEY, ratio DOUBLE, single FLOAT,"
        " flag BOOLEAN NOT NULL,"
        " short VARCHAR(20), txt LONGTEXT, raw LONGBLOB, t TIME(6), ts DATETIME(6),"
        " `Mixed Case` CHAR(1), doc JSON, utiny TINYINT UNSIGNED, uint INT UNSIGNED, ubig BIGINT UNSIGNED,"
        " bit1 BIT(1), color ENUM('red', 'dark green'), y YEAR, medium MEDIUMTEXT, bin VARBINARY(5)",
        {
            "doc": {"a": [1, None, "ü"]},
            "utiny": 255,
            "uint": 4_294_967_295,
            "ubig": 18_446_744_073_709_551_615,
            "bit1": True,
            "color": "dark green",
            "y": 2024,
            "medium": "m" * 70_000,
            "bin": b"\x00\xff",
        },
    ),
    "mssql": (
        f"{SHARED}, code NVARCHAR(20) COLLATE Latin1_General_100_BIN2 PRIMARY KEY, ratio FLOAT, single REAL,"
        " flag BIT NOT NULL, short NVARCHAR(40), txt NVARCHAR(MAX), raw VARBINARY(MAX), t TIME, ts DATETIME2,"
        " [Mixed Case] CHAR(1), tiny TINYINT, cash MONEY, guid UNIQUEIDENTIFIER, instant DATETIMEOFFSET, old DATETIME,"
        " ansi VARCHAR(30), bin VARBINARY(5)",
        {
            "tiny": 255,
            "cash": Decimal("-922337203685477.5808"),
            "guid": GUID,
            "instant": INSTANT,
            "old": datetime(2024, 1, 2, 3, 4, 5),
            "ansi": "abc",
            "bin": b"\x00\xff",
        },
    ),
}


def plain(name: str, value: Any) -> Any:  # noqa: C901
    """Hide the documented differences in how the databases return the same value."""
    if value is None:
        return None
    if name in ("doc", "plain"):
        return json.loads(value) if isinstance(value, str) else value
    if name in ("flag", "bit1"):
        return value == b"\x01" if isinstance(value, bytes) else bool(value)
    if name == "guid":
        return str(value).lower()
    if name == "instant":
        value = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, memoryview):
        return bytes(value)
    if isinstance(value, timedelta):
        return (datetime.min + value).time()
    return value


class Tables:
    """Creates connectors and drops the tables that a test used."""

    def __init__(self) -> None:
        self.connectors: dict[str, Any] = {}
        self.tables: list[tuple[Any, str]] = []

    def connect(self, backend: str) -> Any:
        if backend not in self.connectors:
            self.connectors[backend] = connect(backend)
        return self.connectors[backend]

    def name(self, backend: str) -> str:
        name = table_name()
        self.tables.append((self.connect(backend), name))
        return name

    async def make(self, backend: str, columns: str) -> str:
        name = self.name(backend)
        await resolve(self.connect(backend).execute(f"CREATE TABLE {name} ({columns})"))
        return name

    async def rows(self, backend: str, table: str) -> list[dict[str, Any]]:
        return await collect(self.connect(backend).fetch_rows(f"SELECT * FROM {table}"))


@pytest_asyncio.fixture
async def tables() -> AsyncIterator[Tables]:
    result = Tables()
    try:
        yield result
    finally:
        for connector, name in result.tables:
            await resolve(connector.execute(f"DROP TABLE IF EXISTS {name}"))
        for connector in result.connectors.values():
            await resolve(connector.close())


PAIRS = [(a, b) for group in (ASYNC_BACKENDS, SYNC_BACKENDS) for a in group for b in group]


@pytest.mark.parametrize("source,destination", PAIRS)
@pytest.mark.parametrize("write_mode", ["insert", "upsert"])
async def test_every_value_survives(tables: Tables, source: str, destination: str, write_mode: str):
    tables.connect(destination)
    columns, special = SOURCES[source.partition("-")[0]]
    table = await tables.make(source, columns)
    full = {**COMMON, **special}
    empty = {name: None for name in full} | {"flag": False}
    # The keys differ only in their case and an accent.
    records = [{"code": "a", **full}, {"code": "A", **empty}, {"code": "á", **full, "short": "", "raw": b""}]
    await resolve(tables.connect(source).write_records(table, records))
    copy = tables.name(destination)

    result = await transfer(
        tables.connect(source),
        tables.connect(destination),
        source_target=table,
        destination_target=copy,
        write_mode=write_mode,
        create_table=True,
    )

    assert result.records_copied == 3
    stored = {row["code"]: row for row in await tables.rows(destination, copy)}
    originals = {row["code"]: row for row in await tables.rows(source, table)}
    assert stored.keys() == originals.keys() == {"a", "A", "á"}
    for record in records:
        for name, value in record.items():
            assert plain(name, stored[record["code"]][name]) == plain(name, value), name
            assert plain(name, originals[record["code"]][name]) == plain(name, value), name
    schema = await resolve(tables.connect(destination).discover_schema(copy))
    assert schema.primary_key == ("code",)
    assert [field.name for field in schema.fields if not field.nullable] == ["code", "flag"]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_schema_has_length_precision_and_scale(tables: Tables, backend: str):
    table = await tables.make(backend, "a VARCHAR(12), b DECIMAL(10, 3), c INT, d DATE")
    schema = await resolve(tables.connect(backend).discover_schema(table))
    fields = {field.name: (field.length, field.precision, field.scale, field.unsigned) for field in schema.fields}
    assert fields["a"] == (12, None, None, False)
    assert fields["b"] == (None, 10, 3, False)
    assert fields["c"] == (None, None, None, False)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_existing_table_is_not_changed(tables: Tables, backend: str):
    source = await tables.make(backend, "id INT PRIMARY KEY, name VARCHAR(10)")
    other = await tables.make(backend, "id INT PRIMARY KEY")
    connector = tables.connect(backend)
    await resolve(connector.execute(f"INSERT INTO {other} (id) VALUES (7)"))

    result = await create_table(connector, connector, source_target=source, destination_target=other)

    assert (result.existed, result.created) == (True, False)
    await resolve(connector.execute(result.sql))  # The statement itself is harmless, too.
    assert await tables.rows(backend, other) == [{"id": 7}]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dry_run_creates_nothing(tables: Tables, backend: str):
    connector = tables.connect(backend)
    source = await tables.make(backend, "id INT PRIMARY KEY, name VARCHAR(10)")
    target = tables.name(backend)
    tables_: dict[str, Any] = {"source_target": source, "destination_target": target}

    preview = await create_table(connector, connector, **tables_, dry_run=True)
    assert (preview.existed, preview.created) == (False, False)
    with pytest.raises(ConnectorError):
        await tables.rows(backend, target)

    created = await create_table(connector, connector, **tables_)
    assert created.created and created.sql == preview.sql
    assert await tables.rows(backend, target) == []


@pytest.mark.parametrize("source,destination", PAIRS)
async def test_options_and_new_names(tables: Tables, source: str, destination: str):
    tables.connect(destination)
    table = await tables.make(source, "id INT, name VARCHAR(10), price DECIMAL(6, 2)")
    await resolve(tables.connect(source).write_records(table, [{"id": 1, "name": "a", "price": Decimal("1.25")}]))
    copy = tables.name(destination)
    options: dict[str, Any] = {
        "source_target": table,
        "destination_target": copy,
        "cursor_field": "id",
        "schema_mapping": {"id": "order_id"},
        "state_path": f"{copy}.unused",
    }
    with pytest.raises(ValueError, match="no primary key"):
        await sync_changes(tables.connect(source), tables.connect(destination), **options, create_table=True)
    assert (await resolve(tables.connect(destination).discover_schema(copy))).fields == ()


@pytest.mark.parametrize("backend", BACKENDS)
async def test_sync_changes_creates_the_table_once(tables: Tables, backend: str, tmp_path: Any):
    connector = tables.connect(backend)
    table = await tables.make(backend, "id INT, name VARCHAR(10), price DECIMAL(6, 2)")
    copy = tables.name(backend)

    async def run() -> int:
        result = await sync_changes(
            connector,
            connector,
            source_target=table,
            destination_target=copy,
            cursor_field="id",
            state_path=str(tmp_path / "state.json"),
            schema_mapping={"id": "order_id"},
            destination_kwargs={"conflict_columns": ["order_id"]},
            create_table={"column_types": {"price": "DECIMAL(12, 4)"}},
        )
        return result.records_copied

    await resolve(connector.write_records(table, [{"id": 1, "name": "a", "price": Decimal("1.25")}]))
    assert await run() == 1
    await resolve(connector.write_records(table, [{"id": 2, "name": "b", "price": Decimal("2.25")}]))
    assert await run() == 2  # Records with the last value are read again.

    rows = sorted(await tables.rows(backend, copy), key=lambda row: row["order_id"])
    assert rows == [
        {"order_id": 1, "name": "a", "price": Decimal("1.25")},
        {"order_id": 2, "name": "b", "price": Decimal("2.25")},
    ]
    schema = await resolve(connector.discover_schema(copy))
    assert schema.primary_key == ("order_id",)
    assert (schema.fields[2].precision, schema.fields[2].scale) == (12, 4)
