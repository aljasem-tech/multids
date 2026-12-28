"""Live comparisons of the configured SQL databases, and with OpenSearch; see ``sql_backends.py``."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from sql_backends import ASYNC_BACKENDS, BACKENDS, resolve
from test_create_table_integration import COMMON, PAIRS, SOURCES, Tables, tables  # noqa: F401

from multids import compare, transfer

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


async def _copy(tables: Tables, source: str, destination: str) -> dict[str, Any]:  # noqa: F811
    """Copy a table with every type, and return the arguments for ``compare``."""
    tables.connect(destination)
    columns, special = SOURCES[source.partition("-")[0]]
    table = await tables.make(source, columns)
    full = {**COMMON, **special}
    empty = {name: None for name in full} | {"flag": False}
    # The keys differ only in their case and an accent.
    records = [{"code": "a", **full}, {"code": "A", **empty}, {"code": "á", **full, "short": "", "raw": b""}]
    await resolve(tables.connect(source).write_records(table, records))
    options: dict[str, Any] = {"source_target": table, "destination_target": tables.name(destination)}
    await transfer(tables.connect(source), tables.connect(destination), **options, create_table=True)
    return options


@pytest.mark.parametrize("source,destination", PAIRS)
async def test_every_type(tables: Tables, source: str, destination: str):  # noqa: F811
    options = await _copy(tables, source, destination)
    connectors = tables.connect(source), tables.connect(destination)
    result = await compare(*connectors, **options)
    assert result.equal, [difference.values for difference in result.differences]
    assert (result.source_records, result.destination_records, result.not_compared) == (3, 3, ())
    assert set(result.compared) == {"code", *COMMON, *SOURCES[source.partition("-")[0]][1]}

    # Change every value of one record, one after the other. Each change must be found.
    copy, quote = options["destination_target"], connectors[1]._quote_identifier
    for name in result.compared:
        if name in ("code", "flag"):
            continue
        await resolve(connectors[1].execute(f"UPDATE {copy} SET {quote(name)} = NULL WHERE code = 'a'"))
        changed = await compare(*connectors, **options)
        assert (changed.different, changed.missing, changed.extra) == (1, 0, 0), name
        assert changed.differences[0].key == {"code": "a"}
        assert name in changed.fields, name


@pytest.mark.parametrize("destination", BACKENDS)
@pytest.mark.parametrize("source", ASYNC_BACKENDS)
async def test_each_kind_of_difference(tables: Tables, source: str, destination: str):  # noqa: F811
    tables.connect(destination)
    columns = "id INT PRIMARY KEY, name VARCHAR(20), price DECIMAL(10, 2), at {time}"
    kinds = {"postgres": "TIMESTAMP", "mysql": "DATETIME(6)", "mssql": "DATETIME2(6)"}
    options: dict[str, Any] = {}
    start = datetime(2024, 3, 30, 23, 30, 0, 123456)
    rows = [
        {"id": i, "name": f"ü {i}", "price": Decimal(i) / 100, "at": start + timedelta(minutes=i)} for i in range(500)
    ]
    for side, backend in (("source_target", source), ("destination_target", destination)):
        options[side] = await tables.make(backend, columns.format(time=kinds[backend.partition("-")[0]]))
        await resolve(tables.connect(backend).write_records(options[side], rows))
    connectors = tables.connect(source), tables.connect(destination)
    assert (await compare(*connectors, **options)).equal

    copy = options["destination_target"]
    hours = {
        "postgres": "at = at + INTERVAL '2 hours'",
        "mysql": "at = at + INTERVAL 2 HOUR",
        "mssql": "at = DATEADD(hour, 2, at)",
    }[destination.partition("-")[0]]
    for change in (
        f"DELETE FROM {copy} WHERE id < 3",
        f"INSERT INTO {copy} (id, name) VALUES (900, 'x')",
        f"UPDATE {copy} SET name = 'Ü 10' WHERE id = 10",
        f"UPDATE {copy} SET price = price + 0.01 WHERE id IN (10, 11)",
        f"UPDATE {copy} SET {hours} WHERE id >= 400",
    ):
        await resolve(connectors[1].execute(change))
    result = await compare(*connectors, **options)
    assert (result.missing, result.extra, result.different, result.duplicates) == (3, 1, 102, 0)
    assert sorted(key["id"] for key in result.missing_keys) == [0, 1, 2]
    assert result.extra_keys == ({"id": 900},)
    assert result.fields == {"at": 100, "price": 2, "name": 1}
    assert (await compare(*connectors, **options, number_tolerance=0.02)).fields == {"at": 100, "name": 1}
    assert (await compare(*connectors, **options, time_tolerance=timedelta(hours=2))).fields == {"price": 2, "name": 1}
    part: dict[str, Any] = {"source_target": f"SELECT * FROM {options['source_target']} WHERE id BETWEEN :low AND 399"}
    filtered = await compare(
        *connectors,
        **{**options, **part},
        source_kwargs={"low": 12},
        destination_filter="id BETWEEN 12 AND 399 AND name <> 'a :b'",
    )
    assert filtered.equal and filtered.source_records == 388


@pytest.mark.parametrize("backend", BACKENDS)
async def test_values_that_the_destination_rounds(tables: Tables, backend: str):  # noqa: F811
    name = backend.partition("-")[0]
    kinds = {
        "postgres": ("TIMESTAMP(6)", "TIMESTAMP(0)"),
        "mysql": ("DATETIME(6)", "DATETIME"),
        "mssql": ("DATETIME2(6)", "DATETIME"),
    }
    connector = tables.connect(backend)
    options: dict[str, Any] = {}
    for side, kind, number in zip(("source_target", "destination_target"), kinds[name], ("(20, 6)", "(20, 2)")):
        options[side] = await tables.make(backend, f"id INT PRIMARY KEY, at {kind}, price DECIMAL{number}")
    row = {"id": 1, "at": datetime(2024, 1, 2, 3, 4, 5, 120_001), "price": Decimal("1.234567")}
    await resolve(connector.write_records(options["source_target"], [row]))
    copy = f"INSERT INTO {options['destination_target']} SELECT * FROM {options['source_target']}"
    await resolve(connector.execute(copy))

    assert (await compare(connector, connector, **options)).fields == {"at": 1, "price": 1}
    tolerances: dict[str, Any] = {"time_tolerance": timedelta(seconds=1), "number_tolerance": Decimal("0.005")}
    assert (await compare(connector, connector, **options, **tolerances)).equal


@pytest.mark.parametrize("backend", BACKENDS)
async def test_opensearch(tables: Tables, backend: str):  # noqa: F811
    address = os.environ.get("OPENSEARCH_URL")
    if not address:
        pytest.skip("OPENSEARCH_URL is not set")
    from multids.connectors.opensearch import OpenSearchConnector

    database, search, index = tables.connect(backend), OpenSearchConnector(address), f"multids-{uuid.uuid4().hex[:8]}"
    columns, special = SOURCES[backend.partition("-")[0]]
    table = await tables.make(backend, columns)
    # Too long for one term, and too large for the numbers of OpenSearch.
    skipped = {"txt", "medium", "raw", "ubig"}
    if backend == "postgres-sync":
        skipped.add("doc")  # psycopg2 returns an object, and OpenSearch rejects its list with a number and a text.
    full = {name: value for name, value in {**COMMON, **special}.items() if name not in skipped}
    await resolve(database.write_records(table, [{"code": code, **full} for code in "aAá"]))
    names = ", ".join(map(database._quote_identifier, ["code", *full]))
    options: dict[str, Any] = {"source_target": f"SELECT {names} FROM {table}", "destination_target": index}
    try:
        await transfer(
            database, search, **options, write_mode="upsert", destination_kwargs={"conflict_columns": ["code"]}
        )
        await search._request("POST", f"/{index}/_refresh")
        result = await compare(database, search, **options, id_fields=["code"])
        assert set(result.fields) <= {"price", "cash"}, [d.values for d in result.differences]
        assert (result.missing, result.extra) == (0, 0)
        assert (await compare(database, search, **options, key_fields=["code"], fields=["short", "ts", "d"])).equal

        await search.delete(index, "A")
        await search.upsert(index, [{"_id": "x", "code": "x"}])
        await search._request("POST", f"/{index}/_refresh")
        result = await compare(database, search, **options, id_fields=["code"], fields=["short"])
        assert (result.missing_keys, result.extra_keys) == (({"_id": "A"},), ({"_id": "x"},))
    finally:
        await search._request("DELETE", f"/{index}")
        await search.close()
