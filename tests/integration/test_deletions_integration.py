"""Live deletions between the configured SQL databases, and with OpenSearch; see ``sql_backends.py``."""

from __future__ import annotations

import os
import uuid
from typing import Any

import pytest
from sql_backends import ASYNC_BACKENDS, BACKENDS, collect, connect, resolve, table_name

from multids import sync_deletions
from multids.deletions import DeletionLimitError

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

#: A key column for each kind of key. MySQL has no UUID type.
KEYS: dict[str, dict[str, str]] = {
    "number": dict.fromkeys(("postgres", "mysql", "mssql"), "BIGINT"),
    "text": {"postgres": "TEXT", "mysql": "VARCHAR(60)", "mssql": "NVARCHAR(60)"},
    "uuid": {"postgres": "UUID", "mysql": "CHAR(36)", "mssql": "UNIQUEIDENTIFIER"},
    "decimal": dict.fromkeys(("postgres", "mysql", "mssql"), "DECIMAL(12, 2)"),
}


def _key(kind: str, number: int) -> Any:
    if kind == "text":
        return f"Käse % '{number}'"
    return str(uuid.UUID(int=number * 7919)) if kind == "uuid" else number


@pytest.mark.parametrize("kind", KEYS)
@pytest.mark.parametrize("destination_backend", BACKENDS)
@pytest.mark.parametrize("source_backend", ASYNC_BACKENDS)
async def test_deletions_between_databases(source_backend: str, destination_backend: str, kind: str):
    source, destination = connect(source_backend), connect(destination_backend)
    source_table, destination_table = table_name(), table_name()
    try:
        for connector, table, backend in (
            (source, source_table, source_backend),
            (destination, destination_table, destination_backend),
        ):
            column = KEYS[kind][backend.partition("-")[0]]
            await resolve(connector.execute(f"CREATE TABLE {table} (code {column} PRIMARY KEY, area VARCHAR(20))"))
        rows = [{"code": _key(kind, i), "area": "x"} for i in range(700)]
        await source.write_records(source_table, [row for i, row in enumerate(rows) if i % 10])
        other = [{"code": _key(kind, i), "area": "50% 'y'"} for i in range(1000, 1003)]
        await resolve(destination.write_records(destination_table, rows + other))

        options: dict[str, Any] = {
            "source_target": source_table,
            "destination_target": destination_table,
            "destination_filter": "area = 'x' AND area NOT LIKE '50% 12:00%'",
            "batch_size": 30,
        }
        with pytest.raises(DeletionLimitError):
            await sync_deletions(source, destination, max_share=0.05, **options)
        assert len((await sync_deletions(source, destination, dry_run=True, **options)).missing) == 70
        result = await sync_deletions(source, destination, **options)
        assert (result.checked, result.deleted) == (700, 70)
        assert (await sync_deletions(source, destination, **options)).missing == ()

        left = await collect(destination.fetch_rows(f"SELECT area FROM {destination_table}"))
        assert sorted(row["area"] for row in left) == ["50% 'y'"] * 3 + ["x"] * 630
    finally:
        await source.execute(f"DROP TABLE IF EXISTS {source_table}")
        await resolve(destination.execute(f"DROP TABLE IF EXISTS {destination_table}"))
        await source.close()
        await resolve(destination.close())


@pytest.mark.parametrize("backend", BACKENDS)
async def test_composite_keys(backend: str):
    connector = connect(backend)
    tables = [table_name(), table_name()]
    try:
        for table in tables:
            await resolve(
                connector.execute(f"CREATE TABLE {table} (a INT, b VARCHAR(9), note VARCHAR(9), PRIMARY KEY (a, b))")
            )
        rows = [{"a": a, "b": b} for a in range(50) for b in ("x", "y")]
        await resolve(connector.write_records(tables[0], [row for row in rows if row["a"] != 7 or row["b"] != "y"]))
        await resolve(connector.write_records(tables[1], rows))
        result = await sync_deletions(connector, connector, source_target=tables[0], destination_target=tables[1])
        assert (result.missing, result.deleted) == (({"a": 7, "b": "y"},), 1)
        assert len(await collect(connector.fetch_rows(f"SELECT a FROM {tables[1]}"))) == 99
    finally:
        for table in tables:
            await resolve(connector.execute(f"DROP TABLE IF EXISTS {table}"))
        await resolve(connector.close())


@pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"])
async def test_opensearch(is_async: bool):
    if not os.environ.get("OPENSEARCH_URL"):
        pytest.skip("OPENSEARCH_URL is not set")
    from multids.connectors.opensearch import OpenSearchConnector
    from multids.connectors.sync.opensearch import SyncOpenSearchConnector

    names = [f"it-{uuid.uuid4().hex}" for _ in range(2)]
    search = (OpenSearchConnector if is_async else SyncOpenSearchConnector)(os.environ["OPENSEARCH_URL"])
    try:
        documents: list[dict[str, Any]] = [{"id": i, "kind": "x"} for i in range(1200)]
        await resolve(search.upsert(names[0], [doc for doc in documents if doc["id"] % 100]))
        await resolve(search.upsert(names[1], documents + [{"id": 9999, "kind": "y"}]))
        for name in names:
            await resolve(search._request("POST", f"/{name}/_refresh"))
        options: dict[str, Any] = {"source_target": names[0], "destination_target": names[1]}
        result = await sync_deletions(
            search, search, destination_filter={"term": {"kind.keyword": "x"}}, batch_size=5, **options
        )
        assert (result.checked, result.deleted) == (1200, 12)
        await resolve(search._request("POST", f"/{names[1]}/_refresh"))
        # A field instead of the document id.
        result = await sync_deletions(search, search, key_fields=["id"], **options)
        assert result.missing == ({"id": 9999},)
    finally:
        for name in names:
            await resolve(search._request("DELETE", f"/{name}"))
        await resolve(search.close())
