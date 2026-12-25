"""Live incremental sync between the configured SQL databases, and from OpenSearch; see ``sql_backends.py``."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta
from typing import Any

import pytest
from sql_backends import ASYNC_BACKENDS, collect, connect, table_name

from multids import sync_changes

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

TIMESTAMP = {"postgres": "TIMESTAMP", "mysql": "DATETIME(6)", "mssql": "DATETIME2(6)"}
START = datetime(2026, 1, 1, 12, 0, 0, 123456)


@pytest.mark.parametrize("destination_backend", ASYNC_BACKENDS)
@pytest.mark.parametrize("source_backend", ASYNC_BACKENDS)
async def test_changes_between_databases(source_backend: str, destination_backend: str, tmp_path: Any):
    source, destination = connect(source_backend), connect(destination_backend)
    source_table, destination_table = table_name(), table_name()
    options: dict[str, Any] = {
        "source_target": source_table,
        "destination_target": destination_table,
        "cursor_field": "changed",
        "state_path": str(tmp_path / "state.json"),
        "batch_size": 7,
    }
    try:
        for connector, table, backend in (
            (source, source_table, source_backend),
            (destination, destination_table, destination_backend),
        ):
            kind = TIMESTAMP[backend.partition("-")[0]]
            await connector.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, name VARCHAR(50), changed {kind})")
        rows = [{"id": i, "name": f"n{i}", "changed": START + timedelta(microseconds=i)} for i in range(30)]
        await source.write_records(source_table, rows)
        assert (await sync_changes(source, destination, **options)).records_copied == 30

        later = START + timedelta(seconds=1)
        await source.execute(f"UPDATE {source_table} SET name = 'new', changed = :at WHERE id = 3", at=later)
        await source.write_records(source_table, [{"id": 99, "name": "added", "changed": later}])
        # The record with the last value is copied again.
        assert (await sync_changes(source, destination, **options)).records_copied == 3

        query = "SELECT id, name, changed FROM {} ORDER BY id"
        copied = await collect(destination.fetch_rows(query.format(destination_table)))
        assert copied == await collect(source.fetch_rows(query.format(source_table)))
        assert len(copied) == 31
    finally:
        await source.execute(f"DROP TABLE IF EXISTS {source_table}")
        await destination.execute(f"DROP TABLE IF EXISTS {destination_table}")
        await source.close()
        await destination.close()


async def test_changes_from_opensearch(tmp_path: Any):
    if not os.environ.get("OPENSEARCH_URL"):
        pytest.skip("OPENSEARCH_URL is not set")
    from multids.connectors.opensearch import OpenSearchConnector

    names = [f"it-{uuid.uuid4().hex}" for _ in range(2)]
    async with OpenSearchConnector(os.environ["OPENSEARCH_URL"]) as opensearch:

        async def sync() -> int:
            await opensearch._request("POST", f"/{names[0]}/_refresh")
            result = await sync_changes(
                opensearch,
                opensearch,
                source_target=names[0],
                destination_target=names[1],
                cursor_field="changed",
                state_path=str(tmp_path / "state.json"),
            )
            return result.records_copied

        try:
            documents = [{"id": i, "changed": f"2026-01-{i:02d}T00:00:00Z"} for i in range(1, 11)]
            await opensearch.upsert(names[0], documents)
            assert await sync() == 10
            await opensearch.upsert(names[0], [{"id": 4, "changed": "2026-02-01T00:00:00Z", "new": True}])
            assert await sync() == 2
            await opensearch._request("POST", f"/{names[1]}/_refresh")
            found = {hit["_id"]: hit["_source"] async for hit in opensearch.read(names[1])}
            assert len(found) == 10 and found["4"]["new"] is True
        finally:
            for name in names:
                await opensearch._request("DELETE", f"/{name}")
