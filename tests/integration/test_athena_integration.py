"""Live tests for Amazon Athena, async and sync. ``docs/cloud-tests.md`` describes the setup.

* ``MULTIDS_ATHENA_DATABASE``: a database in which tables can be created
* ``MULTIDS_ATHENA_OUTPUT_LOCATION``: ``s3://bucket/prefix/`` for the results and the test tables
* ``MULTIDS_ATHENA_WORKGROUP``: optional
* ``AWS_REGION`` and AWS credentials
"""

from __future__ import annotations

import inspect
import os
import uuid
from typing import Any

import pytest

from multids.connectors.athena import AthenaConnector
from multids.connectors.sync.athena import SyncAthenaConnector
from multids.errors import ConnectorError

pytestmark = [
    pytest.mark.real_integration,
    pytest.mark.asyncio,
    pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"]),
]


def _connector(is_async: bool) -> Any:
    database, output = os.environ.get("MULTIDS_ATHENA_DATABASE"), os.environ.get("MULTIDS_ATHENA_OUTPUT_LOCATION")
    if not database or not output:
        pytest.skip("MULTIDS_ATHENA_DATABASE and MULTIDS_ATHENA_OUTPUT_LOCATION are not set")
    cls: Any = AthenaConnector if is_async else SyncAthenaConnector
    return cls(
        os.environ.get("AWS_REGION"),
        os.environ.get("MULTIDS_ATHENA_WORKGROUP") or None,
        database=database,
        output_location=output,
    )


async def _get(value: Any) -> Any:
    if inspect.isasyncgen(value):
        return [item async for item in value]
    if inspect.isgenerator(value):
        return list(value)
    return await value if inspect.isawaitable(value) else value


async def _run(connector: Any, statement: str) -> None:
    result = await _get(connector.wait_query(await _get(connector.start_query(statement))))
    status = result["QueryExecution"]["Status"]
    assert status["State"] == "SUCCEEDED", status


async def test_a_table(is_async: bool):
    connector = _connector(is_async)
    table = f"multids_it_{uuid.uuid4().hex[:12]}"
    location = f"{os.environ['MULTIDS_ATHENA_OUTPUT_LOCATION'].rstrip('/')}/{table}/"
    try:
        assert await _get(connector.ping()) is True
        await _run(
            connector,
            f"CREATE TABLE {table} WITH (format = 'PARQUET', external_location = '{location}') AS "
            "SELECT * FROM (VALUES (1, 'héllo 世界', DECIMAL '1.50', true), (2, NULL, NULL, NULL)) "
            "AS t (id, name, price, ok)",
        )
        rows = await _get(connector.read(f"SELECT * FROM {table} ORDER BY id"))
        # Athena returns every value as text.
        assert rows == [
            {"id": "1", "name": "héllo 世界", "price": "1.50", "ok": "true"},
            {"id": "2", "name": None, "price": None, "ok": None},
        ]
        assert table in [next(iter(row.values())) for row in await _get(connector.query_stream("SHOW TABLES"))]
    finally:
        try:
            await _run(connector, f"DROP TABLE IF EXISTS {table}")
        finally:
            await _get(connector.close())


async def test_results_of_several_pages(is_async: bool):
    connector = _connector(is_async)
    try:
        # A page has up to 1,000 rows.
        query = "SELECT n, 'n' AS name FROM UNNEST(sequence(1, 2500)) AS t (n) ORDER BY n"
        rows = await _get(connector.query_stream(query))
        assert rows == [{"n": str(i), "name": "n"} for i in range(1, 2501)]
        # Rows that look like the header are data.
        rows = await _get(connector.query_stream("SELECT 'n' AS n FROM UNNEST(sequence(1, 2500))"))
        assert rows == [{"n": "n"}] * 2500
        assert await _get(connector.query_stream("SELECT 1 AS n WHERE false")) == []
    finally:
        await _get(connector.close())


async def test_a_failed_query(is_async: bool):
    connector = _connector(is_async)
    try:
        with pytest.raises(ConnectorError):
            await _get(connector.query_stream("SELECT * FROM multids_no_such_table"))
        with pytest.raises(ConnectorError):
            await _get(connector.query_stream("this is not SQL"))
    finally:
        await _get(connector.close())
