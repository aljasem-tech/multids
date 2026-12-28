"""Opt-in integration coverage for a real MySQL-compatible service.

Set ``MULTIDS_MYSQL_URL`` to an async SQLAlchemy URL, for example
``mysql+asyncmy://user:pass@host:3306/dbname``. The test creates and drops its
own uniquely-named table.

Scenarios: authentication, Unicode, pagination, large streams, cleanup and
failure recovery.
"""

from __future__ import annotations

import asyncio
import gc
import os
import uuid
from typing import Any

import pytest

from multids.connectors.sql import MySQLConnector
from multids.connectors.sync.sql import SyncMySQLConnector
from multids.errors import ConnectorError

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


def _url() -> str | None:
    return os.environ.get("MULTIDS_MYSQL_URL")


def _connector() -> MySQLConnector | None:
    url = _url()
    if not url:
        return None
    return MySQLConnector(url, timeout=60.0)


async def test_mysql_auth_ping_and_unicode():
    connector = _connector()
    if connector is None:
        pytest.skip("Set MULTIDS_MYSQL_URL to run real MySQL integration tests")

    table = f"multids_it_{uuid.uuid4().hex[:12]}"
    try:
        assert await connector.ping() is True
        await connector.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, name VARCHAR(255))")
        await connector.execute(f"INSERT INTO {table} (id, name) VALUES (1, :name)", name="héllo 世界")
        rows = [row async for row in connector.fetch_rows(f"SELECT id, name FROM {table}")]
        assert rows == [{"id": 1, "name": "héllo 世界"}]
    finally:
        try:
            await connector.execute(f"DROP TABLE IF EXISTS {table}")
        except Exception:
            pass
        await connector.close()


async def test_mysql_pagination_and_large_stream():
    connector = _connector()
    if connector is None:
        pytest.skip("MULTIDS_MYSQL_URL not set")

    table = f"multids_it_{uuid.uuid4().hex[:12]}"
    total = 500
    try:
        await connector.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, grp INT)")
        await connector.write_records(
            f"{table}",
            ({"id": i, "grp": i % 10} for i in range(total)),
            batch_size=100,
        )

        # Pagination via LIMIT/OFFSET.
        page1 = [r async for r in connector.fetch_rows(f"SELECT id FROM {table} ORDER BY id LIMIT 10 OFFSET 0")]
        page2 = [r async for r in connector.fetch_rows(f"SELECT id FROM {table} ORDER BY id LIMIT 10 OFFSET 10")]
        assert [r["id"] for r in page1] == list(range(10))
        assert [r["id"] for r in page2] == list(range(10, 20))

        # Large streamed read returns every row exactly once.
        streamed = [r async for r in connector.fetch_rows(f"SELECT id FROM {table} ORDER BY id")]
        assert len(streamed) == total
        assert [r["id"] for r in streamed] == list(range(total))
    finally:
        try:
            await connector.execute(f"DROP TABLE IF EXISTS {table}")
        except Exception:
            pass
        await connector.close()


async def test_mysql_failure_recovery_raises_typed_error():
    connector = _connector()
    if connector is None:
        pytest.skip("MULTIDS_MYSQL_URL not set")

    table = f"multids_it_{uuid.uuid4().hex[:12]}"
    try:
        await connector.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY)")
        with pytest.raises(ConnectorError):
            await connector.execute(f"INSERT INTO {table} (missing_col) VALUES (1)")
        # Connection is still usable after a rejected statement.
        assert await connector.ping() is True
    finally:
        try:
            await connector.execute(f"DROP TABLE IF EXISTS {table}")
        except Exception:
            pass
        await connector.close()


async def test_mysql_colons_inside_strings():
    connector = _connector()
    if connector is None:
        pytest.skip("MULTIDS_MYSQL_URL not set")

    query = """SELECT 'x :name' AS a, '50%:00' AS b, 'it\\'s :c' AS c, "q :d" AS d, 1 AS `e :e`, :name AS f -- :g"""
    expected = [{"a": "x :name", "b": "50%:00", "c": "it's :c", "d": "q :d", "e :e": 1, "f": "v:w"}]
    try:
        assert [row async for row in connector.fetch_rows(query, name="v:w")] == expected
        assert await connector.execute("DO ':a'") is not None
    finally:
        await connector.close()
    sync = SyncMySQLConnector(str(_url()).replace("asyncmy", "pymysql").replace("aiomysql", "pymysql"))
    try:
        assert list(sync.fetch_rows(query, name="v:w")) == expected
    finally:
        sync.close()


async def test_a_stream_that_is_closed_early_returns_its_connection():
    connector = _connector()
    if connector is None:
        pytest.skip("Set MULTIDS_MYSQL_URL to run real MySQL integration tests")

    numbers = "WITH RECURSIVE n AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM n WHERE id < 900) "
    problems: list[str] = []
    asyncio.get_running_loop().set_exception_handler(lambda _, context: problems.append(context["message"]))
    try:
        for stream in (connector.read, connector.fetch_rows):
            rows: Any = stream(numbers + "SELECT a.id, REPEAT('x', 200) AS t FROM n a JOIN n b ON b.id <= 100")
            assert len((await anext(rows))["t"]) == 200
            await rows.aclose()
            assert connector._get_engine().pool.checkedout() == 0
            assert [row async for row in connector.read("SELECT 1 AS ok")] == [{"ok": 1}]
        gc.collect()
        await asyncio.sleep(0)
        assert problems == []
    finally:
        await connector.close()
