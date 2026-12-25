"""Connection pools against live databases. See ``sql_backends`` for the configuration."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from typing import Any

import pytest
from sql_backends import BACKENDS, SYNC_BACKENDS, collect, connect, resolve, table_name

pytestmark = pytest.mark.real_integration

ID = {"postgres": "pg_backend_pid()", "mysql": "CONNECTION_ID()", "mssql": "@@SPID"}


async def rows(connector: Any, sql: str) -> list[dict[str, Any]]:
    return await collect(connector.fetch_rows(sql))


async def execute(connector: Any, sql: str) -> None:
    await resolve(connector.execute(sql))


@pytest.mark.parametrize("backend", SYNC_BACKENDS)
def test_threads_can_share_a_sync_connector(backend):
    connector = connect(backend)
    table = table_name()
    connector.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, name VARCHAR(20))")
    try:

        def work(number: int) -> int:
            records = [{"id": number * 100 + index, "name": f"n{number}"} for index in range(20)]
            connector.bulk_write(table, records)
            found = list(
                connector.fetch_rows(
                    f"SELECT name FROM {table} WHERE id >= {number * 100} AND id < {number * 100 + 100}"
                )
            )
            assert {row["name"] for row in found} == {f"n{number}"}
            return len(found)

        with ThreadPoolExecutor(16) as executor:
            assert sum(executor.map(work, range(60))) == 1200
        stats = connector.pool_stats
        assert stats.active == 0
        assert 1 <= stats.idle <= stats.max_size
    finally:
        connector.execute(f"DROP TABLE {table}")
        connector.close()


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.asyncio
async def test_a_connection_closed_by_the_server_is_replaced(backend):
    victim, killer = connect(backend), connect(backend)
    name = backend.partition("-")[0]
    try:
        session = (await rows(victim, f"SELECT {ID[name]} AS id"))[0]["id"]
        if name == "postgres":
            await rows(killer, f"SELECT pg_terminate_backend({session}) AS done")
        elif name == "mysql":
            await execute(killer, f"KILL {session}")
        else:
            import pyodbc

            # KILL does not work inside a transaction.
            with closing(pyodbc.connect(os.environ["MULTIDS_MSSQL_DSN"], autocommit=True)) as connection:
                connection.execute(f"SET IMPLICIT_TRANSACTIONS OFF; WHILE @@TRANCOUNT > 0 ROLLBACK; KILL {session}")
        await asyncio.sleep(0.3)
        assert (await rows(victim, "SELECT 1 AS one"))[0]["one"] == 1
        assert await resolve(victim.ping())
    finally:
        await resolve(victim.close())
        await resolve(killer.close())


@pytest.mark.parametrize("backend", SYNC_BACKENDS)
def test_an_unfinished_iterator_gives_its_connection_back(backend):
    connector = connect(backend)
    methods = [getattr(connector, name, None) for name in ("stream_records", "fetch_iter", "fetch_rows")]
    stream = next(method for method in methods if method)
    try:
        for _ in range(30):
            iterator = stream("SELECT 1 AS one UNION ALL SELECT 2")
            next(iterator)
            iterator.close()
        assert connector.pool_stats.active == 0
    finally:
        connector.close()
