"""Helpers shared by the live SQL integration tests.

A backend is named ``<database>-<mode>``, for example ``postgres-async``. It runs when its connection variable is set
and is skipped otherwise: ``MULTIDS_POSTGRES_URL``, ``MULTIDS_MYSQL_URL`` and ``MULTIDS_MSSQL_DSN``.
"""

from __future__ import annotations

import inspect
import os
import uuid
from typing import Any

import pytest

try:
    import pyodbc

    # The ODBC driver manager would keep closed connections open, together with their user.
    pyodbc.pooling = False
except ImportError:
    pass

VARIABLES = {"postgres": "MULTIDS_POSTGRES_URL", "mysql": "MULTIDS_MYSQL_URL", "mssql": "MULTIDS_MSSQL_DSN"}
ASYNC_BACKENDS = ["postgres-async", "mysql-async", "mssql-async"]
SYNC_BACKENDS = ["postgres-sync", "mysql-sync", "mssql-sync"]
BACKENDS = [name for pair in zip(ASYNC_BACKENDS, SYNC_BACKENDS) for name in pair]


def connect(backend: str) -> Any:  # noqa: C901
    """Create the connector for ``backend``, or skip when it is not configured."""
    name = backend.partition("-")[0]
    address = os.environ.get(VARIABLES[name])
    if not address:
        pytest.skip(f"Set {VARIABLES[name]} to run {name} integration tests")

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


async def resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def collect(rows: Any) -> list[dict[str, Any]]:
    """Read every row from an async iterator, iterator, awaitable or list."""
    if hasattr(rows, "__aiter__"):
        return [row async for row in rows]
    return list(await resolve(rows))


def table_name() -> str:
    return f"multids_it_{uuid.uuid4().hex[:12]}"
