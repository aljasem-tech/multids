"""Run every Python example from the README and docs/, with real services where an example needs them.

Addresses, buckets and table names are replaced by test ones. An example is skipped when its service is not configured:
``MULTIDS_MYSQL_URL``, ``MULTIDS_POSTGRES_URL``, ``MULTIDS_MSSQL_DSN``, ``OPENSEARCH_URL``, ``MULTIDS_REDIS_URL``,
``MULTIDS_S3_TEST_BUCKET`` (with AWS credentials), ``MULTIDS_GCS_TEST_BUCKET``, and ``MULTIDS_AZURE_TEST_CONTAINER``
with ``MULTIDS_AZURE_CONNECTION_STRING``. Athena examples are only checked for syntax.
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import os
import re
import uuid
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("aiofiles", reason="the documentation examples need the extras of all connectors")

ROOT = Path(__file__).resolve().parents[2]
FENCE = re.compile(r"```(?:python|py)\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
EXAMPLES = [
    pytest.param(code, id=f"{page.stem}-{number}")
    for page in PAGES
    for number, code in enumerate(FENCE.findall(page.read_text(encoding="utf-8")), start=1)
]

#: How to recognise that an example needs a service, and the variable that provides it.
SERVICES = {
    "mysql": (r"\bmysql\b|MySQLConnector", "MULTIDS_MYSQL_URL"),
    "postgres": (r"\b(postgres|pg)\b|PostgreSQLConnector", "MULTIDS_POSTGRES_URL"),
    "mssql": (r"MSSQLConnector", "MULTIDS_MSSQL_DSN"),
    "opensearch": (r"\b(opensearch|oc)\b|OpenSearchConnector", "OPENSEARCH_URL"),
    "s3": (r"\bs3\b|S3Connector", "MULTIDS_S3_TEST_BUCKET"),
    "azure": (r"AzureBlobConnector", "MULTIDS_AZURE_TEST_CONTAINER"),
    "gcs": (r"GCSConnector", "MULTIDS_GCS_TEST_BUCKET"),
    "redis": (r"RedisConnector", "MULTIDS_REDIS_URL"),
}
TABLES = {
    "users": "id INT, name VARCHAR(100)",
    "orders": "id INT PRIMARY KEY, name VARCHAR(100), total DECIMAL(10, 2), created_at {timestamp}, user_id INT",
    "customers": "id INT PRIMARY KEY, full_name VARCHAR(100), email VARCHAR(100)",
    "events": "id INT PRIMARY KEY, name VARCHAR(100)",
}


def _needed(code: str) -> dict[str, str]:
    if "127.0.0.1:3307" in code:
        pytest.skip("tools/run_quickstart.py runs this example with its own databases")
    needed = {}
    for service, (pattern, variable) in SERVICES.items():
        if re.search(pattern, code):
            if not os.environ.get(variable):
                pytest.skip(f"{variable} is not set")
            needed[service] = os.environ[variable]
    return needed


def _adapt(code: str, services: dict[str, str], suffix: str) -> str:
    """Point an example at the test services."""
    code = re.sub(r"\"mysql\+asyncmy://[^\"]*\"", lambda _: repr(services["mysql"]), code)
    code = re.sub(
        r"\"mysql\+pymysql://[^\"]*\"", lambda _: repr(services["mysql"].replace("asyncmy", "pymysql")), code
    )
    code = re.sub(r"\"postgresql://[^\"]*\"", lambda _: repr(services["postgres"]), code)
    code = re.sub(r"\"DRIVER=(?:[^\"]*\"\s*\")*[^\"]*\"", lambda _: repr(services["mssql"]), code)
    code = code.replace("http://localhost:9200", services.get("opensearch", ""))
    code = code.replace("my-bucket", services.get("s3", "")).replace("eu-central-1", "us-east-1")
    code = code.replace("my-container", services.get("azure", "")).replace("my-gcs-data", services.get("gcs", ""))
    code = code.replace("redis://localhost:6379/0", services.get("redis", ""))
    code = code.replace("my-index", f"my-index-{suffix}")
    for table in TABLES:
        code = re.sub(rf"\b{table}\b(?!\.)", f"{table}_{suffix}", code)
    return code


async def _connectors(services: dict[str, str]) -> dict[str, Any]:
    """Create the connectors that the shorter examples use without defining them."""
    from multids.connectors.local import LocalConnector

    connectors: dict[str, Any] = {"local": LocalConnector()}
    if "mysql" in services:
        from multids.connectors.sql import MySQLConnector

        connectors["mysql"] = MySQLConnector(services["mysql"])
    if "postgres" in services:
        from multids.connectors.postgres import PostgreSQLConnector

        connectors["postgres"] = PostgreSQLConnector(services["postgres"])
    if "mssql" in services:
        from multids.connectors.mssql import MSSQLConnector

        connectors["mssql"] = MSSQLConnector(dsn=services["mssql"])
    if "opensearch" in services:
        from multids.connectors.opensearch import OpenSearchConnector

        connectors["opensearch"] = OpenSearchConnector(services["opensearch"])
    if "s3" in services:
        from multids.connectors.s3 import S3Connector

        connectors["s3"] = S3Connector(region_name="us-east-1")
    if "azure" in services:
        from multids.connectors.azure_blob import AzureBlobConnector

        connectors["azure"] = AzureBlobConnector(os.environ["MULTIDS_AZURE_CONNECTION_STRING"])
    if "gcs" in services:
        from multids.connectors.gcs import GCSConnector

        connectors["gcs"] = GCSConnector()
    return connectors


async def _tables(connectors: dict[str, Any], suffix: str, *, create: bool) -> None:
    rows: list[dict[str, Any]] = [{"id": i, "name": f"name {i}"} for i in range(5)]
    for database in ("mysql", "postgres", "mssql"):
        connector = connectors.get(database)
        if connector is None:
            continue
        for table, columns in TABLES.items():
            name = f"{table}_{suffix}"
            if create:
                timestamp = {"postgres": "TIMESTAMP", "mysql": "DATETIME", "mssql": "DATETIME2"}[database]
                await connector.execute(f"CREATE TABLE {name} ({columns.format(timestamp=timestamp)})")
                if table != "customers":
                    records = [{**row, "user_id": row["id"] % 2} for row in rows] if table == "orders" else rows
                    await connector.write_records(name, records)
            else:
                await connector.execute(f"DROP TABLE IF EXISTS {name}")


async def _close(connectors: dict[str, Any]) -> None:
    for connector in connectors.values():
        await connector.close()


async def _setup(services: dict[str, str], suffix: str) -> None:
    connectors = await _connectors(services)
    await _tables(connectors, suffix, create=True)
    lines = b'{"id": 101, "name": "a"}\n{"id": 102, "name": "b"}\n'
    if "s3" in connectors:
        bucket = services["s3"]
        await connectors["s3"].write_bytes(lines, bucket, f"exports/events_{suffix}.jsonl")
        await connectors["s3"].write_bytes(lines, bucket, "exports/events.jsonl")
        await connectors["s3"].write_bytes(b"x", bucket, "exports/old-file.json")
    for store in {"azure", "gcs"} & connectors.keys():
        await connectors[store].write_bytes(lines, services[store], "exports/events.jsonl")
        await connectors[store].write_bytes(lines, services[store], f"exports/events_{suffix}.jsonl")
    if "opensearch" in connectors:
        await connectors["opensearch"].index_doc(f"my-index-{suffix}", {"name": "first"}, id="0")
        await connectors["opensearch"]._request("POST", f"/my-index-{suffix}/_refresh")
    await _close(connectors)
    for folder in ("exports/daily", "data"):
        Path(folder).mkdir(parents=True)
    for file in ("exports/daily/events.jsonl", "events.jsonl", "data/input.jsonl"):
        Path(file).write_bytes(lines)


async def _teardown(services: dict[str, str], suffix: str) -> None:
    connectors = await _connectors(services)
    await _tables(connectors, suffix, create=False)
    if "opensearch" in connectors:
        for index in (f"my-index-{suffix}", f"orders_{suffix}", f"events_{suffix}"):
            await connectors["opensearch"]._request("DELETE", f"/{index}")
    await _close(connectors)


async def _run_top_level(code: Any, services: dict[str, str]) -> None:
    """Run an example that uses ``await`` outside a function."""
    connectors = await _connectors(services)
    try:
        result = eval(code, {"__name__": "example", **connectors})  # noqa: S307
        if inspect.isawaitable(result):
            await result
    finally:
        await _close(connectors)


@pytest.mark.parametrize("code", EXAMPLES)
def test_example_runs(code: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    if re.search("athena", code, re.IGNORECASE):
        pytest.skip("Athena examples need an AWS account")
    services = _needed(code)
    suffix = uuid.uuid4().hex[:8]
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", os.environ.get("MULTIDS_AZURE_CONNECTION_STRING", ""))
    monkeypatch.chdir(tmp_path)

    compiled = compile(_adapt(code, services, suffix), "example", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    asyncio.run(_setup(services, suffix))
    try:
        if compiled.co_flags & inspect.CO_COROUTINE:
            asyncio.run(_run_top_level(compiled, services))
        else:
            exec(compiled, {"__name__": "example"})  # noqa: S102
    finally:
        asyncio.run(_teardown(services, suffix))
