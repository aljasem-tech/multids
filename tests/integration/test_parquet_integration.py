"""Parquet files between databases and object storage. Backends that are not configured are skipped."""

from __future__ import annotations

import datetime
import os
from decimal import Decimal
from typing import Any

import pytest
from sql_backends import ASYNC_BACKENDS, collect, connect, table_name

from multids import transfer
from multids.connectors.local import LocalConnector
from multids.parquet import ParquetSource, read_parquet, write_parquet

pytest.importorskip("pyarrow")
pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

RECORDS: list[dict[str, Any]] = [
    {
        "id": number,
        "name": f"ü {number}" if number % 3 else None,
        "price": Decimal(number) / 4,
        "day": datetime.date(2026, 1, 1) + datetime.timedelta(days=number % 300),
        "changed": datetime.datetime(2026, 1, 1, 12, 0, 0, 123000) + datetime.timedelta(minutes=number),
    }
    for number in range(3_000)
]


@pytest.mark.parametrize("backend", ASYNC_BACKENDS)
async def test_between_a_file_and_a_database(backend: str, tmp_path: Any):
    connector, local = connect(backend), LocalConnector(str(tmp_path))
    kind = "DATETIME2" if backend.startswith("mssql") else "TIMESTAMP" if backend.startswith("pos") else "DATETIME(6)"
    text = "NVARCHAR(50)" if backend.startswith("mssql") else "VARCHAR(50)"
    table = table_name()
    await connector.execute(
        f"CREATE TABLE {table} (id INT PRIMARY KEY, name {text}, price DECIMAL(20, 2), day DATE, changed {kind})"
    )
    try:
        await write_parquet(local, RECORDS, "in.parquet", batch_size=1_000)
        result = await transfer(
            ParquetSource(local), connector, source_target="in.parquet", destination_target=table, batch_size=700
        )
        assert result.records_copied == len(RECORDS)

        query = f"SELECT id, name, price, day, changed FROM {table} ORDER BY id"
        assert await write_parquet(local, connector.fetch_rows(query), "out.parquet") == len(RECORDS)
        assert await collect(read_parquet(local, "out.parquet")) == RECORDS
    finally:
        await connector.execute(f"DROP TABLE {table}")
        await connector.close()


@pytest.mark.parametrize("store", ["s3", "azure", "gcs"])
async def test_object_storage(store: str):
    connector: Any
    if store == "s3":
        if not os.environ.get("MULTIDS_S3_TEST_BUCKET"):
            pytest.skip("MULTIDS_S3_TEST_BUCKET is not set")
        from multids.connectors.s3 import S3Connector

        bucket = os.environ["MULTIDS_S3_TEST_BUCKET"]
        connector = S3Connector(
            os.environ.get("AWS_REGION", "us-east-1"), endpoint_url=os.environ.get("AWS_ENDPOINT_URL")
        )
    else:
        from test_object_stores_integration import _connector

        connector, bucket = _connector(store)
    key = f"{table_name()}.parquet"
    try:
        await write_parquet(connector, RECORDS, bucket, key, batch_size=1_000)
        assert await collect(read_parquet(connector, bucket, key)) == RECORDS
        await connector.delete_object(bucket, key)
    finally:
        await connector.close()
