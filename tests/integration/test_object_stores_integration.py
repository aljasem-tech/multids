"""Live tests for Azure Blob Storage and Google Cloud Storage, async and sync, against the real services or emulators.

* Azure: ``MULTIDS_AZURE_TEST_CONTAINER``, and ``MULTIDS_AZURE_CONNECTION_STRING`` (Azurite) or
  ``MULTIDS_AZURE_ACCOUNT_URL`` with ``azure-identity`` (a real account)
* Google: ``MULTIDS_GCS_TEST_BUCKET``, and ``STORAGE_EMULATOR_HOST`` for an emulator

The container and the bucket must exist.
"""

from __future__ import annotations

import asyncio
import gzip
import importlib
import inspect
import os
import uuid
from decimal import Decimal
from typing import Any
from urllib.request import Request, urlopen

import pytest

from multids import transfer
from multids.connectors.azure_blob import AzureBlobConnector
from multids.connectors.gcs import GCSConnector
from multids.connectors.local import LocalConnector
from multids.connectors.sync.azure_blob import SyncAzureBlobConnector
from multids.connectors.sync.gcs import SyncGCSConnector
from multids.contracts import ObjectRef
from multids.errors import ConnectorOperationError
from multids.jsonlines import JsonLinesSource, read_json_lines, write_json_lines
from multids.workflows import copy_stream

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

KIB = 1024
PART = 256 * KIB
STORES = ["azure", "gcs"]
ACCOUNT_URL = "MULTIDS_AZURE_ACCOUNT_URL"
both = pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"])
stores = pytest.mark.parametrize("store", STORES)


def _connector(store: str, is_async: bool = True, **options: Any) -> tuple[Any, str]:
    options = {"part_size": PART, **options}
    if store == "azure":
        connection, account = os.environ.get("MULTIDS_AZURE_CONNECTION_STRING"), os.environ.get(ACCOUNT_URL)
        bucket = os.environ.get("MULTIDS_AZURE_TEST_CONTAINER")
        if not bucket or not (connection or account):
            pytest.skip("Azure Blob Storage is not configured")
        cls: Any = AzureBlobConnector if is_async else SyncAzureBlobConnector
        if connection:
            return cls(connection, **options), bucket
        identity: Any = importlib.import_module("azure.identity.aio" if is_async else "azure.identity")
        return cls(account_url=account, credential=identity.DefaultAzureCredential(), **options), bucket
    if not os.environ.get("MULTIDS_GCS_TEST_BUCKET"):
        pytest.skip("Google Cloud Storage is not configured")
    cls = GCSConnector if is_async else SyncGCSConnector
    return cls(**options), os.environ["MULTIDS_GCS_TEST_BUCKET"]


async def _get(value: Any) -> Any:
    if inspect.isasyncgen(value):
        return [item async for item in value]
    if inspect.isgenerator(value):
        return list(value)
    return await value if inspect.isawaitable(value) else value


def _stream(chunks: list[bytes], is_async: bool = True, error: Exception | None = None) -> Any:
    def produce():
        yield from chunks
        if error is not None:
            raise error

    async def produce_async():
        for chunk in produce():
            yield chunk

    return produce_async() if is_async else produce()


@stores
@both
async def test_content_of_every_size_survives(store: str, is_async: bool):
    connector, bucket = _connector(store, is_async)
    prefix = f"it-{uuid.uuid4()}"
    try:
        for size in (0, 1, PART - 1, PART, PART + 1, 2 * PART, 3 * PART + 12_345):
            data = os.urandom(size)
            key = f"{prefix}/{size}"
            chunks = [data[i : i + 100_003] for i in range(0, size, 100_003)]
            await _get(connector.write_stream(_stream(chunks, is_async), bucket, key))
            assert await _get(connector.read_bytes(bucket, key)) == data
            chunk_sizes = [len(chunk) for chunk in await _get(connector.read_stream(bucket, key))]
            assert sum(chunk_sizes) == size and all(length <= PART for length in chunk_sizes)
            # Replace it with a shorter object.
            await _get(connector.write_bytes(b"new", bucket, key))
            assert await _get(connector.read_bytes(bucket, key)) == b"new"
    finally:
        await _get(connector.delete_objects(bucket, await _get(connector.list_keys(bucket, prefix))))
        await _get(connector.close())


@stores
@both
async def test_names_json_and_listing(store: str, is_async: bool):
    connector, bucket = _connector(store, is_async)
    prefix = f"it-{uuid.uuid4()}"
    special = f"{prefix}/ünï & <code> + 100% #1?.json"
    try:
        value = {"message": "héllo 世界", "n": [1, 2.5, None]}
        await _get(connector.write_json(value, bucket, special))
        assert await _get(connector.read_json(bucket, special)) == value

        keys = [f"{prefix}/many/{i:02d}" for i in range(7)]
        for key in keys:
            await _get(connector.write_object(ObjectRef(key, bucket), key.encode()))
        assert await _get(connector.list_keys(bucket, f"{prefix}/many/", page_size=3)) == keys
        assert sorted(await _get(connector.list_keys(bucket, prefix))) == sorted([special, *keys])
        objects = await _get(connector.list_objects(bucket, f"{prefix}/many/"))
        assert {item["Size"] for item in objects} == {len(keys[0])}
        assert all(item["LastModified"] and item["ETag"] for item in objects)

        page = await _get(connector.list_object_page(ObjectRef(f"{prefix}/many/", bucket), page_size=3))
        assert [item.key for item in page.items] == keys[:3] and page.next_cursor
        assert bucket in await _get(connector.list_buckets())
        assert await _get(connector.ping()) is True
    finally:
        result = await _get(connector.delete_objects(bucket, await _get(connector.list_keys(bucket, prefix))))
        assert (result.items_written, result.failed_items) == (8, ())
        assert await _get(connector.list_keys(bucket, prefix)) == []
        await _get(connector.close())


@stores
@both
async def test_missing_objects_and_buckets(store: str, is_async: bool):
    connector, bucket = _connector(store, is_async)
    no_bucket = f"multids-{uuid.uuid4()}"
    try:
        with pytest.raises(ConnectorOperationError):
            await _get(connector.read_bytes(bucket, "it-missing"))
        await _get(connector.delete_object(bucket, "it-missing"))
        assert (await _get(connector.delete_objects(bucket, ["it-missing-1", "it-missing-2"]))).items_written == 2
        with pytest.raises(ConnectorOperationError):
            await _get(connector.write_bytes(b"x", no_bucket, "key"))
        with pytest.raises(ConnectorOperationError):
            await _get(connector.write_stream(_stream([b"x" * PART] * 3, is_async), no_bucket, "key"))
    finally:
        await _get(connector.close())


@stores
@both
async def test_a_failed_upload_keeps_the_old_object(store: str, is_async: bool):
    connector, bucket = _connector(store, is_async)
    key = f"it-{uuid.uuid4()}"
    try:
        await _get(connector.write_bytes(b"old", bucket, key))
        for chunks in ([b"x"], [b"x" * PART] * 4):
            with pytest.raises(KeyError, match="source failed"):
                stream = _stream(chunks, is_async, KeyError("source failed"))
                await _get(connector.write_stream(stream, bucket, key))
            assert await _get(connector.read_bytes(bucket, key)) == b"old"
        await _get(connector.write_stream(_stream([b"y" * PART] * 2, is_async), bucket, key))
        assert await _get(connector.read_bytes(bucket, key)) == b"y" * PART * 2
    finally:
        await _get(connector.delete_object(bucket, key))
        await _get(connector.close())


@stores
async def test_a_cancelled_upload_stops_and_keeps_the_old_object(store: str):
    connector, bucket = _connector(store)
    key = f"it-{uuid.uuid4()}"
    waiting = asyncio.Event()

    async def stuck():
        for _ in range(3):
            yield b"x" * PART
        waiting.set()
        await asyncio.sleep(3600)

    try:
        await connector.write_bytes(b"old", bucket, key)
        task = asyncio.create_task(connector.write_stream(stuck(), bucket, key))
        await asyncio.wait_for(waiting.wait(), 20)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
        assert await connector.read_bytes(bucket, key) == b"old"
    finally:
        await connector.delete_object(bucket, key)
        await connector.close()


@stores
@both
async def test_an_object_replaced_while_reading_is_not_mixed(store: str, is_async: bool):
    connector, bucket = _connector(store, is_async)
    key = f"it-{uuid.uuid4()}"
    try:
        await _get(connector.write_bytes(b"a" * PART * 3, bucket, key))
        content = b""
        stream = connector.read_stream(bucket, key)
        with pytest.raises(ConnectorOperationError):
            content += await anext(stream) if is_async else next(stream)
            await _get(connector.write_bytes(b"b" * PART * 3, bucket, key))
            while True:
                content += await anext(stream) if is_async else next(stream)
        assert set(content) == {ord("a")}
    finally:
        await _get(connector.delete_object(bucket, key))
        await _get(connector.close())


@stores
async def test_many_copies_inside_one_store_at_the_same_time(store: str):
    connector, bucket = _connector(store)
    prefix = f"it-{uuid.uuid4()}"
    data = os.urandom(PART * 3 + 5)
    try:
        await connector.write_bytes(data, bucket, f"{prefix}/source")
        copies = [
            copy_stream(
                connector,
                connector,
                source_args=(bucket, f"{prefix}/source"),
                destination_args=(bucket, f"{prefix}/copy-{i}"),
            )
            for i in range(40)
        ]
        await asyncio.wait_for(asyncio.gather(*copies), 60)
        for i in (0, 17, 39):
            assert await connector.read_bytes(bucket, f"{prefix}/copy-{i}") == data
    finally:
        await connector.delete_objects(bucket, connector.list_keys(bucket, prefix))
        await connector.close()


@stores
async def test_presigned_urls(store: str):
    if store == "gcs":
        pytest.skip("signed Google URLs need a service account; covered by a unit test")
    if not os.environ.get("MULTIDS_AZURE_CONNECTION_STRING") and os.environ.get(ACCOUNT_URL):
        pytest.skip("Azure presigned URLs need an account key, which the sign-in does not have")
    connector, bucket = _connector(store)
    key = f"it-{uuid.uuid4()} ü.txt"
    try:
        upload = await connector.generate_presigned_url(bucket, key, method="PUT")
        request = Request(upload, data=b"direct", method="PUT", headers={"x-ms-blob-type": "BlockBlob"})
        with urlopen(request) as response:  # noqa: S310
            assert response.status == 201
        with urlopen(await connector.generate_presigned_url(bucket, key)) as response:  # noqa: S310
            assert response.read() == b"direct"
    finally:
        await connector.delete_object(bucket, key)
        await connector.close()


async def test_gzip_objects_are_returned_as_stored():
    connector, bucket = _connector("gcs")
    key = f"it-{uuid.uuid4()}.gz"
    data = gzip.compress(os.urandom(PART * 2))
    try:
        blob = connector._gcs.client().bucket(bucket).blob(key)
        blob.content_encoding = "gzip"
        blob.upload_from_string(data)
        assert await connector.read_bytes(bucket, key) == data
    finally:
        await connector.delete_object(bucket, key)
        await connector.close()


@stores
async def test_json_lines_and_transfer(store: str, tmp_path: Any):
    connector, bucket = _connector(store)
    prefix = f"it-{uuid.uuid4()}"
    records = [{"id": i, "name": f"näme {i}", "price": Decimal("1.10")} for i in range(12_000)]
    try:
        assert await write_json_lines(connector, records, bucket, f"{prefix}/all.jsonl") == 12_000
        loaded = [record async for record in read_json_lines(connector, bucket, f"{prefix}/all.jsonl")]
        assert loaded == [{**record, "price": "1.10"} for record in records]

        # From this store to a file, and from the file back into one object per record.
        local = LocalConnector(str(tmp_path))
        await copy_stream(
            connector, local, source_args=(bucket, f"{prefix}/all.jsonl"), destination_args=("all.jsonl",)
        )
        (tmp_path / "few.jsonl").write_bytes(b"".join((tmp_path / "all.jsonl").read_bytes().splitlines(True)[:25]))
        result = await transfer(
            JsonLinesSource(local),
            connector,
            source_target="few.jsonl",
            destination_target=f"{prefix}/records",
            destination_kwargs={"bucket": bucket},
            batch_size=10,
            write_mode="upsert",
        )
        assert result.records_copied == 25
        assert len([key async for key in connector.list_keys(bucket, f"{prefix}/records/")]) == 25
        assert await connector.read_json(bucket, f"{prefix}/records/24") == loaded[24]
    finally:
        await connector.delete_objects(bucket, connector.list_keys(bucket, prefix))
        await connector.close()
