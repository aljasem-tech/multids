"""Uploads that are interrupted and continued. Stores that are not configured are skipped."""

from __future__ import annotations

import os
import random
import uuid
from typing import Any

import pytest
from test_object_stores_integration import _connector, _get, _stream

from multids.connectors.s3 import S3Connector
from multids.connectors.sync.s3 import SyncS3Connector

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

MIB = 1024 * 1024
CASES = [("s3", True), ("s3", False), ("azure", True), ("azure", False), ("gcs", True), ("gcs", False)]
cases = pytest.mark.parametrize("store,is_async", CASES, ids=[f"{s}-{'async' if a else 'sync'}" for s, a in CASES])
DATA = random.Random(1).randbytes(27 * MIB + 12_345)


def connect(store: str, is_async: bool) -> tuple[Any, str]:
    if store != "s3":
        return _connector(store, is_async, part_size=5 * MIB)
    if not os.environ.get("MULTIDS_S3_TEST_BUCKET"):
        pytest.skip("MULTIDS_S3_TEST_BUCKET is not set")
    options: dict[str, Any] = {"part_size": 5 * MIB, "endpoint_url": os.environ.get("AWS_ENDPOINT_URL")}
    cls: Any = S3Connector if is_async else SyncS3Connector
    return cls(os.environ.get("AWS_REGION", "us-east-1"), **options), os.environ["MULTIDS_S3_TEST_BUCKET"]


def chunks(data: bytes, size: int = MIB) -> list[bytes]:
    return [data[start : start + size] for start in range(0, len(data), size)]


def count_parts(connector: Any) -> list[str]:
    """Record the name of each request that sends a part."""
    sent: list[str] = []
    name = "_upload_part_from_bytes" if isinstance(connector, S3Connector) else "_call"
    original = getattr(connector, name)

    def record(*args: Any, **kwargs: Any) -> Any:
        if name != "_call" or args[0] in ("put_block", "upload_part"):
            sent.append(str(args[0]))
        return original(*args, **kwargs)

    setattr(connector, name, record)
    return sent


@cases
@pytest.mark.parametrize("stop", [0, 3, 13, 27])
async def test_an_interrupted_upload_continues(store: str, is_async: bool, stop: int, tmp_path: Any):
    connector, bucket = connect(store, is_async)
    key, path = f"it-{uuid.uuid4()}", tmp_path / "checkpoint"
    try:
        stream = _stream(chunks(DATA)[:stop], is_async, RuntimeError("the source stopped"))
        with pytest.raises(RuntimeError, match="the source stopped"):
            await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path))
        assert await _get(connector.list_keys(bucket, key)) == []
        await _get(connector.close())

        # Another process continues, and its stream has chunks of another size.
        connector, _ = connect(store, is_async)
        sent = count_parts(connector)
        stream = _stream(chunks(DATA, 3 * MIB + 1), is_async)
        await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path, resume=True))
        assert await _get(connector.read_bytes(bucket, key)) == DATA
        assert not path.exists()
        # Six parts in total. Google does not send the last complete part before it knows if another one follows.
        already_stored = max(0, stop // 5 - (store == "gcs"))
        assert len(sent) <= 6 - already_stored + (store == "gcs") * already_stored
    finally:
        await _get(connector.delete_object(bucket, key))
        await _get(connector.close())


@cases
async def test_another_stream_is_not_mixed_in(store: str, is_async: bool, tmp_path: Any):
    connector, bucket = connect(store, is_async)
    key, path = f"it-{uuid.uuid4()}", tmp_path / "checkpoint"
    try:
        with pytest.raises(RuntimeError):
            stream = _stream(chunks(DATA)[:18], is_async, RuntimeError())
            await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path))
        # The rest of the stream, a changed stream, and a stream that ends too early.
        for other in (DATA[15 * MIB :], b"x" + DATA[1:], DATA[: 5 * MIB], DATA[: 6 * MIB]):
            with pytest.raises(ValueError, match="stream differs"):
                stream = _stream(chunks(other), is_async)
                await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path, resume=True))
        assert await _get(connector.list_keys(bucket, key)) == []
        # Without resume, the upload starts from the beginning.
        await _get(connector.write_stream(_stream(chunks(DATA[7:]), is_async), bucket, key, checkpoint_path=path))
        assert await _get(connector.read_bytes(bucket, key)) == DATA[7:]
    finally:
        await _get(connector.delete_object(bucket, key))
        await _get(connector.close())


@cases
async def test_an_upload_that_is_gone_starts_again(store: str, is_async: bool, tmp_path: Any):
    connector, bucket = connect(store, is_async)
    key, path = f"it-{uuid.uuid4()}", tmp_path / "checkpoint"
    try:
        with pytest.raises(RuntimeError):
            stream = _stream(chunks(DATA)[:18], is_async, RuntimeError())
            await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path))
        saved = path.read_bytes()
        # The upload is completed, but the program stops before it can remove the checkpoint.
        for _ in range(2):
            path.write_bytes(saved)
            stream = _stream(chunks(DATA), is_async)
            await _get(connector.write_stream(stream, bucket, key, checkpoint_path=path, resume=True))
            assert await _get(connector.read_bytes(bucket, key)) == DATA
    finally:
        await _get(connector.delete_object(bucket, key))
        await _get(connector.close())
