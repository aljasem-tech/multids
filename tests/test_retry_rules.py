"""Only temporary errors are worth another request; see docs/phase2-contract.md."""

import asyncio
import inspect
from typing import Any

import pytest

from multids.connectors.athena import AthenaConnector
from multids.connectors.s3 import S3Connector
from multids.connectors.sync.athena import SyncAthenaConnector
from multids.connectors.sync.s3 import SyncS3Connector
from multids.error_mapping import map_botocore_error, map_object_store_error, map_redis_error
from multids.errors import ConnectorConnectionError, ConnectorOperationError
from multids.reliability import RetryConfig, check_connector_health, with_timeout


class ClientError(Exception):
    """Has the same shape as the error of botocore."""

    def __init__(self, code, status):
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


@pytest.mark.parametrize(
    "code,status,expected",
    [
        ("SlowDown", 503, ConnectorConnectionError),
        ("InternalError", 500, ConnectorConnectionError),
        ("503", 503, ConnectorConnectionError),
        ("ThrottlingException", 400, ConnectorConnectionError),
        ("RequestTimeout", 400, ConnectorConnectionError),
        ("NoSuchKey", 404, ConnectorOperationError),
        ("AccessDenied", 403, ConnectorOperationError),
        ("InvalidRequestException", 400, ConnectorOperationError),
    ],
)
def test_aws_errors(code, status, expected):
    assert type(map_botocore_error(ClientError(code, status), backend="s3", operation="x")) is expected


def test_object_store_and_redis_errors():
    def error(name, **attributes):
        return type(name, (Exception,), attributes)()

    def store(exc):
        return type(map_object_store_error(exc, backend="gcs", operation="x"))

    assert store(error("Any", status_code=503)) is ConnectorConnectionError
    assert store(error("Any", code=429)) is ConnectorConnectionError
    assert store(error("Any", code=412)) is ConnectorOperationError
    assert store(error("IncompleteReadError")) is ConnectorConnectionError
    assert store(error("TransportError")) is ConnectorConnectionError
    assert store(error("Any")) is ConnectorOperationError
    assert type(map_redis_error(error("AuthenticationError"), operation="x")) is ConnectorOperationError
    assert type(map_redis_error(error("ConnectionError"), operation="x")) is ConnectorConnectionError


class Client:
    def __init__(self, errors, is_async):
        self.errors, self.is_async, self.calls = list(errors), is_async, 0

    def __getattr__(self, name):
        def call(**kwargs):
            self.calls += 1
            if self.errors:
                raise self.errors.pop(0)
            return {"QueryExecutionId": "1"}

        async def call_async(**kwargs):
            return call(**kwargs)

        return call_async if self.is_async else call

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        pass


def _operation(kind, client):
    config = RetryConfig(max_retries=2, backoff_factor=0.001, max_backoff=0.01, timeout=5)
    cls: Any = {"s3": S3Connector, "sync_s3": SyncS3Connector, "athena": AthenaConnector}.get(
        kind, SyncAthenaConnector
    )
    connector = cls.__new__(cls)
    connector.retry_config, connector.telemetry, connector.workgroup = config, None, None
    connector.database = connector.output_location = None
    connector._client = client
    if "s3" in kind:
        connector._require_client = lambda: None
        connector._client_cm = lambda: client
        return lambda: connector.delete_object("bucket", "key")

    async def get_client():
        return client

    if kind == "athena":
        connector._get_client = get_client
    return lambda: connector.start_query("SELECT 1")


@pytest.mark.parametrize("kind", ["s3", "sync_s3", "athena", "sync_athena"])
@pytest.mark.parametrize("status,calls", [(404, 1), (403, 1), (503, 2)])
def test_connectors_repeat_only_temporary_errors(kind, status, calls):
    client = Client([ClientError("X", status)], not kind.startswith("sync"))
    operation = _operation(kind, client)

    async def run():
        result = operation()
        return await result if inspect.isawaitable(result) else result

    if calls == 1:
        with pytest.raises(ConnectorOperationError):
            asyncio.run(run())
    else:
        asyncio.run(run())
    assert client.calls == calls


def test_a_consumed_stream_is_not_uploaded_again():
    """A second attempt would store only the rest of the stream."""
    uploads = []

    class Uploader:
        def upload_fileobj(self, fileobj, bucket, key):
            uploads.append(fileobj.read(4))
            raise ClientError("SlowDown", 503)

    connector = SyncS3Connector.__new__(SyncS3Connector)
    connector.retry_config, connector.telemetry, connector._client = RetryConfig(3, 0.001, 0.01, 5), None, Uploader()
    with pytest.raises(ConnectorConnectionError):
        connector.write_stream(iter([b"abcd", b"efgh"]), "bucket", "key")
    assert uploads == [b"abcd"]


@pytest.mark.asyncio
@pytest.mark.parametrize("steps", range(5))
async def test_a_cancellation_is_never_lost(steps: int):
    """``asyncio.wait_for`` of Python 3.11 ignores a cancellation that comes when the operation is just complete."""
    ready, finished = asyncio.Event(), False

    async def operation() -> int:
        await ready.wait()
        return 1

    async def caller() -> None:
        nonlocal finished
        await with_timeout(operation, timeout=30, operation_name="test")
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        finished = True

    task = asyncio.create_task(caller())
    for _ in range(3):
        await asyncio.sleep(0)
    ready.set()
    for _ in range(steps):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not finished


@pytest.mark.asyncio
async def test_a_health_check_can_be_cancelled():
    class Slow:
        async def ping(self) -> bool:
            await asyncio.sleep(30)
            return True

    task = asyncio.create_task(check_connector_health(Slow()))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    status = await check_connector_health(Slow(), timeout=0.01)
    assert not status.healthy
