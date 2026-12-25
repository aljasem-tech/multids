"""Unit tests for the Azure Blob Storage and Google Cloud Storage connectors, with in-memory clients."""

from __future__ import annotations

import asyncio
import inspect
import itertools
from collections import defaultdict
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("azure.storage.blob")
pytest.importorskip("aiohttp")
pytest.importorskip("google.cloud.storage")

from azure.core.exceptions import HttpResponseError, ResourceNotFoundError, ServiceRequestError  # noqa: E402
from google.api_core import exceptions as google_errors  # noqa: E402

from multids import transfer  # noqa: E402
from multids.connectors.azure_blob import AzureBlobConnector  # noqa: E402
from multids.connectors.gcs import GCSConnector  # noqa: E402
from multids.connectors.sync.azure_blob import SyncAzureBlobConnector  # noqa: E402
from multids.connectors.sync.gcs import SyncGCSConnector  # noqa: E402
from multids.contracts import ObjectRef  # noqa: E402
from multids.errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorOperationError  # noqa: E402

pytestmark = pytest.mark.asyncio

PART = 256 * 1024
BUCKET = "bucket"


def _azure_error(status: int, code: str = "") -> Exception:
    if status == 0:
        return ServiceRequestError("no connection")
    error = (ResourceNotFoundError if status == 404 else HttpResponseError)(code or "failed")
    error.status_code, error.error_code = status, code
    return error


def _google_error(status: int, code: str = "") -> Exception:
    if status == 0:
        return ConnectionError("no connection")
    return google_errors.from_http_status(status, code or "failed")


class Store:
    """The content of a fake service. ``faults[operation]`` holds statuses to fail with; 0 is a network error."""

    def __init__(self, error: Any):
        self.error = error
        self.objects: dict[str, tuple[bytes, int]] = {}
        self.versions = itertools.count(1)
        self.faults: dict[str, list[int]] = defaultdict(list)
        self.calls: list[str] = []
        self.blocks: dict[str, bytes] = {}

    def enter(self, operation: str, bucket: str = BUCKET) -> None:
        self.calls.append(operation)
        if self.faults[operation]:
            raise self.error(self.faults[operation].pop(0))
        if bucket != BUCKET:
            message = "ContainerNotFound" if self.error is _azure_error else "The specified bucket does not exist."
            raise self.error(404, message)

    def save(self, key: str, data: bytes) -> None:
        self.objects[key] = (bytes(data), next(self.versions))

    def load(self, key: str, version: Any = None) -> tuple[bytes, int]:
        if key not in self.objects:
            raise self.error(404, "BlobNotFound")
        data, current = self.objects[key]
        if version not in (None, current):
            raise self.error(412)
        return data, current

    def page(self, prefix: str | None, cursor: str | None, size: int) -> tuple[list[Any], str | None]:
        keys = sorted(key for key in self.objects if key.startswith(prefix or ""))
        start = int(cursor or 0)
        items = [
            SimpleNamespace(name=key, size=len(self.objects[key][0]), last_modified=1, updated=1, etag="e")
            for key in keys[start : start + size]
        ]
        return items, str(start + size) if start + size < len(keys) else None


class AzureBlob:
    def __init__(self, store: Store, bucket: str, key: str):
        self.store, self.bucket, self.key = store, bucket, key

    def get_blob_properties(self) -> Any:
        self.store.enter("head", self.bucket)
        data, version = self.store.load(self.key)
        return SimpleNamespace(size=len(data), etag=version)

    def download_blob(self, *, offset: int, length: int, etag: Any, match_condition: Any) -> Any:
        self.store.enter("get", self.bucket)
        return Download(self.store.load(self.key, etag)[0][offset : offset + length])

    def upload_blob(self, data: bytes, overwrite: bool) -> None:
        assert overwrite
        self.store.enter("put", self.bucket)
        self.store.save(self.key, data)

    def stage_block(self, block_id: str, data: bytes) -> None:
        self.store.enter("part", self.bucket)
        self.store.blocks[block_id] = data

    def commit_block_list(self, blocks: list[Any]) -> None:
        self.store.enter("commit", self.bucket)
        self.store.save(self.key, b"".join(self.store.blocks[block.id] for block in blocks))

    def delete_blob(self) -> None:
        self.store.enter("delete", self.bucket)
        self.store.load(self.key)
        del self.store.objects[self.key]


class Download:
    def __init__(self, data: bytes):
        self.data = data

    def readall(self) -> bytes:
        return self.data


class AzurePages:
    def __init__(self, store: Store, bucket: str, prefix: Any, size: int, cursor: Any):
        self.args, self.store, self.bucket = (prefix, cursor, size), store, bucket
        self.continuation_token = cursor

    def __next__(self) -> Any:
        self.store.enter("list", self.bucket)
        items, self.continuation_token = self.store.page(*self.args)
        return items

    def __iter__(self) -> Any:
        return self


class AzureService:
    credential = None

    def __init__(self, store: Store):
        self.store = store

    def get_blob_client(self, bucket: str, key: str) -> Any:
        return AzureBlob(self.store, bucket, key)

    def get_container_client(self, bucket: str) -> Any:
        def list_blobs(name_starts_with: Any, results_per_page: int) -> Any:
            return SimpleNamespace(
                by_page=lambda cursor: AzurePages(self.store, bucket, name_starts_with, results_per_page, cursor)
            )

        return SimpleNamespace(list_blobs=list_blobs)

    def list_containers(self) -> Any:
        self.store.enter("buckets")
        return iter([SimpleNamespace(name=BUCKET)])

    def close(self) -> None:
        self.store.calls.append("close")


class Async:
    """Turns a fake sync client into an async one, like the ``aio`` module of the Azure library."""

    _plain = {"get_blob_client", "get_container_client", "list_blobs", "by_page", "list_containers"}

    def __init__(self, target: Any):
        self._target = target

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, name)
        if not callable(value):
            return value
        if name in self._plain:
            return lambda *args, **kwargs: Async(value(*args, **kwargs))

        async def call(*args: Any, **kwargs: Any) -> Any:
            await asyncio.sleep(0)
            result = value(*args, **kwargs)
            return Async(result) if isinstance(result, Download) else result

        return call

    def __aiter__(self) -> "Async":
        return self

    async def __anext__(self) -> Any:
        try:
            item = next(self._target)
        except StopIteration:
            raise StopAsyncIteration from None
        return Async(iter(item)) if isinstance(item, list) else item


class GoogleBlob:
    def __init__(self, store: Store, bucket: str, key: str, generation: Any = None, chunk_size: Any = None):
        self.store, self.bucket, self.key, self.generation, self.chunk_size = (
            store,
            bucket,
            key,
            generation,
            chunk_size,
        )
        self.size = 0

    def reload(self, timeout: Any, retry: Any) -> None:
        self.store.enter("head", self.bucket)
        data, self.generation = self.store.load(self.key)
        self.size = len(data)

    def download_as_bytes(self, start: int, end: int, raw_download: bool, timeout: Any, retry: Any) -> bytes:
        assert raw_download
        self.store.enter("get", self.bucket)
        return self.store.load(self.key, self.generation)[0][start : end + 1]

    def upload_from_string(self, data: bytes, content_type: str, timeout: Any, retry: Any) -> None:
        self.store.enter("put", self.bucket)
        self.store.save(self.key, data)

    def upload_from_file(self, reader: Any, content_type: str, timeout: Any, retry: Any) -> None:
        content = b""
        while data := reader.read(self.chunk_size):
            self.store.enter("part", self.bucket)
            content += data
            assert reader.tell() == len(content)
        self.store.enter("commit", self.bucket)
        self.store.save(self.key, content)

    def delete(self, timeout: Any, retry: Any) -> None:
        self.store.enter("delete", self.bucket)
        self.store.load(self.key)
        del self.store.objects[self.key]


class GoogleClient:
    def __init__(self, store: Store):
        self.store = store

    def bucket(self, name: str) -> Any:
        return SimpleNamespace(blob=lambda key, **options: GoogleBlob(self.store, name, key, **options))

    def list_blobs(self, bucket: str, prefix: Any, page_token: Any, page_size: int, timeout: Any, retry: Any) -> Any:
        result = SimpleNamespace(next_page_token=None)

        def pages() -> Any:
            self.store.enter("list", bucket)
            items, result.next_page_token = self.store.page(prefix, page_token, page_size)
            yield items

        result.pages = pages()
        return result

    def list_buckets(self, timeout: Any, retry: Any) -> Any:
        self.store.enter("buckets")
        return [SimpleNamespace(name=BUCKET)]

    def close(self) -> None:
        self.store.calls.append("close")


@pytest.fixture(params=["azure-async", "azure-sync", "gcs-async", "gcs-sync"])
def setup(request: Any) -> tuple[Any, Store]:
    return _setup(request.param)


def _setup(kind: str, **options: Any) -> tuple[Any, Store]:
    options = {"part_size": PART, "backoff_factor": 0.001, "max_retries": 2, **options}
    if kind.startswith("azure"):
        store = Store(_azure_error)
        cls: Any = AzureBlobConnector if kind == "azure-async" else SyncAzureBlobConnector
        connector = cls(account_url="https://account.invalid", **options)
        connector._client = Async(AzureService(store)) if kind == "azure-async" else AzureService(store)
        return connector, store
    store = Store(_google_error)
    connector = (GCSConnector if kind == "gcs-async" else SyncGCSConnector)("project", **options)
    connector._gcs._client = GoogleClient(store)
    return connector, store


def _is_async(connector: Any) -> bool:
    return isinstance(connector, (AzureBlobConnector, GCSConnector))


async def _get(value: Any) -> Any:
    if inspect.isasyncgen(value):
        return [item async for item in value]
    if inspect.isgenerator(value):
        return list(value)
    return await value if inspect.isawaitable(value) else value


def _stream(connector: Any, chunks: list[bytes], error: Exception | None = None) -> Any:
    def produce():
        yield from chunks
        if error is not None:
            raise error

    async def produce_async():
        for chunk in produce():
            yield chunk

    return produce_async() if _is_async(connector) else produce()


async def test_content_survives(setup: Any):
    connector, store = setup
    for size in (0, 1, PART, PART + 1, 5 * PART + 7):
        data = bytes(i % 251 for i in range(size))
        chunks = [data[i : i + 70_001] for i in range(0, size, 70_001)]
        await _get(connector.write_stream(_stream(connector, chunks), BUCKET, "key"))
        assert store.objects["key"][0] == data
        assert await _get(connector.read_bytes(BUCKET, "key")) == data
    assert store.calls.count("commit") == 2


async def test_json_listing_and_contract_methods(setup: Any):
    connector, store = setup
    await _get(connector.write_json({"a": "ü"}, BUCKET, "json"))
    assert "ü".encode() in store.objects["json"][0]
    assert await _get(connector.read_json(BUCKET, "json")) == {"a": "ü"}
    for i in range(5):
        await _get(connector.write_object(ObjectRef(f"p/{i}", BUCKET), b"x"))
    assert await _get(connector.list_keys(BUCKET, "p/", page_size=2)) == [f"p/{i}" for i in range(5)]
    assert (await _get(connector.list_objects(BUCKET, "json")))[0]["Size"] == len(store.objects["json"][0])
    assert await _get(connector.list_buckets()) == [BUCKET]
    assert await _get(connector.read_object(ObjectRef("p/1", BUCKET))) == b"x"
    assert (await _get(connector.delete_object_ref(ObjectRef("p/1", BUCKET)))).items_written == 1

    assert (await _get(connector.write("text", "é", bucket=BUCKET))).bytes_written == 2
    assert await _get(connector.read("text", bucket=BUCKET)) == "é".encode()
    await _get(connector.delete(BUCKET, "text"))
    assert "text" not in store.objects
    assert (await _get(connector.discover_schema("p/"))).fields == ()
    assert connector.capabilities.streaming and not connector.capabilities.transactions


async def test_invalid_arguments(setup: Any):
    connector, _ = setup
    for call in (
        lambda: connector.read_bytes("", "key"),
        lambda: connector.write_bytes(b"", BUCKET, ""),
        lambda: connector.delete_object(BUCKET, ""),
        lambda: connector.read_object(ObjectRef("key")),
        lambda: connector.list_object_page(ObjectRef("", BUCKET), page_size=0),
        lambda: connector.generate_presigned_url(BUCKET, "key", method="DELETE"),
        lambda: connector.bulk_write("p", [{"name": "no key"}], bucket=BUCKET),
        lambda: connector.upsert("p", [], bucket=BUCKET, conflict_columns=["id"]),
        lambda: connector.upsert("p", [], bucket=BUCKET, conflict_resolution="skip"),
    ):
        with pytest.raises(ValueError):
            await _get(call())
    with pytest.raises(TypeError):
        await _get(connector.bulk_write("p", [], bucket=BUCKET, other=1))
    with pytest.raises(ValueError):
        type(connector)(**({"account_url": "x"} if "Azure" in type(connector).__name__ else {}), part_size=0)


async def test_temporary_errors_are_retried(setup: Any):
    connector, store = setup
    data = b"x" * PART * 3
    store.faults.update(put=[503], head=[0], get=[500, 429], list=[503], delete=[503])
    await _get(connector.write_bytes(b"small", BUCKET, "small"))
    await _get(connector.write_bytes(data, BUCKET, "large"))
    assert await _get(connector.read_bytes(BUCKET, "large")) == data
    assert await _get(connector.list_keys(BUCKET)) == ["large", "small"]
    await _get(connector.delete_object(BUCKET, "small"))
    assert list(store.objects) == ["large"]
    assert not any(store.faults.values())


async def test_the_retries_are_limited(setup: Any):
    connector, store = setup
    store.faults["put"] = [503] * 10
    with pytest.raises(ConnectorConnectionError):
        await _get(connector.write_bytes(b"x", BUCKET, "key"))
    assert store.calls == ["put"] * 3


async def test_rejected_requests_are_not_retried(setup: Any):
    connector, store = setup
    for call in (
        lambda: connector.read_bytes(BUCKET, "missing"),
        lambda: connector.write_bytes(b"x", "no-such-bucket", "key"),
        lambda: connector.list_keys("no-such-bucket"),
        lambda: connector.delete_object("no-such-bucket", "key"),
    ):
        store.calls.clear()
        with pytest.raises(ConnectorOperationError):
            await _get(call())
        assert len(store.calls) == 1


async def test_a_failed_source_keeps_the_old_object(setup: Any):
    connector, store = setup
    store.save("key", b"old")
    for chunks in ([b"x"], [b"x" * PART] * 4):
        with pytest.raises(KeyError, match="source"):
            await _get(connector.write_stream(_stream(connector, chunks, KeyError("source")), BUCKET, "key"))
        assert store.objects["key"][0] == b"old"


async def test_a_rejected_part_fails_the_upload(setup: Any):
    connector, store = setup
    store.save("key", b"old")
    store.faults["part"] = [403]
    with pytest.raises(ConnectorOperationError):
        await _get(connector.write_stream(_stream(connector, [b"x" * PART] * 6), BUCKET, "key"))
    assert store.objects["key"][0] == b"old" and "commit" not in store.calls


async def test_a_replaced_object_is_not_mixed(setup: Any):
    connector, store = setup
    store.save("key", b"a" * PART * 2)
    stream = connector.read_stream(BUCKET, "key")
    assert await _get(anext(stream) if _is_async(connector) else next(stream)) == b"a" * PART
    store.save("key", b"b" * PART * 2)
    with pytest.raises(ConnectorOperationError):
        await _get(stream)


async def test_delete_many_reports_failures(setup: Any):
    connector, store = setup
    connector.max_concurrency = 1
    for key in "abc":
        store.save(key, b"")
    store.faults["delete"] = [403]
    result = await _get(connector.delete_objects(BUCKET, ["a", "b", "c", "missing"]))
    assert result.items_written == 3
    assert [failure["key"] for failure in result.failed_items] == ["a"]
    assert list(store.objects) == ["a"]


async def test_bulk_write_and_transfer(setup: Any):
    connector, store = setup
    records = [{"id": 1, "n": "a"}, {"key": "raw", "data": b"\x00"}, {"id": 1, "n": "b"}]
    assert (await _get(connector.bulk_write("p", records, bucket=BUCKET))).items_written == 3
    assert sorted(store.objects) == ["p/1", "p/raw"]
    assert store.objects["p/raw"][0] == b"\x00" and b'"b"' in store.objects["p/1"][0]
    if _is_async(connector):
        source = SimpleNamespace(read=lambda target: [{"id": i} for i in range(7)])
        await transfer(
            source,
            connector,
            source_target="t",
            destination_target="t",
            destination_kwargs={"bucket": BUCKET},
            batch_size=3,
            write_mode="upsert",
        )
        assert sum(key.startswith("t/") for key in store.objects) == 7


async def test_hooks(setup: Any):
    connector, store = setup

    class Upper:
        async def pre_write(self, data: Any) -> Any:
            return data.upper()

        async def post_read(self, data: Any) -> Any:
            return data + b"!"

    class SyncUpper:
        def pre_write(self, data: Any) -> Any:
            return data.upper()

        def post_read(self, data: Any) -> Any:
            return data + b"!"

    hook = Upper() if _is_async(connector) else SyncUpper()
    await _get(connector.write_bytes(b"abc", BUCKET, "key", hook=hook))
    assert await _get(connector.read_bytes(BUCKET, "key", hook=hook)) == b"ABC!"


async def test_ping_and_close(setup: Any):
    connector, store = setup
    assert await _get(connector.ping()) is True
    store.faults["buckets"] = [403]
    assert await _get(connector.ping()) is False
    await _get(connector.close())
    await _get(connector.close())
    assert store.calls.count("close") == 1


@pytest.mark.parametrize("kind", ["azure-async", "gcs-async"])
async def test_a_cancelled_upload_ends(kind: str):
    connector, store = _setup(kind)
    waiting = asyncio.Event()

    async def stuck():
        yield b"x" * PART * 3
        waiting.set()
        await asyncio.sleep(3600)

    task = asyncio.create_task(connector.write_stream(stuck(), BUCKET, "key"))
    await asyncio.wait_for(waiting.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert store.objects == {}


ACCOUNT_KEY = "a2V5"
CONNECTION = f"DefaultEndpointsProtocol=https;AccountName=account;AccountKey={ACCOUNT_KEY}"


@pytest.mark.parametrize("cls", [AzureBlobConnector, SyncAzureBlobConnector])
async def test_azure_client_options_and_presigned_urls(cls: Any):
    with pytest.raises(ValueError):
        cls()
    with pytest.raises(ValueError):
        cls(CONNECTION, account_url="https://account.blob.core.windows.net")
    connector = cls(CONNECTION)
    url = await _get(connector.generate_presigned_url(BUCKET, "a b.txt", method="put"))
    assert url.startswith("https://account.blob.core.windows.net/bucket/a%20b.txt?") and "sp=cw" in url
    await _get(connector.close())

    connector = cls(account_url="https://account.blob.core.windows.net", credential=ACCOUNT_KEY)
    assert "sp=r&" in await _get(connector.generate_presigned_url(BUCKET, "key"))
    await _get(connector.close())

    connector = cls(account_url="https://account.blob.core.windows.net")
    with pytest.raises(ConnectorOperationError, match="account key"):
        await _get(connector.generate_presigned_url(BUCKET, "key"))
    await _get(connector.close())


@pytest.fixture(scope="module")
def service_account() -> dict[str, str]:
    rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    from cryptography.hazmat.primitives import serialization

    key = rsa.generate_private_key(65537, 2048).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    return {
        "type": "service_account",
        "project_id": "project",
        "private_key_id": "1",
        "private_key": key.decode(),
        "client_email": "test@project.iam.gserviceaccount.com",
        "client_id": "1",
        "token_uri": "https://oauth2.googleapis.com/token",
    }


@pytest.mark.parametrize("cls", [GCSConnector, SyncGCSConnector])
async def test_google_credentials_and_presigned_urls(
    cls: Any, service_account: dict[str, str], tmp_path: Any, monkeypatch: Any
):
    monkeypatch.delenv("STORAGE_EMULATOR_HOST", raising=False)
    import json

    from google.auth.credentials import AnonymousCredentials
    from google.oauth2.service_account import Credentials

    path = tmp_path / "account.json"
    path.write_text(json.dumps(service_account))
    for options in (
        {"credentials_path": str(path)},
        {"project": "other", "credentials": Credentials.from_service_account_info(service_account)},
    ):
        connector = cls(**options)
        url = await _get(connector.generate_presigned_url(BUCKET, "a b.txt", 60))
        assert url.startswith("https://storage.googleapis.com/bucket/a%20b.txt?") and "X-Goog-Expires=60" in url
        await _get(connector.close())

    connector = cls("project", credentials=AnonymousCredentials(), endpoint_url="http://127.0.0.1:1")
    with pytest.raises(ConnectorOperationError, match="service account"):
        await _get(connector.generate_presigned_url(BUCKET, "key"))
    await _get(connector.close())
    with pytest.raises(ValueError):
        cls(credentials=object(), credentials_path="x")


async def test_google_part_size_is_rounded_up():
    assert GCSConnector(part_size=1).part_size == PART
    assert SyncGCSConnector(part_size=PART + 1).part_size == 2 * PART


@pytest.mark.parametrize(
    "cls,options,module",
    [
        (AzureBlobConnector, {"connection_string": CONNECTION}, "azure.storage.blob.aio"),
        (SyncAzureBlobConnector, {"connection_string": CONNECTION}, "azure.storage.blob"),
        (GCSConnector, {}, "google.cloud"),
        (SyncGCSConnector, {}, "google.cloud"),
    ],
)
async def test_a_missing_library_is_reported(cls: Any, options: Any, module: str, monkeypatch: Any):
    monkeypatch.setitem(__import__("sys").modules, module, None)
    with pytest.raises(ConnectorDependencyError, match="pip install"):
        await _get(cls(**options).read_bytes(BUCKET, "key"))
