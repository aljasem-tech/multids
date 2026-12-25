"""Shared behaviour of the Azure Blob Storage and Google Cloud Storage connectors.

A subclass implements the few backend operations at the end of :class:`ObjectStoreConnector`.
This class adds retries, error mapping, streaming and the same methods as ``S3Connector``.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Optional, TypeVar

from ..batches import aiter_batches
from ..contracts import (
    BulkWriteResult,
    Capabilities,
    ObjectPage,
    ObjectRef,
    SchemaDescription,
    WriteResult,
    check_conflict_resolution,
)
from ..error_mapping import map_object_store_error
from ..errors import ConnectorConnectionError, ConnectorError, ConnectorOperationError
from ..interfaces import AsyncConnectorContext, Connector, ContentHook, Readable, Writable
from ..reliability import RetryConfig, is_connection_failure, run_operation
from ..schema import object_from_record
from ..telemetry import Telemetry
from ._uploads import UploadCheckpoint, asplit

T = TypeVar("T")


class ObjectStoreConnector(AsyncConnectorContext, Connector, Readable, Writable):
    """Base class with the public methods; see the module documentation."""

    backend = ""

    def __init__(
        self,
        *,
        part_size: int,
        max_concurrency: int,
        max_retries: int,
        backoff_factor: float,
        max_backoff: float,
        timeout: float | None,
        telemetry: Telemetry | None,
    ):
        if part_size <= 0 or max_concurrency <= 0:
            raise ValueError("part_size and max_concurrency must be greater than zero")
        self.part_size = part_size
        self.max_concurrency = max_concurrency
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, streaming=True, upsert=True)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _call(
        self, name: str, operation: Callable[[], Awaitable[T]], resource: str = "", *, batched: bool = False
    ) -> T:
        """Run a backend operation with retries, a timeout and mapped errors.

        ``batched`` is for operations that consume a stream: they cannot be
        repeated, and the timeout applies to each of their requests instead.
        """
        operation_name = f"{self.backend}.{name}"

        async def run() -> T:
            try:
                return await operation()
            except (ConnectorError, asyncio.CancelledError):
                raise
            except Exception as exc:
                raise map_object_store_error(exc, backend=self.backend, operation=operation_name) from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=self.backend,
            operation_name=operation_name,
            telemetry=self.telemetry,
            resource=resource,
            retry=not batched,
            retry_if=is_connection_failure,
            enforce_timeout=not batched,
        )

    async def _concurrently(self, function: Callable[[Any], Awaitable[T]], items: list[Any]) -> list[T]:
        """Apply ``function`` to all items, at most ``max_concurrency`` at a time."""
        semaphore = asyncio.Semaphore(self.max_concurrency)

        async def limited(item: Any) -> T:
            async with semaphore:
                return await function(item)

        tasks = [asyncio.create_task(limited(item)) for item in items]
        try:
            return list(await asyncio.gather(*tasks))
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    @staticmethod
    def _check(bucket: Optional[str], key: Optional[str] = "-") -> tuple[str, str]:
        if not bucket or not key:
            raise ValueError("bucket and key are required")
        return bucket, key

    @staticmethod
    def _bucket(ref: ObjectRef) -> str:
        if not ref.container:
            raise ValueError("ObjectRef.container is required for object storage")
        return ref.container

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    async def read_stream(
        self, bucket: Optional[str] = None, key: Optional[str] = None, hook: Optional[ContentHook] = None
    ) -> AsyncIterator[bytes]:
        """Yield the content of an object in chunks of ``part_size``.

        All chunks come from the same version of the object. If it is replaced
        while reading, the read fails instead of mixing old and new content.
        """
        bucket, key = self._check(bucket, key)
        if hook:
            async for chunk in await hook.post_read(self.read_stream(bucket, key)):
                yield chunk
            return
        resource = f"{bucket}/{key}"
        size, version = await self._call("get_properties", lambda: self._head(bucket, key), resource)
        for start in range(0, size, self.part_size):
            length = min(self.part_size, size - start)

            async def get(start: int = start, length: int = length) -> bytes:
                data = await self._get(bucket, key, version, start, length)
                if len(data) != length:
                    raise ConnectorConnectionError(f"{self.backend} returned {len(data)} of {length} bytes")
                return data

            yield await self._call("get_object", get, resource)

    async def read_bytes(
        self, bucket: Optional[str] = None, key: Optional[str] = None, hook: Optional[ContentHook] = None
    ) -> bytes:
        """Read a whole object into memory."""
        data = b"".join([chunk async for chunk in self.read_stream(bucket, key)])
        return await hook.post_read(data) if hook else data

    async def read_json(
        self, bucket: Optional[str] = None, key: Optional[str] = None, hook: Optional[ContentHook] = None
    ) -> Any:
        """Read a JSON object."""
        value = json.loads(await self.read_bytes(bucket, key))
        return await hook.post_read(value) if hook else value

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    async def write_stream(
        self,
        stream: AsyncIterator[bytes],
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
        *,
        checkpoint_path: Optional[str] = None,
        resume: bool = False,
    ) -> None:
        """Write a byte stream of any length, holding only a few parts in memory.

        The object appears when the upload is complete. After an error, an
        existing object keeps its old content.

        With ``checkpoint_path``, the progress is recorded in a file. After an
        error, call the method again with ``resume=True``, the same
        ``checkpoint_path`` and the whole stream from its beginning. Parts that
        are stored already are compared and not sent again. A stream with other
        content raises ``ValueError``.
        """
        bucket, key = self._check(bucket, key)
        if hook:
            stream = await hook.pre_write(stream)
        checkpoint = None
        if checkpoint_path:
            target = f"{self.backend}://{bucket}/{key}"
            checkpoint = UploadCheckpoint(checkpoint_path, resume, target, self.part_size)
        parts = asplit(stream, checkpoint.part_size if checkpoint else self.part_size)
        first = await anext(parts, b"")
        second = await anext(parts, None)
        if second is None and (checkpoint is None or checkpoint.upload is None):
            await self._call("put_object", lambda: self._put(bucket, key, first), f"{bucket}/{key}")
            return

        async def all_parts() -> AsyncIterator[bytes]:
            yield first
            if second is not None:
                yield second
            async for part in parts:
                yield part

        await self._upload(bucket, key, all_parts(), checkpoint)
        if checkpoint is not None:
            checkpoint.remove()

    async def write_bytes(
        self,
        data: bytes,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
    ) -> None:
        """Write an object, replacing an existing one."""
        if hook:
            data = await hook.pre_write(data)

        async def stream() -> AsyncIterator[bytes]:
            yield data

        await self.write_stream(stream(), bucket, key)

    async def write_json(
        self,
        data: Any,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        indent: int = 2,
        hook: Optional[ContentHook] = None,
    ) -> None:
        """Write a JSON object. Unicode characters are kept."""
        if hook:
            data = await hook.pre_write(data)
        await self.write_bytes(json.dumps(data, ensure_ascii=False, indent=indent).encode("utf-8"), bucket, key)

    # ------------------------------------------------------------------
    # List and delete
    # ------------------------------------------------------------------

    async def list_buckets(self) -> list[str]:
        """Return the names of all buckets."""
        return await self._call("list_buckets", self._buckets)

    async def list_objects(
        self, bucket: str, prefix: str = "", page_size: Optional[int] = None
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield the ``Key``, ``Size``, ``LastModified`` and ``ETag`` of all objects under a prefix."""
        self._check(bucket)
        cursor: Optional[str] = None
        while True:
            page = await self.list_object_page(ObjectRef(prefix, bucket), cursor=cursor, page_size=page_size or 1_000)
            for item in page.items:
                yield {"Key": item.key, "Size": item.size, "LastModified": item.last_modified, "ETag": item.etag}
            cursor = page.next_cursor
            if not cursor:
                return

    async def list_keys(self, bucket: str, prefix: str = "", page_size: Optional[int] = None) -> AsyncIterator[str]:
        """Yield the keys of all objects under a prefix."""
        async for item in self.list_objects(bucket, prefix, page_size):
            yield item["Key"]

    async def delete_object(self, bucket: str, key: str) -> None:
        """Delete an object. A missing object is not an error, as with S3."""
        self._check(bucket, key)
        await self._call("delete_object", lambda: self._remove(bucket, key), f"{bucket}/{key}")

    async def delete_objects(self, bucket: str, keys: Iterable[str] | AsyncIterable[str]) -> BulkWriteResult:
        """Delete many objects, up to ``max_concurrency`` at a time.

        ``keys`` can be the result of :meth:`list_keys`. A missing key counts as
        deleted. Keys that could not be deleted are listed in ``failed_items``
        as ``{"key", "code", "message"}``; the others are deleted all the same.
        """
        self._check(bucket)

        async def delete(key: str) -> Optional[dict[str, Any]]:
            try:
                await self.delete_object(bucket, key)
            except ConnectorOperationError as exc:
                return {"key": key, "code": type(exc.__cause__ or exc).__name__, "message": str(exc)}
            return None

        count = 0
        failures: list[dict[str, Any]] = []
        async for batch in aiter_batches(keys, 1_000):
            failures += [failure for failure in await self._concurrently(delete, batch) if failure is not None]
            count += len(batch)
        return BulkWriteResult(items_written=count - len(failures), failed_items=tuple(failures))

    async def generate_presigned_url(self, bucket: str, key: str, expiration: int = 3600, method: str = "GET") -> str:
        """Return a temporary URL to download (``GET``) or upload (``PUT``) an object without credentials."""
        self._check(bucket, key)
        method = method.upper()
        if method not in ("GET", "PUT"):
            raise ValueError("method must be 'GET' or 'PUT'")
        return await self._call(
            "generate_presigned_url", lambda: self._presign(bucket, key, expiration, method), f"{bucket}/{key}"
        )

    # ------------------------------------------------------------------
    # Shared contracts
    # ------------------------------------------------------------------

    async def read_object(self, ref: ObjectRef) -> bytes:
        return await self.read_bytes(self._bucket(ref), ref.key)

    async def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        await self.write_bytes(data, self._bucket(ref), ref.key)
        return WriteResult(bytes_written=len(data))

    async def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        bucket = self._bucket(prefix)
        return await self._call("list_objects", lambda: self._list(bucket, prefix.key, cursor, page_size), bucket)

    async def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        await self.delete_object(self._bucket(ref), ref.key)
        return WriteResult(items_written=1)

    async def read(self, target: str, /, **params: Any) -> Any:
        """Return the bytes of the object ``target`` in ``bucket``."""
        return await self.read_bytes(params.get("bucket"), target)

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write bytes or text to the object ``target`` in ``bucket``."""
        content = data.encode("utf-8") if isinstance(data, str) else data
        await self.write_bytes(content, kwargs.get("bucket"), target)
        return WriteResult(bytes_written=len(content))

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Write each record as one object, named by its ``key`` or ``id``, under the prefix ``target`` in ``bucket``.

        Records of the form ``{"key", "data"}`` store ``data`` itself; all others are stored as JSON.
        """
        bucket, _ = self._check(kwargs.pop("bucket", None))
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs)}")
        items = [object_from_record(target, record) for record in records]
        # The last record with the same key wins, as if they were written one after the other.
        await self._concurrently(lambda item: self.write_bytes(item[1], bucket, item[0]), list(dict(items).items()))
        return BulkWriteResult(items_written=len(items))

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Like :meth:`bulk_write`, which already replaces objects with the same key."""
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        check_conflict_resolution(conflict_resolution)
        if upsert_mode not in ("insert_or_update", "replace") or conflict_resolution == "skip":
            raise ValueError("object storage always replaces an existing object")
        if kwargs.pop("conflict_columns", None):
            raise ValueError("object storage does not support conflict_columns (uses the object key)")
        return await self.bulk_write(target, records, **kwargs)

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the object ``id`` in the bucket ``target``."""
        await self.delete_object(kwargs.get("bucket") or target, id)
        return WriteResult(items_written=1)

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Object storage has no fixed schema; return an empty description."""
        return SchemaDescription(target=target, backend=self.backend, fields=())

    async def ping(self) -> bool:
        """Check access by listing the buckets."""
        try:
            await self._buckets()
            return True
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Implemented by each backend
    # ------------------------------------------------------------------

    async def _head(self, bucket: str, key: str) -> tuple[int, Any]:
        """Return the size and the version of an object."""
        raise NotImplementedError

    async def _get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        """Return a range of one version of an object."""
        raise NotImplementedError

    async def _put(self, bucket: str, key: str, data: bytes) -> None:
        """Write an object with one request."""
        raise NotImplementedError

    async def _upload(
        self, bucket: str, key: str, parts: AsyncIterator[bytes], checkpoint: Optional[UploadCheckpoint]
    ) -> None:
        """Write an object from several parts so that it only appears when all are written."""
        raise NotImplementedError

    async def _list(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        raise NotImplementedError

    async def _remove(self, bucket: str, key: str) -> None:
        """Delete an object; do nothing when it does not exist."""
        raise NotImplementedError

    async def _buckets(self) -> list[str]:
        raise NotImplementedError

    async def _presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        raise NotImplementedError
