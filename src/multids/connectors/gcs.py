"""Async connector for Google Cloud Storage."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from functools import partial
from typing import Any, AsyncIterator, Optional

from ..contracts import ObjectPage
from ..telemetry import Telemetry
from ._gcs_client import GCSClient, PartReader, SessionUpload
from ._object_store import ObjectStoreConnector
from ._uploads import UploadCheckpoint


class _PartSource:
    """Lets the upload thread wait for the next part of an async stream."""

    def __init__(self, parts: AsyncIterator[bytes]):
        self._parts = parts
        self._loop = asyncio.get_running_loop()
        self._pending: Optional[Future] = None
        self._stopped = False

    async def _next(self) -> Optional[bytes]:
        return await anext(self._parts, None)

    def next_part(self) -> Optional[bytes]:
        """Called in the upload thread."""
        self._pending = asyncio.run_coroutine_threadsafe(self._next(), self._loop)
        if self._stopped:
            self._pending.cancel()
        return self._pending.result()

    def stop(self) -> None:
        """Called in the event loop, to release the upload thread after a cancellation."""
        self._stopped = True
        if self._pending is not None:
            self._pending.cancel()


class GCSConnector(ObjectStoreConnector):
    """Async Google Cloud Storage connector with the same methods as ``S3Connector``.

    Without ``credentials`` or ``credentials_path`` (a service account key
    file), Google's default credentials are used.

    Uploads larger than ``part_size`` are sent in parts, one after the other.
    ``part_size`` is rounded up to a multiple of 256 KiB.
    """

    backend = "gcs"

    def __init__(
        self,
        project: Optional[str] = None,
        *,
        credentials: Any = None,
        credentials_path: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        part_size: int = 8 * 1024 * 1024,
        max_concurrency: int = 4,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 300.0,
        telemetry: Telemetry | None = None,
    ):
        super().__init__(
            part_size=GCSClient.round_part_size(part_size),
            max_concurrency=max_concurrency,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            max_backoff=max_backoff,
            timeout=timeout,
            telemetry=telemetry,
        )
        self._gcs = GCSClient(project, credentials, credentials_path, endpoint_url, self.part_size, timeout)

    async def close(self) -> None:
        self._gcs.close()

    async def _head(self, bucket: str, key: str) -> tuple[int, Any]:
        return await asyncio.to_thread(self._gcs.head, bucket, key)

    async def _get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        return await asyncio.to_thread(self._gcs.get, bucket, key, version, start, length)

    async def _put(self, bucket: str, key: str, data: bytes) -> None:
        await asyncio.to_thread(self._gcs.put, bucket, key, data)

    async def _upload(
        self, bucket: str, key: str, parts: AsyncIterator[bytes], checkpoint: Optional[UploadCheckpoint]
    ) -> None:
        if checkpoint is not None:
            await self._upload_session(bucket, key, parts, checkpoint)
            return
        source = _PartSource(parts)
        reader = PartReader(source.next_part)
        # An own thread: in the shared pool, waiting uploads could block the reads they are waiting for.
        executor = ThreadPoolExecutor(1, thread_name_prefix="multids-gcs-upload")
        loop = asyncio.get_running_loop()

        async def upload() -> None:
            await loop.run_in_executor(executor, self._gcs.upload, bucket, key, reader)

        try:
            await self._call("upload_object", upload, f"{bucket}/{key}", batched=True)
        except Exception:
            if reader.source_error is not None:
                raise reader.source_error
            raise
        finally:
            source.stop()
            executor.shutdown(wait=False)

    async def _upload_session(
        self, bucket: str, key: str, parts: AsyncIterator[bytes], checkpoint: UploadCheckpoint
    ) -> None:
        resource = f"{bucket}/{key}"
        upload = SessionUpload(self._gcs, bucket, key, checkpoint)
        await self._call("start_upload", lambda: asyncio.to_thread(upload.open), resource)
        data = await anext(parts, None)
        while data is not None:
            await asyncio.to_thread(upload.check, data)
            following = await anext(parts, None)
            if following is None:
                upload.check_end()
            await self._call("upload_part", partial(asyncio.to_thread, upload.send, data, following is None), resource)
            data = following

    async def _list(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        return await asyncio.to_thread(self._gcs.list_page, bucket, prefix, cursor, page_size)

    async def _remove(self, bucket: str, key: str) -> None:
        await asyncio.to_thread(self._gcs.remove, bucket, key)

    async def _buckets(self) -> list[str]:
        return await asyncio.to_thread(self._gcs.buckets)

    async def _presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        return await asyncio.to_thread(self._gcs.presign, bucket, key, expiration, method)
