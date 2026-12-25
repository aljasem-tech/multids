"""Sync connector for Google Cloud Storage."""

from __future__ import annotations

from functools import partial
from typing import Any, Iterator, Optional

from ...contracts import ObjectPage
from ...telemetry import Telemetry
from .._gcs_client import GCSClient, PartReader, SessionUpload
from .._uploads import UploadCheckpoint
from ._object_store import SyncObjectStoreConnector


class SyncGCSConnector(SyncObjectStoreConnector):
    """Synchronous Google Cloud Storage connector with the same methods as ``SyncS3Connector``.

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

    def close(self) -> None:
        self._gcs.close()

    def _head(self, bucket: str, key: str) -> tuple[int, Any]:
        return self._gcs.head(bucket, key)

    def _get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        return self._gcs.get(bucket, key, version, start, length)

    def _put(self, bucket: str, key: str, data: bytes) -> None:
        self._gcs.put(bucket, key, data)

    def _upload(self, bucket: str, key: str, parts: Iterator[bytes], checkpoint: Optional[UploadCheckpoint]) -> None:
        if checkpoint is not None:
            self._upload_session(bucket, key, parts, checkpoint)
            return
        reader = PartReader(lambda: next(parts, None))
        try:
            self._call("upload_object", lambda: self._gcs.upload(bucket, key, reader), f"{bucket}/{key}", batched=True)
        except Exception:
            if reader.source_error is not None:
                raise reader.source_error
            raise

    def _upload_session(self, bucket: str, key: str, parts: Iterator[bytes], checkpoint: UploadCheckpoint) -> None:
        resource = f"{bucket}/{key}"
        upload = SessionUpload(self._gcs, bucket, key, checkpoint)
        self._call("start_upload", upload.open, resource)
        data = next(parts, None)
        while data is not None:
            upload.check(data)
            following = next(parts, None)
            if following is None:
                upload.check_end()
            self._call("upload_part", partial(upload.send, data, following is None), resource)
            data = following

    def _list(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        return self._gcs.list_page(bucket, prefix, cursor, page_size)

    def _remove(self, bucket: str, key: str) -> None:
        self._gcs.remove(bucket, key)

    def _buckets(self) -> list[str]:
        return self._gcs.buckets()

    def _presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        return self._gcs.presign(bucket, key, expiration, method)
