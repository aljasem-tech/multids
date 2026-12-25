"""Sync connector for Azure Blob Storage."""

from __future__ import annotations

import uuid
from functools import partial
from typing import Any, Iterator, Optional

from ...contracts import ObjectInfo, ObjectPage
from ...errors import ConnectorDependencyError, ConnectorOperationError
from ...telemetry import Telemetry
from .._uploads import UploadCheckpoint, digest_of
from ..azure_blob import _INSTALL_HINT, _MAX_BLOCKS, keep_staged, presign_blob
from ._object_store import SyncObjectStoreConnector


class SyncAzureBlobConnector(SyncObjectStoreConnector):
    """Synchronous Azure Blob Storage connector with the same methods as ``SyncS3Connector``.

    ``bucket`` is the Azure container. Pass either ``connection_string``, or
    ``account_url`` with a ``credential``: an account key, a SAS token, or a
    credential object from ``azure.identity``.

    Uploads larger than ``part_size`` are sent in blocks, one after
    the other. A blob can have 50,000 blocks, so increase ``part_size`` for
    blobs above 400 GB.
    """

    backend = "azure"

    def __init__(
        self,
        connection_string: Optional[str] = None,
        *,
        account_url: Optional[str] = None,
        credential: Any = None,
        part_size: int = 8 * 1024 * 1024,
        max_concurrency: int = 4,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 300.0,
        telemetry: Telemetry | None = None,
    ):
        super().__init__(
            part_size=part_size,
            max_concurrency=max_concurrency,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            max_backoff=max_backoff,
            timeout=timeout,
            telemetry=telemetry,
        )
        if bool(connection_string) == bool(account_url):
            raise ValueError("pass either connection_string or account_url")
        self._connection_string = connection_string
        self._account_url = account_url
        self._credential = credential
        self._client: Any = None

    def _service(self) -> Any:
        if self._client is None:
            try:
                from azure.storage.blob import BlobServiceClient
            except ImportError as exc:
                raise ConnectorDependencyError(_INSTALL_HINT) from exc
            # This library retries every request itself.
            options: dict[str, Any] = {"retry_total": 0}
            if self._connection_string:
                self._client = BlobServiceClient.from_connection_string(self._connection_string, **options)
            else:
                self._client = BlobServiceClient(self._account_url, credential=self._credential, **options)
        return self._client

    def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            client.close()

    def _head(self, bucket: str, key: str) -> tuple[int, Any]:
        properties = self._service().get_blob_client(bucket, key).get_blob_properties()
        return properties.size, properties.etag

    def _get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        blob = self._service().get_blob_client(bucket, key)
        from azure.core import MatchConditions

        download = blob.download_blob(
            offset=start, length=length, etag=version, match_condition=MatchConditions.IfNotModified
        )
        return download.readall()

    def _put(self, bucket: str, key: str, data: bytes) -> None:
        self._service().get_blob_client(bucket, key).upload_blob(data, overwrite=True)

    def _upload(self, bucket: str, key: str, parts: Iterator[bytes], checkpoint: Optional[UploadCheckpoint]) -> None:
        blob = self._service().get_blob_client(bucket, key)
        from azure.storage.blob import BlobBlock

        resource = f"{bucket}/{key}"
        if checkpoint is not None:
            if checkpoint.upload is not None:
                keep_staged(checkpoint, self._call("get_block_list", lambda: self._staged_blocks(blob), resource))
            checkpoint.start(checkpoint.upload or uuid.uuid4().hex)
        # Unique ids keep blocks of an earlier, failed upload out of this one.
        upload_id = checkpoint.upload if checkpoint else uuid.uuid4().hex
        block_ids: list[str] = []
        for number, part in enumerate(parts, 1):
            if number > _MAX_BLOCKS:
                raise ConnectorOperationError("the blob needs more than 50,000 blocks; increase part_size")
            digest = digest_of(part) if checkpoint else ""
            stored = checkpoint.find(number, digest) if checkpoint else None
            block_ids.append(stored[1] if stored else f"{upload_id}-{number:05d}")
            if stored is None:
                self._call("put_block", partial(blob.stage_block, block_ids[-1], part), resource)
                if checkpoint is not None:
                    checkpoint.add(number, digest, block_ids[-1])
        if checkpoint is not None:
            checkpoint.finish(len(block_ids))
        blocks = [BlobBlock(block_id=block_id) for block_id in block_ids]
        self._call("put_block_list", lambda: blob.commit_block_list(blocks), resource)

    @staticmethod
    def _staged_blocks(blob: Any) -> Any:
        try:
            return blob.get_block_list("uncommitted")[1]
        except Exception as exc:
            if getattr(exc, "status_code", None) == 404:
                return []
            raise

    def _list(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        blobs = (
            self._service()
            .get_container_client(bucket)
            .list_blobs(name_starts_with=prefix or None, results_per_page=page_size)
        )
        pages = blobs.by_page(cursor)
        items = tuple(
            [
                ObjectInfo(blob.name, blob.size, blob.last_modified, blob.etag)
                for page in _first(pages)
                for blob in page
            ]
        )
        return ObjectPage(items=items, next_cursor=pages.continuation_token or None)

    def _remove(self, bucket: str, key: str) -> None:
        try:
            self._service().get_blob_client(bucket, key).delete_blob()
        except Exception as exc:
            if getattr(exc, "error_code", None) != "BlobNotFound":
                raise

    def _buckets(self) -> list[str]:
        return [container.name for container in self._service().list_containers()]

    def _presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        return presign_blob(self._service(), bucket, key, expiration, method)


def _first(pages: Iterator[Any]) -> Iterator[Any]:
    """Yield only the first page."""
    for page in pages:
        yield page
        return
