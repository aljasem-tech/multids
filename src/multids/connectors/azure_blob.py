"""Async connector for Azure Blob Storage."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Optional

from ..contracts import ObjectInfo, ObjectPage
from ..errors import ConnectorDependencyError, ConnectorOperationError
from ..telemetry import Telemetry
from ._object_store import ObjectStoreConnector
from ._uploads import UploadCheckpoint, upload_parts

_INSTALL_HINT = "azure-storage-blob is required; install it with `pip install multids[azure]`"

#: Azure accepts at most this many blocks in one blob.
_MAX_BLOCKS = 50_000


def presign_blob(service: Any, bucket: str, key: str, expiration: int, method: str) -> str:
    """Create a URL with a shared access signature. This needs no request."""
    from azure.storage.blob import BlobSasPermissions, generate_blob_sas

    account_key = getattr(service.credential, "account_key", None)
    if not account_key:
        raise ConnectorOperationError(
            "Azure presigned URLs need a connection string or credential with an account key"
        )
    permission = BlobSasPermissions(read=True) if method == "GET" else BlobSasPermissions(create=True, write=True)
    signature = generate_blob_sas(
        account_name=service.account_name,
        container_name=bucket,
        blob_name=key,
        account_key=account_key,
        permission=permission,
        expiry=datetime.now(timezone.utc) + timedelta(seconds=expiration),
    )
    return f"{service.get_blob_client(bucket, key).url}?{signature}"


def keep_staged(checkpoint: UploadCheckpoint, blocks: Any) -> None:
    """Forget parts that Azure has removed, which happens after a week or when the blob is written otherwise."""
    staged = {block.id for block in blocks}
    checkpoint.parts = {number: part for number, part in checkpoint.parts.items() if part[1] in staged}


class AzureBlobConnector(ObjectStoreConnector):
    """Async Azure Blob Storage connector with the same methods as ``S3Connector``.

    ``bucket`` is the Azure container. Pass either ``connection_string``, or
    ``account_url`` with a ``credential``: an account key, a SAS token, or a
    credential object from ``azure.identity.aio``.

    Uploads larger than ``part_size`` are sent in blocks, up to
    ``max_concurrency`` at a time. A blob can have 50,000 blocks, so increase
    ``part_size`` for blobs above 400 GB.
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
                from azure.storage.blob.aio import BlobServiceClient
            except ImportError as exc:
                raise ConnectorDependencyError(_INSTALL_HINT) from exc
            # This library retries every request itself.
            options: dict[str, Any] = {"retry_total": 0}
            if self._connection_string:
                self._client = BlobServiceClient.from_connection_string(self._connection_string, **options)
            else:
                self._client = BlobServiceClient(self._account_url, credential=self._credential, **options)
        return self._client

    async def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.close()

    async def _head(self, bucket: str, key: str) -> tuple[int, Any]:
        properties = await self._service().get_blob_client(bucket, key).get_blob_properties()
        return properties.size, properties.etag

    async def _get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        blob = self._service().get_blob_client(bucket, key)
        from azure.core import MatchConditions

        download = await blob.download_blob(
            offset=start, length=length, etag=version, match_condition=MatchConditions.IfNotModified
        )
        return await download.readall()

    async def _put(self, bucket: str, key: str, data: bytes) -> None:
        await self._service().get_blob_client(bucket, key).upload_blob(data, overwrite=True)

    async def _upload(
        self, bucket: str, key: str, parts: AsyncIterator[bytes], checkpoint: Optional[UploadCheckpoint]
    ) -> None:
        blob = self._service().get_blob_client(bucket, key)
        from azure.storage.blob import BlobBlock

        resource = f"{bucket}/{key}"
        if checkpoint is not None:
            if checkpoint.upload is not None:
                blocks = await self._call("get_block_list", lambda: self._staged_blocks(blob), resource)
                keep_staged(checkpoint, blocks)
            checkpoint.start(checkpoint.upload or uuid.uuid4().hex)
        # Unique ids keep blocks of an earlier, failed upload out of this one.
        upload_id = checkpoint.upload if checkpoint else uuid.uuid4().hex

        async def stage(number: int, data: bytes) -> str:
            if number > _MAX_BLOCKS:
                raise ConnectorOperationError("the blob needs more than 50,000 blocks; increase part_size")
            block_id = f"{upload_id}-{number:05d}"
            await self._call("put_block", lambda: blob.stage_block(block_id, data), resource)
            return block_id

        block_ids = await upload_parts(parts, stage, self.max_concurrency, checkpoint)
        committed = [BlobBlock(block_id=block_id) for block_id in block_ids]
        await self._call("put_block_list", lambda: blob.commit_block_list(committed), resource)

    @staticmethod
    async def _staged_blocks(blob: Any) -> Any:
        try:
            return (await blob.get_block_list("uncommitted"))[1]
        except Exception as exc:
            if getattr(exc, "status_code", None) == 404:
                return []
            raise

    async def _list(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        blobs = (
            self._service()
            .get_container_client(bucket)
            .list_blobs(name_starts_with=prefix or None, results_per_page=page_size)
        )
        pages = blobs.by_page(cursor)
        items = tuple(
            [
                ObjectInfo(blob.name, blob.size, blob.last_modified, blob.etag)
                async for page in _first(pages)
                async for blob in page
            ]
        )
        return ObjectPage(items=items, next_cursor=pages.continuation_token or None)

    async def _remove(self, bucket: str, key: str) -> None:
        try:
            await self._service().get_blob_client(bucket, key).delete_blob()
        except Exception as exc:
            if getattr(exc, "error_code", None) != "BlobNotFound":
                raise

    async def _buckets(self) -> list[str]:
        return [container.name async for container in self._service().list_containers()]

    async def _presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        return presign_blob(self._service(), bucket, key, expiration, method)


async def _first(pages: AsyncIterator[Any]) -> AsyncIterator[Any]:
    """Yield only the first page."""
    async for page in pages:
        yield page
        return
