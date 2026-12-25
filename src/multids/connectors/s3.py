from __future__ import annotations

import asyncio
import inspect
import json
import os
import tempfile
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any, AsyncIterable, AsyncIterator, Callable, Dict, Iterable, List, Mapping, Optional, Tuple

from ..batches import aiter_batches
from ..contracts import (
    BulkWriteResult,
    Capabilities,
    ObjectInfo,
    ObjectPage,
    ObjectRef,
    PoolConfig,
    SchemaDescription,
    WriteResult,
    check_conflict_resolution,
)
from ..error_mapping import map_botocore_error
from ..errors import ConnectorDependencyError
from ..interfaces import AsyncConnectorContext, Connector, ContentHook, Readable, Writable
from ..reliability import RetryConfig, is_connection_failure, run_operation
from ..schema import object_from_record
from ..telemetry import Telemetry

ProgressCallback = Callable[[int, int], Any]
OverallProgressCallback = Callable[[int, Optional[int]], Any]

_BACKEND = "s3"

#: S3 accepts at most this many keys in one delete request.
_MAX_DELETE_KEYS = 1_000


async def _close_stream(stream: Any) -> None:
    """Close an aiobotocore streaming body.

    ``StreamingBody.close()`` is async on some aiobotocore versions and sync on
    others; support both without assuming.
    """
    closer = stream.close()
    if inspect.isawaitable(closer):
        await closer


class S3Connector(AsyncConnectorContext, Connector, Readable, Writable):
    """
    Async S3 connector with streaming reads and multipart uploads.

    Features:
    - Streaming reads via `read_stream`/`read_bytes`.
    - Multipart uploads with concurrent part uploads.
    - Disk-backed staging for very large parts.
    - Checkpointing to resume multipart uploads.
    - Part-level and overall progress callbacks.
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        aws_region: Optional[str] = None,
        part_size: int = 8 * 1024 * 1024,
        max_concurrency: int = 4,
        spill_to_disk_threshold: int = 32 * 1024 * 1024,
        enforce_min_part_size: bool = False,
        min_multipart_upload_size: int = 5 * 1024 * 1024,
        region_name: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 300.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        if aws_region and region_name and aws_region != region_name:
            raise ValueError("aws_region and region_name must match when both are provided")
        self._region = region_name or aws_region
        self._endpoint_url = endpoint_url
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()
        self._pool_config = pool_config
        self._clients: Dict[asyncio.AbstractEventLoop, asyncio.Future] = {}
        # Lazy-import aioboto3 to avoid import-time dependency issues during tests.
        try:
            import aioboto3 as _aioboto3

            self._aioboto3 = _aioboto3
            self._session = _aioboto3.Session()
        except Exception:
            self._aioboto3 = None
            self._session = None
        if enforce_min_part_size:
            self.part_size = max(part_size, 5 * 1024 * 1024)
        else:
            self.part_size = part_size
        self.max_concurrency = max(1, max_concurrency)
        self.spill_to_disk_threshold = max(spill_to_disk_threshold, self.part_size)
        # threshold before switching from single PUT to multipart upload
        self.min_multipart_upload_size = max(0, int(min_multipart_upload_size))

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(
            read=True,
            write=True,
            streaming=True,
            bulk_write=False,
            transactions=False,
            upsert=False,
        )

    def _require_client(self) -> None:
        if self._session is None:
            raise ConnectorDependencyError("aioboto3 is required; install it with `pip install multids[s3]`")

    @asynccontextmanager
    async def _client_cm(self) -> AsyncIterator[Any]:
        """Lend the S3 client, which is created on first use and kept until :meth:`close`.

        Its connections stay open between operations. A client belongs to one event loop, so there is one for each.
        """
        loop = asyncio.get_running_loop()
        entry = self._clients.get(loop)
        if entry is None:
            for old in [old for old in self._clients if old.is_closed()]:
                del self._clients[old]
            entry = self._clients[loop] = asyncio.ensure_future(self._open_client())
        try:
            # A cancelled caller must not cancel the client that others wait for.
            client = (await asyncio.shield(entry))[0]
        except BaseException:
            if entry.done() and (entry.cancelled() or entry.exception()) and self._clients.get(loop) is entry:
                del self._clients[loop]
            raise
        yield client

    async def _open_client(self) -> tuple[Any, Any]:
        kwargs: Dict[str, Any] = {"region_name": self._region}
        if self._endpoint_url:
            kwargs["endpoint_url"] = self._endpoint_url
        if self._pool_config is not None:
            from botocore.config import Config

            kwargs["config"] = Config(max_pool_connections=self._pool_config.max_size)
        manager = self._session.client("s3", **kwargs)
        return await manager.__aenter__(), manager

    async def close(self) -> None:
        """Close the connections. The connector opens new ones when it is used again."""
        entry = self._clients.pop(asyncio.get_running_loop(), None)
        if entry is not None:
            _, manager = await entry
            await manager.__aexit__(None, None, None)

    async def list_objects(
        self, bucket: str, prefix: str = "", page_size: Optional[int] = None
    ) -> AsyncIterator[Dict[str, Any]]:
        """Yield object metadata under a prefix, fetching additional pages automatically."""
        if not bucket:
            raise ValueError("bucket is required for S3Connector")
        self._require_client()
        async with self._client_cm() as client:
            paginator = client.get_paginator("list_objects_v2")
            kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
            if page_size:
                kwargs["PaginationConfig"] = {"PageSize": page_size}
            async for page in paginator.paginate(**kwargs):
                for obj in page.get("Contents", []):
                    yield obj

    async def list_keys(self, bucket: str, prefix: str = "", page_size: Optional[int] = None) -> AsyncIterator[str]:
        """Yield object keys; a concise counterpart to :meth:`list_objects`."""
        async for obj in self.list_objects(bucket, prefix, page_size):
            yield obj["Key"]

    async def delete_object(self, bucket: str, key: str) -> None:
        """Delete one S3 object."""
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")
        self._require_client()

        async def run() -> None:
            try:
                async with self._client_cm() as client:
                    await client.delete_object(Bucket=bucket, Key=key)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.delete_object") from exc

        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.delete_object",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )

    async def delete_objects(self, bucket: str, keys: Iterable[str] | AsyncIterable[str]) -> BulkWriteResult:
        """Delete many S3 objects, with up to 1,000 keys per request.

        ``keys`` can be the result of :meth:`list_keys`. Like S3 itself, this
        counts a key that does not exist as deleted. Keys that S3 refused to
        delete are listed in ``failed_items`` as ``{"key", "code", "message"}``;
        the others are deleted all the same.
        """
        if not bucket:
            raise ValueError("bucket is required for S3Connector")
        self._require_client()

        async def delete(batch: list[str]) -> list[dict[str, Any]]:
            try:
                async with self._client_cm() as client:
                    response = await client.delete_objects(
                        Bucket=bucket, Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True}
                    )
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.delete_objects") from exc
            return [
                {"key": error.get("Key"), "code": error.get("Code"), "message": error.get("Message")}
                for error in response.get("Errors", [])
            ]

        count = 0
        failures: list[dict[str, Any]] = []
        async for batch in aiter_batches(keys, _MAX_DELETE_KEYS):
            failures += await run_operation(
                partial(delete, batch),
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="s3.delete_objects",
                telemetry=self.telemetry,
                resource=bucket,
                retry_if=is_connection_failure,
            )
            count += len(batch)
        return BulkWriteResult(items_written=count - len(failures), failed_items=tuple(failures))

    @staticmethod
    def _bucket(ref: ObjectRef) -> str:
        if not ref.container:
            raise ValueError("ObjectRef.container is required for S3")
        return ref.container

    async def read_object(self, ref: ObjectRef) -> bytes:
        return await self.read_bytes(self._bucket(ref), ref.key)

    async def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        await self.write_bytes(data, self._bucket(ref), ref.key)
        return WriteResult(bytes_written=len(data))

    async def list_buckets(self) -> list[str]:
        """List all S3 bucket names accessible to this connector."""
        self._require_client()
        async with self._client_cm() as client:
            response = await client.list_buckets()
        return [b["Name"] for b in response.get("Buckets", [])]

    async def generate_presigned_url(
        self,
        bucket: str,
        key: str,
        expiration: int = 3600,
        method: str = "GET",
    ) -> str:
        """Generate a presigned URL for an S3 object.

        Args:
            bucket: S3 bucket name.
            key: Object key.
            expiration: URL expiration in seconds (default 3600).
            method: HTTP method, ``"GET"`` or ``"PUT"`` (default ``"GET"``).

        Returns:
            A presigned URL string.
        """
        if not bucket or not key:
            raise ValueError("bucket and key are required for generate_presigned_url")
        self._require_client()
        client_method = "get_object" if method.upper() == "GET" else "put_object"
        async with self._client_cm() as client:
            url = await client.generate_presigned_url(
                ClientMethod=client_method,
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=expiration,
            )
        return url

    async def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        bucket = self._bucket(prefix)
        self._require_client()

        async def run() -> ObjectPage:
            try:
                async with self._client_cm() as client:
                    kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": prefix.key, "MaxKeys": page_size}
                    if cursor:
                        kwargs["ContinuationToken"] = cursor
                    response = await client.list_objects_v2(**kwargs)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.list_object_page") from exc
            items = tuple(
                ObjectInfo(item["Key"], item.get("Size"), item.get("LastModified"), item.get("ETag"))
                for item in response.get("Contents", [])
            )
            return ObjectPage(items=items, next_cursor=response.get("NextContinuationToken"))

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.list_object_page",
            telemetry=self.telemetry,
            resource=bucket,
            retry_if=is_connection_failure,
        )

    async def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        await self.delete_object(self._bucket(ref), ref.key)
        return WriteResult(items_written=1)

    async def read_stream(
        self,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> AsyncIterator[bytes]:
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")
        self._require_client()
        async with self._client_cm() as client:

            async def get() -> Any:
                try:
                    return await client.get_object(Bucket=bucket, Key=key)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_botocore_error(exc, backend=_BACKEND, operation="s3.get_object") from exc

            obj = await run_operation(
                get,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="s3.get_object",
                telemetry=self.telemetry,
                resource=f"{bucket}/{key}",
                retry_if=is_connection_failure,
            )
            stream = obj["Body"]
            try:
                if hook:
                    # Hook is responsible for yielding chunks.
                    # Use 'await' to allow hook to initialize/wrap the stream
                    # Then iterate over the result.
                    async for chunk in await hook.post_read(stream):
                        yield chunk
                else:
                    while True:
                        chunk = await stream.read(self.part_size)
                        if not chunk:
                            break
                        yield chunk
            finally:
                await _close_stream(stream)

    async def read_bytes(
        self,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> bytes:
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")
        # Do NOT pass hook to read_stream, we apply it here on the full bytes
        buf = bytearray()
        async for chunk in self.read_stream(bucket, key):
            buf.extend(chunk)
        data = bytes(buf)
        if hook:
            data = await hook.post_read(data)
        return data

    async def read_json(
        self,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
    ) -> Any:
        """Read a JSON object from S3."""
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")
        # Do NOT pass hook to read_bytes, we apply it here on the object
        data = await self.read_bytes(bucket, key)
        obj = json.loads(data.decode("utf-8"))
        if hook:
            obj = await hook.post_read(obj)
        return obj

    async def write_json(
        self,
        data: Any,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        indent: int = 2,
        hook: Optional[ContentHook] = None,
    ) -> None:
        """Write a JSON object to S3."""
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")

        if hook:
            data = await hook.pre_write(data)

        content = json.dumps(data, ensure_ascii=False, indent=indent)
        # Do NOT pass hook to write_bytes
        await self.write_bytes(content.encode("utf-8"), bucket, key)

    def _save_checkpoint(self, checkpoint_file: Path, data: dict) -> None:
        if checkpoint_file is None:
            return
        checkpoint_file.parent.mkdir(parents=True, exist_ok=True)
        with open(checkpoint_file, "w", encoding="utf-8") as f:
            json.dump(data, f)

    def _load_checkpoint(self, checkpoint_file: Path) -> Optional[dict]:
        if checkpoint_file is None or not checkpoint_file.exists():
            return None
        try:
            return json.loads(checkpoint_file.read_text(encoding="utf-8"))
        except Exception:
            return None

    async def _resume_upload(
        self, client: Any, bucket: str, key: str, checkpoint_file: Optional[Path]
    ) -> Tuple[Optional[str], List[Dict[str, Any]], int, int]:
        upload_id = None
        parts: List[Dict[str, Any]] = []
        part_no = 1
        uploaded_bytes = 0

        if not checkpoint_file or not checkpoint_file.exists():
            return upload_id, parts, part_no, uploaded_bytes

        chk = self._load_checkpoint(checkpoint_file)
        if chk and chk.get("bucket") == bucket and chk.get("key") == key and chk.get("upload_id"):
            upload_id = chk["upload_id"]
            try:
                listed = await client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
                existing = {int(p["PartNumber"]): p for p in listed.get("Parts", [])}
                for partnum, info in existing.items():
                    parts.append({"ETag": info["ETag"], "PartNumber": partnum, "size": int(info.get("Size", 0) or 0)})
                    uploaded_bytes += int(info.get("Size", 0) or 0)
            except Exception:
                for p in chk.get("parts", []):
                    parts.append(p)
                    uploaded_bytes += int(p.get("size", 0) or 0)
            if parts:
                part_no = max(int(p["PartNumber"]) for p in parts) + 1

        return upload_id, parts, part_no, uploaded_bytes

    async def _upload_part_from_bytes(
        self,
        client: Any,
        bucket: str,
        key: str,
        upload_id: str,
        part_number: int,
        data: bytes,
        semaphore: asyncio.Semaphore,
        progress_callback: Optional[ProgressCallback],
    ) -> Dict[str, Any]:
        async with semaphore:

            async def run() -> Dict[str, Any]:
                try:
                    return await client.upload_part(
                        Bucket=bucket, Key=key, PartNumber=part_number, UploadId=upload_id, Body=data
                    )
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_botocore_error(exc, backend=_BACKEND, operation="s3.upload_part") from exc

            resp = await run_operation(
                run,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="s3.upload_part",
                telemetry=self.telemetry,
                resource=f"{bucket}/{key}",
                retry_if=is_connection_failure,
            )
            if progress_callback:
                progress_callback(part_number, len(data))
            return {"ETag": resp["ETag"], "PartNumber": part_number, "size": len(data)}

    async def _upload_part_from_file(
        self,
        client: Any,
        bucket: str,
        key: str,
        upload_id: str,
        part_number: int,
        path: str,
        semaphore: asyncio.Semaphore,
        progress_callback: Optional[ProgressCallback],
    ) -> Dict[str, Any]:
        async with semaphore:

            async def run() -> Dict[str, Any]:
                try:
                    with open(path, "rb") as fh:
                        return await client.upload_part(
                            Bucket=bucket, Key=key, PartNumber=part_number, UploadId=upload_id, Body=fh
                        )
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_botocore_error(exc, backend=_BACKEND, operation="s3.upload_part") from exc

            resp = await run_operation(
                run,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="s3.upload_part",
                telemetry=self.telemetry,
                resource=f"{bucket}/{key}",
                retry_if=is_connection_failure,
            )
            size = os.path.getsize(path)
            if progress_callback:
                progress_callback(part_number, size)
            return {"ETag": resp["ETag"], "PartNumber": part_number, "size": size}

    async def _create_multipart_upload(self, client: Any, bucket: str, key: str) -> str:
        async def run() -> Any:
            try:
                return await client.create_multipart_upload(Bucket=bucket, Key=key)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.create_multipart_upload") from exc

        mpu = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.create_multipart_upload",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )
        return mpu["UploadId"]

    async def _put_object(self, client: Any, bucket: str, key: str, body: bytes) -> None:
        async def run() -> Any:
            try:
                return await client.put_object(Bucket=bucket, Key=key, Body=body)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.put_object") from exc

        await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.put_object",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )

    async def write_stream(  # noqa: C901
        self,
        stream: AsyncIterator[bytes],
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
        *args: Any,
        progress_callback: Optional[ProgressCallback] = None,
        overall_progress: Optional[OverallProgressCallback] = None,
        resume: bool = False,
        checkpoint_path: Optional[str] = None,
        force_multipart: bool = False,
        **kwargs: Any,
    ) -> None:
        """Write an async byte stream to S3 with resumable multipart support.

        If `resume` is True and `checkpoint_path` points to a valid checkpoint file,
        the upload will attempt to resume from the recorded `upload_id` and parts.
        """
        if not bucket or not key:
            raise ValueError("bucket and key are required for S3Connector")
        self._require_client()
        async with self._client_cm() as client:
            part_no = 1
            upload_id: Optional[str] = None
            parts: List[Dict[str, Any]] = []
            tasks: List[asyncio.Task] = []
            tmp_files: List[str] = []

            uploaded_bytes = 0
            checkpoint_file: Optional[Path] = Path(checkpoint_path) if checkpoint_path else None

            if resume:
                upload_id, parts, part_no, uploaded_bytes = await self._resume_upload(
                    client, bucket, key, checkpoint_file
                )

            semaphore = asyncio.Semaphore(self.max_concurrency)
            buffer = bytearray()
            try:
                async for chunk in stream:
                    buffer.extend(chunk)
                    if upload_id is None:
                        if force_multipart:
                            upload_id = await self._create_multipart_upload(client, bucket, key)
                        else:
                            if uploaded_bytes + len(buffer) < self.min_multipart_upload_size:
                                continue
                            upload_id = await self._create_multipart_upload(client, bucket, key)

                    if len(buffer) >= self.part_size:
                        if len(buffer) >= self.spill_to_disk_threshold:
                            tf = tempfile.NamedTemporaryFile(delete=False)
                            tf.write(bytes(buffer))
                            tf.close()
                            tmp_files.append(tf.name)
                            task = asyncio.create_task(
                                self._upload_part_from_file(
                                    client, bucket, key, upload_id, part_no, tf.name, semaphore, progress_callback
                                )
                            )
                        else:
                            task = asyncio.create_task(
                                self._upload_part_from_bytes(
                                    client,
                                    bucket,
                                    key,
                                    upload_id,
                                    part_no,
                                    bytes(buffer),
                                    semaphore,
                                    progress_callback,
                                )
                            )

                        tasks.append(task)
                        part_no += 1
                        buffer.clear()

                        if len(tasks) >= self.max_concurrency:
                            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                            for d in done:
                                res = d.result()
                                parts.append(res)
                                uploaded_bytes += int(res.get("size", 0) or 0)
                                if checkpoint_file is not None and upload_id is not None:
                                    self._save_checkpoint(
                                        checkpoint_file,
                                        {"bucket": bucket, "key": key, "upload_id": upload_id, "parts": parts},
                                    )
                                if overall_progress:
                                    overall_progress(uploaded_bytes, None)
                            tasks = list(pending)

                if upload_id is None:
                    await self._put_object(client, bucket, key, bytes(buffer))
                    if overall_progress:
                        overall_progress(len(buffer), len(buffer))
                    return

                if buffer:
                    if len(buffer) >= self.spill_to_disk_threshold:
                        tf = tempfile.NamedTemporaryFile(delete=False)
                        tf.write(bytes(buffer))
                        tf.close()
                        tmp_files.append(tf.name)
                        task = asyncio.create_task(
                            self._upload_part_from_file(
                                client, bucket, key, upload_id, part_no, tf.name, semaphore, progress_callback
                            )
                        )
                    else:
                        task = asyncio.create_task(
                            self._upload_part_from_bytes(
                                client, bucket, key, upload_id, part_no, bytes(buffer), semaphore, progress_callback
                            )
                        )
                    tasks.append(task)

                if tasks:
                    for t in asyncio.as_completed(tasks):
                        res = await t
                        parts.append(res)
                        uploaded_bytes += int(res.get("size", 0) or 0)
                        if checkpoint_file is not None and upload_id is not None:
                            self._save_checkpoint(
                                checkpoint_file,
                                {"bucket": bucket, "key": key, "upload_id": upload_id, "parts": parts},
                            )
                        if overall_progress:
                            overall_progress(uploaded_bytes, None)

                parts_sorted = sorted(parts, key=lambda p: int(p["PartNumber"]))
                # The internal part dicts carry a "size" key for byte accounting and
                # checkpointing. S3's CompleteMultipartUpload rejects unknown keys, so
                # send only the fields the API accepts.
                api_parts = [{k: v for k, v in p.items() if k != "size"} for p in parts_sorted]

                async def complete() -> None:
                    try:
                        await client.complete_multipart_upload(
                            Bucket=bucket,
                            Key=key,
                            UploadId=upload_id,
                            MultipartUpload={"Parts": api_parts},
                        )
                    except ConnectorDependencyError:
                        raise
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        raise map_botocore_error(
                            exc, backend=_BACKEND, operation="s3.complete_multipart_upload"
                        ) from exc

                await run_operation(
                    complete,
                    config=self.retry_config,
                    backend=_BACKEND,
                    operation_name="s3.complete_multipart_upload",
                    telemetry=self.telemetry,
                    resource=f"{bucket}/{key}",
                    retry_if=is_connection_failure,
                )

                if checkpoint_file is not None and checkpoint_file.exists():
                    try:
                        checkpoint_file.unlink()
                    except Exception:
                        pass
            except Exception:
                if upload_id is not None and checkpoint_file is not None:
                    # Resumable: persist state so a retry can continue from here.
                    try:
                        self._save_checkpoint(
                            checkpoint_file,
                            {"bucket": bucket, "key": key, "upload_id": upload_id, "parts": parts},
                        )
                    except Exception:
                        pass
                else:
                    # Non-resumable: clean up the incomplete multipart upload so we
                    # do not leave orphaned parts (and do not silently lose data).
                    if upload_id is not None:
                        try:

                            async def abort() -> None:
                                try:
                                    await client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
                                except ConnectorDependencyError:
                                    raise
                                except asyncio.CancelledError:
                                    raise
                                except Exception as exc:
                                    raise map_botocore_error(
                                        exc, backend=_BACKEND, operation="s3.abort_multipart_upload"
                                    ) from exc

                            await run_operation(
                                abort,
                                config=self.retry_config,
                                backend=_BACKEND,
                                operation_name="s3.abort_multipart_upload",
                                telemetry=self.telemetry,
                                resource=f"{bucket}/{key}",
                                retry_if=is_connection_failure,
                            )
                        except Exception:
                            pass
                raise
            finally:
                for p in tmp_files:
                    try:
                        os.unlink(p)
                    except Exception:
                        pass

    async def write_bytes(
        self,
        data: bytes,
        bucket: Optional[str] = None,
        key: Optional[str] = None,
        hook: Optional[ContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        if hook:
            data = await hook.pre_write(data)

        async def gen() -> AsyncIterator[bytes]:
            yield data

        await self.write_stream(gen(), bucket, key, *args, **kwargs)

    async def read(self, target: str, /, **params: Any) -> Any:
        """Read data from ``target`` (S3 object key). Returns bytes."""
        bucket = params.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for S3Connector.read")
        return await self.read_bytes(bucket, target)

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write ``data`` to ``target`` (S3 object key). Returns a :class:`WriteResult`."""
        bucket = kwargs.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for S3Connector.write")
        if isinstance(data, str):
            data = data.encode("utf-8")
        await self.write_bytes(data, bucket, target)
        return WriteResult(bytes_written=len(data))

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Write each record as one S3 object, named by its ``key`` or ``id``, under the prefix ``target``.

        A record without either raises ``ValueError``.
        """
        bucket = kwargs.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for S3Connector.bulk_write")
        count = 0
        for record in records:
            key, data = object_from_record(target, record)
            await self.write_bytes(data, bucket, key)
            count += 1
        return BulkWriteResult(items_written=count)

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the object identified by ``id`` in ``target`` bucket."""
        bucket = kwargs.pop("bucket", None) or target
        await self.delete_object(bucket, id)
        return WriteResult(items_written=1)

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Insert or update records (S3 overwrites existing keys with same name).

        Kwargs
        ------
        bucket : str
            Required.
        upsert_mode : str
            ``"insert_or_update"`` or ``"replace"`` (both overwrite by key).
            ``"ignore"`` is not supported server-side and raises ``ValueError``.
        conflict_columns : list[str]
            Ignored for S3 (uses object key as the conflict key).
        conflict_resolution : str
            ``"latest_wins"`` (default); ``"skip"`` is not supported server-side
            and raises ``ValueError``.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        bucket = kwargs.pop("bucket", None)
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        if upsert_mode == "ignore":
            raise ValueError("S3 does not support upsert_mode 'ignore' without a preceding HEAD check")
        check_conflict_resolution(conflict_resolution)
        if conflict_resolution == "skip":
            raise ValueError("S3 does not support conflict_resolution 'skip'")
        if conflict_columns:
            raise ValueError("S3 does not support conflict_columns (uses object key)")
        return await self.bulk_write(target, records, bucket=bucket)

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Object storage has no fixed schema; return an empty schema description."""
        return SchemaDescription(target=target, backend="s3", fields=())

    async def ping(self) -> bool:
        """Check AWS connectivity by listing buckets."""
        try:
            if self._session is None:
                return False
            async with self._client_cm() as client:
                await client.list_buckets()
            return True
        except Exception:
            return False
