import json
from functools import partial
from itertools import chain
from typing import Any, Iterable, Iterator, Mapping, Optional

try:
    import boto3
except ImportError:
    boto3 = None

from ...batches import iter_batches
from ...contracts import (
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
from ...error_mapping import map_botocore_error
from ...errors import ConnectorDependencyError
from ...interfaces import SyncConnector, SyncConnectorContext, SyncContentHook, SyncReadable, SyncWritable
from ...reliability import RetryConfig, is_connection_failure, run_operation_sync
from ...schema import object_from_record
from ...telemetry import Telemetry
from .._uploads import UploadCheckpoint, digest_of, split

_BACKEND = "s3"

#: S3 accepts at most this many keys in one delete request.
_MAX_DELETE_KEYS = 1_000


class IteratorFile:
    """Helper to convert an iterator of bytes into a file-like object for boto3."""

    def __init__(self, iterator):
        self._iterator = iterator
        self._buffer = b""

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""

        # If we have enough in buffer, return it
        if 0 < size <= len(self._buffer):
            ret = self._buffer[:size]
            self._buffer = self._buffer[size:]
            return ret

        # Consume iterator
        try:
            while size < 0 or len(self._buffer) < size:
                chunk = next(self._iterator)
                self._buffer += chunk
        except StopIteration:
            pass

        if size < 0:
            ret = self._buffer
            self._buffer = b""
            return ret
        else:
            ret = self._buffer[:size]
            self._buffer = self._buffer[size:]
            return ret


class SyncS3Connector(SyncConnectorContext, SyncConnector, SyncReadable, SyncWritable):
    """
    Synchronous S3 Connector using boto3.
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        region_name: str = "eu-central-1",
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        session_token: Optional[str] = None,
        profile_name: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
        part_size: int = 8 * 1024 * 1024,
    ):
        if boto3 is None:
            raise ImportError("boto3 is required for SyncS3Connector. Install with `pip install multids[sync]`")

        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff)
        self.part_size = part_size
        self.telemetry = telemetry or Telemetry()
        self._session = boto3.Session(
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            aws_session_token=session_token,
            profile_name=profile_name,
            region_name=region_name,
        )
        client_kwargs: dict[str, Any] = {}
        if endpoint_url:
            client_kwargs["endpoint_url"] = endpoint_url
        if pool_config is not None:
            from botocore.config import Config

            client_kwargs["config"] = Config(max_pool_connections=pool_config.max_size)
        self._client = self._session.client("s3", **client_kwargs)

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

    def close(self) -> None:
        if self._client:
            self._client.close()
            self._client = None

    def ping(self) -> bool:
        try:
            # Simple list buckets as a connectivity check
            self._client.list_buckets()
            return True
        except Exception:
            return False

    def list_buckets(self) -> list[str]:
        """List all S3 bucket names accessible to this connector."""
        response = self._client.list_buckets()
        return [b["Name"] for b in response.get("Buckets", [])]

    def generate_presigned_url(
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
        client_method = "get_object" if method.upper() == "GET" else "put_object"
        url = self._client.generate_presigned_url(
            ClientMethod=client_method,
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=expiration,
        )
        return url

    def list_objects(self, bucket: str, prefix: str = "", page_size: Optional[int] = None) -> Iterator[dict[str, Any]]:
        """Yield object metadata under a prefix, fetching additional pages automatically."""
        if not bucket:
            raise ValueError("bucket is required")
        paginator = self._client.get_paginator("list_objects_v2")
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if page_size:
            kwargs["PaginationConfig"] = {"PageSize": page_size}
        for page in paginator.paginate(**kwargs):
            yield from page.get("Contents", [])

    def list_keys(self, bucket: str, prefix: str = "", page_size: Optional[int] = None) -> Iterator[str]:
        """Yield object keys; a concise counterpart to :meth:`list_objects`."""
        yield from (obj["Key"] for obj in self.list_objects(bucket, prefix, page_size))

    def delete_object(self, bucket: str, key: str) -> None:
        """Delete one S3 object."""
        if not bucket or not key:
            raise ValueError("bucket and key are required")

        def run() -> Any:
            try:
                return self._client.delete_object(Bucket=bucket, Key=key)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.delete_object") from exc

        run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.delete_object",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )

    def delete_objects(self, bucket: str, keys: Iterable[str]) -> BulkWriteResult:
        """Delete many S3 objects, with up to 1,000 keys per request.

        ``keys`` can be the result of :meth:`list_keys`. Like S3 itself, this
        counts a key that does not exist as deleted. Keys that S3 refused to
        delete are listed in ``failed_items`` as ``{"key", "code", "message"}``;
        the others are deleted all the same.
        """
        if not bucket:
            raise ValueError("bucket is required")

        def delete(batch: list[str]) -> list[dict[str, Any]]:
            try:
                response = self._client.delete_objects(
                    Bucket=bucket, Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True}
                )
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.delete_objects") from exc
            return [
                {"key": error.get("Key"), "code": error.get("Code"), "message": error.get("Message")}
                for error in response.get("Errors", [])
            ]

        count = 0
        failures: list[dict[str, Any]] = []
        for batch in iter_batches(keys, _MAX_DELETE_KEYS):
            failures += run_operation_sync(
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

    def read_object(self, ref: ObjectRef) -> bytes:
        return self.read_bytes(self._bucket(ref), ref.key)

    def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        self.write_bytes(data, self._bucket(ref), ref.key)
        return WriteResult(bytes_written=len(data))

    def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")

        def run() -> ObjectPage:
            try:
                kwargs: dict[str, Any] = {
                    "Bucket": self._bucket(prefix),
                    "Prefix": prefix.key,
                    "MaxKeys": page_size,
                }
                if cursor:
                    kwargs["ContinuationToken"] = cursor
                response = self._client.list_objects_v2(**kwargs)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.list_object_page") from exc
            items = tuple(
                ObjectInfo(item["Key"], item.get("Size"), item.get("LastModified"), item.get("ETag"))
                for item in response.get("Contents", [])
            )
            return ObjectPage(items=items, next_cursor=response.get("NextContinuationToken"))

        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.list_object_page",
            telemetry=self.telemetry,
            resource=self._bucket(prefix),
            retry_if=is_connection_failure,
        )

    def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        self.delete_object(self._bucket(ref), ref.key)
        return WriteResult(items_written=1)

    def read_stream(
        self,
        bucket: str = "",
        key: str = "",
        chunk_size: int = 65536,
        hook: Optional[SyncContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> Iterator[bytes]:
        if not bucket or not key:
            raise ValueError("bucket and key are required")

        def run() -> Any:
            try:
                return self._client.get_object(Bucket=bucket, Key=key)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.get_object") from exc

        response = run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.get_object",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )
        stream = response["Body"]

        # If hook exists, it wraps the stream logic
        if hook:
            # hook.post_read should return an iterator if it wraps the stream
            # or we might need to apply it differently.
            # Protocol says: post_read(data). If data is stream, it transforms stream.
            yield from hook.post_read(stream)
        else:
            for chunk in stream.iter_chunks(chunk_size):
                yield chunk

    def read_bytes(
        self,
        bucket: str = "",
        key: str = "",
        hook: Optional[SyncContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> bytes:
        if not bucket or not key:
            raise ValueError("bucket and key are required")

        # Optimization: use read_stream to aggregate or direct get if small?
        # Let's use read_stream to be consistent
        buf = bytearray()
        for chunk in self.read_stream(bucket, key):
            buf.extend(chunk)
        data = bytes(buf)

        if hook:
            data = hook.post_read(data)
        return data

    def read_json(
        self,
        bucket: str,
        key: str,
        hook: Optional[SyncContentHook] = None,
    ) -> Any:
        # The hook receives the parsed object, not the bytes.
        obj = json.loads(self.read_bytes(bucket, key).decode("utf-8"))

        if hook:
            obj = hook.post_read(obj)
        return obj

    def write_stream(
        self,
        stream: Iterator[bytes],
        bucket: str = "",
        key: str = "",
        hook: Optional[SyncContentHook] = None,
        *args: Any,
        checkpoint_path: Optional[str] = None,
        resume: bool = False,
        **kwargs: Any,
    ) -> None:
        """Write a byte stream of any length, holding only a few parts in memory.

        With ``checkpoint_path``, the finished parts are recorded in a file.
        After an error, call the method again with ``resume=True``, the same
        ``checkpoint_path`` and the whole stream from its beginning. Parts that
        are stored already are compared and not sent again. A stream with other
        content raises ``ValueError``. Such an upload sends one part after the
        other.
        """
        if not bucket or not key:
            raise ValueError("bucket and key are required")

        if hook:
            stream = hook.pre_write(stream)

        if checkpoint_path:
            checkpoint = UploadCheckpoint(checkpoint_path, resume, f"s3://{bucket}/{key}", self.part_size)
            self._write_resumable(stream, bucket, key, checkpoint)
            return

        fileobj = IteratorFile(stream)

        def run() -> Any:
            try:
                return self._client.upload_fileobj(fileobj, bucket, key)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.upload_fileobj") from exc

        run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.upload_fileobj",
            telemetry=self.telemetry,
            # The stream is consumed by the first attempt; another one would store an incomplete object.
            retry=False,
            resource=f"{bucket}/{key}",
        )

    def _call(self, name: str, bucket: str, key: str, **params: Any) -> Any:
        """Call a method of the client for one object, and repeat it after a connection error."""

        def run() -> Any:
            try:
                return getattr(self._client, name)(Bucket=bucket, Key=key, **params)
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation=f"s3.{name}") from exc

        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name=f"s3.{name}",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )

    def _write_resumable(self, stream: Iterator[bytes], bucket: str, key: str, checkpoint: UploadCheckpoint) -> None:
        if checkpoint.upload is not None and not self._upload_exists(bucket, key, checkpoint.upload):
            checkpoint.restart()
        parts = split(stream, checkpoint.part_size)
        first = next(parts, b"")
        second = next(parts, None)
        if second is None and checkpoint.upload is None:
            self._call("put_object", bucket, key, Body=first)
            return

        upload_id = checkpoint.upload or self._call("create_multipart_upload", bucket, key)["UploadId"]
        checkpoint.start(upload_id)
        finished: list[dict[str, Any]] = []
        for number, data in enumerate(chain([first], [] if second is None else [second], parts), 1):
            digest = digest_of(data)
            stored = checkpoint.find(number, digest)
            if stored is None:
                sent = self._call("upload_part", bucket, key, UploadId=upload_id, PartNumber=number, Body=data)
                info = {"PartNumber": number, "ETag": sent["ETag"], "size": len(data)}
                checkpoint.add(number, digest, info)
            else:
                info = stored[1]
            finished.append({"PartNumber": number, "ETag": info["ETag"]})
        checkpoint.finish(len(finished))
        self._call("complete_multipart_upload", bucket, key, UploadId=upload_id, MultipartUpload={"Parts": finished})
        checkpoint.remove()

    def _upload_exists(self, bucket: str, key: str, upload_id: str) -> bool:
        """Whether an interrupted upload can be continued."""
        try:
            self._client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        except Exception as exc:
            response = getattr(exc, "response", None)
            return not isinstance(response, dict) or response.get("Error", {}).get("Code") != "NoSuchUpload"
        return True

    def write_bytes(
        self,
        data: bytes,
        bucket: str = "",
        key: str = "",
        hook: Optional[SyncContentHook] = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        if not bucket or not key:
            raise ValueError("bucket and key are required")

        if hook:
            data = hook.pre_write(data)

        # Direct put for bytes

        def run() -> Any:
            try:
                return self._client.put_object(Bucket=bucket, Key=key, Body=data)
            except ConnectorDependencyError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="s3.put_object") from exc

        run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="s3.put_object",
            telemetry=self.telemetry,
            resource=f"{bucket}/{key}",
            retry_if=is_connection_failure,
        )

    def write_json(
        self,
        data: Any,
        bucket: str,
        key: str,
        indent: int = 2,
        hook: Optional[SyncContentHook] = None,
    ) -> None:
        if hook:
            data = hook.pre_write(data)

        content = json.dumps(data, ensure_ascii=False, indent=indent)
        self.write_bytes(content.encode("utf-8"), bucket, key)

    def read(self, target: str, /, **params: Any) -> Any:
        """Read data from ``target`` (S3 object key). Returns bytes."""
        bucket = params.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for SyncS3Connector.read")
        return self.read_bytes(bucket, target)

    def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write ``data`` to ``target`` (S3 object key). Returns a :class:`WriteResult`."""
        bucket = kwargs.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for SyncS3Connector.write")
        if isinstance(data, str):
            data = data.encode("utf-8")
        self.write_bytes(data, bucket, target)
        return WriteResult(bytes_written=len(data))

    def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Write each record as one S3 object, named by its ``key`` or ``id``, under the prefix ``target``.

        A record without either raises ``ValueError``.
        """
        bucket = kwargs.pop("bucket", None)
        if not bucket:
            raise ValueError("bucket is required for SyncS3Connector.bulk_write")
        count = 0
        for record in records:
            key, data = object_from_record(target, record)
            self.write_bytes(data, bucket, key)
            count += 1
        return BulkWriteResult(items_written=count)

    def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the object identified by ``id`` in ``target`` bucket."""
        bucket = kwargs.pop("bucket", None) or target
        self.delete_object(bucket, id)
        return WriteResult(items_written=1)

    def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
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
        return self.bulk_write(target, records, bucket=bucket)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Object storage has no fixed schema; return an empty schema description."""
        return SchemaDescription(target=target, backend="s3", fields=())
