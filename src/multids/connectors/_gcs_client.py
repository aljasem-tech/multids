"""Blocking Google Cloud Storage operations, shared by the async and the sync connector.

Google's client library has no async version for normal buckets, so the async connector runs these
functions in threads.
"""

from __future__ import annotations

import threading
from datetime import timedelta
from typing import Any, Callable, Optional

from ..contracts import ObjectInfo, ObjectPage
from ..errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorOperationError
from ._uploads import UploadCheckpoint, digest_of

_INSTALL_HINT = "google-cloud-storage is required; install it with `pip install multids[gcs]`"

#: Google requires that the parts of an upload are a multiple of this size.
_PART_MULTIPLE = 256 * 1024


class PartReader:
    """A file object for the upload, fed by a function that returns the next part or ``None`` at the end."""

    def __init__(self, next_part: Callable[[], Optional[bytes]]):
        self._next_part = next_part
        self._buffer = bytearray()
        self._position = 0
        self._finished = False
        #: The error raised by the caller's own stream, if any.
        self.source_error: BaseException | None = None

    def tell(self) -> int:
        return self._position

    def read(self, size: int = -1) -> bytes:
        if self.source_error is not None:
            raise self.source_error
        while not self._finished and (size < 0 or len(self._buffer) < size):
            try:
                part = self._next_part()
            except BaseException as exc:
                self.source_error = exc
                raise
            if part is None:
                self._finished = True
            else:
                self._buffer.extend(part)
        end = len(self._buffer) if size < 0 else size
        data = bytes(self._buffer[:end])
        del self._buffer[:end]
        self._position += len(data)
        return data


class GCSClient:
    """Creates the Google client on first use and runs single operations without retries."""

    def __init__(
        self,
        project: Optional[str],
        credentials: Any,
        credentials_path: Optional[str],
        endpoint_url: Optional[str],
        part_size: int,
        timeout: float | None,
    ):
        if credentials is not None and credentials_path:
            raise ValueError("pass either credentials or credentials_path")
        self._project = project
        self._credentials = credentials
        self._credentials_path = credentials_path
        self._endpoint_url = endpoint_url
        self._part_size = part_size
        self._timeout = timeout
        self._client: Any = None
        self._lock = threading.Lock()

    @staticmethod
    def round_part_size(part_size: int) -> int:
        """Round up to the next size that Google accepts."""
        return -(-part_size // _PART_MULTIPLE) * _PART_MULTIPLE

    def client(self) -> Any:
        with self._lock:
            if self._client is None:
                try:
                    from google.cloud import storage
                except ImportError as exc:
                    raise ConnectorDependencyError(_INSTALL_HINT) from exc
                options = {"api_endpoint": self._endpoint_url} if self._endpoint_url else None
                if self._credentials_path:
                    self._client = storage.Client.from_service_account_json(
                        self._credentials_path,
                        client_options=options,
                        **({"project": self._project} if self._project else {}),
                    )
                else:
                    self._client = storage.Client(
                        project=self._project, credentials=self._credentials, client_options=options
                    )
            return self._client

    def close(self) -> None:
        with self._lock:
            client, self._client = self._client, None
        if client is not None:
            client.close()

    def _blob(self, bucket: str, key: str, **options: Any) -> Any:
        return self.client().bucket(bucket).blob(key, **options)

    def head(self, bucket: str, key: str) -> tuple[int, Any]:
        blob = self._blob(bucket, key)
        blob.reload(timeout=self._timeout, retry=None)
        return blob.size, blob.generation

    def get(self, bucket: str, key: str, version: Any, start: int, length: int) -> bytes:
        blob = self._blob(bucket, key, generation=version)
        # raw_download returns the stored bytes; Google would otherwise unpack gzip objects and ignore the range.
        return blob.download_as_bytes(
            start=start, end=start + length - 1, raw_download=True, timeout=self._timeout, retry=None
        )

    def put(self, bucket: str, key: str, data: bytes) -> None:
        self._blob(bucket, key).upload_from_string(
            data, content_type="application/octet-stream", timeout=self._timeout, retry=None
        )

    def upload(self, bucket: str, key: str, reader: PartReader) -> None:
        """Send the parts one after the other. Google's client retries single parts."""
        from google.cloud.storage.retry import DEFAULT_RETRY

        self._blob(bucket, key, chunk_size=self._part_size).upload_from_file(
            reader, content_type="application/octet-stream", timeout=self._timeout, retry=DEFAULT_RETRY
        )

    def start_session(self, bucket: str, key: str) -> str:
        """Start an upload that can be continued later, and return its address."""
        return self._blob(bucket, key).create_resumable_upload_session(
            content_type="application/octet-stream", timeout=self._timeout
        )

    def _put_range(self, url: str, data: bytes, content_range: str) -> tuple[int, bool]:
        """Send a request of an upload. Return the number of bytes that are stored, and whether it is complete."""
        response = self.client()._http.request(
            "PUT", url, data=data, headers={"Content-Range": f"bytes {content_range}"}, timeout=self._timeout
        )
        if response.status_code in (200, 201):
            return 0, True
        if response.status_code == 308:
            stored = response.headers.get("Range")
            return (int(stored.rpartition("-")[2]) + 1 if stored else 0), False
        from google.cloud.exceptions import from_http_response

        raise from_http_response(response)

    def session_offset(self, url: str) -> Optional[int]:
        """Return how many bytes Google has stored, or ``None`` when the upload cannot be continued."""
        try:
            offset, complete = self._put_range(url, b"", "*/*")
        except Exception as exc:
            if getattr(exc, "code", None) in (404, 410):
                return None
            raise
        return None if complete else offset

    def list_page(self, bucket: str, prefix: str, cursor: Optional[str], page_size: int) -> ObjectPage:
        blobs = self.client().list_blobs(
            bucket, prefix=prefix or None, page_token=cursor, page_size=page_size, timeout=self._timeout, retry=None
        )
        page = next(blobs.pages, ())
        items = tuple(ObjectInfo(blob.name, blob.size, blob.updated, blob.etag) for blob in page)
        return ObjectPage(items=items, next_cursor=blobs.next_page_token or None)

    def remove(self, bucket: str, key: str) -> None:
        try:
            self._blob(bucket, key).delete(timeout=self._timeout, retry=None)
        except Exception as exc:
            if getattr(exc, "code", None) != 404 or "bucket does not exist" in str(exc):
                raise

    def buckets(self) -> list[str]:
        return [bucket.name for bucket in self.client().list_buckets(timeout=self._timeout, retry=None)]

    def presign(self, bucket: str, key: str, expiration: int, method: str) -> str:
        options = {"api_access_endpoint": self._endpoint_url} if self._endpoint_url else {}
        try:
            return self._blob(bucket, key).generate_signed_url(
                version="v4", expiration=timedelta(seconds=expiration), method=method, **options
            )
        except AttributeError as exc:
            raise ConnectorOperationError(
                "Google presigned URLs need the credentials of a service account key"
            ) from exc


class SessionUpload:
    """Sends the parts of an upload with a checkpoint, one after the other.

    The digest of a part is recorded before the part is sent. So every byte that Google has can be compared with the
    stream when the upload continues, even if the program stopped in the middle of a part.
    """

    def __init__(self, client: GCSClient, bucket: str, key: str, checkpoint: UploadCheckpoint):
        self._client, self._bucket, self._key = client, bucket, key
        self._checkpoint = checkpoint
        self._stored = 0
        self._position = 0
        self._number = 0
        self._failed = False

    def open(self) -> None:
        checkpoint = self._checkpoint
        if checkpoint.upload is not None:
            stored = self._client.session_offset(checkpoint.upload)
            if stored is None or stored > len(checkpoint.parts) * checkpoint.part_size:
                checkpoint.restart()
            else:
                self._stored = stored
        checkpoint.start(checkpoint.upload or self._client.start_session(self._bucket, self._key))

    def check(self, data: bytes) -> None:
        """Compare the next part with the interrupted upload, or record it."""
        self._number += 1
        digest = digest_of(data)
        if self._checkpoint.find(self._number, digest) is None:
            self._checkpoint.add(self._number, digest)

    def check_end(self) -> None:
        self._checkpoint.finish(self._number)

    def send(self, data: bytes, last: bool) -> None:
        """Send what Google does not have yet of this part. It can be called again after an error."""
        url = str(self._checkpoint.upload)
        end = self._position + len(data)
        if self._failed:
            stored = self._client.session_offset(url)
            if stored is None:
                if last:
                    # The answer to the last request was lost. The object is there if nothing went wrong.
                    size, _ = self._client.head(self._bucket, self._key)
                    if size == end:
                        return
                raise ConnectorOperationError("Google ended the upload; start it again")
            self._stored = stored
        self._failed = True
        while self._stored < end or last:
            rest = data[self._stored - self._position :]
            total = str(end) if last else "*"
            span = f"{self._stored}-{end - 1}" if rest else "*"
            stored, complete = self._client._put_range(url, rest, f"{span}/{total}")
            if complete:
                break
            if stored <= self._stored:
                raise ConnectorConnectionError("Google did not store the data")
            self._stored = stored
        self._position = end
        self._failed = False
