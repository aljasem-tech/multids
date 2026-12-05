import json
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Optional

from ...contracts import (
    BulkWriteResult,
    Capabilities,
    ObjectInfo,
    ObjectPage,
    ObjectRef,
    SchemaDescription,
    WriteResult,
)
from ...interfaces import SyncConnector, SyncConnectorContext, SyncReadable, SyncWritable


class SyncLocalConnector(SyncConnectorContext, SyncConnector, SyncReadable, SyncWritable):
    """
    Synchronous connector to read/write files from the local filesystem.
    """

    def __init__(self, base_path: Optional[str] = None):
        self._base_path = Path(base_path) if base_path else Path.cwd()

    def close(self) -> None:
        pass

    def ping(self) -> bool:
        return True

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

    def _resolve_path(self, path: str) -> Path:
        p = Path(path)
        if not p.is_absolute():
            p = self._base_path / p
        return p

    def read_stream(self, path: str = "", chunk_size: int = 65536, *args: Any, **kwargs: Any) -> Iterator[bytes]:
        """Yield chunks of bytes from a local file."""
        if not path:
            raise ValueError("path is required")
        full_path = self._resolve_path(path)
        if not full_path.exists():
            raise FileNotFoundError(f"File not found: {full_path}")

        with open(full_path, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk

    def read_bytes(self, path: str = "", *args: Any, **kwargs: Any) -> bytes:
        """Read whole file as bytes."""
        if not path:
            raise ValueError("path is required")
        full_path = self._resolve_path(path)
        return full_path.read_bytes()

    def read_json(self, path: str) -> Any:
        content = self.read_bytes(path)
        return json.loads(content.decode("utf-8"))

    def write_stream(self, stream: Iterator[bytes], path: str = "", *args: Any, **kwargs: Any) -> None:
        """Write stream of bytes to a local file."""
        if not path:
            raise ValueError("path is required")
        full_path = self._resolve_path(path)
        full_path.parent.mkdir(parents=True, exist_ok=True)
        with open(full_path, "wb") as f:
            for chunk in stream:
                f.write(chunk)

    def write_bytes(self, data: bytes, path: str = "", *args: Any, **kwargs: Any) -> None:
        """Write bytes to a local file."""
        if not path:
            raise ValueError("path is required")
        full_path = self._resolve_path(path)
        full_path.parent.mkdir(parents=True, exist_ok=True)
        full_path.write_bytes(data)

    def write_json(self, data: Any, path: str, indent: int = 2) -> None:
        content = json.dumps(data, ensure_ascii=False, indent=indent)
        self.write_bytes(content.encode("utf-8"), path)

    def list_objects(self, prefix: str = "", recursive: bool = True) -> Iterator[dict[str, Any]]:
        """Yield S3-shaped metadata for files below ``prefix``."""
        root = self._resolve_path(prefix) if prefix else self._base_path
        if not root.exists():
            return
        iterator = root.rglob("*") if recursive else root.glob("*")
        for entry in iterator:
            if entry.is_file():
                stat = entry.stat()
                yield {
                    "Key": str(entry.relative_to(self._base_path)),
                    "Size": stat.st_size,
                    "LastModified": stat.st_mtime,
                }

    def list_keys(self, prefix: str = "", recursive: bool = True) -> Iterator[str]:
        """Yield file paths below ``prefix`` without their metadata."""
        yield from (obj["Key"] for obj in self.list_objects(prefix, recursive))

    def delete_object(self, path: str, missing_ok: bool = False) -> None:
        """Delete a local file using the same operation name as S3."""
        try:
            self._resolve_path(path).unlink()
        except FileNotFoundError:
            if not missing_ok:
                raise

    def read_object(self, ref: ObjectRef) -> bytes:
        return self.read_bytes(ref.key)

    def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        self.write_bytes(data, ref.key)
        return WriteResult(bytes_written=len(data))

    def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        objects = sorted(self.list_objects(prefix.key), key=lambda item: item["Key"])
        start = int(cursor) if cursor else 0
        page = objects[start : start + page_size]
        next_cursor = str(start + page_size) if start + page_size < len(objects) else None
        return ObjectPage(
            items=tuple(ObjectInfo(item["Key"], item["Size"], item["LastModified"]) for item in page),
            next_cursor=next_cursor,
        )

    def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        self.delete_object(ref.key)
        return WriteResult(items_written=1)

    def read(self, target: str, /, **params: Any) -> Any:
        """Read data from ``target`` (file path). Returns bytes."""
        return self.read_bytes(target)

    def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Write ``data`` to ``target`` (file path). Returns a :class:`WriteResult`."""
        if isinstance(data, bytes):
            self.write_bytes(data, target)
        elif isinstance(data, str):
            self.write_bytes(data.encode("utf-8"), target)
        else:
            self.write_bytes(json.dumps(data, ensure_ascii=False).encode("utf-8"), target)
        return WriteResult(bytes_written=len(data) if isinstance(data, (bytes, str)) else 0)

    def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Write multiple records as files under ``target`` directory."""
        count = 0
        for record in records:
            key = str(record.get("key", record.get("id", count)))
            data = record.get("data", record)
            if isinstance(data, bytes):
                self.write_bytes(data, key)
            elif isinstance(data, str):
                self.write_bytes(data.encode("utf-8"), key)
            else:
                payload = json.dumps(data, ensure_ascii=False).encode("utf-8")
                self.write_bytes(payload, key)
            count += 1
        return BulkWriteResult(items_written=count)

    def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete the object identified by ``id`` under ``target``."""
        self.delete_object(id)
        return WriteResult(items_written=1)

    def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Insert or update records (overwrites existing files).

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` or ``"replace"`` (both overwrite by filename).
            ``"ignore"`` is not supported and raises ``ValueError``.
        conflict_columns : list[str]
            Ignored for local (uses filename as the conflict key).
        conflict_resolution : str
            ``"latest_wins"`` (default); ``"skip"`` is not supported and raises
            ``ValueError``.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        if upsert_mode == "ignore":
            raise ValueError("Local connector does not support upsert_mode 'ignore'")
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")
        if conflict_resolution == "skip":
            raise ValueError("Local connector does not support conflict_resolution 'skip'")
        if conflict_columns:
            raise ValueError("Local connector does not support conflict_columns (uses filename)")
        return self.bulk_write(target, records, **kwargs)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Object storage has no fixed schema; return an empty schema description."""
        return SchemaDescription(target=target, backend="local", fields=())
