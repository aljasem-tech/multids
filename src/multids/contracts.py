"""Typed, backend-neutral connector capability contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import (
    Any,
    AsyncIterable,
    AsyncIterator,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    runtime_checkable,
)


@dataclass(frozen=True)
class ObjectRef:
    """A portable object reference; ``container`` is required by S3 and unused locally."""

    key: str
    container: Optional[str] = None


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: Optional[int] = None
    last_modified: Optional[datetime | float] = None
    etag: Optional[str] = None


@dataclass(frozen=True)
class ObjectPage:
    items: Sequence[ObjectInfo]
    next_cursor: Optional[str] = None


@dataclass(frozen=True)
class RedisMessage:
    """A message received from a Redis channel."""

    channel: str
    data: bytes


@dataclass(frozen=True)
class WriteResult:
    items_written: int = 1
    bytes_written: Optional[int] = None
    checkpoint: Optional[str] = None


@dataclass(frozen=True)
class BulkWriteResult:
    items_written: int
    failed_items: Sequence[Any] = field(default_factory=tuple)
    next_cursor: Optional[str] = None


@runtime_checkable
class AsyncObjectStorage(Protocol):
    async def read_object(self, ref: ObjectRef) -> bytes: ...

    async def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult: ...

    async def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage: ...

    async def delete_object_ref(self, ref: ObjectRef) -> WriteResult: ...


@runtime_checkable
class SyncObjectStorage(Protocol):
    def read_object(self, ref: ObjectRef) -> bytes: ...

    def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult: ...

    def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage: ...

    def delete_object_ref(self, ref: ObjectRef) -> WriteResult: ...


@runtime_checkable
class AsyncRecordReader(Protocol):
    def stream_records(self, query: str, /, **params: Any) -> AsyncIterator[Mapping[str, Any]]: ...


@runtime_checkable
class AsyncRecordWriter(Protocol):
    async def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult: ...


@runtime_checkable
class SyncRecordReader(Protocol):
    def stream_records(self, query: str, /, **params: Any) -> Iterator[Mapping[str, Any]]: ...


@runtime_checkable
class SyncRecordWriter(Protocol):
    def write_records(
        self, target: str, records: Iterable[Mapping[str, Any]], *, batch_size: int = 1_000
    ) -> BulkWriteResult: ...


@dataclass(frozen=True)
class Capabilities:
    """Static description of what operations a connector supports.

    Callers inspect ``connector.capabilities`` before assuming an operation
    is available, rather than catching ``NotImplementedError`` at runtime.
    """

    read: bool = False
    """Read records/objects from the backend."""
    write: bool = False
    """Write records/objects to the backend."""
    streaming: bool = False
    """Stream results incrementally without loading everything into RAM."""
    bulk_write: bool = False
    """Efficiently write many records in a single batch."""
    transactions: bool = False
    """Group multiple operations into an atomic transaction."""
    upsert: bool = False
    """Insert-or-update semantics (dedup on conflict) for writes."""


@dataclass(frozen=True)
class PoolConfig:
    """Connection pool configuration for backend connectors.

    Not every backend supports every option; connectors apply the subset
    that their underlying client supports.
    """

    max_size: int = 10
    """Maximum number of connections in the pool."""
    min_size: int = 1
    """Minimum number of connections to keep open."""
    max_overflow: int = 10
    """Additional connections allowed beyond max_size (SQLAlchemy only)."""
    pool_timeout: float = 30.0
    """Seconds to wait for a free connection before raising."""
    max_keepalive: int = 5
    """Maximum keepalive connections (httpx only)."""
    keepalive_expiry: float = 30.0
    """Seconds before a keepalive connection is closed (httpx only)."""
    max_lifetime: float | None = None
    """Replace connections that are older than this many seconds. Use it when a server or firewall closes
    connections after some time. Not supported by the async PostgreSQL connector, whose driver closes
    connections after five idle minutes."""

    def __post_init__(self) -> None:
        if self.max_size <= 0:
            raise ValueError("max_size must be greater than zero")
        if not 0 <= self.min_size <= self.max_size:
            raise ValueError("min_size must be between zero and max_size")


@dataclass(frozen=True)
class PoolStats:
    """Snapshot of connection pool usage."""

    backend: str
    """Backend identifier (e.g. ``postgres``, ``opensearch``, ``sql``)."""
    active: int = 0
    """Connections currently in use."""
    idle: int = 0
    """Connections currently idle in the pool."""
    max_size: int = 0
    """Maximum pool size configured."""


@dataclass(frozen=True)
class SchemaField:
    """A single field in a discovered schema."""

    name: str
    """Field name."""
    type: str
    """Backend-native type name (e.g. ``VARCHAR(255)``, ``jsonb``, ``object``)."""
    multids_type: str
    """Normalized multids type (e.g. string, integer, decimal, boolean,
    datetime, json, bytes)."""
    nullable: bool = True
    """Whether the field can be null."""
    primary_key: bool = False
    """Whether the field is part of the primary key."""
    length: int | None = None
    """Maximum length of text (characters) or binary data (bytes). None if it is unlimited or not known."""
    precision: int | None = None
    """Digits of an exact number, bits of a MySQL ``BIT``, or digits of the fraction of a second for times."""
    scale: int | None = None
    """Digits after the decimal point of an exact number."""
    unsigned: bool = False
    """Whether the field is an unsigned number of MySQL."""


@dataclass(frozen=True)
class SchemaDescription:
    """Discovered schema for a backend target (table, index, or object prefix)."""

    target: str
    """The discovered target (table name, index name, or prefix)."""
    backend: str
    """Backend identifier (e.g. ``postgres``, ``opensearch``, ``s3``)."""
    fields: tuple[SchemaField, ...]
    """Ordered fields in the schema."""
    primary_key: tuple[str, ...] = ()
    """Primary key field names, if any."""


class UpsertMode(str, Enum):
    """How to handle records that conflict with existing data on upsert.

    ``INSERT_OR_UPDATE``: insert new records, update existing ones on conflict.
    ``REPLACE``: replace the entire existing record for conflicting keys.
    ``IGNORE``: skip records that would conflict without erroring.
    """

    INSERT_OR_UPDATE = "insert_or_update"
    REPLACE = "replace"
    IGNORE = "ignore"


class ConflictResolution(str, Enum):
    """How to resolve field-level conflicts when updating an existing record.

    ``LATEST_WINS``: the incoming record's values overwrite existing values.
    ``SKIP``: do not modify fields that already have a value on conflict.
    ``CUSTOM``: deprecated. No connector ever supported it, and it will be
    removed in 2.0. Resolve conflicts before writing instead.
    """

    LATEST_WINS = "latest_wins"
    CUSTOM = "custom"
    SKIP = "skip"


def check_conflict_resolution(value: str) -> None:
    """Raise ``ValueError`` when a connector cannot apply the conflict resolution."""
    if value == ConflictResolution.CUSTOM:
        raise ValueError(
            "conflict_resolution 'custom' is deprecated and not supported; "
            "read the existing records and resolve conflicts before writing"
        )
    if value not in (ConflictResolution.LATEST_WINS, ConflictResolution.SKIP):
        raise ValueError(f"invalid conflict_resolution: {value!r}")
