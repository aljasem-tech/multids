"""Composable helpers for moving bytes and records between connectors.

These helpers deliberately do not own connector lifecycles. Callers should use
their connector's context manager (when available) or close it in ``finally``.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import time
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Type,
    TypeVar,
    cast,
)

from .contracts import SchemaDescription
from .interfaces import Readable, Writable
from .models import ValidationError, from_dict, to_dict
from .schema import PERMISSIVE, STRICT, _coerce_value, validate_records

T = TypeVar("T")

#: Maximum number of validation messages kept on a transfer result.
_MAX_VALIDATION_ERRORS = 100

_REPLACE_ATTEMPTS = 8

#: Write each batch with the destination's ``bulk_write``.
INSERT = "insert"
#: Write each batch with the destination's ``upsert``, so writing a batch twice is safe.
UPSERT = "upsert"
R = TypeVar("R")


@dataclass(frozen=True)
class CopyResult:
    """The amount of data successfully passed to the destination writer."""

    bytes_copied: int
    chunks_copied: int
    checkpoint: Any = None


@dataclass(frozen=True)
class RecordCopyResult:
    """Summary of records successfully submitted to a batch writer.

    ``records_read`` is the source position a resumed transfer continues from.
    It counts skipped records and records copied by earlier runs, so it can be
    larger than ``records_copied``. It is None when not tracked.
    """

    records_copied: int
    batches_written: int
    checkpoint: Any = None
    records_read: Optional[int] = None


async def iter_records(records: Iterable[T] | AsyncIterable[T]) -> AsyncIterator[T]:
    """Normalize synchronous and asynchronous record sources."""
    if hasattr(records, "__aiter__"):
        async for record in records:  # type: ignore[union-attr]
            yield record
    else:
        for record in records:  # type: ignore[union-attr]
            yield record


async def _resolve(value: T | Awaitable[T]) -> T:
    if inspect.isawaitable(value):
        return cast(T, await value)
    return cast(T, value)


async def copy_stream(
    source: Readable,
    destination: Writable,
    *,
    source_args: tuple[Any, ...] = (),
    source_kwargs: dict[str, Any] | None = None,
    destination_args: tuple[Any, ...] = (),
    destination_kwargs: dict[str, Any] | None = None,
    progress: Callable[[CopyResult], Any | Awaitable[Any]] | None = None,
    checkpoint: Callable[[CopyResult], Any | Awaitable[Any]] | None = None,
) -> CopyResult:
    """Copy bytes between connectors without buffering the complete payload.

    ``source_args``/``source_kwargs`` are passed to ``source.read_stream`` and
    destination equivalents are passed to ``destination.write_stream``. The
    progress callback runs after each chunk has been read and may be async.

    ``checkpoint`` (when provided) is invoked with the cumulative
    :class:`CopyResult` after each chunk. It is intended for callers that need
    to persist a resume offset; the S3 connector separately owns its own
    multipart checkpoint via ``destination_kwargs['resume']`` /
    ``destination_kwargs['checkpoint_path']``.

    Cancellation and errors propagate to the caller. A destination may contain
    a partial object after a failure; cleanup and resume semantics remain the
    destination connector's responsibility (for example, S3 checkpoints).
    """
    bytes_copied = 0
    chunks_copied = 0
    source_kwargs = source_kwargs or {}
    destination_kwargs = destination_kwargs or {}

    async def counted_stream() -> AsyncIterator[bytes]:
        nonlocal bytes_copied, chunks_copied
        async for chunk in source.read_stream(*source_args, **source_kwargs):
            if not isinstance(chunk, bytes):
                raise TypeError("read_stream must yield bytes")
            bytes_copied += len(chunk)
            chunks_copied += 1
            result = CopyResult(bytes_copied=bytes_copied, chunks_copied=chunks_copied)
            if progress is not None:
                await _resolve(progress(result))
            if checkpoint is not None:
                await _resolve(checkpoint(result))
            yield chunk

    await destination.write_stream(counted_stream(), *destination_args, **destination_kwargs)
    return CopyResult(bytes_copied=bytes_copied, chunks_copied=chunks_copied)


async def batch_records(records: Iterable[T] | AsyncIterable[T], size: int) -> AsyncIterator[list[T]]:
    """Yield non-empty record batches of at most ``size`` records."""
    if size <= 0:
        raise ValueError("size must be greater than zero")
    batch: list[T] = []
    async for record in iter_records(records):
        batch.append(record)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


async def _apply_concurrently(
    records: Iterable[T] | AsyncIterable[T],
    function: Callable[[T], Awaitable[R]],
    concurrency: int,
) -> AsyncIterator[R]:
    if concurrency <= 0:
        raise ValueError("concurrency must be greater than zero")
    if concurrency == 1:
        async for record in iter_records(records):
            yield await function(record)
        return

    async for group in batch_records(records, concurrency):

        async def invoke(record: T) -> R:
            return await function(record)

        tasks: list[asyncio.Task[R]] = [asyncio.create_task(invoke(record)) for record in group]
        try:
            # gather preserves input order while bounding in-flight work.
            for result in await asyncio.gather(*tasks):
                yield result
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise


async def map_records(
    records: Iterable[T] | AsyncIterable[T],
    mapper: Callable[[T], R | Awaitable[R]],
    *,
    concurrency: int = 1,
) -> AsyncIterator[R]:
    """Transform records, preserving order with bounded async concurrency."""

    async def wrapped_mapper(record: T) -> R:
        return await _resolve(mapper(record))

    async for record in _apply_concurrently(records, wrapped_mapper, concurrency):
        yield record


async def filter_records(
    records: Iterable[T] | AsyncIterable[T],
    predicate: Callable[[T], bool | Awaitable[bool]],
    *,
    concurrency: int = 1,
) -> AsyncIterator[T]:
    """Yield records accepted by a synchronous or asynchronous predicate."""

    async def evaluate(record: T) -> tuple[T, bool]:
        accepted = await _resolve(predicate(record))
        return record, accepted

    async for pair in _apply_concurrently(records, evaluate, concurrency):
        record, accepted = pair
        if accepted:
            yield record


async def copy_records(
    records: Iterable[T] | AsyncIterable[T],
    write_batch: Callable[[list[T]], Any | Awaitable[Any]],
    *,
    batch_size: int = 1_000,
    checkpoint: Callable[[RecordCopyResult], Any | Awaitable[Any]] | None = None,
) -> RecordCopyResult:
    """Batch records into a destination-specific writer.

    Errors and cancellation propagate. Previously submitted batches are not
    rolled back, so destination writes should be idempotent or checkpointed
    when retries are required.

    ``checkpoint`` (when provided) is invoked with the cumulative
    :class:`RecordCopyResult` after each successfully written batch, allowing
    callers to persist a resume offset.
    """
    records_copied = 0
    batches_written = 0
    async for batch in batch_records(records, batch_size):
        await _resolve(write_batch(batch))
        records_copied += len(batch)
        batches_written += 1
        if checkpoint is not None:
            snapshot = RecordCopyResult(records_copied=records_copied, batches_written=batches_written)
            await _resolve(checkpoint(snapshot))
    return RecordCopyResult(records_copied=records_copied, batches_written=batches_written)


@dataclass(frozen=True)
class TransferCursor:
    """Cursor state for resume without reprocessing.

    Attributes
    ----------
    last_cursor_value:
        Value of the cursor field from the last copied record (e.g. max ``id``
        or latest ``updated_at``). Used to resume from that point.
    records_copied:
        Total records copied up to and including the cursor record.
    batches_written:
        Total batches written up to and including the cursor record.
    records_read:
        Source position to resume from, including skipped records and records
        copied by earlier runs. None when not tracked.
    """

    last_cursor_value: Any = None
    records_copied: int = 0
    batches_written: int = 0
    records_read: Optional[int] = None


@dataclass(frozen=True)
class TransferProgress:
    """Progress snapshot reported by the ``progress`` callback.

    ``records_skipped`` counts records dropped so far because they failed model
    validation. ``validation_errors`` is only filled on the final snapshot of
    :func:`stream_transfer`.
    """

    records_copied: int
    batches_written: int
    bytes_copied: int
    records_total: Optional[int] = None
    elapsed_seconds: Optional[float] = None
    cursor: Any = None
    records_skipped: int = 0
    validation_errors: tuple[str, ...] = ()


@dataclass(frozen=True)
class TransferResult:
    """Result of a :func:`transfer` run.

    Attributes
    ----------
    records_copied:
        Total records successfully written to the destination.
    batches_written:
        Total batches written.
    bytes_copied:
        Approximate bytes transferred (sum of ``len(str(record))`` per record).
    duration_seconds:
        Wall-clock time for the transfer.
    records_total:
        Total records available at the source, if known.
    cursor:
        Value of the cursor field from the last copied record, if cursor-based
        resume was used.
    records_skipped:
        Records dropped because they failed ``source_model`` or
        ``destination_model`` validation in permissive mode.
    validation_errors:
        Messages for the skipped records, limited to the first 100.
        ``records_skipped`` always holds the full count.
    ignored_columns:
        Fields that were left out with ``on_new_column="ignore"``.
    added_columns:
        Columns that were added with ``on_new_column="add"``.
    """

    records_copied: int
    batches_written: int
    bytes_copied: int
    duration_seconds: float
    records_total: Optional[int] = None
    cursor: Any = None
    records_skipped: int = 0
    validation_errors: tuple[str, ...] = ()
    ignored_columns: tuple[str, ...] = ()
    added_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class TransferConfig:
    """Configuration for :func:`transfer`.

    Attributes
    ----------
    batch_size:
        Number of records per batch written to the destination.
    concurrency:
        Maximum number of in-flight batches. ``1`` means sequential.
    checkpoint_path:
        Optional path to a JSON file used to persist checkpoints. When set,
        each batch's progress is written after it succeeds, enabling resume.
    resume:
        When True and ``checkpoint_path`` exists, skip already-copied records
        on the source and resume from the last checkpoint.
    source_target:
        Explicit source target name (table, index, or prefix). When not set,
        falls back to ``source_args[0]``.
    destination_target:
        Explicit destination target name. When not set, falls back to
        ``destination_args[0]``.
    transform:
        Optional per-record transformation. Receives each record (after
        schema mapping and type coercion) and must return a record mapping.
        May be sync or async.
    schema_mapping:
        Optional dict mapping source field names to destination field names.
        Fields not in the mapping keep their original names.
    auto_convert:
        When True, automatically discover source/destination schemas and
        coerce record values to destination types using
        :func:`multids.schema.coerce_record`.
    progress:
        Optional progress callback invoked after each batch with a
        :class:`TransferProgress` snapshot. May be sync or async.
    cancel_event:
        Optional :class:`asyncio.Event`. When set, the transfer stops before
        submitting the next batch and raises :class:`asyncio.CancelledError`.
    """

    batch_size: int = 1_000
    concurrency: int = 1
    checkpoint_path: Optional[str] = None
    resume: bool = False
    source_target: Optional[str] = None
    destination_target: Optional[str] = None
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]] = None
    schema_mapping: Optional[dict[str, str]] = None
    auto_convert: bool = True
    progress: Optional[Callable[[TransferProgress], Any | Awaitable[Any]]] = None
    cancel_event: Optional[asyncio.Event] = None


def _optional_int(value: Any) -> Optional[int]:
    return None if value is None else int(value)


def _resume_position(checkpoint: RecordCopyResult | TransferCursor) -> int:
    """Return how many source records to skip when resuming from ``checkpoint``."""
    # Checkpoints written before ``records_read`` existed only have the copied count.
    if checkpoint.records_read is None:
        return checkpoint.records_copied
    return checkpoint.records_read


class CheckpointStore(ABC):
    """Abstract store for persisting transfer checkpoints."""

    @abstractmethod
    def load(self) -> Optional[RecordCopyResult]:
        """Load the most recent checkpoint, or None if none exists."""
        ...

    @abstractmethod
    def save(self, result: RecordCopyResult) -> None:
        """Persist a checkpoint result."""
        ...

    @abstractmethod
    def load_cursor(self) -> Optional[TransferCursor]:
        """Load the most recent cursor checkpoint, or None if none exists."""
        ...

    @abstractmethod
    def save_cursor(self, cursor: TransferCursor) -> None:
        """Persist a cursor checkpoint."""
        ...


class FileCheckpointStore(CheckpointStore):
    """JSON file-based checkpoint store.

    The file is replaced atomically, so an interrupted save keeps the previous
    checkpoint. Loading a damaged file raises ``ValueError``: starting again
    from the first record could copy everything twice.
    """

    def __init__(self, path: str):
        self._path = Path(path)

    def _read(self) -> Optional[dict[str, Any]]:
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except ValueError as exc:
            raise self._damaged() from exc
        if not isinstance(data, dict):
            raise self._damaged()
        return data

    def _write(self, data: dict[str, Any]) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._path.with_name(self._path.name + ".tmp")
        with temporary.open("w", encoding="utf-8") as file:
            json.dump(data, file, indent=2, default=str)
            file.flush()
            os.fsync(file.fileno())
        for attempt in range(_REPLACE_ATTEMPTS):
            try:
                os.replace(temporary, self._path)
                return
            except PermissionError:
                # On Windows, a virus scanner or indexer can hold the file for a moment.
                if attempt == _REPLACE_ATTEMPTS - 1:
                    raise
                time.sleep(0.01 * 2**attempt)

    def _damaged(self) -> ValueError:
        return ValueError(f"checkpoint file {self._path} is damaged; delete it to start the transfer again")

    def clear(self) -> None:
        """Delete the checkpoint, if there is one."""
        self._path.unlink(missing_ok=True)

    def load(self) -> Optional[RecordCopyResult]:
        data = self._read()
        if data is None:
            return None
        try:
            return RecordCopyResult(
                records_copied=int(data["records_copied"]),
                batches_written=int(data["batches_written"]),
                checkpoint=data.get("checkpoint"),
                records_read=_optional_int(data.get("records_read")),
            )
        except (KeyError, TypeError, ValueError) as exc:
            if "records_copied" not in data and "cursor" in data:
                return None  # Only a cursor was saved.
            raise self._damaged() from exc

    def save(self, result: RecordCopyResult) -> None:
        self._write(asdict(result))

    def save_with_cursor(self, result: RecordCopyResult, cursor: TransferCursor) -> None:
        """Persist a checkpoint and its cursor in one step."""
        self._write({**asdict(result), "cursor": asdict(cursor)})

    def load_cursor(self) -> Optional[TransferCursor]:
        cursor_data = (self._read() or {}).get("cursor")
        if cursor_data is None:
            return None
        try:
            return TransferCursor(
                last_cursor_value=cursor_data.get("last_cursor_value"),
                records_copied=int(cursor_data.get("records_copied", 0)),
                batches_written=int(cursor_data.get("batches_written", 0)),
                records_read=_optional_int(cursor_data.get("records_read")),
            )
        except (AttributeError, TypeError, ValueError) as exc:
            raise self._damaged() from exc

    def save_cursor(self, cursor: TransferCursor) -> None:
        self._write({**(self._read() or {}), "cursor": asdict(cursor)})


def _normalize_records(records: Any) -> AsyncIterator[Any]:
    """Normalize a sync or async record source to an async iterator."""
    if hasattr(records, "__aiter__"):
        return records  # type: ignore[return-value]

    async def _wrap() -> AsyncIterator[Any]:
        for record in records:  # type: ignore[union-attr]
            yield record

    return _wrap()


async def _skip_records(records: AsyncIterator[Any], count: int) -> AsyncIterator[Any]:
    """Skip the first ``count`` records from an async iterator."""
    skipped = 0
    async for record in records:
        if skipped < count:
            skipped += 1
            continue
        yield record


async def _discover_schema(connector: Any, target: Optional[str]) -> Optional[SchemaDescription]:
    """Best-effort schema discovery; returns None if unsupported or target missing."""
    if target is None:
        return None
    discover = getattr(connector, "discover_schema", None)
    if discover is None:
        return None
    try:
        result = discover(target)
        if inspect.isawaitable(result):
            result = await result
        return result  # type: ignore[return-value]
    except Exception:
        return None


def _build_field_map(
    source_schema: Optional[SchemaDescription],
    dest_schema: Optional[SchemaDescription],
    schema_mapping: Optional[dict[str, str]],
) -> dict[str, str]:
    """Build a source_field -> dest_field mapping.

    ``schema_mapping`` overrides take precedence; otherwise fields are
    matched by name when both schemas are available.
    """
    field_map: dict[str, str] = {}
    if schema_mapping:
        field_map.update(schema_mapping)

    if source_schema and dest_schema:
        dest_names = {f.name for f in dest_schema.fields}
        for src_field in source_schema.fields:
            if src_field.name not in field_map and src_field.name in dest_names:
                field_map[src_field.name] = src_field.name

    return field_map


def _apply_schema_mapping(record: Mapping[str, Any], field_map: dict[str, str]) -> dict[str, Any]:
    """Rename record fields according to ``field_map`` (source -> dest)."""
    mapped: dict[str, Any] = {}
    for key, value in record.items():
        mapped[key] = value
    for src_field, dest_field in field_map.items():
        if src_field in mapped and src_field != dest_field:
            mapped[dest_field] = mapped.pop(src_field)
    return mapped


def _resolve_transfer_targets(
    source_target: Optional[str],
    source_args: tuple[Any, ...],
    destination_target: Optional[str],
    destination_args: tuple[Any, ...],
) -> tuple[Optional[str], str]:
    """Resolve and validate source and destination targets.

    ``source_target`` may be None (caller's read() accepts no target).
    ``destination_target`` is required.
    """
    src_target = source_target if source_target is not None else (source_args[0] if source_args else None)
    dst_target = (
        destination_target if destination_target is not None else (destination_args[0] if destination_args else None)
    )
    if dst_target is None:
        raise ValueError("destination_target must be provided (or via destination_args[0])")
    return src_target, dst_target


async def _discover_transfer_schemas(
    source: Any,
    destination: Any,
    src_target: str,
    dst_target: str,
    auto_convert: bool,
) -> tuple[Optional[SchemaDescription], Optional[SchemaDescription]]:
    """Discover source and destination schemas when auto_convert is enabled."""
    if not auto_convert:
        return None, None
    source_schema = await _discover_schema(source, src_target)
    dest_schema = await _discover_schema(destination, dst_target)
    return source_schema, dest_schema


def _batch_writer(destination: Any, write_mode: str) -> Callable[..., Awaitable[Any]]:
    """Return the destination method that writes one batch."""
    if write_mode == INSERT:
        return destination.bulk_write
    if write_mode != UPSERT:
        raise ValueError(f"invalid write_mode: {write_mode!r}; use 'insert' or 'upsert'")
    upsert = getattr(destination, "upsert", None)
    capabilities = getattr(destination, "capabilities", None)
    if upsert is None or not getattr(capabilities, "upsert", True):
        raise ValueError(f"write_mode='upsert' is not supported by {type(destination).__name__}")
    return upsert


async def _finish_tasks(tasks: list[asyncio.Task[Any]], *, cancel: bool) -> None:
    """Wait for writes still running after an error, so none of them continues in the background."""
    if cancel:
        for task in tasks:
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def _close_source(records: Any) -> None:
    """Close a source generator, which returns its database connection."""
    close = getattr(records, "aclose", None)
    if close is not None:
        await close()
    elif inspect.isgenerator(records):
        records.close()


def _setup_transfer_checkpoint(
    checkpoint_path: Optional[str],
    resume: bool,
) -> tuple[Optional[FileCheckpointStore], int]:
    """Set up checkpoint store and determine skip count for resume."""
    store: Optional[FileCheckpointStore] = None
    skip_count = 0
    if checkpoint_path:
        store = FileCheckpointStore(checkpoint_path)
        if resume:
            ckpt = store.load()
            if ckpt is not None:
                skip_count = _resume_position(ckpt)
        else:
            # A checkpoint of an earlier run must not affect a later resume of this one.
            store.clear()
    return store, skip_count


async def _resolve_any(value: Any) -> Any:
    """Resolve a value that may be an awaitable."""
    if inspect.isawaitable(value):
        return await value
    return value


async def _transform_record(
    record: Mapping[str, Any],
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]],
) -> Mapping[str, Any]:
    """Apply an optional per-record transform (sync or async)."""
    if transform is None:
        return dict(record)
    result = transform(dict(record))
    if inspect.isawaitable(result):
        result = await result
    return dict(cast(Mapping[str, Any], result))


async def _process_record(
    record: Mapping[str, Any],
    field_map: dict[str, str],
    dest_schema: Optional[SchemaDescription],
    auto_convert: bool,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]],
    field_types: Optional[dict[str, str]] = None,
) -> Mapping[str, Any]:
    """Apply schema mapping, type coercion, and transform to a single record.

    ``field_types`` overrides the coerced type for specific destination fields
    (e.g. ``{"created_at": "datetime"}``), taking precedence over the
    discovered destination schema.
    """
    mapped = _apply_schema_mapping(record, field_map)
    if auto_convert and dest_schema is not None and dest_schema.fields:
        fields = {f.name: f for f in dest_schema.fields}
        overrides = field_types or {}
        coerced: dict[str, Any] = {}
        for key, value in mapped.items():
            field = fields.get(key)
            if key in overrides:
                native = field.type if field is not None and field.multids_type == overrides[key] else None
                value = _coerce_value(overrides[key], value, native_type=native, backend=dest_schema.backend)
            elif field is not None:
                value = _coerce_value(field.multids_type, value, native_type=field.type, backend=dest_schema.backend)
            coerced[key] = value
        mapped = coerced
    return await _transform_record(mapped, transform)


@dataclass(frozen=True)
class _Batch:
    """Records to write together, and where the source stands after them."""

    number: int
    records: list[Any]
    end_position: int
    cursor: Any


def _new_counters() -> dict[str, Any]:
    """Create the state shared between a transfer and its caller."""
    return {
        "records_copied": 0,
        "batches_written": 0,
        "bytes_copied": 0,
        "records_skipped": 0,
        "validation_errors": [],
        "ignored_columns": {},  # A set that keeps the order.
        "added_columns": (),
        "position": 0,
        "cursor": None,
        "next_batch": 0,
        "finished_batches": {},
        "started": time.perf_counter(),
    }


def _finish_batch(counters: dict[str, Any], batch: _Batch) -> None:
    """Count a written batch and move the position that is safe to resume from.

    Concurrent batches can finish out of order, so the position only advances
    once every earlier batch has been written too.
    """
    counters["records_copied"] += len(batch.records)
    counters["batches_written"] += 1
    counters["bytes_copied"] += sum(len(str(record)) for record in batch.records)
    finished = counters["finished_batches"]
    finished[batch.number] = batch
    while counters["next_batch"] in finished:
        done = finished.pop(counters["next_batch"])
        counters["position"] = done.end_position
        counters["cursor"] = done.cursor
        counters["next_batch"] += 1


def _save_checkpoint(store: FileCheckpointStore, counters: dict[str, Any]) -> None:
    totals = {
        "records_copied": counters["records_copied"],
        "batches_written": counters["batches_written"],
        "records_read": counters["position"],
    }
    store.save_with_cursor(RecordCopyResult(**totals), TransferCursor(last_cursor_value=counters["cursor"], **totals))


def _snapshot(counters: dict[str, Any], *, final: bool = False) -> TransferProgress:
    return TransferProgress(
        records_copied=counters["records_copied"],
        batches_written=counters["batches_written"],
        bytes_copied=counters["bytes_copied"],
        elapsed_seconds=time.perf_counter() - counters["started"],
        cursor=counters["cursor"],
        records_skipped=counters["records_skipped"],
        validation_errors=tuple(counters["validation_errors"]) if final else (),
    )


def _apply_model(model_type: Any, data: Mapping[str, Any], *, strict: bool, position: int) -> dict[str, Any]:
    """Validate ``data`` against ``model_type`` and return it as a dict.

    Raises ``ValueError`` naming the source record when validation fails.
    """
    try:
        return to_dict(from_dict(model_type, data, strict=strict))
    except (ValidationError, TypeError) as exc:
        raise ValueError(f"record {position}: {exc}") from exc


async def _load_strict_records(
    records: Any,
    dest_schema: Optional[SchemaDescription],
    source_model: Optional[Type[Any]],
    strict: bool,
) -> list[Any]:
    """Read every source record and raise ``ValueError`` if any is invalid."""
    loaded = [record async for record in _normalize_records(records)]
    if source_model is not None:
        loaded = [_apply_model(source_model, r, strict=strict, position=i) for i, r in enumerate(loaded, start=1)]
    if dest_schema is not None and dest_schema.fields:
        validation = validate_records(dest_schema, loaded, mode=STRICT)
        if not validation.valid:
            raise ValueError("; ".join(validation.errors))
    return loaded


async def _prepare_records(
    record_iter: AsyncIterator[Any],
    process: Callable[[Mapping[str, Any]], Awaitable[Mapping[str, Any]]],
    *,
    source_model: Optional[Type[Any]],
    destination_model: Optional[Type[Any]],
    strict: bool,
    validation_mode: str,
    cancel_event: Optional[asyncio.Event],
    counters: dict[str, Any],
) -> AsyncIterator[tuple[int, Mapping[str, Any], Mapping[str, Any]]]:
    """Validate and process records, yielding ``(source position, source record, output record)``.

    In permissive mode, records that fail model validation are counted in
    ``counters`` and dropped. In strict mode they raise ``ValueError``.
    """
    position = counters["position"]
    async for record in record_iter:
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()
        position += 1
        try:
            if source_model is not None:
                record = _apply_model(source_model, record, strict=strict, position=position)
        except ValueError as exc:
            _skip_invalid(exc, validation_mode, counters)
            continue

        output = await process(record)

        try:
            if destination_model is not None:
                output = _apply_model(destination_model, output, strict=strict, position=position)
        except ValueError as exc:
            _skip_invalid(exc, validation_mode, counters)
            continue
        yield position, record, output


def _skip_invalid(exc: ValueError, validation_mode: str, counters: dict[str, Any]) -> None:
    """Count an invalid record, or re-raise its error in strict mode."""
    if validation_mode == STRICT:
        raise exc
    counters["records_skipped"] += 1
    if len(counters["validation_errors"]) < _MAX_VALIDATION_ERRORS:
        counters["validation_errors"].append(str(exc))


async def _iter_batches(
    prepared: AsyncIterator[tuple[int, Mapping[str, Any], Mapping[str, Any]]],
    batch_size: int,
    cursor_field: Optional[str],
    cursor: Any,
) -> AsyncIterator[_Batch]:
    """Group prepared records into batches that remember their source position."""
    records: list[Any] = []
    number = 0
    position = 0
    async for position, source_record, output in prepared:
        records.append(output)
        if cursor_field and source_record.get(cursor_field) is not None:
            cursor = source_record[cursor_field]
        if len(records) >= batch_size:
            yield _Batch(number, records, position, cursor)
            records = []
            number += 1
    if records:
        yield _Batch(number, records, position, cursor)


async def _source_query(source: Any, target: Any) -> Any:
    """Return a query for the name of a table, because the SQL connectors read queries. Keep every other target."""
    if not isinstance(target, str) or any(map(str.isspace, target)) or not hasattr(source, "_quote_identifier"):
        return target
    schema = await _discover_schema(source, target)
    return f"SELECT * FROM {target}" if schema is not None and schema.fields else target


async def _create_destination(
    source: Any,
    destination: Any,
    src_target: Optional[str],
    dst_target: str,
    create_table: bool | Mapping[str, Any],
    schema_mapping: Optional[dict[str, str]],
    write_mode: str,
    destination_kwargs: Optional[dict[str, Any]],
) -> None:
    """Create the destination table unless it exists. ``create_table`` is True or holds options."""
    from .tables import create_table as create

    options: dict[str, Any] = {} if create_table is True else dict(create_table or {})
    unknown = options.keys() - {"primary_key", "column_types"}
    if unknown:
        raise ValueError(f"create_table has no option {sorted(unknown)[0]!r}; use primary_key and column_types")
    if src_target is None:
        raise ValueError("create_table needs source_target")
    if write_mode == UPSERT and options.get("primary_key") is None:
        options["primary_key"] = (destination_kwargs or {}).get("conflict_columns")
    tables: dict[str, Any] = {
        "source_target": src_target,
        "destination_target": dst_target,
        "schema_mapping": schema_mapping,
    }
    if hasattr(source, "describe_file"):
        source._keep_file = True  # The transfer reads the same file next.
    preview = await create(source, destination, **tables, **options, dry_run=True)
    if preview.existed:
        return
    if write_mode == UPSERT and not preview.primary_key:
        raise ValueError(
            f"{src_target!r} has no primary key, which write_mode='upsert' needs; "
            "use create_table={'primary_key': [...]}"
        )
    await create(source, destination, **tables, **options)


async def _handle_new_columns(
    source: Any,
    destination: Any,
    counters: dict[str, Any],
    on_new_column: str,
    *,
    source_target: Optional[str],
    destination_target: str,
    schema_mapping: Optional[dict[str, str]],
    create_table: bool | Mapping[str, Any],
    transform: Any,
) -> Optional[Callable[[Mapping[str, Any]], Mapping[str, Any]]]:
    """Add missing columns, or return a function that checks or shortens the records."""
    from .tables import _comparable_name, _describe, add_columns

    if on_new_column not in ("error", "ignore", "add"):
        raise ValueError(f"invalid on_new_column: {on_new_column!r}; use 'error', 'ignore' or 'add'")
    if on_new_column == "add" and transform is not None:
        raise ValueError(
            "on_new_column='add' compares the tables, but transform changes the fields; "
            "call multids.add_columns, and use 'error' or 'ignore' here"
        )
    to, schema = await _describe(destination, destination_target, "destination")
    if not schema.fields:
        return None  # A dry run that would create the table, or an error that the database explains better.
    if on_new_column == "add":
        if source_target is None:
            raise ValueError("on_new_column='add' needs source_target")
        if hasattr(source, "describe_file"):
            source._keep_file = True  # The transfer reads the same file next.
        types = create_table.get("column_types") if isinstance(create_table, Mapping) else None
        changes = await add_columns(
            source,
            destination,
            source_target=source_target,
            destination_target=destination_target,
            column_types=types,
            schema_mapping=schema_mapping,
        )
        counters["added_columns"] = changes.missing
        return None

    columns = {_comparable_name(field.name, to) for field in schema.fields}

    def known_only(record: Mapping[str, Any]) -> Mapping[str, Any]:
        unknown = [name for name in record if _comparable_name(name, to) not in columns]
        if not unknown:
            return record
        if on_new_column == "error":
            raise ValueError(
                f"the destination table {destination_target!r} has no column {', '.join(map(repr, unknown))}; "
                "add it, or set on_new_column to 'add' or 'ignore'"
            )
        counters["ignored_columns"].update(dict.fromkeys(unknown))
        return {name: value for name, value in record.items() if name not in unknown}

    return known_only


async def _run_transfer(  # noqa: C901
    source: Any,
    destination: Any,
    counters: dict[str, Any],
    *,
    source_target: Optional[str],
    destination_target: Optional[str],
    source_args: tuple[Any, ...],
    source_kwargs: Optional[dict[str, Any]],
    destination_args: tuple[Any, ...],
    destination_kwargs: Optional[dict[str, Any]],
    batch_size: int,
    concurrency: int,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]],
    schema_mapping: Optional[dict[str, str]],
    auto_convert: bool,
    field_types: Optional[dict[str, str]],
    validation_mode: str,
    source_model: Optional[Type[Any]],
    destination_model: Optional[Type[Any]],
    strict: bool,
    cancel_event: Optional[asyncio.Event],
    checkpoint_path: Optional[str],
    resume: bool,
    cursor_field: Optional[str],
    write_mode: str,
    create_table: bool | Mapping[str, Any],
    on_new_column: Optional[str],
) -> AsyncGenerator[TransferProgress, None]:
    """Run a transfer, yielding a snapshot after each written batch. Totals are kept in ``counters``."""
    if concurrency <= 0:
        raise ValueError("concurrency must be greater than zero")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    if validation_mode not in (STRICT, PERMISSIVE):
        raise ValueError(f"invalid validation_mode: {validation_mode!r}; use 'strict' or 'permissive'")
    write_batch = _batch_writer(destination, write_mode)

    src_target, dst_target = _resolve_transfer_targets(
        source_target, source_args, destination_target, destination_args
    )
    if create_table is not False:
        await _create_destination(
            source, destination, src_target, dst_target, create_table, schema_mapping, write_mode, destination_kwargs
        )
    known_only = None
    if on_new_column is not None:
        known_only = await _handle_new_columns(
            source,
            destination,
            counters,
            on_new_column,
            source_target=src_target,
            destination_target=dst_target,
            schema_mapping=schema_mapping,
            create_table=create_table,
            transform=transform,
        )
    store, skip_count = _setup_transfer_checkpoint(checkpoint_path, resume)
    cursor_state = store.load_cursor() if store is not None else None
    if cursor_state is not None:
        skip_count = _resume_position(cursor_state)
        counters["cursor"] = cursor_state.last_cursor_value
    counters["position"] = skip_count

    source_schema, dest_schema = await _discover_transfer_schemas(
        source, destination, src_target, dst_target, auto_convert
    )
    field_map = _build_field_map(source_schema, dest_schema, schema_mapping)

    async def process(record: Mapping[str, Any]) -> Mapping[str, Any]:
        output = await _process_record(record, field_map, dest_schema, auto_convert, transform, field_types)
        return output if known_only is None else known_only(output)

    async def write(batch: _Batch) -> TransferProgress:
        await _resolve_any(write_batch(dst_target, batch.records, **(destination_kwargs or {})))
        _finish_batch(counters, batch)
        if store is not None:
            _save_checkpoint(store, counters)
        return _snapshot(counters)

    source_records = source.read(await _source_query(source, src_target), **(source_kwargs or {}))
    tasks: list[asyncio.Task[TransferProgress]] = []
    try:
        records: Any = source_records
        # In strict mode, check every record before the first write.
        validate_first = validation_mode == STRICT and (
            source_model is not None
            or destination_model is not None
            or (dest_schema is not None and bool(dest_schema.fields))
        )
        if validate_first:
            records = await _load_strict_records(records, dest_schema, source_model, strict)
            source_model = None  # Already applied.
        records = _normalize_records(records)
        if skip_count:
            records = _skip_records(records, skip_count)

        prepared: Any = _prepare_records(
            records,
            process,
            source_model=source_model,
            destination_model=destination_model,
            strict=strict,
            validation_mode=validation_mode,
            cancel_event=cancel_event,
            counters=counters,
        )
        if validate_first and destination_model is not None:
            prepared = _normalize_records([item async for item in prepared])

        async for batch in _iter_batches(prepared, batch_size, cursor_field, counters["cursor"]):
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()
            if concurrency == 1:
                yield await write(batch)
                continue
            tasks.append(asyncio.create_task(write(batch)))
            if len(tasks) >= concurrency:
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in [task for task in tasks if task.done()]:
                    snapshot = task.result()
                    tasks.remove(task)
                    yield snapshot
        while tasks:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in [task for task in tasks if task.done()]:
                snapshot = task.result()
                tasks.remove(task)
                yield snapshot
    except BaseException as exc:
        # After an error or a cancel_event, running writes finish and update the
        # checkpoint. When the caller stops the transfer itself, they are cancelled.
        stopped = isinstance(exc, (asyncio.CancelledError, GeneratorExit))
        await _finish_tasks(tasks, cancel=stopped and not (cancel_event is not None and cancel_event.is_set()))
        raise
    finally:
        await _close_source(source_records)


async def transfer(
    source: Any,
    destination: Any,
    *,
    source_target: Optional[str] = None,
    destination_target: Optional[str] = None,
    source_args: tuple[Any, ...] = (),
    source_kwargs: Optional[dict[str, Any]] = None,
    destination_args: tuple[Any, ...] = (),
    destination_kwargs: Optional[dict[str, Any]] = None,
    batch_size: int = 1_000,
    concurrency: int = 1,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]] = None,
    schema_mapping: Optional[dict[str, str]] = None,
    auto_convert: bool = True,
    field_types: Optional[dict[str, str]] = None,
    validation_mode: str = PERMISSIVE,
    source_model: Optional[Type[Any]] = None,
    destination_model: Optional[Type[Any]] = None,
    strict: bool = False,
    progress: Optional[Callable[[TransferProgress], Any | Awaitable[Any]]] = None,
    cancel_event: Optional[asyncio.Event] = None,
    checkpoint_path: Optional[str] = None,
    resume: bool = False,
    cursor_field: Optional[str] = None,
    write_mode: str = INSERT,
    create_table: bool | Mapping[str, Any] = False,
    on_new_column: Optional[str] = None,
) -> TransferResult:
    """Transfer records from a source connector to a destination connector.

    Reads records from ``source.read`` (which must yield record mappings),
    optionally maps and coerces fields using discovered schemas, batches them,
    and writes each batch to ``destination.bulk_write``.

    Features
    --------
    * **Explicit targets**: ``source_target`` and ``destination_target`` name
      the source table/index/prefix and destination table/index/prefix.
      When omitted, fall back to ``source_args[0]`` / ``destination_args[0]``.
    * **Schema mapping**: ``schema_mapping`` renames source fields to
      destination field names. Fields are auto-matched by name when both
      schemas are discoverable.
    * **Type conversion**: when ``auto_convert`` is True (default), source and
      destination schemas are discovered via :meth:`discover_schema` and record
      values are coerced to destination types using
      :func:`multids.schema.coerce_record`. Use ``field_types`` to override the
      coerced type for specific fields.
    * **Transform**: an optional per-record ``transform`` callback (sync or
      async) runs after mapping and coercion.
    * **Progress**: a ``progress`` callback receives a
      :class:`TransferProgress` snapshot after each batch.
    * **Cancellation**: pass a ``cancel_event`` (:class:`asyncio.Event`).
      When set, the transfer stops before the next batch and raises
      :class:`asyncio.CancelledError`.
    * **Checkpointing**: ``checkpoint_path`` persists progress after each
      batch; ``resume=True`` skips already-copied records on resume.
    * **Exactly-once result**: if the process dies after a batch is committed
      but before its checkpoint is saved, resuming writes that batch again. Use
      ``write_mode="upsert"`` with a key to make this harmless.
    * **Cursor**: ``cursor_field`` names a source record field (e.g. ``id`` or
      ``updated_at``). The value of the last copied record is saved with each
      checkpoint and reported in the result. Requires ``checkpoint_path``.
    * **Concurrency**: ``concurrency`` bounds the number of in-flight batch
      writes (``1`` = sequential).
    * **Validation**: ``validation_mode`` controls whether records are validated
      against the destination schema before writing. ``strict`` raises
      ``ValueError`` on the first validation error; ``permissive`` collects
      errors and continues.

    Parameters
    ----------
    source:
        Connector whose ``read`` yields record mappings.
    destination:
        Connector whose ``bulk_write`` accepts record mappings.
    source_target:
        Explicit source target (table, query, index, or prefix). A query with
        ``ORDER BY`` is needed to resume. Defaults to
        ``source_args[0]`` if not provided.
    destination_target:
        Explicit destination target. Defaults to ``destination_args[0]``.
    source_args / source_kwargs:
        Passed through to ``source.read`` when ``source_target`` is not set.
    destination_args / destination_kwargs:
        Passed through to ``destination.bulk_write``. ``destination_args[0]``
        is used as the target when ``destination_target`` is not set.
    batch_size:
        Records per batch.
    concurrency:
        Maximum number of in-flight batch writes.
    transform:
        Optional per-record transformation (sync or async).
    schema_mapping:
        Optional dict mapping source field names to destination field names.
    auto_convert:
        When True, auto-discover schemas and coerce record values.
    field_types:
        Optional dict mapping destination field names to canonical multids
        types (e.g. ``{"created_at": "datetime"}``). Overrides auto-discovered
        types for those fields.
    validation_mode:
        Either ``"strict"`` or ``"permissive"`` (default). In strict mode,
        validation errors raise ``ValueError`` before any batch is written.
        This loads all source records into memory when a model is set or the
        destination schema is known. In permissive mode, records that fail
        model validation are skipped and reported in ``records_skipped`` and
        ``validation_errors`` on the result.
    source_model:
        Optional Pydantic model or dataclass type. When set, each source record
        is deserialized and validated against this model before processing.
        Invalid records are handled per ``validation_mode``.
    destination_model:
        Optional Pydantic model or dataclass type. When set, each processed
        record is deserialized and validated against this model before writing.
        The model is serialized back to a dict for the actual write.
    strict:
        When True, Pydantic model validation uses strict mode. Dataclasses are
        always constructed non-strictly.
    progress:
        Optional progress callback invoked after each batch.
    cancel_event:
        Optional :class:`asyncio.Event` for cancellation.
    checkpoint_path:
        Optional path to a JSON checkpoint file.
    resume:
        When True and a checkpoint exists, skip already-copied records. They
        are skipped by position, so the source must return the same records in
        the same order: use ``ORDER BY`` in SQL queries. With ``concurrency``
        above 1, batches that finished after a failed batch are written again;
        use ``write_mode="upsert"``. When False, an existing checkpoint is
        deleted.
    cursor_field:
        Optional name of a source record field whose last copied value is saved
        in the checkpoint and returned as ``cursor``. It does not change which
        records are skipped. Requires ``checkpoint_path``.
    write_mode:
        ``"insert"`` (default) writes batches with ``destination.bulk_write``.
        ``"upsert"`` uses ``destination.upsert``, which makes repeated batches
        harmless when the destination has a key. ``destination_kwargs`` are
        passed on, for example ``{"conflict_columns": ["id"]}``.
    create_table:
        When True, create the destination table if it does not exist, with
        :func:`multids.create_table`. Both sides must be tables of PostgreSQL,
        MySQL or SQL Server. A dict sets its options ``primary_key`` and
        ``column_types``. Fields added by ``transform`` get no column.
    on_new_column:
        What to do with a field that the destination table has no column for,
        such as a new column of the source. ``"error"`` raises ``ValueError``
        before the record is written. ``"ignore"`` leaves the field out and
        names it in ``ignored_columns``. ``"add"`` adds the missing columns of
        the source table first, with :func:`multids.add_columns`; it needs
        the tables that ``create_table`` needs, and no ``transform``. By
        default, the records are sent as they are, and the database decides.

    Returns
    -------
    TransferResult
        Total records copied, batches written, bytes copied, and duration.

    Raises
    ------
    TypeError
        If ``source.read`` does not yield records (e.g. returns bytes for
        object storage). Use :func:`copy_stream` for byte-oriented transfers.
    ValueError
        If ``concurrency`` is not positive or no target can be determined, or
        if ``validation_mode`` is ``strict`` and a record fails validation,
        or ``cursor_field`` is set without ``checkpoint_path``, or the
        checkpoint file is damaged, or ``write_mode`` is not supported.
    asyncio.CancelledError
        If ``cancel_event`` is set during the transfer.
    """
    if cursor_field is not None and checkpoint_path is None:
        raise ValueError("cursor_field requires checkpoint_path")
    counters = _new_counters()
    batches = _run_transfer(
        source,
        destination,
        counters,
        source_target=source_target,
        destination_target=destination_target,
        source_args=source_args,
        source_kwargs=source_kwargs,
        destination_args=destination_args,
        destination_kwargs=destination_kwargs,
        batch_size=batch_size,
        concurrency=concurrency,
        transform=transform,
        schema_mapping=schema_mapping,
        auto_convert=auto_convert,
        field_types=field_types,
        validation_mode=validation_mode,
        source_model=source_model,
        destination_model=destination_model,
        strict=strict,
        cancel_event=cancel_event,
        checkpoint_path=checkpoint_path,
        resume=resume,
        cursor_field=cursor_field,
        write_mode=write_mode,
        create_table=create_table,
        on_new_column=on_new_column,
    )
    async with contextlib.aclosing(batches):
        async for snapshot in batches:
            if progress is not None:
                await _resolve_any(progress(snapshot))

    return TransferResult(
        records_copied=counters["records_copied"],
        batches_written=counters["batches_written"],
        bytes_copied=counters["bytes_copied"],
        duration_seconds=time.perf_counter() - counters["started"],
        cursor=counters["cursor"],
        records_skipped=counters["records_skipped"],
        validation_errors=tuple(counters["validation_errors"]),
        ignored_columns=tuple(counters["ignored_columns"]),
        added_columns=counters["added_columns"],
    )


async def stream_transfer(
    source: Any,
    destination: Any,
    *,
    source_target: Optional[str] = None,
    destination_target: Optional[str] = None,
    source_args: tuple[Any, ...] = (),
    source_kwargs: Optional[dict[str, Any]] = None,
    destination_args: tuple[Any, ...] = (),
    destination_kwargs: Optional[dict[str, Any]] = None,
    batch_size: int = 1_000,
    concurrency: int = 1,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]] = None,
    schema_mapping: Optional[dict[str, str]] = None,
    auto_convert: bool = True,
    field_types: Optional[dict[str, str]] = None,
    validation_mode: str = PERMISSIVE,
    source_model: Optional[Type[Any]] = None,
    destination_model: Optional[Type[Any]] = None,
    strict: bool = False,
    cancel_event: Optional[asyncio.Event] = None,
    checkpoint_path: Optional[str] = None,
    resume: bool = False,
    cursor_field: Optional[str] = None,
    write_mode: str = INSERT,
    create_table: bool | Mapping[str, Any] = False,
    on_new_column: Optional[str] = None,
) -> AsyncIterator[TransferProgress]:
    """Stream records from source to destination, yielding progress after each batch.

    Like :func:`transfer`, but instead of returning a single result at the end,
    it yields a :class:`TransferProgress` snapshot after every batch is written.
    This enables callers to stream progress to a UI, log, or monitoring system
    in real time.

    All parameters have the same meaning as in :func:`transfer`, except there is
    no ``progress`` callback (use the yielded :class:`TransferProgress` instead).
    A last snapshot with the totals follows the final batch, and also carries
    ``validation_errors``.

    Yields
    ------
    TransferProgress
        Progress snapshot after each batch is written.
    """
    if cursor_field is not None and checkpoint_path is None:
        raise ValueError("cursor_field requires checkpoint_path")
    counters = _new_counters()
    batches = _run_transfer(
        source,
        destination,
        counters,
        source_target=source_target,
        destination_target=destination_target,
        source_args=source_args,
        source_kwargs=source_kwargs,
        destination_args=destination_args,
        destination_kwargs=destination_kwargs,
        batch_size=batch_size,
        concurrency=concurrency,
        transform=transform,
        schema_mapping=schema_mapping,
        auto_convert=auto_convert,
        field_types=field_types,
        validation_mode=validation_mode,
        source_model=source_model,
        destination_model=destination_model,
        strict=strict,
        cancel_event=cancel_event,
        checkpoint_path=checkpoint_path,
        resume=resume,
        cursor_field=cursor_field,
        write_mode=write_mode,
        create_table=create_table,
        on_new_column=on_new_column,
    )
    async with contextlib.aclosing(batches):
        async for snapshot in batches:
            yield snapshot
    yield _snapshot(counters, final=True)
