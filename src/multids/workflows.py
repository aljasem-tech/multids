"""Composable helpers for moving bytes and records between connectors.

These helpers deliberately do not own connector lifecycles. Callers should use
their connector's context manager (when available) or close it in ``finally``.
"""

from __future__ import annotations

import asyncio
import inspect
import json
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import (
    Any,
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
    """

    records_copied: int
    batches_written: int
    bytes_copied: int
    duration_seconds: float
    records_total: Optional[int] = None
    cursor: Any = None
    records_skipped: int = 0
    validation_errors: tuple[str, ...] = ()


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
    """JSON file-based checkpoint store."""

    def __init__(self, path: str):
        self._path = Path(path)

    def load(self) -> Optional[RecordCopyResult]:
        if not self._path.exists():
            return None
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            return RecordCopyResult(
                records_copied=int(data["records_copied"]),
                batches_written=int(data["batches_written"]),
                checkpoint=data.get("checkpoint"),
                records_read=_optional_int(data.get("records_read")),
            )
        except (json.JSONDecodeError, KeyError, OSError, TypeError, ValueError):
            return None

    def save(self, result: RecordCopyResult) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(asdict(result), indent=2), encoding="utf-8")

    def load_cursor(self) -> Optional[TransferCursor]:
        if not self._path.exists():
            return None
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            cursor_data = data.get("cursor")
            if cursor_data is None:
                return None
            return TransferCursor(
                last_cursor_value=cursor_data.get("last_cursor_value"),
                records_copied=int(cursor_data.get("records_copied", 0)),
                batches_written=int(cursor_data.get("batches_written", 0)),
                records_read=_optional_int(cursor_data.get("records_read")),
            )
        except (json.JSONDecodeError, KeyError, OSError, TypeError, ValueError):
            return None

    def save_cursor(self, cursor: TransferCursor) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        data: dict[str, Any] = {}
        if self._path.exists():
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                data = {}
        data["cursor"] = asdict(cursor)
        self._path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")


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
    return store, skip_count


async def _run_transfer_loop(
    record_iter: AsyncIterator[Any],
    field_map: dict[str, str],
    dest_schema: Optional[SchemaDescription],
    auto_convert: bool,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]],
    batch_size: int,
    concurrency: int,
    cancel_event: Optional[asyncio.Event],
    destination: Any,
    dst_target: str,
    destination_kwargs: dict[str, Any],
    store: Optional[FileCheckpointStore],
    progress: Optional[Callable[[TransferProgress], Any | Awaitable[Any]]],
    started: float,
    counters: dict[str, Any],
    field_types: Optional[dict[str, str]] = None,
) -> None:
    """Process records in batches and write them to the destination."""
    pending: list[Any] = []
    in_flight: list[asyncio.Task[None]] = []

    write_fn = lambda batch: _write_and_checkpoint(  # noqa: E731
        batch, destination, dst_target, destination_kwargs, store, progress, started, counters
    )

    async for record in record_iter:
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()

        mapped = await _process_record(record, field_map, dest_schema, auto_convert, transform, field_types)
        pending.append(mapped)

        if len(pending) >= batch_size:
            batch = list(pending)
            pending = []
            await _submit_batch(batch, concurrency, cancel_event, write_fn, in_flight)

    if pending:
        batch = list(pending)
        pending = []
        await _submit_batch(batch, concurrency, cancel_event, write_fn, in_flight)

    if in_flight:
        await asyncio.gather(*in_flight)


async def _submit_batch(
    batch: list[Any],
    concurrency: int,
    cancel_event: Optional[asyncio.Event],
    write_fn: Callable[[list[Any]], Any],
    in_flight: list[asyncio.Task[None]],
) -> None:
    """Submit a batch for writing, either inline or as a concurrent task."""
    if cancel_event is not None and cancel_event.is_set():
        raise asyncio.CancelledError()
    if concurrency <= 1:
        await write_fn(batch)
    else:
        task = asyncio.create_task(write_fn(batch))
        in_flight.append(task)
        if len(in_flight) >= concurrency:
            done, _ = await asyncio.wait(in_flight, return_when=asyncio.FIRST_COMPLETED)
            in_flight[:] = [t for t in in_flight if t not in done]
            for t in done:
                await t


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
        # Build a per-field type override map from field_types.
        type_by_field = {f.name: f.multids_type for f in dest_schema.fields}
        if field_types:
            type_by_field.update(field_types)
        # Apply coercion using the overridden types.
        coerced: dict[str, Any] = {}
        for key, value in mapped.items():
            multids_type = type_by_field.get(key)
            if multids_type is not None:
                coerced[key] = _coerce_value(multids_type, value)
            else:
                coerced[key] = value
        mapped = coerced
    return await _transform_record(mapped, transform)


def _new_counters(position: int) -> dict[str, Any]:
    """Create transfer counters for a run that starts at source ``position``."""
    return {
        "records_copied": 0,
        "batches_written": 0,
        "bytes_copied": 0,
        "records_skipped": 0,
        "validation_errors": [],
        "position": position,
        "next_batch": 0,
        "finished_batches": {},
    }


def _finish_batch(counters: dict[str, Any], batch_mark: Optional[tuple[int, int]]) -> Optional[int]:
    """Record a written batch and return the source position that is safe to resume from.

    ``batch_mark`` holds the batch number and the source position at its end.
    Concurrent batches can finish out of order, so the position only advances
    once every earlier batch has been written too.
    """
    if batch_mark is None:
        return None
    number, end_position = batch_mark
    finished = counters["finished_batches"]
    finished[number] = end_position
    while counters["next_batch"] in finished:
        counters["position"] = finished.pop(counters["next_batch"])
        counters["next_batch"] += 1
    return counters["position"]


async def _write_and_checkpoint(
    batch: list[Any],
    destination: Any,
    dst_target: str,
    destination_kwargs: dict[str, Any],
    store: Optional[FileCheckpointStore],
    progress: Optional[Callable[[TransferProgress], Any | Awaitable[Any]]],
    started: float,
    counters: dict[str, Any],
    batch_mark: Optional[tuple[int, int]] = None,
) -> None:
    """Write one batch, update counters, checkpoint, and report progress."""
    await destination.bulk_write(dst_target, batch, **destination_kwargs)  # type: ignore[arg-type]
    counters["records_copied"] += len(batch)
    counters["batches_written"] += 1
    for record in batch:
        counters["bytes_copied"] += len(str(record))
    position = _finish_batch(counters, batch_mark)

    elapsed = asyncio.get_event_loop().time() - started
    if store is not None:
        result = RecordCopyResult(
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            records_read=position,
        )
        store.save(result)
    if progress is not None:
        snapshot = TransferProgress(
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            bytes_copied=counters["bytes_copied"],
            records_total=None,
            elapsed_seconds=elapsed,
            records_skipped=counters.get("records_skipped", 0),
        )
        await _resolve_any(progress(snapshot))


async def _flush_pending(
    pending: list[Any],
    concurrency: int,
    cancel_event: Optional[asyncio.Event],
    write_fn: Callable[[list[Any]], Any],
    in_flight: list[asyncio.Task[None]],
) -> None:
    """Flush pending records as a batch, either inline or as a concurrent task."""
    if not pending:
        return
    batch = list(pending)
    pending.clear()
    if cancel_event is not None and cancel_event.is_set():
        raise asyncio.CancelledError()
    if concurrency <= 1:
        await write_fn(batch)
    else:
        task = asyncio.create_task(write_fn(batch))
        in_flight.append(task)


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


async def transfer(  # noqa: C901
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
    * **Cursor-based resume**: ``cursor_field`` names a source record field
      (e.g. ``id`` or ``updated_at``). When set, the last cursor value is
      persisted with each checkpoint; on resume, records are skipped until
      their cursor value exceeds the saved one. Requires ``checkpoint_path``.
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
        Explicit source target (table, index, or prefix). Defaults to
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
        When True and a checkpoint exists, skip already-copied records. With
        ``concurrency`` above 1, batches that finished after a failed batch
        are written again, so use an idempotent destination.
    cursor_field:
        Optional name of a record field used for cursor-based resume. When set,
        records are skipped until their cursor value exceeds the last saved
        cursor. Requires ``checkpoint_path`` and ``resume=True``.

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
        or ``cursor_field`` is set without ``checkpoint_path``.
    asyncio.CancelledError
        If ``cancel_event`` is set during the transfer.
    """
    if concurrency <= 0:
        raise ValueError("concurrency must be greater than zero")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    if validation_mode not in (STRICT, PERMISSIVE):
        raise ValueError(f"invalid validation_mode: {validation_mode!r}; use 'strict' or 'permissive'")
    if cursor_field is not None and checkpoint_path is None:
        raise ValueError("cursor_field requires checkpoint_path")

    source_kwargs = source_kwargs or {}
    destination_kwargs = destination_kwargs or {}

    src_target, dst_target = _resolve_transfer_targets(
        source_target,
        source_args,
        destination_target,
        destination_args,
    )

    source_schema, dest_schema = await _discover_transfer_schemas(
        source, destination, src_target, dst_target, auto_convert
    )

    field_map = _build_field_map(source_schema, dest_schema, schema_mapping)

    record_iter = source.read(src_target, **source_kwargs)
    # In strict mode, check every record before the first write.
    validate_first = validation_mode == STRICT and (
        source_model is not None
        or destination_model is not None
        or (dest_schema is not None and bool(dest_schema.fields))
    )
    if validate_first:
        record_iter = await _load_strict_records(record_iter, dest_schema, source_model, strict)
        source_model = None  # Already applied.
    record_iter = _normalize_records(record_iter)

    store, skip_count = _setup_transfer_checkpoint(checkpoint_path, resume)

    cursor_state: Optional[TransferCursor] = None
    if cursor_field and store is not None and resume:
        cursor_state = store.load_cursor()
        if cursor_state is not None:
            skip_count = _resume_position(cursor_state)

    if skip_count:
        record_iter = _skip_records(record_iter, skip_count)

    started = asyncio.get_event_loop().time()
    counters = _new_counters(skip_count)
    last_cursor_value: Any = None

    pending: list[Any] = []
    in_flight: list[asyncio.Task[None]] = []

    async def process(record: Mapping[str, Any]) -> Mapping[str, Any]:
        return await _process_record(record, field_map, dest_schema, auto_convert, transform, field_types)

    prepared: Any = _prepare_records(
        record_iter,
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

    batch_number = 0
    position = skip_count

    async for position, record, mapped in prepared:
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()

        pending.append(mapped)

        if cursor_field:
            cursor_val = record.get(cursor_field)
            if cursor_val is not None:
                last_cursor_value = cursor_val

        if len(pending) >= batch_size:
            batch = list(pending)
            pending = []
            batch_mark = (batch_number, position)
            batch_number += 1
            if concurrency <= 1:
                await _write_and_checkpoint(
                    batch,
                    destination,
                    dst_target,
                    destination_kwargs,
                    store,
                    progress,
                    started,
                    counters,
                    batch_mark,
                )
            else:
                if cancel_event is not None and cancel_event.is_set():
                    raise asyncio.CancelledError()
                task = asyncio.create_task(
                    _write_and_checkpoint(
                        batch,
                        destination,
                        dst_target,
                        destination_kwargs,
                        store,
                        progress,
                        started,
                        counters,
                        batch_mark,
                    )
                )
                in_flight.append(task)
                if len(in_flight) >= concurrency:
                    done, _ = await asyncio.wait(in_flight, return_when=asyncio.FIRST_COMPLETED)
                    in_flight = [t for t in in_flight if t not in done]
                    for t in done:
                        await t

    # Flush remaining records.
    if pending:
        batch = list(pending)
        pending = []
        batch_mark = (batch_number, position)
        if concurrency <= 1:
            await _write_and_checkpoint(
                batch,
                destination,
                dst_target,
                destination_kwargs,
                store,
                progress,
                started,
                counters,
                batch_mark,
            )
        else:
            task = asyncio.create_task(
                _write_and_checkpoint(
                    batch,
                    destination,
                    dst_target,
                    destination_kwargs,
                    store,
                    progress,
                    started,
                    counters,
                    batch_mark,
                )
            )
            in_flight.append(task)

    # Wait for all in-flight concurrent writes.
    if in_flight:
        await asyncio.gather(*in_flight)

    # Save cursor checkpoint if cursor tracking was enabled.
    if cursor_field and store is not None:
        cursor_ckpt = TransferCursor(
            last_cursor_value=last_cursor_value,
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            records_read=counters["position"],
        )
        store.save_cursor(cursor_ckpt)

    duration = asyncio.get_event_loop().time() - started
    return TransferResult(
        records_copied=counters["records_copied"],
        batches_written=counters["batches_written"],
        bytes_copied=counters["bytes_copied"],
        duration_seconds=duration,
        records_total=None,
        cursor=last_cursor_value,
        records_skipped=counters["records_skipped"],
        validation_errors=tuple(counters["validation_errors"]),
    )


async def _stream_write_and_checkpoint(
    batch: list[Any],
    destination: Any,
    dst_target: str,
    destination_kwargs: dict[str, Any],
    store: Optional[FileCheckpointStore],
    counters: dict[str, Any],
    last_cursor_value: Any,
    batch_mark: tuple[int, int],
) -> None:
    """Write one batch and persist cursor checkpoint for streaming transfers."""
    await destination.bulk_write(dst_target, batch, **destination_kwargs)  # type: ignore[arg-type]
    counters["records_copied"] += len(batch)
    counters["batches_written"] += 1
    for record in batch:
        counters["bytes_copied"] += len(str(record))
    position = _finish_batch(counters, batch_mark)

    if store is not None:
        result = RecordCopyResult(
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            records_read=position,
        )
        store.save(result)
        cursor_ckpt = TransferCursor(
            last_cursor_value=last_cursor_value,
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            records_read=position,
        )
        store.save_cursor(cursor_ckpt)


async def stream_transfer(  # noqa: C901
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
) -> AsyncIterator[TransferProgress]:
    """Stream records from source to destination, yielding progress after each batch.

    Like :func:`transfer`, but instead of returning a single result at the end,
    it yields a :class:`TransferProgress` snapshot after every batch is written.
    This enables callers to stream progress to a UI, log, or monitoring system
    in real time.

    All parameters have the same meaning as in :func:`transfer`, except there is
    no ``progress`` callback (use the yielded :class:`TransferProgress` instead).
    The final snapshot also carries ``validation_errors``.

    Yields
    ------
    TransferProgress
        Progress snapshot after each batch is written.

    Returns
    -------
    The final :class:`TransferResult` when the generator is exhausted
    (accessible via ``async for`` return value or ``StopAsyncIteration.value``).
    """
    if concurrency <= 0:
        raise ValueError("concurrency must be greater than zero")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    if validation_mode not in (STRICT, PERMISSIVE):
        raise ValueError(f"invalid validation_mode: {validation_mode!r}; use 'strict' or 'permissive'")
    if cursor_field is not None and checkpoint_path is None:
        raise ValueError("cursor_field requires checkpoint_path")

    source_kwargs = source_kwargs or {}
    destination_kwargs = destination_kwargs or {}

    src_target, dst_target = _resolve_transfer_targets(
        source_target,
        source_args,
        destination_target,
        destination_args,
    )

    source_schema, dest_schema = await _discover_transfer_schemas(
        source, destination, src_target, dst_target, auto_convert
    )

    field_map = _build_field_map(source_schema, dest_schema, schema_mapping)

    record_iter = source.read(src_target, **source_kwargs)
    # In strict mode, check every record before the first write.
    validate_first = validation_mode == STRICT and (
        source_model is not None
        or destination_model is not None
        or (dest_schema is not None and bool(dest_schema.fields))
    )
    if validate_first:
        record_iter = await _load_strict_records(record_iter, dest_schema, source_model, strict)
        source_model = None  # Already applied.
    record_iter = _normalize_records(record_iter)

    store, skip_count = _setup_transfer_checkpoint(checkpoint_path, resume)

    cursor_state: Optional[TransferCursor] = None
    if cursor_field and store is not None and resume:
        cursor_state = store.load_cursor()
        if cursor_state is not None:
            skip_count = _resume_position(cursor_state)

    if skip_count:
        record_iter = _skip_records(record_iter, skip_count)

    started = asyncio.get_event_loop().time()
    counters = _new_counters(skip_count)
    last_cursor_value: Any = None

    pending: list[Any] = []
    in_flight: list[asyncio.Task[None]] = []

    async def process(record: Mapping[str, Any]) -> Mapping[str, Any]:
        return await _process_record(record, field_map, dest_schema, auto_convert, transform, field_types)

    prepared: Any = _prepare_records(
        record_iter,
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

    batch_number = 0
    position = skip_count

    async for position, record, mapped in prepared:
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()

        # Track cursor value for this record.
        if cursor_field:
            cursor_val = record.get(cursor_field)
            if cursor_val is not None:
                last_cursor_value = cursor_val

        pending.append(mapped)

        if len(pending) >= batch_size:
            batch = list(pending)
            pending = []
            batch_mark = (batch_number, position)
            batch_number += 1
            cursor_value = last_cursor_value if cursor_field else None
            if concurrency <= 1:
                await _stream_write_and_checkpoint(
                    batch,
                    destination,
                    dst_target,
                    destination_kwargs,
                    store,
                    counters,
                    cursor_value,
                    batch_mark,
                )
                elapsed = asyncio.get_event_loop().time() - started
                yield TransferProgress(
                    records_copied=counters["records_copied"],
                    batches_written=counters["batches_written"],
                    bytes_copied=counters["bytes_copied"],
                    records_total=None,
                    elapsed_seconds=elapsed,
                    cursor=cursor_value,
                    records_skipped=counters["records_skipped"],
                )
            else:
                if cancel_event is not None and cancel_event.is_set():
                    raise asyncio.CancelledError()
                task = asyncio.create_task(
                    _stream_write_and_checkpoint(
                        batch,
                        destination,
                        dst_target,
                        destination_kwargs,
                        store,
                        counters,
                        cursor_value,
                        batch_mark,
                    )
                )
                in_flight.append(task)
                if len(in_flight) >= concurrency:
                    done, _ = await asyncio.wait(in_flight, return_when=asyncio.FIRST_COMPLETED)
                    in_flight = [t for t in in_flight if t not in done]
                    for t in done:
                        await t

    # Flush remaining records.
    if pending:
        batch = list(pending)
        pending = []
        batch_mark = (batch_number, position)
        cursor_value = last_cursor_value if cursor_field else None
        if concurrency <= 1:
            await _stream_write_and_checkpoint(
                batch,
                destination,
                dst_target,
                destination_kwargs,
                store,
                counters,
                cursor_value,
                batch_mark,
            )
            elapsed = asyncio.get_event_loop().time() - started
            yield TransferProgress(
                records_copied=counters["records_copied"],
                batches_written=counters["batches_written"],
                bytes_copied=counters["bytes_copied"],
                records_total=None,
                elapsed_seconds=elapsed,
                cursor=cursor_value,
                records_skipped=counters["records_skipped"],
            )
        else:
            task = asyncio.create_task(
                _stream_write_and_checkpoint(
                    batch,
                    destination,
                    dst_target,
                    destination_kwargs,
                    store,
                    counters,
                    cursor_value,
                    batch_mark,
                )
            )
            in_flight.append(task)

    # Wait for all in-flight concurrent writes.
    if in_flight:
        await asyncio.gather(*in_flight)

    # Save cursor checkpoint if cursor tracking was enabled.
    if cursor_field and store is not None:
        cursor_ckpt = TransferCursor(
            last_cursor_value=last_cursor_value,
            records_copied=counters["records_copied"],
            batches_written=counters["batches_written"],
            records_read=counters["position"],
        )
        store.save_cursor(cursor_ckpt)

    elapsed = asyncio.get_event_loop().time() - started
    final = TransferProgress(
        records_copied=counters["records_copied"],
        batches_written=counters["batches_written"],
        bytes_copied=counters["bytes_copied"],
        records_total=None,
        elapsed_seconds=elapsed,
        cursor=last_cursor_value if cursor_field else None,
        records_skipped=counters["records_skipped"],
        validation_errors=tuple(counters["validation_errors"]),
    )
    yield final
