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
from typing import Any, AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Optional, TypeVar, cast

from .interfaces import Readable, Writable

T = TypeVar("T")
R = TypeVar("R")


@dataclass(frozen=True)
class CopyResult:
    """The amount of data successfully passed to the destination writer."""

    bytes_copied: int
    chunks_copied: int
    checkpoint: Any = None


@dataclass(frozen=True)
class RecordCopyResult:
    """Summary of records successfully submitted to a batch writer."""

    records_copied: int
    batches_written: int
    checkpoint: Any = None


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
class TransferConfig:
    """Configuration for :func:`transfer`.

    Attributes
    ----------
    batch_size:
        Number of records per batch written to the destination.
    concurrency:
        Maximum number of in-flight batches (future use; currently sequential).
    checkpoint_path:
        Optional path to a JSON file used to persist checkpoints. When set,
        each batch's progress is written after it succeeds, enabling resume.
    resume:
        When True and ``checkpoint_path`` exists, skip already-copied records
        on the source and resume from the last checkpoint.
    """

    batch_size: int = 1_000
    concurrency: int = 1
    checkpoint_path: Optional[str] = None
    resume: bool = False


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
            )
        except (json.JSONDecodeError, KeyError, OSError, TypeError, ValueError):
            return None

    def save(self, result: RecordCopyResult) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(asdict(result), indent=2), encoding="utf-8")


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


async def transfer(
    source: Any,
    destination: Any,
    *,
    source_args: tuple[Any, ...] = (),
    source_kwargs: Optional[dict[str, Any]] = None,
    destination_args: tuple[Any, ...] = (),
    destination_kwargs: Optional[dict[str, Any]] = None,
    batch_size: int = 1_000,
    concurrency: int = 1,
    checkpoint_path: Optional[str] = None,
    resume: bool = False,
) -> RecordCopyResult:
    """Transfer records from a source connector to a destination connector.

    Reads records from ``source.read(*source_args, **source_kwargs)`` (which
    must yield record mappings), batches them, and writes each batch to
    ``destination.bulk_write(target, batch, **destination_kwargs)`` where
    ``target`` is the first element of ``destination_args``.

    Checkpointing
    -------------
    If ``checkpoint_path`` is given, progress is persisted as JSON after each
    successfully written batch. Combined with ``resume=True``, a failed or
    interrupted transfer can be resumed without reprocessing already-copied
    records. Writes should be idempotent (or the destination should dedup on
    conflict keys) to avoid duplicates on resume.

    Parameters
    ----------
    source:
        Connector whose ``read`` yields record mappings.
    destination:
        Connector whose ``bulk_write`` accepts record mappings.
    source_args / source_kwargs:
        Passed through to ``source.read``.
    destination_args / destination_kwargs:
        ``destination_args[0]`` is the write target; the rest plus kwargs are
        passed through to ``destination.bulk_write``.
    batch_size:
        Records per batch.
    concurrency:
        Reserved for future parallel batching (currently sequential).
    checkpoint_path:
        Optional path to a JSON checkpoint file.
    resume:
        When True and a checkpoint exists, skip already-copied records.

    Returns
    -------
    RecordCopyResult
        Total records copied and batches written.

    Raises
    ------
    TypeError
        If ``source.read`` does not yield records (e.g. returns bytes for
        object storage). Use :func:`copy_stream` for byte-oriented transfers.
    """
    if concurrency <= 0:
        raise ValueError("concurrency must be greater than zero")
    source_kwargs = source_kwargs or {}
    destination_kwargs = destination_kwargs or {}

    records = source.read(*source_args, **source_kwargs)
    record_iter = _normalize_records(records)

    store: Optional[FileCheckpointStore] = None
    skip_count = 0
    if checkpoint_path:
        store = FileCheckpointStore(checkpoint_path)
        if resume:
            ckpt = store.load()
            if ckpt is not None:
                skip_count = ckpt.records_copied

    if skip_count:
        record_iter = _skip_records(record_iter, skip_count)

    target = destination_args[0] if destination_args else None

    async def write_batch(batch: list[Any]) -> None:
        await destination.bulk_write(target, batch, **destination_kwargs)  # type: ignore[arg-type]

    async def on_checkpoint(result: RecordCopyResult) -> None:
        if store is not None:
            store.save(result)

    return await copy_records(
        record_iter,
        write_batch,
        batch_size=batch_size,
        checkpoint=on_checkpoint,
    )
