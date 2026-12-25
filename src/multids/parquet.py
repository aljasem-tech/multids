"""Read and write Parquet files, so that object storage can take part in :func:`multids.transfer`.

The functions work with every connector that has ``read_stream`` and ``write_stream``: S3, Azure Blob Storage, Google
Cloud Storage and local files. A file passes through a temporary file on disk, and only one group of rows is held in
memory. Install the ``parquet`` extra.
"""

from __future__ import annotations

import asyncio
import datetime
import tempfile
import uuid
from numbers import Integral
from typing import Any, AsyncIterable, AsyncIterator, Callable, Iterable, Mapping, Optional, Sequence, TypeVar

from .errors import ConnectorDependencyError
from .interfaces import Readable, Writable
from .workflows import iter_records

__all__ = ["ParquetSource", "read_parquet", "write_parquet"]

_CHUNK_SIZE = 1024 * 1024

T = TypeVar("T")


def _pyarrow() -> Any:
    try:
        import pyarrow
        import pyarrow.parquet
    except ImportError as exc:
        raise ConnectorDependencyError("pyarrow is required; install it with `pip install multids[parquet]`") from exc
    return pyarrow


async def _in_thread(function: Callable[..., T], *args: Any) -> T:
    """Run ``function`` in a thread. When cancelled, wait until it no longer uses the temporary file."""
    task = asyncio.ensure_future(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.wait({task})
        raise


def _to_records(batch: Any) -> list[dict[str, Any]]:
    """Convert rows to Python values. Python has no nanoseconds, so they are cut to microseconds."""
    pa = _pyarrow()
    columns = []
    for column in batch.columns:
        kind = column.type
        if pa.types.is_timestamp(kind) and kind.unit == "ns":
            column = column.cast(pa.timestamp("us", tz=kind.tz), safe=False)
        elif pa.types.is_duration(kind) and kind.unit == "ns":
            column = column.cast(pa.duration("us"), safe=False)
        elif pa.types.is_time64(kind) and kind.unit == "ns":
            column = column.cast(pa.time64("us"), safe=False)
        columns.append(column.to_pylist())
    names = batch.schema.names
    if not columns:
        return [{} for _ in range(batch.num_rows)]
    return [dict(zip(names, values)) for values in zip(*columns)]


def _open_batches(pa: Any, file: Any, columns: Optional[Sequence[str]], batch_size: int) -> Any:
    try:
        parquet = pa.parquet.ParquetFile(file)
    except pa.ArrowInvalid as exc:
        raise ValueError(f"not a valid Parquet file: {exc}") from exc
    missing = [name for name in columns or () if name not in parquet.schema_arrow.names]
    if missing:
        raise ValueError(f"the Parquet file has no column {', '.join(map(repr, missing))}")
    return parquet.iter_batches(batch_size=batch_size, columns=None if columns is None else list(columns))


async def read_parquet(
    source: Readable, *args: Any, columns: Optional[Sequence[str]] = None, batch_size: int = 10_000, **kwargs: Any
) -> AsyncIterator[dict[str, Any]]:
    """Yield each row of a Parquet file as a dictionary.

    ``args`` and ``kwargs`` are passed to ``source.read_stream``, for example
    ``read_parquet(s3, "my-bucket", "events.parquet")``. ``columns`` limits the
    columns that are read, and ``batch_size`` is the number of rows in memory.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    pa = _pyarrow()
    with tempfile.TemporaryFile() as file:
        async for chunk in source.read_stream(*args, **kwargs):
            await _in_thread(file.write, chunk)
        file.seek(0)
        batches = await _in_thread(_open_batches, pa, file, columns, batch_size)

        def read_next() -> Optional[list[dict[str, Any]]]:
            batch = next(batches, None)
            return None if batch is None else _to_records(batch)

        while True:
            try:
                records = await _in_thread(read_next)
            except pa.ArrowException as exc:
                raise ValueError(f"the Parquet file cannot be read: {exc}") from exc
            if records is None:
                return
            for record in records:
                yield record


def _plain(value: Any) -> Any:
    return str(value) if isinstance(value, uuid.UUID) else value


def _column_type(pa: Any, name: str, values: list[Any]) -> Any:
    try:
        kind = pa.array(values).type
    except (pa.ArrowException, TypeError, OverflowError) as exc:
        raise ValueError(f"column {name!r} has values of different or unsupported types: {exc}") from exc
    # Later numbers may have more digits before the decimal point.
    return pa.decimal128(38, kind.scale) if pa.types.is_decimal128(kind) else kind


def _fits(types: Any, value: Any, kind: Any) -> bool:
    """Whether pyarrow stores the value unchanged. It would cut other values without an error."""
    if types.is_integer(kind):
        return isinstance(value, Integral)
    if types.is_date(kind):
        return isinstance(value, datetime.date) and not isinstance(value, datetime.datetime)
    if types.is_timestamp(kind):
        if not isinstance(value, datetime.datetime) or (value.utcoffset() is None) != (kind.tz is None):
            return False
        microseconds = value.microsecond
    elif types.is_time(kind):
        if not isinstance(value, datetime.time):
            return False
        microseconds = value.microsecond
    elif types.is_duration(kind):
        if not isinstance(value, datetime.timedelta):
            return False
        microseconds = value.microseconds
    else:
        return not (types.is_nested(kind) and isinstance(value, (bytes, bytearray)))
    return microseconds % {"s": 1_000_000, "ms": 1_000}.get(kind.unit, 1) == 0


def _check_values(types: Any, name: str, values: list[Any], kind: Any) -> None:
    """Reject values that pyarrow would change or leave out without an error."""
    values = [value for value in values if value is not None]
    for value in values:
        if not _fits(types, value, kind):
            raise ValueError(
                f"column {name!r} has a {type(value).__name__} value that does not fit its type {kind}; "
                "pass a schema with a suitable type"
            )
    if types.is_struct(kind):
        objects = [value for value in values if isinstance(value, Mapping)]
        fields = {field.name: field.type for field in kind}
        unknown = {key for value in objects for key in value} - fields.keys()
        if unknown:
            raise ValueError(f"field {name}.{min(unknown)} is not in the schema; pass a schema that contains it")
        for key, field_type in fields.items():
            _check_values(types, f"{name}.{key}", [value.get(key) for value in objects], field_type)
    elif types.is_list(kind) or types.is_large_list(kind):
        items = [item for value in values if isinstance(value, (list, tuple)) for item in value]
        _check_values(types, name, items, kind.value_type)


def _to_table(pa: Any, records: list[Mapping[str, Any]], schema: Any) -> Any:
    """Build a table from records. Without a schema, it is taken from these records."""
    names = list(dict.fromkeys(name for record in records for name in record))
    columns = {name: [_plain(record.get(name)) for record in records] for name in names}
    if schema is None:
        schema = pa.schema([(name, _column_type(pa, name, values)) for name, values in columns.items()])
    unknown = [name for name in names if name not in schema.names]
    if unknown:
        raise ValueError(f"column {unknown[0]!r} is not in the schema; pass a schema that contains every column")
    arrays = []
    for field in schema:
        values = columns.get(field.name, [None] * len(records))
        _check_values(pa.types, field.name, values, field.type)
        try:
            arrays.append(pa.array(values, type=field.type))
        except (pa.ArrowException, TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                f"column {field.name!r} has a value that does not fit its type {field.type}; "
                f"pass a schema with a suitable type: {exc}"
            ) from exc
    return pa.Table.from_arrays(arrays, schema=schema)


class _Writer:
    """Writes batches of records to a file. The first batch sets the schema, unless there is one."""

    def __init__(self, pa: Any, file: Any, schema: Any, compression: str):
        self._pa, self._file, self._schema, self._compression = pa, file, schema, compression
        self._writer: Any = None

    def write(self, records: list[Mapping[str, Any]]) -> None:
        if not records and self._writer is not None:
            return
        table = _to_table(self._pa, records, self._schema)
        try:
            if self._writer is None:
                self._schema = table.schema
                self._writer = self._pa.parquet.ParquetWriter(self._file, table.schema, compression=self._compression)
            self._writer.write_table(table)
        except self._pa.ArrowException as exc:
            raise ValueError(f"the records cannot be stored as Parquet: {exc}") from exc

    def close(self) -> None:
        if self._writer is not None:
            self._writer.close()


async def write_parquet(
    destination: Writable,
    records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]],
    *args: Any,
    schema: Any = None,
    batch_size: int = 10_000,
    compression: str = "snappy",
) -> int:
    """Write records to one Parquet file, and return the number of records.

    ``args`` are passed to ``destination.write_stream`` after the stream, for
    example ``write_parquet(s3, records, "my-bucket", "events.parquet")``.

    The column types come from the first ``batch_size`` records, unless
    ``schema`` (a ``pyarrow.Schema``) is given. A later record that does not
    fit raises ``ValueError``. The upload starts when the file is complete, so
    an error in the records leaves nothing at the destination.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    pa = _pyarrow()
    count = 0
    with tempfile.TemporaryFile() as file:
        writer = _Writer(pa, file, schema, compression)
        try:
            batch: list[Mapping[str, Any]] = []
            async for record in iter_records(records):
                batch.append(record)
                count += 1
                if len(batch) == batch_size:
                    await _in_thread(writer.write, batch)
                    batch = []
            await _in_thread(writer.write, batch)
        finally:
            await _in_thread(writer.close)
        file.seek(0)

        async def stream() -> AsyncIterator[bytes]:
            while chunk := await _in_thread(file.read, _CHUNK_SIZE):
                yield chunk

        await destination.write_stream(stream(), *args)
    return count


class ParquetSource:
    """Makes Parquet files usable as the source of :func:`multids.transfer`.

    ``args`` are the arguments of ``read_stream`` before the object key, which
    is the bucket for object storage and nothing for local files::

        await transfer(
            ParquetSource(s3, "my-bucket"), postgres,
            source_target="events.parquet", destination_target="events",
        )

    ``columns`` limits the columns that are read. The caller remains
    responsible for closing the connector.
    """

    def __init__(self, connector: Readable, *args: Any, columns: Optional[Sequence[str]] = None):
        self._connector = connector
        self._args = args
        self._columns = columns

    def read(self, target: str, /, **params: Any) -> AsyncIterator[dict[str, Any]]:
        """Yield the rows of the file ``target``."""
        return read_parquet(self._connector, *self._args, target, **{"columns": self._columns, **params})
