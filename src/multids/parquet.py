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

from .contracts import SchemaDescription, SchemaField
from .errors import ConnectorDependencyError
from .interfaces import Readable, Writable
from .schema import _native_name, map_sql_type
from .workflows import iter_records

__all__ = ["ParquetSource", "read_parquet", "write_parquet"]

_CHUNK_SIZE = 1024 * 1024
_BATCH_SIZE = 10_000
#: The name of Parquet files in a ``SchemaDescription``.
BACKEND = "parquet"

#: SQL types whose values the drivers return as text. Others, such as arrays, get their type from the values.
_TEXT = frozenset(
    "char varchar nchar nvarchar character text tinytext mediumtext longtext ntext enum set uuid uniqueidentifier xml "
    "name".split()
) | {"character varying"}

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


def _open_file(pa: Any, file: Any) -> Any:
    try:
        return pa.parquet.ParquetFile(file)
    except pa.ArrowInvalid as exc:
        raise ValueError(f"not a valid Parquet file: {exc}") from exc


def _open_batches(pa: Any, file: Any, columns: Optional[Sequence[str]], batch_size: int) -> Any:
    parquet = _open_file(pa, file)
    missing = [name for name in columns or () if name not in parquet.schema_arrow.names]
    if missing:
        raise ValueError(f"the Parquet file has no column {', '.join(map(repr, missing))}")
    return parquet.iter_batches(batch_size=batch_size, columns=None if columns is None else list(columns))


async def _download(source: Readable, args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> Any:
    """Copy an object to a temporary file, which is deleted when it is closed."""
    file = tempfile.TemporaryFile()
    try:
        async for chunk in source.read_stream(*args, **kwargs):
            await _in_thread(file.write, chunk)
        file.seek(0)
    except BaseException:
        file.close()
        raise
    return file


async def read_parquet(
    source: Readable, *args: Any, columns: Optional[Sequence[str]] = None, batch_size: int = _BATCH_SIZE, **kwargs: Any
) -> AsyncIterator[dict[str, Any]]:
    """Yield each row of a Parquet file as a dictionary.

    ``args`` and ``kwargs`` are passed to ``source.read_stream``, for example
    ``read_parquet(s3, "my-bucket", "events.parquet")``. ``columns`` limits the
    columns that are read, and ``batch_size`` is the number of rows in memory.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    _pyarrow()
    async for record in _read_file(await _download(source, args, kwargs), columns, batch_size):
        yield record


async def _read_file(file: Any, columns: Optional[Sequence[str]], batch_size: int) -> AsyncIterator[dict[str, Any]]:
    pa = _pyarrow()
    with file:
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


def _describe_column(pa: Any, field: Any) -> SchemaField:  # noqa: C901
    """Describe a column with the names of SQL types, which ``create_table`` understands."""
    types, kind = pa.types, field.type
    if types.is_dictionary(kind):
        kind = kind.value_type
    options: dict[str, Any] = {}
    if types.is_uint64(kind):
        name, options["unsigned"] = "bigint", True
    elif types.is_int64(kind) or types.is_uint32(kind):
        name = "bigint"
    elif types.is_int32(kind) or types.is_uint16(kind):
        name = "int"
    elif types.is_integer(kind):
        name = "smallint"
    elif types.is_floating(kind):
        name = "double precision"
    elif types.is_decimal(kind):
        name, options["precision"], options["scale"] = "decimal", kind.precision, kind.scale
    elif types.is_boolean(kind):
        name = "boolean"
    elif types.is_string(kind) or types.is_large_string(kind):
        name = "text"
    elif types.is_fixed_size_binary(kind):
        name, options["length"] = "varbinary", kind.byte_width
    elif types.is_binary(kind) or types.is_large_binary(kind):
        name = "bytea"
    elif types.is_date(kind):
        name = "date"
    elif types.is_time(kind):
        name = "time"
    elif types.is_timestamp(kind):
        name = "timestamp" if kind.tz is None else "timestamp with time zone"
    elif types.is_nested(kind):
        name = "json"
    else:
        name = str(kind)  # create_table asks for a type.
    return SchemaField(field.name, name, map_sql_type(name), field.nullable, **options)


def named_types(field_types: Mapping[str, str]) -> dict[str, Any]:
    """Return the pyarrow types for multids types. The type of decimal numbers depends on the values."""
    pa = _pyarrow()
    known = {
        "integer": pa.int64(),
        "boolean": pa.bool_(),
        "string": pa.string(),
        "json": pa.string(),
        "bytes": pa.binary(),
        "datetime": pa.timestamp("us"),
    }
    return {name: known[kind] for name, kind in field_types.items() if kind in known}


def arrow_types(schema: SchemaDescription) -> dict[str, Any]:  # noqa: C901
    """Return the pyarrow types for the columns of a SQL table. Columns without a certain type are left out."""
    pa = _pyarrow()
    result: dict[str, Any] = {}
    for field in schema.fields:
        native, kind = _native_name(field.type), field.multids_type
        if schema.backend == "mssql" and native in ("timestamp", "rowversion"):
            result[field.name] = pa.binary()
        elif native == "year" or kind == "integer":
            result[field.name] = pa.decimal128(20, 0) if field.unsigned and native == "bigint" else pa.int64()
        elif native in ("money", "smallmoney") and schema.backend == "mssql":
            result[field.name] = pa.decimal128(19, 4)
        elif native in ("decimal", "numeric"):
            precision, scale = field.precision, field.scale or 0
            if precision is not None and 0 <= scale <= precision <= 76:
                result[field.name] = (pa.decimal128 if precision <= 38 else pa.decimal256)(precision, scale)
        elif kind == "decimal" and native != "money":
            result[field.name] = pa.float64()
        elif native == "bit" and schema.backend == "sql" and (field.precision or 1) > 1:
            result[field.name] = pa.binary()
        elif kind == "boolean":
            result[field.name] = pa.bool_()
        elif kind == "bytes":
            result[field.name] = pa.binary()
        elif native == "date":
            result[field.name] = pa.date32()
        elif native in ("time", "time without time zone"):
            result[field.name] = pa.time64("us")
        elif native in ("timestamp with time zone", "timestamptz", "datetimeoffset"):
            result[field.name] = pa.timestamp("us", tz="UTC")
        elif kind == "datetime" and native != "time with time zone":
            result[field.name] = pa.timestamp("us")
        elif kind == "json" or native in _TEXT:
            result[field.name] = pa.string()
    return result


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


def _to_table(pa: Any, records: list[Mapping[str, Any]], schema: Any, types: Mapping[str, Any]) -> Any:
    """Build a table from records. Without a schema, it is taken from ``types`` and from these records."""
    names = list(dict.fromkeys(name for record in records for name in record)) if records else list(types)
    columns = {name: [_plain(record.get(name)) for record in records] for name in names}
    if schema is None:
        schema = pa.schema(
            [(name, types.get(name) or _column_type(pa, name, values)) for name, values in columns.items()]
        )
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

    def __init__(self, pa: Any, file: Any, schema: Any, types: Mapping[str, Any], compression: str):
        self._pa, self._file, self._schema, self._compression = pa, file, schema, compression
        self._types = types
        self._writer: Any = None

    def write(self, records: list[Mapping[str, Any]]) -> None:
        if not records and self._writer is not None:
            return
        table = _to_table(self._pa, records, self._schema, self._types)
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
    batch_size: int = _BATCH_SIZE,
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
    return await _write_file(destination, records, args, schema, {}, batch_size, compression)


async def _write_file(
    destination: Writable,
    records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]],
    args: tuple[Any, ...],
    schema: Any,
    types: Mapping[str, Any],
    batch_size: int,
    compression: str,
) -> int:
    """Do the work of :func:`write_parquet`. ``types`` holds the types of the columns that are known."""
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    pa = _pyarrow()
    count = 0
    with tempfile.TemporaryFile() as file:
        writer = _Writer(pa, file, schema, types, compression)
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
        #: Whether ``describe_file`` keeps the file for the following ``read``. Set by ``transfer``.
        self._keep_file = False
        self._files: dict[str, Any] = {}

    async def describe_file(self, target: str, /) -> SchemaDescription:
        """Return the columns of the file ``target``, for :func:`multids.create_table`."""
        pa = _pyarrow()
        file = self._files.pop(target, None) or await _download(self._connector, (*self._args, target), {})
        try:
            schema = (await _in_thread(_open_file, pa, file)).schema_arrow
        except BaseException:
            file.close()
            raise
        if self._keep_file:
            file.seek(0)
            self._files[target] = file
        else:
            file.close()
        wanted = schema.names if self._columns is None else self._columns
        fields = tuple(_describe_column(pa, field) for field in schema if field.name in wanted)
        return SchemaDescription(target=target, backend=BACKEND, fields=fields)

    def read(self, target: str, /, **params: Any) -> AsyncIterator[dict[str, Any]]:
        """Yield the rows of the file ``target``."""
        options = {"columns": self._columns, **params}
        file = self._files.pop(target, None)
        if file is not None:
            return _read_file(file, options["columns"], options.get("batch_size", _BATCH_SIZE))
        return read_parquet(self._connector, *self._args, target, **options)
