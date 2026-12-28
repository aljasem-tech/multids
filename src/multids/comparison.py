"""Compare what a transfer should have written with what the destination holds.

:func:`compare` reads both sides and changes nothing. It converts each source record as :func:`multids.transfer` does,
so it reports what a transfer did wrong, what is missing, and what was changed in the destination afterwards.
"""

from __future__ import annotations

import base64
import json
import time as clock
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from hashlib import blake2b
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping, Optional, Sequence, TypeVar

from .contracts import SchemaDescription, SchemaField
from .errors import ConnectorOperationError
from .incremental import _is_query
from .schema import _coerce_value, _native_name, duration_text, split_document_id
from .workflows import (
    _apply_schema_mapping,
    _close_source,
    _normalize_records,
    _process_record,
    _resolve_any,
    _source_query,
)

__all__ = ["Comparison", "Difference", "compare"]

_DOCUMENT_ID = "_id"
_HASH_SIZE = 16
#: Types that fill short values with spaces.
_PADDED = frozenset({"char", "nchar", "character", "bpchar"})
_UUIDS = frozenset({"uuid", "uniqueidentifier"})
_JSON = frozenset({"json", "jsonb"})
#: The value null inside of a JSON column. It is not the same as a column without a value.
_JSON_NULL = ("null",)

T = TypeVar("T")
Transform = Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]


@dataclass(frozen=True)
class Difference:
    """A record that both sides have, with other values."""

    #: The key fields of the record, as the destination names them.
    key: dict[str, Any]
    #: The names of the fields that differ.
    fields: tuple[str, ...]
    #: The expected and the stored value of these fields. Not part of ``repr()``, because logs are often shared.
    values: dict[str, tuple[Any, Any]] = dataclass_field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class Comparison:
    """The result of :func:`compare`. The numbers are complete, the lists hold at most ``limit`` examples."""

    source_records: int
    destination_records: int
    #: Records that the destination does not have.
    missing: int
    #: Records that only the destination has.
    extra: int
    #: Records that both sides have, with other values.
    different: int
    #: Records that the destination has more than once.
    duplicates: int
    missing_keys: tuple[dict[str, Any], ...] = ()
    extra_keys: tuple[dict[str, Any], ...] = ()
    differences: tuple[Difference, ...] = ()
    duplicate_keys: tuple[dict[str, Any], ...] = ()
    #: How many of the different records differ in a field.
    fields: dict[str, int] = dataclass_field(default_factory=dict)
    #: The key and the other fields that were compared.
    compared: tuple[str, ...] = ()
    #: Fields that only the destination has, or that ``fields`` leaves out.
    not_compared: tuple[str, ...] = ()
    duration_seconds: float = 0.0

    @property
    def equal(self) -> bool:
        """Whether no difference was found."""
        return not (self.missing or self.extra or self.different or self.duplicates)


# ---------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------


def _number(value: int | float | Decimal) -> str:
    """Return the same text for equal numbers. A float counts as the shortest number that is stored as this float."""
    number = Decimal(repr(value)) if isinstance(value, float) else Decimal(value)
    if not number.is_finite():
        return str(number).lower()
    text = format(number, "f")
    text = text.rstrip("0").rstrip(".") if "." in text else text
    return "0" if text == "-0" else text


def _moment(value: datetime) -> datetime:
    """Return a time in UTC. Without an offset, it is taken as UTC, as everywhere in multids."""
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value


def _canonical(value: Any) -> str:  # noqa: C901
    """Return a text that is equal for equal values, whatever type a driver uses for them."""
    kind = type(value)
    if kind is str:  # The most frequent types first.
        return "s" + value
    if kind is int:
        return f"n{value}"
    if value is None:
        return "-"
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, str):
        return "s" + value
    if isinstance(value, (int, float, Decimal)):
        return "n" + _number(value)
    if isinstance(value, datetime):
        return "t" + _moment(value).isoformat()
    if isinstance(value, timedelta) and timedelta(0) <= value < timedelta(days=1):
        value = (datetime.min + value).time()  # MySQL returns TIME like this.
    if isinstance(value, (date, time)):
        return "t" + value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "b" + bytes(value).hex()
    if isinstance(value, Mapping):
        items = sorted((str(name), _canonical(item)) for name, item in value.items())
        return "m" + json.dumps(items)
    if isinstance(value, (list, tuple)):
        return "l" + json.dumps([_canonical(item) for item in value])
    return "s" + str(value)


def _parse_json(value: Any) -> Any:
    try:
        return json.loads(value, parse_float=Decimal)
    except (ValueError, TypeError):
        return value


def _parse_time(value: Any) -> Any:
    try:
        return datetime.fromisoformat(value) if isinstance(value, str) else value
    except ValueError:
        return value


def _as_document(value: Any) -> Any:
    """Return a value as OpenSearch stores it, but keep the exact number."""
    if isinstance(value, Mapping):
        return {str(name): _as_document(item) for name, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_as_document(item) for item in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return duration_text(value)
    return value


class _Column:
    """How the values of one field are compared."""

    def __init__(
        self,
        name: str,
        stored: Optional[SchemaField],
        source: Optional[SchemaField],
        backend: str,
        decoded_json: tuple[bool, bool],
        tolerances: tuple[Optional[timedelta], Any],
    ):
        self.name = name
        kinds = {_native_name(field.type) for field in (stored, source) if field is not None}
        native = _native_name(stored.type) if stored is not None else ""
        self._documents = backend == "opensearch"
        self._json = bool(kinds & _JSON)
        self._decoded = decoded_json
        self._uuid = bool(kinds & _UUIDS)
        self._padded = bool(kinds & _PADDED)
        # Four bytes hold six digits exactly. MySQL returns no more than these.
        self._single = native in ("real", "float4") or (backend == "sql" and native == "float")
        kind = stored.multids_type if stored is not None else ""
        self._time = kind == "datetime"
        self._boolean = "boolean" in {field.multids_type for field in (stored, source) if field is not None}
        time_tolerance, number_tolerance = tolerances
        self.tolerance: Any = None
        if self._time and time_tolerance:
            self.tolerance = time_tolerance
        elif kind == "decimal" and number_tolerance:
            self.tolerance = (
                Decimal(repr(number_tolerance)) if isinstance(number_tolerance, float) else number_tolerance
            )

    def plain(self, value: Any, *, stored: bool) -> Any:
        """Remove the differences between databases that have no meaning."""
        if value is None:
            return None
        if self._documents and not stored:
            value = _as_document(value)
        if self._json and isinstance(value, str) and not self._decoded[stored]:
            value = _parse_json(value)
            if value is None and not any(self._decoded):
                return _JSON_NULL  # psycopg2 returns None for this and for an empty column.
        if self._boolean and value in (b"\x00", b"\x01"):  # MySQL returns BIT(1) as bytes.
            value = value == b"\x01"
        if self._uuid:
            value = str(value).lower()
        if isinstance(value, str) and self._padded:
            value = value.rstrip(" ")
        if self._documents and self._time:
            value = _parse_time(value)
        if self._single and isinstance(value, (float, Decimal, int)):
            value = float(f"{float(value):.6g}")
        return value

    def close(self, expected: Any, stored: Any) -> bool:
        """Whether two values that ``plain`` returned are equal, or differ by no more than the tolerance."""
        if _canonical(expected) == _canonical(stored):
            return True
        if self.tolerance is None or expected is None or stored is None:
            return False
        try:
            if not isinstance(self.tolerance, timedelta):
                return bool(abs(Decimal(_number(expected)) - Decimal(_number(stored))) <= self.tolerance)
            return bool(abs(_since_midnight(expected) - _since_midnight(stored)) <= self.tolerance)
        except (TypeError, ValueError, InvalidOperation):
            return False


def _since_midnight(value: Any) -> Any:
    """Return a value whose difference is a ``timedelta``."""
    if isinstance(value, datetime):
        return _moment(value)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, time):
        return timedelta(hours=value.hour, minutes=value.minute, seconds=value.second, microseconds=value.microsecond)
    return value


def _digest(parts: Iterable[str], size: int = _HASH_SIZE) -> bytes:
    # The length keeps ("ab", "c") and ("a", "bc") apart.
    data = "".join([f"{len(part)}:{part}" for part in parts])
    return blake2b(data.encode("utf-8", "surrogatepass"), digest_size=size).digest()


# ---------------------------------------------------------------------------
# Both sides
# ---------------------------------------------------------------------------


async def _describe(connector: Any, target: str) -> SchemaDescription:
    empty = SchemaDescription(target=target, backend="", fields=())
    discover = getattr(connector, "discover_schema", None)
    if discover is None or not isinstance(target, str) or _is_query(target):
        return empty
    try:
        return await _resolve_any(discover(target)) or empty
    except ConnectorOperationError:  # The database cannot describe its tables.
        return empty


async def _describe_destination(connector: Any, target: str) -> SchemaDescription:
    schema = await _describe(connector, target)
    if not schema.fields and schema.backend:
        # An OpenSearch index without documents has no fields, either.
        if schema.backend != "opensearch" or not await _resolve_any(connector.index_exists(target)):
            raise ValueError(f"{target!r} does not exist in the destination, or you have no access to it")
    return schema


class _Expected:
    """The records that a transfer from this source writes."""

    def __init__(
        self,
        connector: Any,
        target: str,
        kwargs: Mapping[str, Any],
        destination: SchemaDescription,
        schema_mapping: Optional[Mapping[str, str]],
        field_types: Optional[Mapping[str, str]],
        auto_convert: bool,
        transform: Optional[Transform],
    ):
        self._connector = connector
        self._target = target
        self._kwargs = dict(kwargs)
        self.destination = destination
        self._mapping = dict(schema_mapping or {})
        self._types = dict(field_types or {})
        self._auto_convert = auto_convert
        self._fields = {field.name: field for field in destination.fields}
        self._transform = transform
        # MySQL and SQL Server find a column whatever its case.
        self.json_names: frozenset[str] = frozenset()
        self._names = (
            {field.name.casefold(): field.name for field in destination.fields}
            if destination.backend not in ("postgres", "opensearch")
            else {}
        )

    def rename(self, name: str) -> str:
        name = self._mapping.get(name, name)
        return self._names.get(name.casefold(), name)

    async def _read(self) -> AsyncIterator[Mapping[str, Any]]:
        target: Any = await _source_query(self._connector, self._target)
        records = self._connector.read(target, **self._kwargs)
        try:
            async for record in _normalize_records(records):
                if hasattr(self._connector, "search_after") and "_source" in record:
                    record = {_DOCUMENT_ID: record[_DOCUMENT_ID], **record["_source"]}
                yield record
        finally:
            await _close_source(records)

    def _convert(self, record: Mapping[str, Any]) -> Iterator[tuple[str, Any]]:
        """Do the same as ``_process_record``, but keep what the conversion of a transfer loses."""
        for name, value in _apply_schema_mapping(record, self._mapping).items():
            field = self._fields.get(name)
            if value is None or name in self.json_names or not self._auto_convert or not self._fields:
                yield name, value
                continue
            kind = self._types.get(name) or (field.multids_type if field is not None else None)
            if kind is None:
                yield name, value
                continue
            native = field.type if field is not None and field.multids_type == kind else None
            converted = _coerce_value(kind, value, native_type=native, backend=self.destination.backend)
            # A column of the type float loses digits. Compare with the exact number, to report that.
            yield name, value if isinstance(converted, float) and _is_number(value) else converted

    async def records(self) -> AsyncIterator[dict[str, Any]]:
        records = self._read()
        try:
            async for record in records:
                if self._transform is None:
                    yield {self._names.get(name.casefold(), name): value for name, value in self._convert(record)}
                    continue
                written = await _process_record(
                    record, self._mapping, self.destination, self._auto_convert, self._transform, self._types
                )
                yield {self._names.get(name.casefold(), name): value for name, value in written.items()}
        finally:
            await _close_source(records)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


async def _chain(first: Optional[T], rest: AsyncIterator[T]) -> AsyncIterator[T]:
    try:
        if first is not None:
            yield first
            async for item in rest:
                yield item
    finally:
        await _close_source(rest)


def _stored_query(connector: Any, target: str, names: Sequence[str], only: Any) -> tuple[str, dict[str, Any]]:
    """Return the arguments of ``read`` for the fields ``names`` of the destination."""
    if hasattr(connector, "search_after"):
        fields = [name for name in names if name != _DOCUMENT_ID]
        return target, {"body": {"query": only or {"match_all": {}}, "_source": fields or False}}
    where = f" WHERE ({only})" if only else ""
    return f"SELECT {', '.join(map(connector._quote_identifier, names))} FROM {target}{where}", {}


async def _stored(connector: Any, target: str, names: Sequence[str], only: Any) -> AsyncIterator[Mapping[str, Any]]:
    query, options = _stored_query(connector, target, names, only)
    records = connector.read(query, **options)
    try:
        async for record in _normalize_records(records):
            if hasattr(connector, "search_after"):
                record = {**record.get("_source", {}), _DOCUMENT_ID: record[_DOCUMENT_ID]}
            yield record
    finally:
        await _close_source(records)


class _Records:
    """Reduces records to hashes, so that a comparison needs little memory."""

    def __init__(
        self,
        keys: Sequence[_Column],
        columns: Sequence[_Column],
        id_fields: Optional[Sequence[str]],
        every_field: bool,
    ):
        self.keys = tuple(keys)
        self.columns = tuple(columns)
        #: Whether all fields of the source must be compared.
        self.every_field = every_field
        self._ids = list(id_fields) if id_fields else None
        self._by_id = [column.name for column in keys] == [_DOCUMENT_ID]
        self._exact = [column for column in columns if column.tolerance is None]
        self._close = [column for column in columns if column.tolerance is not None]

    def key(self, record: Mapping[str, Any], *, stored: bool) -> dict[str, Any]:
        if self._by_id:
            return {_DOCUMENT_ID: record[_DOCUMENT_ID] if stored else split_document_id(record, self._ids)[0]}
        for column in self.keys:
            if column.name not in record:
                raise ValueError(f"the records have no field {column.name!r}, which is part of the key")
        return {column.name: record[column.name] for column in self.keys}

    def hashed_key(self, key: Mapping[str, Any], *, stored: bool) -> bytes:
        return _digest(_canonical(column.plain(key[column.name], stored=stored)) for column in self.keys)

    def values(self, record: Mapping[str, Any], *, stored: bool) -> Any:
        """Return a hash of the record, and the values that a tolerance applies to, if there are any."""
        exact = _digest(_canonical(column.plain(record.get(column.name), stored=stored)) for column in self._exact)
        if not self._close:
            return exact
        return (exact, *(column.plain(record.get(column.name), stored=stored) for column in self._close))

    def equal(self, expected: Any, stored: Any) -> bool:
        if not self._close:
            return bool(expected == stored)
        return expected[0] == stored[0] and all(
            column.close(a, b) for column, a, b in zip(self._close, expected[1:], stored[1:])
        )

    def details(self, record: Mapping[str, Any], *, stored: bool) -> tuple[Any, ...]:
        """Return a short hash, or the value if there is a tolerance, for each field."""
        return tuple(
            _digest([_canonical(value)], 8) if column.tolerance is None else value
            for column in self.columns
            for value in [column.plain(record.get(column.name), stored=stored)]
        )

    def differing(self, expected: tuple[Any, ...], stored: tuple[Any, ...]) -> tuple[str, ...]:
        return tuple(
            column.name
            for column, a, b in zip(self.columns, expected, stored)
            if (a != b if column.tolerance is None else not column.close(a, b))
        )


@dataclass
class _Suspects:
    """The hashed keys that the first pass found, by the kind of the problem."""

    missing: set[bytes]
    different: set[bytes]
    #: Records that are only in the destination, or there more than once.
    extra: set[bytes]

    def __contains__(self, key: bytes) -> bool:
        return key in self.missing or key in self.different or key in self.extra

    def __bool__(self) -> bool:
        return bool(self.missing or self.different or self.extra)


def _repeated(key: Mapping[str, Any]) -> ValueError:
    names = ", ".join(key)
    return ValueError(f"more than one source record has the same {names}; use key_fields that identify a record")


async def _first_pass(
    records: _Records, expected: AsyncIterator[dict[str, Any]], stored: Callable[[], AsyncIterator[Mapping[str, Any]]]
) -> tuple[int, int, _Suspects]:
    # The value of each source record is replaced by what became of it.
    source: dict[bytes, Any] = {}
    known = {_DOCUMENT_ID, *(column.name for column in (*records.keys, *records.columns))}
    async for record in expected:
        if records.every_field and not known.issuperset(record):
            unknown = next(name for name in record if name not in known)
            raise ValueError(f"some source records have a field {unknown!r}; name the fields to compare in fields")
        key = records.key(record, stored=False)
        hashed = records.hashed_key(key, stored=False)
        if hashed in source:
            raise _repeated(key)
        source[hashed] = records.values(record, stored=False)
    total = 0
    extra: set[bytes] = set()
    async for record in stored():
        total += 1
        hashed = records.hashed_key(records.key(record, stored=True), stored=True)
        state = source.get(hashed)
        if state is None or isinstance(state, bool):  # Only in the destination, or there for the second time.
            extra.add(hashed)
        else:
            source[hashed] = records.equal(state, records.values(record, stored=True))
    missing = {key for key, state in source.items() if not isinstance(state, bool)}
    different = {key for key, state in source.items() if state is False}
    return len(source), total, _Suspects(missing, different, extra)


class _SecondPass:
    """Reads both sides again, because records can change while they are compared, and collects the details."""

    def __init__(self, records: _Records, suspects: _Suspects, limit: int):
        self._records = records
        self._suspects = suspects
        self._limit = limit
        self.expected: dict[bytes, tuple[Any, ...]] = {}
        self._examples: dict[bytes, tuple[dict[str, Any], Mapping[str, Any]]] = {}
        self._kept = {"missing": 0, "other": 0}
        self.missing: list[dict[str, Any]] = []
        self.extra: list[dict[str, Any]] = []
        self.duplicates: list[dict[str, Any]] = []
        self.differences: list[Difference] = []
        self.counts = {"extra": 0, "different": 0, "duplicates": 0}
        self.fields: dict[str, int] = {}

    def _add(self, kind: str, examples: list[Any], example: Any) -> None:
        self.counts[kind] += 1
        if len(examples) < self._limit:
            examples.append(example)

    async def read_source(self, expected: _Expected) -> None:
        async for record in expected.records():
            key = self._records.key(record, stored=False)
            hashed = self._records.hashed_key(key, stored=False)
            if hashed in self._suspects:
                self.expected[hashed] = self._records.details(record, stored=False)
                # Some of them can be equal in this pass, so keep more than needed.
                kind = "missing" if hashed in self._suspects.missing else "other"
                if self._kept[kind] < 2 * self._limit:
                    self._kept[kind] += 1
                    self._examples[hashed] = (key, record)

    async def read_destination(self, stored: AsyncIterator[Mapping[str, Any]]) -> None:
        seen: dict[bytes, int] = {}
        async for record in stored:
            key = self._records.key(record, stored=True)
            hashed = self._records.hashed_key(key, stored=True)
            if hashed not in self._suspects:
                continue
            seen[hashed] = seen.get(hashed, 0) + 1
            if seen[hashed] == 2:
                self._add("duplicates", self.duplicates, key)
            if seen[hashed] > 1:
                continue
            details = self.expected.get(hashed)
            if details is None:
                self._add("extra", self.extra, key)
                continue
            names = self._records.differing(details, self._records.details(record, stored=True))
            if names:
                for name in names:
                    self.fields[name] = self.fields.get(name, 0) + 1
                example = self._examples.get(hashed)
                values = {name: (example[1].get(name), record.get(name)) for name in names} if example else {}
                self._add("different", self.differences, Difference(key, names, values))
        for hashed in seen:
            self.expected.pop(hashed, None)
        # What is left was not found in the destination.
        self.missing = [self._examples[hashed][0] for hashed in self.expected if hashed in self._examples]
        self.missing = self.missing[: self._limit]


# ---------------------------------------------------------------------------
# The public function
# ---------------------------------------------------------------------------


def _check_arguments(destination: Any, destination_target: str, destination_filter: Any, limit: int) -> bool:
    """Return whether the destination is OpenSearch."""
    to_opensearch = hasattr(destination, "search_after")
    if not to_opensearch and not hasattr(destination, "_quote_identifier"):
        raise ValueError(
            f"{type(destination).__name__} is not supported as destination; use a SQL database or OpenSearch"
        )
    if _is_query(destination_target):
        raise ValueError("destination_target must be a table or an index")
    if destination_filter is not None and isinstance(destination_filter, str) == to_opensearch:
        raise ValueError("destination_filter must be a condition for SQL, and a query for OpenSearch")
    if limit < 0:
        raise ValueError("limit must not be negative")
    return to_opensearch


def _field_names(
    expected: _Expected,
    source: Any,
    source_schema: SchemaDescription,
    first: Optional[Mapping[str, Any]],
    fields: Optional[Sequence[str]],
    keys: Sequence[str],
) -> list[str]:
    """Return the fields that a transfer writes, without the key."""
    if fields is not None:
        if isinstance(fields, str) or not fields:
            raise ValueError("fields must be a list with at least one field")
        names = list(fields)
    else:
        names = [] if first is None else list(first)
        if first is None or hasattr(source, "search_after"):
            # The documents of an index can have different fields, so the first one does not show all of them.
            names += [expected.rename(field.name) for field in source_schema.fields]
    names = [name for name in dict.fromkeys(names) if name != _DOCUMENT_ID and name not in keys]
    known = {_DOCUMENT_ID, *(field.name for field in expected.destination.fields)}
    unknown = [name for name in (*keys, *names) if name not in known]
    if unknown and len(known) > 1 and expected.destination.backend != "opensearch":
        raise ValueError(
            f"the destination table has no column {unknown[0]!r}; use schema_mapping, or name the columns in fields"
        )
    return names


async def compare(
    source: Any,
    destination: Any,
    *,
    source_target: str,
    destination_target: str,
    key_fields: Optional[Sequence[str]] = None,
    id_fields: Optional[Sequence[str]] = None,
    fields: Optional[Sequence[str]] = None,
    schema_mapping: Optional[Mapping[str, str]] = None,
    field_types: Optional[Mapping[str, str]] = None,
    auto_convert: bool = True,
    transform: Optional[Transform] = None,
    destination_filter: str | Mapping[str, Any] | None = None,
    time_tolerance: Optional[timedelta] = None,
    number_tolerance: int | float | Decimal | None = None,
    limit: int = 100,
    source_kwargs: Optional[Mapping[str, Any]] = None,
) -> Comparison:
    """Compare the records of ``source`` with those that ``destination`` holds, and change nothing.

    Use the same ``schema_mapping``, ``field_types``, ``auto_convert`` and
    ``transform`` as for the transfer. The same value in another type is
    equal, for example ``1.5`` and ``Decimal("1.50")``, or one moment with two
    offsets. A value that the destination could not store exactly is reported.

    Both sides are read once, and a second time if they differ, because
    records can change meanwhile. Only a difference that is still there is
    reported. The keys and a hash of each record are held in memory.

    Parameters
    ----------
    source_target:
        A table of a SQL connector, an OpenSearch index, or a query. It must
        cover **all** records that belong into the destination.
    destination_target:
        A table of a SQL connector, or an OpenSearch index.
    key_fields:
        The fields that identify a record, as the destination names them. The
        default is its primary key, or ``_id`` for OpenSearch.
    id_fields:
        For OpenSearch: the fields that form the ``_id``, like
        ``conflict_columns`` in an upsert. The default is ``_id`` or ``id``.
    fields:
        Compare only these fields, as the destination names them. The default
        is all fields of the source records.
    destination_filter:
        Look only at this part of the destination: a condition such as
        ``"region = 'EU'"``, or a query for OpenSearch.
    time_tolerance, number_tolerance:
        Accept times and numbers that differ by this much, if the destination
        cannot store them exactly. Integers must always be equal.
    limit:
        How many examples of each kind of difference to return.
    source_kwargs:
        Parameters of the source query.
    """
    started = clock.perf_counter()
    to_opensearch = _check_arguments(destination, destination_target, destination_filter, limit)
    if isinstance(key_fields, str) or isinstance(id_fields, str):
        raise ValueError("key_fields and id_fields must be lists")
    if (time_tolerance or timedelta(0)) < timedelta(0) or (number_tolerance or 0) < 0:
        raise ValueError("a tolerance must not be negative")
    stored_schema = await _describe_destination(destination, destination_target)
    source_schema = await _describe(source, source_target)
    expected = _Expected(
        source,
        source_target,
        source_kwargs or {},
        stored_schema,
        schema_mapping,
        field_types,
        auto_convert,
        transform,
    )

    keys = list(key_fields or ([_DOCUMENT_ID] if to_opensearch else stored_schema.primary_key))
    if not keys:
        raise ValueError(f"no primary key was found for {destination_target!r}; pass key_fields")
    if id_fields and keys != [_DOCUMENT_ID]:
        raise ValueError("id_fields is only for the _id of OpenSearch")
    stored_fields = {field.name: field for field in stored_schema.fields}
    source_fields = {expected.rename(field.name): field for field in source_schema.fields}
    expected.json_names = frozenset(
        name
        for name in {*stored_fields, *source_fields}
        if _JSON & {_native_name(side[name].type) for side in (stored_fields, source_fields) if name in side}
    )
    decoded = (getattr(source, "_decodes_json", False), getattr(destination, "_decodes_json", False))

    def column(name: str) -> _Column:
        tolerances = (None, None) if name in keys else (time_tolerance, number_tolerance)
        return _Column(
            name, stored_fields.get(name), source_fields.get(name), stored_schema.backend, decoded, tolerances
        )

    source_records = expected.records()
    try:
        first: Optional[dict[str, Any]] = None
        async for first in source_records:
            break
        names = _field_names(expected, source, source_schema, first, fields, keys)
        records = _Records(
            [column(name) for name in keys], [column(name) for name in names], id_fields, fields is None
        )

        def stored() -> AsyncIterator[Mapping[str, Any]]:
            return _stored(destination, destination_target, [*keys, *names], destination_filter)

        source_count, stored_count, suspects = await _first_pass(records, _chain(first, source_records), stored)
    finally:
        await _close_source(source_records)
    second = _SecondPass(records, suspects, limit)
    if suspects:
        await second.read_source(expected)
        await second.read_destination(stored())
    return Comparison(
        source_records=source_count,
        destination_records=stored_count,
        missing=len(second.expected),
        extra=second.counts["extra"],
        different=second.counts["different"],
        duplicates=second.counts["duplicates"],
        missing_keys=tuple(second.missing),
        extra_keys=tuple(second.extra),
        differences=tuple(second.differences),
        duplicate_keys=tuple(second.duplicates),
        fields=dict(sorted(second.fields.items(), key=lambda item: -item[1])),
        compared=(*keys, *names),
        not_compared=tuple(name for name in stored_fields if name not in names and name not in keys),
        duration_seconds=clock.perf_counter() - started,
    )
