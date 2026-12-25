"""Remove the records from a destination that no longer exist in its source.

:func:`sync_deletions` completes :func:`multids.sync_changes`, which copies new and changed records but cannot see
deleted ones. It compares the keys of both sides.
"""

from __future__ import annotations

import re
import time
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, AsyncIterator, Hashable, Mapping, Optional, Sequence

from .errors import ConnectorDataError, ConnectorOperationError
from .incremental import _is_query
from .schema import split_document_id
from .workflows import _close_source, _normalize_records, _resolve_any

__all__ = ["DeletionLimitError", "DeletionResult", "sync_deletions"]

_DOCUMENT_ID = ("_id",)
_NUMBER = re.compile(r"[+-]?\d+(\.\d+)?", re.ASCII)
#: SQL Server accepts 2,100 parameters in a statement.
_MAX_PARAMETERS = 2_000


@dataclass(frozen=True)
class DeletionResult:
    """What :func:`sync_deletions` found and did."""

    #: Records of the destination that were compared.
    checked: int
    #: The keys of the records that are not in the source, such as ``{"id": 7}``.
    missing: tuple[dict[str, Any], ...]
    #: Deleted records. This is 0 for a dry run.
    deleted: int
    duration_seconds: float

    @property
    def share(self) -> float:
        """The share of the destination that is not in the source, from 0 to 1."""
        return len(self.missing) / self.checked if self.checked else 0.0


class DeletionLimitError(ValueError):
    """More records would be deleted than ``max_share`` allows. Nothing was deleted."""

    def __init__(self, missing: int, checked: int, max_share: float):
        super().__init__(
            f"{missing} of {checked} records in the destination are not in the source, which is more than "
            f"max_share={max_share} allows; nothing was deleted. Check them with dry_run=True"
        )
        self.missing = missing
        self.checked = checked


def _comparable(value: Any) -> str:
    """Return a key value as text that is equal for every value that a database could consider equal.

    Two different keys can give the same text, for example ``a`` and ``A``. Then a deleted record can stay in the
    destination, but no record is deleted by mistake.
    """
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "0x" + bytes(value).hex()
    if isinstance(value, uuid.UUID) or (isinstance(value, date) and not isinstance(value, datetime)):
        return str(value)
    if isinstance(value, str):
        if not _NUMBER.fullmatch(value.strip()):
            plain = "".join(char for char in unicodedata.normalize("NFKD", value) if not unicodedata.combining(char))
            return plain.casefold().rstrip()
        value = Decimal(value.strip())
    if isinstance(value, (int, Decimal)):
        text = format(Decimal(value), "f")
        text = text.rstrip("0").rstrip(".") if "." in text else text
        return "0" if text == "-0" else text
    raise ValueError(
        f"keys of type {type(value).__name__} cannot be compared safely, because databases round them differently; "
        "use a key of numbers, text, UUIDs, dates or bytes"
    )


def _comparable_key(values: Sequence[Any]) -> Optional[Hashable]:
    """Return the comparable form of a key, or ``None`` if a part of it is empty."""
    if any(value is None for value in values):
        return None
    return _comparable(values[0]) if len(values) == 1 else tuple(map(_comparable, values))


class _Side:
    """The table, index or query on one side, and the fields of its key."""

    def __init__(
        self,
        connector: Any,
        target: str,
        fields: Sequence[str],
        options: Optional[Mapping[str, Any]],
        only: Any = None,
    ):
        self.connector = connector
        self.target = target
        self.fields = tuple(fields)
        self.options = dict(options or {})
        self.only = only
        self.is_opensearch = hasattr(connector, "search_after")

    def _open(self) -> Any:
        if self.is_opensearch:
            fields = [field for field in self.fields if field != "_id"]
            body = {"query": self.only or {"match_all": {}}, "_source": fields or False}
            return self.connector.read(self.target, body=body, **self.options)
        if _is_query(self.target):
            return self.connector.read(self.target, **self.options)
        quote = getattr(self.connector, "_quote_identifier", None)
        if quote is None:
            raise ValueError(f"{type(self.connector).__name__} needs a query that returns the keys as source_target")
        where = f" WHERE ({self.only})" if self.only else ""
        return self.connector.read(f"SELECT {', '.join(map(quote, self.fields))} FROM {self.target}{where}")

    async def records(self) -> AsyncIterator[Mapping[str, Any]]:
        """Yield records that contain at least the key fields, and ``_id`` for OpenSearch."""
        records = self._open()
        try:
            async for record in _normalize_records(records):
                if self.is_opensearch:
                    record = {**record.get("_source", {}), "_id": record["_id"]}
                for field in self.fields:
                    if field not in record:
                        raise ValueError(f"the records of {self.target!r} have no field {field!r}")
                yield record
        finally:
            await _close_source(records)


async def _primary_key(connector: Any, target: str, parameter: str) -> tuple[str, ...]:
    schema = None
    if not _is_query(target) and hasattr(connector, "discover_schema"):
        try:
            schema = await _resolve_any(connector.discover_schema(target))
        except ConnectorOperationError:  # The database cannot describe its tables.
            pass
    if schema is None or not schema.primary_key:
        raise ValueError(f"no primary key was found for {target!r}; pass {parameter}")
    return tuple(schema.primary_key)


async def _sides(
    source: Any,
    destination: Any,
    source_target: str,
    destination_target: str,
    key_fields: Optional[Sequence[str]],
    source_key_fields: Optional[Sequence[str]],
    source_kwargs: Optional[Mapping[str, Any]],
    destination_filter: str | Mapping[str, Any] | None,
) -> tuple[_Side, _Side]:
    to_opensearch = hasattr(destination, "search_after")
    if not to_opensearch and not hasattr(destination, "_quote_identifier"):
        raise ValueError(
            f"{type(destination).__name__} is not supported as destination; use a SQL database or OpenSearch"
        )
    if _is_query(destination_target):
        raise ValueError("destination_target must be a table or an index")
    if destination_filter is not None and isinstance(destination_filter, str) == to_opensearch:
        raise ValueError("destination_filter must be a condition for SQL, and a query for OpenSearch")
    for name, fields in (("key_fields", key_fields), ("source_key_fields", source_key_fields)):
        if fields is not None and (isinstance(fields, str) or not fields):
            raise ValueError(f"{name} must be a list with at least one field")

    if key_fields is None:
        key_fields = (
            _DOCUMENT_ID if to_opensearch else await _primary_key(destination, destination_target, "key_fields")
        )
    by_document_id = tuple(key_fields) == _DOCUMENT_ID
    if source_key_fields is None:
        if by_document_id and not hasattr(source, "search_after"):
            source_key_fields = await _primary_key(source, source_target, "source_key_fields")
        else:
            source_key_fields = key_fields
    if len(source_key_fields) != len(key_fields) and not by_document_id:
        raise ValueError("key_fields and source_key_fields must have the same number of fields")
    return (
        _Side(source, source_target, source_key_fields, source_kwargs),
        _Side(destination, destination_target, key_fields, None, destination_filter),
    )


def _source_key(record: Mapping[str, Any], source: _Side, destination: _Side) -> Optional[Hashable]:
    values = [record[field] for field in source.fields]
    if destination.fields == _DOCUMENT_ID and source.fields != _DOCUMENT_ID and None not in values:
        # The same function gives a document its id in an upsert.
        return _comparable(split_document_id(record, list(source.fields))[0])
    return _comparable_key(values)


async def _find_missing(source: _Side, destination: _Side) -> tuple[int, list[tuple[dict[str, Any], Any]]]:
    """Return the number of compared records, and ``(key, _id)`` of those that are not in the source."""
    # The destination is read first. A record that is added to both sides meanwhile is then not seen as missing.
    missing: dict[Hashable, list[tuple[tuple[Any, ...], Any]]] = {}
    checked = 0
    async for record in destination.records():
        values = tuple(record[field] for field in destination.fields)
        key = _comparable_key(values)
        checked += 1
        if key is not None:
            missing.setdefault(key, []).append((values, record.get("_id") if destination.is_opensearch else None))

    found = total = 0
    # The second pass confirms what the first one found: a table that is changed while it is read can hide rows.
    for _ in range(2):
        if not missing:
            break
        async for record in source.records():
            total += 1
            if missing.pop(_source_key(record, source, destination), None) is not None:
                found += 1
    if total and not found and checked:
        raise ValueError(
            "no key of the source exists in the destination; nothing was deleted. Check the key fields, and copy the "
            "records first"
        )
    rows = [(dict(zip(destination.fields, values)), id) for group in missing.values() for values, id in group]
    return checked, rows


async def _delete(destination: _Side, rows: Sequence[tuple[dict[str, Any], Any]], batch_size: int) -> int:
    connector = destination.connector
    if destination.is_opensearch:
        ids = [id for _, id in rows]
        result = await _resolve_any(connector.bulk_delete(destination.target, ids, chunk_size=batch_size))
        if result.failed_items:
            raise ConnectorDataError(
                f"OpenSearch refused to delete {len(result.failed_items)} documents: {result.failed_items[0]}"
            )
        return result.items_written

    deleted = 0
    columns = [connector._quote_identifier(field) for field in destination.fields]
    size = min(batch_size, _MAX_PARAMETERS // len(columns))
    only = f"({destination.only}) AND " if destination.only else ""
    for start in range(0, len(rows), size):
        params: dict[str, Any] = {}
        conditions = []
        for key, _ in rows[start : start + size]:
            names = [f"key_{len(params) + offset}" for offset in range(len(columns))]
            params.update(zip(names, key.values()))
            conditions.append(names)
        if len(columns) == 1:
            where = f"{columns[0]} IN ({', '.join(f':{names[0]}' for names in conditions)})"
        else:
            where = " OR ".join(
                "(" + " AND ".join(f"{column} = :{name}" for column, name in zip(columns, names)) + ")"
                for names in conditions
            )
        statement = f"DELETE FROM {destination.target} WHERE {only}({where})"
        deleted += (await _resolve_any(connector.execute(statement, **params))).items_written
    return deleted


async def sync_deletions(
    source: Any,
    destination: Any,
    *,
    source_target: str,
    destination_target: str,
    key_fields: Optional[Sequence[str]] = None,
    source_key_fields: Optional[Sequence[str]] = None,
    destination_filter: str | Mapping[str, Any] | None = None,
    max_share: float = 0.1,
    dry_run: bool = False,
    batch_size: int = 500,
    source_kwargs: Optional[dict[str, Any]] = None,
) -> DeletionResult:
    """Delete the records from ``destination`` whose key is not in ``source``.

    Run it after :func:`multids.sync_changes`, and not at the same time. It
    reads all keys of both sides, and nothing else. The keys of the destination
    are held in memory.

    Nothing is deleted, and an error is raised, if more than ``max_share`` of
    the destination would go, or if both sides have no key in common.

    Parameters
    ----------
    source_target:
        A table of a SQL connector, an OpenSearch index, or a query that returns
        the key fields. It must cover **all** records that belong into the
        destination.
    destination_target:
        A table of a SQL connector, or an OpenSearch index.
    key_fields:
        The fields that identify a record in the destination. The default is
        its primary key, or ``_id`` for OpenSearch.
    source_key_fields:
        The same fields in the source, in the same order, if they have other
        names there. For the ``_id`` of OpenSearch, the default is the primary
        key of the source.
    destination_filter:
        Look only at this part of the destination: a condition such as
        ``"region = 'EU'"``, or a query for OpenSearch. Use it when records in
        the destination also come from elsewhere.
    max_share:
        The largest share of the compared records that may be deleted, from 0
        to 1. An empty source therefore raises :class:`DeletionLimitError`.
    dry_run:
        Only report what would be deleted, in ``result.missing``.
    batch_size:
        Records per delete statement. Each statement is committed on its own,
        and after an interruption the next call deletes the rest.
    source_kwargs:
        Parameters of the source query.
    """
    if not 0 <= max_share <= 1:
        raise ValueError("max_share must be between 0 and 1")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    started = time.perf_counter()
    source_side, destination_side = await _sides(
        source,
        destination,
        source_target,
        destination_target,
        key_fields,
        source_key_fields,
        source_kwargs,
        destination_filter,
    )
    checked, rows = await _find_missing(source_side, destination_side)
    deleted = 0
    if rows and not dry_run:
        if len(rows) > max_share * checked:
            raise DeletionLimitError(len(rows), checked, max_share)
        deleted = await _delete(destination_side, rows, batch_size)
    return DeletionResult(
        checked=checked,
        missing=tuple(key for key, _ in rows),
        deleted=deleted,
        duration_seconds=time.perf_counter() - started,
    )
