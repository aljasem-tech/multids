"""Copy only the records that are new or have changed since the last run.

:func:`sync_changes` reads the records in the order of one field, such as ``updated_at`` or a version number, and saves
the last value in a small state file. The next run starts there.
"""

from __future__ import annotations

import asyncio
import base64
import re
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping, Optional

from .contracts import SchemaDescription
from .workflows import (
    UPSERT,
    FileCheckpointStore,
    TransferProgress,
    TransferResult,
    _close_source,
    _discover_schema,
    _new_counters,
    _normalize_records,
    _resolve_any,
    _run_transfer,
)

__all__ = ["SyncState", "sync_changes"]

_SINCE = re.compile(r"(?<!:):since\b")

#: The value types that a cursor can have, with the functions that write them to JSON and read them back.
_CURSOR_TYPES: dict[str, tuple[type, Callable[[Any], Any], Callable[[Any], Any]]] = {
    "datetime": (datetime, datetime.isoformat, datetime.fromisoformat),
    "date": (date, date.isoformat, date.fromisoformat),
    "integer": (int, int, int),
    "decimal": (Decimal, str, Decimal),
    "float": (float, float, float),
    "string": (str, str, str),
    "bytes": (bytes, lambda value: base64.b64encode(value).decode("ascii"), base64.b64decode),
}


class SyncState:
    """The position of an incremental sync, stored in a JSON file.

    The value keeps its type, so a timestamp is a ``datetime`` again when it is loaded.
    """

    def __init__(self, path: str, source_target: str, cursor_field: str):
        self._file = FileCheckpointStore(path)
        self._path = Path(path)
        self._identity = {"source_target": source_target, "cursor_field": cursor_field}

    def load(self) -> Any:
        """Return the saved value, or ``None`` before the first sync."""
        data = self._file._read()
        if data is None:
            return None
        if {name: data.get(name) for name in self._identity} != self._identity:
            raise ValueError(f"the state file {self._path} belongs to another sync; use one file for each sync")
        try:
            return _CURSOR_TYPES[data["type"]][2](data["value"])
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise ValueError(f"the state file {self._path} is damaged; delete it to copy everything again") from exc

    def save(self, value: Any) -> None:
        """Store the value. The file is replaced in one step."""
        for name, (kind, dump, _) in _CURSOR_TYPES.items():
            if isinstance(value, kind) and not isinstance(value, bool):
                self._file._write({**self._identity, "type": name, "value": dump(value)})
                return
        raise ValueError(f"a cursor cannot be of type {type(value).__name__}")

    def clear(self) -> None:
        """Delete the file, so that the next sync copies everything."""
        self._file.clear()


class _ChangedRecords:
    """A source for ``transfer`` that returns the records from a position on, and checks their order."""

    def __init__(self, source: Any, cursor_field: str, since: Any, source_kwargs: Mapping[str, Any]):
        self._source = source
        self._field = cursor_field
        self._since = since
        self._kwargs = dict(source_kwargs)
        self._quote_char = getattr(source, "_quote_char", None)  # create_table recognizes MySQL by it.

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        schema = await _discover_schema(self._source, target) if not _is_query(target) else None
        return schema or SchemaDescription(target=target, backend="incremental", fields=())

    def _open(self, target: str) -> Any:
        if hasattr(self._source, "search_after"):  # OpenSearch
            return self._search(target)
        if _is_query(target):
            return self._source.read(target, since=self._since, **self._kwargs)
        quote = getattr(self._source, "_quote_identifier", None)
        if quote is None:
            raise ValueError(
                f"{type(self._source).__name__} needs a query with the placeholder :since as source_target"
            )
        column = quote(self._field)
        # ">=" because records with the same value can be added after the last run.
        where = "" if self._since is None else f" WHERE {column} >= :since"
        since = {} if self._since is None else {"since": self._since}
        return self._source.read(f"SELECT * FROM {target}{where} ORDER BY {column}", **since, **self._kwargs)

    async def _search(self, index: str) -> AsyncIterator[dict[str, Any]]:
        since = self._since.isoformat() if isinstance(self._since, date) else self._since
        query = {"match_all": {}} if since is None else {"range": {self._field: {"gte": since}}}
        body = {"query": query, "sort": [{self._field: "asc"}]}
        async for hit in self._source.read(index, body=body, **self._kwargs):
            yield {"_id": hit["_id"], **hit["_source"]}

    async def read(self, target: str, /) -> AsyncIterator[Any]:
        records = self._open(target)
        previous: Any = None
        try:
            async for record in _normalize_records(records):
                if self._field not in record:
                    raise ValueError(f"the source records have no field {self._field!r}")
                value = record[self._field]
                # Text is not compared: its order depends on the rules of the database.
                if value is not None and not isinstance(value, str):
                    if previous is not None and value < previous:
                        raise ValueError(f"the source records must be sorted by {self._field!r}")
                    previous = value
                yield record
        finally:
            await _close_source(records)


def _is_query(target: str) -> bool:
    return any(char.isspace() for char in target.strip())


def _start(saved: Any, initial: Any, overlap: Any) -> Any:
    """Return the value to start from."""
    if saved is None:
        return initial
    if overlap is None:
        return saved
    if isinstance(saved, str) or isinstance(saved, bytes):
        raise ValueError("overlap needs a cursor that is a time or a number")
    if isinstance(saved, date) != isinstance(overlap, timedelta):
        raise ValueError("overlap must be a timedelta for times, and a number for numbers")
    return saved - overlap


async def sync_changes(
    source: Any,
    destination: Any,
    *,
    source_target: str,
    destination_target: str,
    cursor_field: str,
    state_path: str,
    initial: Any = None,
    overlap: timedelta | int | float | Decimal | None = None,
    source_kwargs: Optional[dict[str, Any]] = None,
    destination_kwargs: Optional[dict[str, Any]] = None,
    batch_size: int = 1_000,
    concurrency: int = 1,
    transform: Optional[Callable[[Mapping[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]] = None,
    schema_mapping: Optional[dict[str, str]] = None,
    auto_convert: bool = True,
    field_types: Optional[dict[str, str]] = None,
    progress: Optional[Callable[[TransferProgress], Any | Awaitable[Any]]] = None,
    cancel_event: Optional[asyncio.Event] = None,
    write_mode: str = UPSERT,
    create_table: bool | Mapping[str, Any] = False,
    on_new_column: Optional[str] = None,
) -> TransferResult:
    """Copy the records that are new or have changed since the last call.

    The first call copies everything. Each call saves the last value of
    ``cursor_field`` in the file ``state_path``, after every batch, and the next
    call continues there. An interrupted sync therefore also continues where it
    stopped.

    Records with exactly the last value are copied again, because more of them
    can have been added since. With the default ``write_mode="upsert"`` this
    changes nothing in the destination, which needs a key for it.

    The field must grow with every change, like ``updated_at`` or a version
    number. Two kinds of changes are not found: deleted records, and records
    whose ``cursor_field`` is empty or did not change.

    Parameters
    ----------
    source_target:
        A table of a SQL connector, an OpenSearch index, or a query. A query
        must contain the placeholder ``:since`` and sort by ``cursor_field``:
        ``SELECT * FROM orders WHERE changed >= :since ORDER BY changed``. It
        also needs ``initial``.
    state_path:
        Path of the state file. Use one file for each sync.
    initial:
        Where the first call starts. Without it, the first call copies the
        whole table.
    overlap:
        Start this much earlier than the last value: a ``timedelta`` for times,
        or a number. Use it when transactions can take long: a record gets its
        time when it is changed, but is visible only after the commit.

    The other parameters are those of :func:`multids.transfer`.
    """
    if _is_query(source_target):
        if not _SINCE.search(source_target):
            raise ValueError("a query for sync_changes needs the placeholder :since")
        if initial is None:
            raise ValueError("a query for sync_changes needs initial, the value of :since for the first call")
    state = SyncState(state_path, source_target, cursor_field)
    saved = state.load()
    since = _start(saved, initial, overlap)

    counters = _new_counters()
    batches = _run_transfer(
        _ChangedRecords(source, cursor_field, since, source_kwargs or {}),
        destination,
        counters,
        source_target=source_target,
        destination_target=destination_target,
        source_args=(),
        source_kwargs=None,
        destination_args=(),
        destination_kwargs=destination_kwargs,
        batch_size=batch_size,
        concurrency=concurrency,
        transform=transform,
        schema_mapping=schema_mapping,
        auto_convert=auto_convert,
        field_types=field_types,
        validation_mode="permissive",
        source_model=None,
        destination_model=None,
        strict=False,
        cancel_event=cancel_event,
        checkpoint_path=None,
        resume=False,
        cursor_field=cursor_field,
        write_mode=write_mode,
        create_table=create_table,
        on_new_column=on_new_column,
    )
    try:
        async for snapshot in batches:
            # The cursor covers only batches with no unfinished batch before them.
            value = counters["cursor"]
            # An overlap reads older values again; they must not move the state back.
            if value is not None and (saved is None or isinstance(value, str) or value > saved):
                state.save(value)
                saved = value
            if progress is not None:
                await _resolve_any(progress(snapshot))
    finally:
        await batches.aclose()
    return TransferResult(
        records_copied=counters["records_copied"],
        batches_written=counters["batches_written"],
        bytes_copied=counters["bytes_copied"],
        duration_seconds=time.perf_counter() - counters["started"],
        cursor=saved,
        ignored_columns=tuple(counters["ignored_columns"]),
        added_columns=counters["added_columns"],
    )
