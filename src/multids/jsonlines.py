"""Read and write JSON Lines objects, so that object storage can take part in :func:`multids.transfer`.

The functions work with every connector that has ``read_stream`` and ``write_stream``: S3, Azure Blob Storage, Google
Cloud Storage and local files.
"""

from __future__ import annotations

import json
from typing import Any, AsyncIterable, AsyncIterator, Iterable, Mapping

from .interfaces import Readable, Writable
from .schema import dump_json
from .workflows import _close_source, iter_records

__all__ = ["JsonLinesSource", "read_json_lines", "write_json_lines"]

#: Lines are collected up to this size before they are passed on.
_CHUNK_SIZE = 64 * 1024


def _parse(line: bytes, number: int) -> Any:
    try:
        return json.loads(line)
    except ValueError as exc:
        raise ValueError(f"line {number} is not valid JSON: {exc}") from exc


async def read_json_lines(source: Readable, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
    """Yield the value of each line, holding only a small part of the object in memory.

    ``args`` and ``kwargs`` are passed to ``source.read_stream``, for example
    ``read_json_lines(s3, "my-bucket", "events.jsonl")``. Empty lines are skipped.
    """
    remainder = b""
    number = 0
    chunks = source.read_stream(*args, **kwargs)
    try:
        async for chunk in chunks:
            lines = (remainder + chunk).split(b"\n") if b"\n" in chunk else [remainder + chunk]
            remainder = lines.pop()
            for line in lines:
                number += 1
                if line.strip():
                    yield _parse(line, number)
    finally:
        await _close_source(chunks)
    if remainder.strip():
        yield _parse(remainder, number + 1)


async def write_json_lines(
    destination: Writable, records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]], *args: Any
) -> int:
    """Write each record as one line of a single object, and return the number of records.

    ``args`` are passed to ``destination.write_stream`` after the stream, for
    example ``write_json_lines(s3, records, "my-bucket", "events.jsonl")``.
    Decimals are written as text to stay exact, and dates in ISO 8601 format.
    """
    count = 0

    async def stream() -> AsyncIterator[bytes]:
        nonlocal count
        buffer = bytearray()
        async for record in iter_records(records):
            buffer.extend(dump_json(dict(record)).encode("utf-8") + b"\n")
            count += 1
            if len(buffer) >= _CHUNK_SIZE:
                yield bytes(buffer)
                buffer.clear()
        if buffer:
            yield bytes(buffer)

    await destination.write_stream(stream(), *args)
    return count


class JsonLinesSource:
    """Makes a JSON Lines object usable as the source of :func:`multids.transfer`.

    ``args`` are the arguments of ``read_stream`` before the object key, which
    is the bucket for object storage and nothing for local files::

        await transfer(
            JsonLinesSource(gcs, "my-bucket"), opensearch,
            source_target="events.jsonl", destination_target="events",
        )

    The caller remains responsible for closing the connector.
    """

    def __init__(self, connector: Readable, *args: Any):
        self._connector = connector
        self._args = args

    def read(self, target: str, /, **params: Any) -> AsyncIterator[Any]:
        """Yield the records of the object ``target``."""
        return read_json_lines(self._connector, *self._args, target, **params)
