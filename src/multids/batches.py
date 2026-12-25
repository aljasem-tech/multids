"""Split keys and ids into batches for requests that accept a limited number of them."""

from __future__ import annotations

from typing import AsyncIterable, AsyncIterator, Iterable, Iterator


def _checked(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"expected a non-empty string, got {value!r}")
    return value


def _check_arguments(values: object, size: int) -> None:
    if isinstance(values, (str, bytes)):
        raise ValueError("expected several values, not a single string")
    if size <= 0:
        raise ValueError("the batch size must be greater than zero")


def iter_batches(values: Iterable[str], size: int) -> Iterator[list[str]]:
    """Yield lists of at most ``size`` values."""
    _check_arguments(values, size)
    batch: list[str] = []
    for value in values:
        batch.append(_checked(value))
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


async def aiter_batches(values: Iterable[str] | AsyncIterable[str], size: int) -> AsyncIterator[list[str]]:
    """Like :func:`iter_batches`, and also accept an async iterable."""
    _check_arguments(values, size)
    if not isinstance(values, AsyncIterable):
        for batch in iter_batches(values, size):
            yield batch
        return
    batch = []
    async for value in values:
        batch.append(_checked(value))
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch
