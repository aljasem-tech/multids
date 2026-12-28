"""Typed model support for multids (Issue #11).

Provides serialization/deserialization between Pydantic models / dataclasses
and plain dict records, plus optional model validation in :func:`transfer`
and :func:`stream_transfer`.

All functions are dependency-free beyond pydantic (now a core dependency) and
the standard library.
"""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from typing import Any, Generic, Mapping, Type, TypeVar, cast

from pydantic import BaseModel, ValidationError

from .contracts import BulkWriteResult

__all__ = [
    "BaseModel",
    "ValidationError",
    "to_dict",
    "from_dict",
    "validate_record",
    "is_model_type",
    "TypedRecordReader",
    "TypedRecordWriter",
]

T = TypeVar("T")


def is_model_type(tp: Any) -> bool:
    """Return True if ``tp`` is a Pydantic model class or a dataclass type."""
    return isinstance(tp, type) and (issubclass(tp, BaseModel) or is_dataclass(tp))


def to_dict(record: Any) -> dict[str, Any]:
    """Serialize a Pydantic model, dataclass, or Mapping to a plain dict.

    Args:
        record: A Pydantic model instance, a dataclass instance, a dict, or
            any :class:`typing.Mapping`.

    Returns:
        A plain :class:`dict` representation of ``record``.

    Raises:
        TypeError: If ``record`` is not a supported type.
    """
    if isinstance(record, BaseModel):
        return record.model_dump()
    if is_dataclass(record) and not isinstance(record, type):
        return asdict(record)
    if isinstance(record, Mapping):
        return dict(record)
    raise TypeError(f"cannot serialize {type(record).__name__} to dict")


def from_dict(model_type: Type[T], data: Mapping[str, Any], *, strict: bool = False) -> T:
    """Deserialize a dict into a Pydantic model or dataclass instance.

    Args:
        model_type: A Pydantic :class:`BaseModel` subclass or a dataclass type.
        data: A mapping of field names to values.
        strict: When True and ``model_type`` is a Pydantic model, use
            ``model_validate(data, strict=True)``. Dataclasses always use
            non-strict construction.

    Returns:
        An instance of ``model_type`` populated from ``data``.

    Raises:
        TypeError: If ``model_type`` is not a Pydantic model or dataclass.
        pydantic.ValidationError: If Pydantic validation fails.
    """
    if issubclass(model_type, BaseModel):
        if strict:
            return cast(T, model_type.model_validate(data, strict=True))  # type: ignore[attr-defined]
        return cast(T, model_type.model_validate(data))  # type: ignore[attr-defined]
    if is_dataclass(model_type):
        return cast(T, model_type(**dict(data)))  # type: ignore[call-arg]
    raise TypeError(f"{model_type} is not a Pydantic model or dataclass type")


def validate_record(
    model_type: Type[T],
    data: Mapping[str, Any],
    *,
    strict: bool = False,
) -> T:
    """Validate and deserialize a record dict into a model instance.

    This is a thin wrapper around :func:`from_dict` with a clearer name for
    use in validation contexts.

    Args:
        model_type: A Pydantic model or dataclass type.
        data: A mapping of field names to values.
        strict: Strict validation mode (Pydantic models only).

    Returns:
        An instance of ``model_type``.
    """
    return from_dict(model_type, data, strict=strict)


# ---------------------------------------------------------------------------
# Typed reader / writer wrappers
# ---------------------------------------------------------------------------


class TypedRecordReader(Generic[T]):
    """Wrap an async record iterator and deserialize each record into a model.

    Usage::

        reader = TypedRecordReader(source.read("users"), UserModel, strict=True)
        async for user in reader:
            # user is a UserModel instance
            ...
    """

    def __init__(
        self,
        record_iter: Any,
        model_type: Type[T],
        *,
        strict: bool = False,
    ) -> None:
        self._record_iter = record_iter
        self._model_type = model_type
        self._strict = strict

    def __aiter__(self) -> "TypedRecordReader[T]":
        return self

    async def __anext__(self) -> T:
        record = await self._record_iter.__anext__()  # type: ignore[attr-defined]
        return from_dict(self._model_type, record, strict=self._strict)


class TypedRecordWriter:
    """Wrap a record writer and serialize each model to a dict before writing.

    Usage::

        writer = TypedRecordWriter(destination)
        await writer.write_records("users", [user1, user2])
    """

    def __init__(self, destination: Any) -> None:
        self._destination = destination

    async def write_records(
        self,
        target: str,
        records: Any,
        /,
        *,
        batch_size: int = 1_000,
        **kwargs: Any,
    ) -> Any:
        """Serialize each model record to a dict and write to ``target``.

        Records are written in batches of ``batch_size``. When more than one
        batch is needed, the returned :class:`BulkWriteResult` combines them.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        serialized = [to_dict(record) for record in records]
        if len(serialized) <= batch_size:
            return await self._destination.bulk_write(target, serialized, **kwargs)

        items_written = 0
        failed_items: list[Any] = []
        for start in range(0, len(serialized), batch_size):
            result = await self._destination.bulk_write(target, serialized[start : start + batch_size], **kwargs)
            items_written += result.items_written
            failed_items.extend(result.failed_items)
        return BulkWriteResult(items_written=items_written, failed_items=tuple(failed_items))
