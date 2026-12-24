from dataclasses import dataclass

import pytest
from pydantic import BaseModel, ValidationError

from multids.contracts import BulkWriteResult
from multids.models import TypedRecordReader, TypedRecordWriter, from_dict, is_model_type, to_dict, validate_record
from multids.workflows import transfer


class UserModel(BaseModel):
    id: int
    name: str
    email: str | None = None


@dataclass
class UserDataclass:
    id: int
    name: str
    email: str | None = None


# ---------------------------------------------------------------------------
# to_dict / from_dict / validate_record / is_model_type
# ---------------------------------------------------------------------------


def test_to_dict_pydantic_model():
    model = UserModel(id=1, name="Alice", email="a@example.com")
    assert to_dict(model) == {"id": 1, "name": "Alice", "email": "a@example.com"}


def test_to_dict_dataclass():
    model = UserDataclass(id=2, name="Bob")
    assert to_dict(model) == {"id": 2, "name": "Bob", "email": None}


def test_to_dict_plain_dict():
    assert to_dict({"id": 3, "name": "Carol"}) == {"id": 3, "name": "Carol"}


def test_to_dict_unsupported_type_raises():
    with pytest.raises(TypeError):
        to_dict(42)  # type: ignore[arg-type]


def test_from_dict_pydantic_model():
    model = from_dict(UserModel, {"id": 1, "name": "Alice"})
    assert isinstance(model, UserModel)
    assert model.id == 1
    assert model.name == "Alice"
    assert model.email is None


def test_from_dict_pydantic_strict():
    model = from_dict(UserModel, {"id": 1, "name": "Alice"}, strict=True)
    assert isinstance(model, UserModel)


def test_from_dict_dataclass():
    model = from_dict(UserDataclass, {"id": 2, "name": "Bob", "email": "b@example.com"})
    assert isinstance(model, UserDataclass)
    assert model.id == 2
    assert model.email == "b@example.com"


def test_from_dict_unsupported_type_raises():
    with pytest.raises(TypeError):
        from_dict(int, {"id": 1})  # type: ignore[arg-type]


def test_from_dict_pydantic_validation_error():
    with pytest.raises(ValidationError):
        from_dict(UserModel, {"id": "not-an-int", "name": "Alice"})


def test_validate_record_pydantic():
    model = validate_record(UserModel, {"id": 1, "name": "Alice"})
    assert isinstance(model, UserModel)
    assert model.name == "Alice"


def test_is_model_type():
    assert is_model_type(UserModel) is True
    assert is_model_type(UserDataclass) is True
    assert is_model_type(dict) is False
    assert is_model_type(int) is False


# ---------------------------------------------------------------------------
# TypedRecordReader
# ---------------------------------------------------------------------------


class FakeAsyncIter:
    def __init__(self, records):
        self._records = records
        self._index = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._index >= len(self._records):
            raise StopAsyncIteration
        record = self._records[self._index]
        self._index += 1
        return record


@pytest.mark.asyncio
async def test_typed_record_reader_pydantic():
    reader = TypedRecordReader(
        FakeAsyncIter([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]),
        UserModel,
    )
    users = [user async for user in reader]
    assert len(users) == 2
    assert isinstance(users[0], UserModel)
    assert users[0].name == "Alice"
    assert users[1].name == "Bob"


@pytest.mark.asyncio
async def test_typed_record_reader_strict_validation_error():
    reader = TypedRecordReader(
        FakeAsyncIter([{"id": "bad", "name": "Alice"}]),
        UserModel,
        strict=True,
    )
    with pytest.raises(ValidationError):
        async for _ in reader:
            pass


# ---------------------------------------------------------------------------
# TypedRecordWriter
# ---------------------------------------------------------------------------


class FakeDestination:
    def __init__(self):
        self.written = []

    async def bulk_write(self, target, records, **kwargs):
        self.written.extend(records)
        return BulkWriteResult(items_written=len(records))


@pytest.mark.asyncio
async def test_typed_record_writer_pydantic():
    destination = FakeDestination()
    writer = TypedRecordWriter(destination)
    await writer.write_records(
        "users",
        [UserModel(id=1, name="Alice"), UserModel(id=2, name="Bob")],
    )
    assert destination.written == [
        {"id": 1, "name": "Alice", "email": None},
        {"id": 2, "name": "Bob", "email": None},
    ]


# ---------------------------------------------------------------------------
# transfer() source_model / destination_model integration
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_transfer_source_model_validates_and_converts():
    source = FakeSource([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
    destination = FakeDestination()

    await transfer(
        source,
        destination,
        destination_args=("users",),
        source_model=UserModel,
    )

    assert destination.written == [
        {"id": 1, "name": "Alice", "email": None},
        {"id": 2, "name": "Bob", "email": None},
    ]


@pytest.mark.asyncio
async def test_transfer_source_model_strict_raises_on_invalid():
    source = FakeSource([{"id": "bad", "name": "Alice"}])
    destination = FakeDestination()

    with pytest.raises(ValueError, match="id"):
        await transfer(
            source,
            destination,
            destination_args=("users",),
            source_model=UserModel,
            validation_mode="strict",
        )


@pytest.mark.asyncio
async def test_transfer_source_model_permissive_skips_invalid():
    source = FakeSource([{"id": "bad", "name": "Alice"}, {"id": 2, "name": "Bob"}])
    destination = FakeDestination()

    await transfer(
        source,
        destination,
        destination_args=("users",),
        source_model=UserModel,
        validation_mode="permissive",
    )

    assert destination.written == [{"id": 2, "name": "Bob", "email": None}]


@pytest.mark.asyncio
async def test_transfer_destination_model_validates_and_converts():
    source = FakeSource([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
    destination = FakeDestination()

    await transfer(
        source,
        destination,
        destination_args=("users",),
        destination_model=UserModel,
    )

    assert destination.written == [
        {"id": 1, "name": "Alice", "email": None},
        {"id": 2, "name": "Bob", "email": None},
    ]


@pytest.mark.asyncio
async def test_transfer_destination_model_strict_raises_on_invalid():
    # A destination model that requires email; source records lack email.
    class RequiredEmailModel(BaseModel):
        id: int
        name: str
        email: str

    source = FakeSource([{"id": 1, "name": "Alice"}])
    destination = FakeDestination()

    with pytest.raises(ValueError, match="email"):
        await transfer(
            source,
            destination,
            destination_args=("users",),
            destination_model=RequiredEmailModel,
            validation_mode="strict",
        )


@pytest.mark.asyncio
async def test_transfer_destination_model_permissive_skips_invalid():
    class RequiredEmailModel(BaseModel):
        id: int
        name: str
        email: str

    source = FakeSource([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob", "email": "b@example.com"}])
    destination = FakeDestination()

    await transfer(
        source,
        destination,
        destination_args=("users",),
        destination_model=RequiredEmailModel,
        validation_mode="permissive",
    )

    assert destination.written == [{"id": 2, "name": "Bob", "email": "b@example.com"}]


@pytest.mark.asyncio
async def test_transfer_dataclass_source_model():
    source = FakeSource([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
    destination = FakeDestination()

    await transfer(
        source,
        destination,
        destination_args=("users",),
        source_model=UserDataclass,
    )

    assert destination.written == [
        {"id": 1, "name": "Alice", "email": None},
        {"id": 2, "name": "Bob", "email": None},
    ]


class FakeSource:
    def __init__(self, records):
        self.records = records

    async def read(self, *args, **kwargs):
        for record in self.records:
            yield record
