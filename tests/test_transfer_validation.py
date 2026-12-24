"""Checkpoint, skip-reporting and strict-mode tests for model validation in transfers."""

import asyncio
import json

import pytest
from pydantic import BaseModel

from multids.contracts import BulkWriteResult
from multids.models import TypedRecordWriter
from multids.workflows import TransferProgress, stream_transfer, transfer


class Item(BaseModel):
    id: int


class Source:
    def __init__(self, ids):
        self.ids = ids

    async def read(self, *args, **kwargs):
        for value in self.ids:
            yield {"id": value}


class Destination:
    """Records written ids; fails on batches starting with ``fail_on``, optionally after a delay."""

    def __init__(self, fail_on=None, delay=0.0):
        self.batches = []
        self.fail_on = fail_on
        self.delay = delay

    @property
    def ids(self):
        return [value for batch in self.batches for value in batch]

    async def bulk_write(self, target, records, **kwargs):
        ids = [record["id"] for record in records]
        if self.fail_on is not None and ids and ids[0] == self.fail_on:
            await asyncio.sleep(self.delay)
            raise RuntimeError("write failed")
        self.batches.append(ids)
        return BulkWriteResult(items_written=len(ids), failed_items=tuple(i for i in ids if i < 0))


async def _run_transfer(source, destination, **kwargs):
    return await transfer(source, destination, destination_args=("items",), **kwargs)


async def _run_stream(source, destination, **kwargs):
    final = None
    async for final in stream_transfer(source, destination, destination_args=("items",), **kwargs):
        pass
    return final


both = pytest.mark.parametrize("run", [_run_transfer, _run_stream], ids=["transfer", "stream_transfer"])
models = pytest.mark.parametrize("model_arg", ["source_model", "destination_model"])


@both
@models
@pytest.mark.asyncio
async def test_resume_after_skipped_records_does_not_duplicate(tmp_path, run, model_arg):
    source = Source(["bad", "bad", 1, 2, "bad", 3, 4, 5])
    options = {model_arg: Item, "batch_size": 2, "checkpoint_path": str(tmp_path / "c.json")}

    first = Destination(fail_on=3)
    with pytest.raises(RuntimeError, match="write failed"):
        await run(source, first, **options)
    second = Destination()
    await run(source, second, resume=True, **options)

    assert first.ids == [1, 2]
    assert second.ids == [3, 4, 5]


@both
@pytest.mark.asyncio
async def test_repeated_resume_does_not_duplicate(tmp_path, run):
    source = Source(range(1, 9))
    options = {"batch_size": 2, "checkpoint_path": str(tmp_path / "c.json")}
    written = []

    for fail_on, resume in [(5, False), (7, True)]:
        destination = Destination(fail_on=fail_on)
        with pytest.raises(RuntimeError):
            await run(source, destination, resume=resume, **options)
        written += destination.ids
    last = Destination()
    await run(source, last, resume=True, **options)

    assert written + last.ids == list(range(1, 9))


@both
@pytest.mark.asyncio
async def test_concurrent_resume_does_not_lose_records(tmp_path, run):
    source = Source(range(1, 9))
    options = {"batch_size": 2, "checkpoint_path": str(tmp_path / "c.json")}

    # The first batch fails only after later batches have been written.
    first = Destination(fail_on=1, delay=0.05)
    with pytest.raises(RuntimeError):
        await run(source, first, concurrency=2, **options)
    second = Destination()
    await run(source, second, resume=True, **options)

    assert first.ids, "a later batch should have finished before the failure"
    assert set(first.ids) | set(second.ids) == set(range(1, 9))


@both
@pytest.mark.asyncio
async def test_resume_from_checkpoint_without_records_read(tmp_path, run):
    checkpoint = tmp_path / "c.json"
    checkpoint.write_text(json.dumps({"records_copied": 2, "batches_written": 1, "checkpoint": None}))
    destination = Destination()

    await run(Source([1, 2, 3]), destination, checkpoint_path=str(checkpoint), resume=True)

    assert destination.ids == [3]


@both
@pytest.mark.asyncio
async def test_resume_with_cursor_after_skipped_records(tmp_path, run):
    options = {"source_model": Item, "checkpoint_path": str(tmp_path / "c.json"), "cursor_field": "id"}
    await run(Source(["bad", 1, 2]), Destination(), **options)
    destination = Destination()

    await run(Source(["bad", 1, 2, 3]), destination, resume=True, **options)

    assert destination.ids == [3]


@both
@models
@pytest.mark.asyncio
async def test_skipped_records_are_reported(run, model_arg):
    destination = Destination()

    result = await run(Source([1, "bad", 2, "worse"]), destination, **{model_arg: Item})

    assert destination.ids == [1, 2]
    assert result.records_copied == 2
    assert result.records_skipped == 2
    assert [error.split(":")[0] for error in result.validation_errors] == ["record 2", "record 4"]


@pytest.mark.asyncio
async def test_validation_errors_are_capped_but_all_skips_counted():
    result = await _run_transfer(Source(["bad"] * 150), Destination(), source_model=Item)

    assert result.records_skipped == 150
    assert len(result.validation_errors) == 100


@pytest.mark.asyncio
async def test_progress_reports_skipped_records():
    updates: list[TransferProgress] = []

    await _run_transfer(Source(["bad", 1]), Destination(), source_model=Item, progress=updates.append)

    assert [update.records_skipped for update in updates] == [1]


@both
@models
@pytest.mark.asyncio
async def test_strict_mode_writes_nothing_when_a_later_record_is_invalid(run, model_arg):
    destination = Destination()

    with pytest.raises(ValueError, match="record 5"):
        await run(
            Source([1, 2, 3, 4, "bad"]), destination, batch_size=2, validation_mode="strict", **{model_arg: Item}
        )

    assert destination.batches == []


@both
@pytest.mark.asyncio
async def test_strict_mode_transforms_each_record_once(run):
    seen = []
    destination = Destination()

    def transform(record):
        seen.append(record["id"])
        return record

    await run(
        Source([1, 2, 3]),
        destination,
        validation_mode="strict",
        source_model=Item,
        destination_model=Item,
        transform=transform,
    )

    assert seen == destination.ids == [1, 2, 3]


@pytest.mark.asyncio
async def test_typed_record_writer_splits_and_combines_batches():
    destination = Destination()

    result = await TypedRecordWriter(destination).write_records(
        "items", [Item(id=value) for value in (1, -2, 3, 4, -5)], batch_size=2
    )

    assert destination.batches == [[1, -2], [3, 4], [-5]]
    assert result == BulkWriteResult(items_written=5, failed_items=(-2, -5))


@pytest.mark.asyncio
async def test_typed_record_writer_rejects_invalid_batch_size():
    with pytest.raises(ValueError, match="batch_size"):
        await TypedRecordWriter(Destination()).write_records("items", [], batch_size=0)
