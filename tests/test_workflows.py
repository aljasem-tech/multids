import asyncio
from typing import AsyncIterator

import pytest

from multids.contracts import BulkWriteResult
from multids.workflows import (
    CopyResult,
    FileCheckpointStore,
    RecordCopyResult,
    batch_records,
    copy_records,
    copy_stream,
    filter_records,
    map_records,
    transfer,
)


class MemorySource:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks

    async def read_stream(self, *args: object, **kwargs: object) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            yield chunk

    async def read_bytes(self, *args: object, **kwargs: object) -> bytes:
        return b"".join(self.chunks)


class MemoryDestination:
    def __init__(self) -> None:
        self.chunks: list[bytes] = []

    async def write_stream(self, stream: AsyncIterator[bytes], *args: object, **kwargs: object) -> None:
        async for chunk in stream:
            self.chunks.append(chunk)

    async def write_bytes(self, data: bytes, *args: object, **kwargs: object) -> None:
        self.chunks.append(data)


@pytest.mark.asyncio
async def test_copy_stream_preserves_streaming_and_reports_progress():
    destination = MemoryDestination()
    progress: list[CopyResult] = []

    result = await copy_stream(MemorySource([b"one", b"two"]), destination, progress=progress.append)

    assert destination.chunks == [b"one", b"two"]
    assert result.bytes_copied == 6
    assert result.chunks_copied == 2
    assert [update.bytes_copied for update in progress] == [3, 6]


@pytest.mark.asyncio
async def test_record_pipeline_preserves_order_with_bounded_concurrency():
    active = 0
    peak_active = 0

    async def mapper(value):
        nonlocal active, peak_active
        active += 1
        peak_active = max(peak_active, active)
        await asyncio.sleep(0)
        active -= 1
        return value * 2

    mapped: AsyncIterator[int] = map_records([1, 2, 3, 4], mapper, concurrency=2)
    filtered: AsyncIterator[int] = filter_records(mapped, lambda value: value > 4, concurrency=2)

    assert [record async for record in filtered] == [6, 8]
    assert peak_active <= 2
    assert [batch async for batch in batch_records([1, 2, 3], 2)] == [[1, 2], [3]]


@pytest.mark.asyncio
async def test_copy_records_writes_batches_and_returns_summary():
    received = []

    async def write_batch(batch):
        received.append(batch)

    result = await copy_records([{"id": 1}, {"id": 2}, {"id": 3}], write_batch, batch_size=2)

    assert received == [[{"id": 1}, {"id": 2}], [{"id": 3}]]
    assert result.records_copied == 3
    assert result.batches_written == 2


# Transfer + checkpointing tests


class FakeSource:
    def __init__(self, records):
        self.records = records

    async def read(self, *args, **kwargs):
        for record in self.records:
            yield record


class FakeDestination:
    def __init__(self):
        self.written = []

    async def bulk_write(self, target, records, **kwargs):
        self.written.extend(records)
        return BulkWriteResult(items_written=len(records))


@pytest.mark.asyncio
async def test_transfer_batches_and_writes_all_records(tmp_path):
    source = FakeSource([{"id": i} for i in range(1, 6)])
    destination = FakeDestination()

    result = await transfer(source, destination, destination_args=("users",), batch_size=2)

    assert destination.written == [{"id": i} for i in range(1, 6)]
    assert result.records_copied == 5
    assert result.batches_written == 3


@pytest.mark.asyncio
async def test_transfer_checkpoint_persists_and_resumes(tmp_path):
    checkpoint_file = tmp_path / "ckpt.json"
    source = FakeSource([{"id": i} for i in range(1, 6)])

    # First transfer: stop after 2 records by failing mid-way
    failing_destination = FakeDestination()
    original_bulk_write = failing_destination.bulk_write
    call_count = 0

    async def failing_bulk_write(target, records, **kwargs):
        nonlocal call_count
        call_count += 1
        await original_bulk_write(target, records, **kwargs)
        if call_count >= 2:
            raise RuntimeError("simulated failure")

    failing_destination.bulk_write = failing_bulk_write

    with pytest.raises(RuntimeError, match="simulated failure"):
        await transfer(
            source,
            failing_destination,
            destination_args=("users",),
            batch_size=1,
            checkpoint_path=str(checkpoint_file),
        )

    # 2 records copied before failure, checkpoint persisted
    assert checkpoint_file.exists()

    # Resume with a fresh destination that picks up from checkpoint
    destination2 = FakeDestination()
    result2 = await transfer(
        source,
        destination2,
        destination_args=("users",),
        batch_size=1,
        checkpoint_path=str(checkpoint_file),
        resume=True,
    )

    # Checkpoint recorded 1 record (failure happened before batch-2 checkpoint);
    # resume skips record 1 and copies the remaining 4
    assert result2.records_copied == 4
    assert destination2.written == [{"id": i} for i in range(2, 6)]


def test_file_checkpoint_store_round_trip(tmp_path):
    store = FileCheckpointStore(str(tmp_path / "ckpt.json"))
    assert store.load() is None

    result = RecordCopyResult(records_copied=7, batches_written=2, checkpoint="abc")
    store.save(result)

    loaded = store.load()
    assert loaded is not None
    assert loaded.records_copied == 7
    assert loaded.batches_written == 2
    assert loaded.checkpoint == "abc"


def test_file_checkpoint_store_missing_file_returns_none(tmp_path):
    store = FileCheckpointStore(str(tmp_path / "nonexistent.json"))
    assert store.load() is None
