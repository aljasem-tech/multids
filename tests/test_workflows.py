import asyncio
from typing import AsyncIterator

import pytest

from multids.contracts import BulkWriteResult, SchemaDescription, SchemaField
from multids.workflows import (
    CopyResult,
    FileCheckpointStore,
    RecordCopyResult,
    TransferProgress,
    TransferResult,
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


# Universal transfer API tests


class SchemaSource:
    """Source connector with discover_schema support."""

    def __init__(self, records):
        self.records = records

    async def read(self, target=None, **kwargs):
        for record in self.records:
            yield record

    async def discover_schema(self, target, **params):
        return SchemaDescription(
            target=target,
            backend="test",
            fields=(
                SchemaField(name="src_id", type="int", multids_type="integer", nullable=False),
                SchemaField(name="src_name", type="varchar", multids_type="string", nullable=True),
                SchemaField(name="src_score", type="float", multids_type="decimal", nullable=True),
            ),
        )


class SchemaDestination:
    """Destination connector with discover_schema and bulk_write support."""

    def __init__(self):
        self.written = []
        self.targets = []

    async def bulk_write(self, target, records, **kwargs):
        self.targets.append(target)
        self.written.extend(records)
        return BulkWriteResult(items_written=len(records))

    async def discover_schema(self, target, **params):
        return SchemaDescription(
            target=target,
            backend="test",
            fields=(
                SchemaField(name="dst_id", type="int", multids_type="integer", nullable=False),
                SchemaField(name="dst_name", type="varchar", multids_type="string", nullable=True),
                SchemaField(name="dst_score", type="float", multids_type="decimal", nullable=True),
            ),
        )


@pytest.mark.asyncio
async def test_transfer_explicit_targets():
    """Transfer with explicit source_target and destination_target parameters."""
    source = SchemaSource([{"src_id": 1, "src_name": "a", "src_score": 1.5}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src_table",
        destination_target="dst_table",
        schema_mapping={"src_id": "dst_id", "src_name": "dst_name", "src_score": "dst_score"},
        auto_convert=False,
        batch_size=1,
    )

    assert result.records_copied == 1
    assert destination.targets == ["dst_table"]
    assert destination.written == [{"dst_id": 1, "dst_name": "a", "dst_score": 1.5}]


@pytest.mark.asyncio
async def test_transfer_schema_mapping_renames_fields():
    """schema_mapping renames source fields to destination field names."""
    source = SchemaSource([{"src_id": 42, "src_name": "x"}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        schema_mapping={"src_id": "dst_id", "src_name": "dst_name"},
        auto_convert=False,
        batch_size=1,
    )

    assert result.records_copied == 1
    assert destination.written == [{"dst_id": 42, "dst_name": "x"}]


@pytest.mark.asyncio
async def test_transfer_auto_convert_coerces_types():
    """auto_convert coerces record values to destination types."""
    source = SchemaSource([{"dst_id": "7", "dst_name": "hello", "dst_score": "3.14"}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        auto_convert=True,
        batch_size=1,
    )

    assert result.records_copied == 1
    written = destination.written[0]
    assert written["dst_id"] == 7
    assert written["dst_name"] == "hello"
    assert written["dst_score"] == 3.14


@pytest.mark.asyncio
async def test_transfer_transform_callback():
    """transform callback modifies records after mapping and coercion."""
    source = SchemaSource([{"src_id": 1, "src_name": "a"}])
    destination = SchemaDestination()

    async def async_transform(record):
        record["dst_name"] = record["dst_name"].upper()
        return record

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        transform=async_transform,
        auto_convert=False,
        schema_mapping={"src_id": "dst_id", "src_name": "dst_name"},
        batch_size=1,
    )

    assert result.records_copied == 1
    assert destination.written == [{"dst_id": 1, "dst_name": "A"}]


@pytest.mark.asyncio
async def test_transfer_sync_transform_callback():
    """sync transform callback works as well."""
    source = SchemaSource([{"src_id": 1, "src_name": "a"}])
    destination = SchemaDestination()

    def sync_transform(record):
        record["dst_name"] = record["dst_name"].upper()
        return record

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        transform=sync_transform,
        auto_convert=False,
        schema_mapping={"src_id": "dst_id", "src_name": "dst_name"},
        batch_size=1,
    )

    assert result.records_copied == 1
    assert destination.written == [{"dst_id": 1, "dst_name": "A"}]


@pytest.mark.asyncio
async def test_transfer_progress_callback():
    """progress callback receives TransferProgress snapshots."""
    source = SchemaSource([{"src_id": i} for i in range(1, 6)])
    destination = SchemaDestination()

    updates = []

    def progress_cb(progress: TransferProgress):
        updates.append(progress)

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        progress=progress_cb,
        batch_size=2,
    )

    assert result.records_copied == 5
    assert result.batches_written == 3
    assert len(updates) == 3
    assert updates[0].records_copied == 2
    assert updates[1].records_copied == 4
    assert updates[2].records_copied == 5
    assert all(u.bytes_copied >= 0 for u in updates)
    assert all(u.elapsed_seconds is not None and u.elapsed_seconds >= 0 for u in updates)


@pytest.mark.asyncio
async def test_transfer_async_progress_callback():
    """async progress callback works as well."""
    source = SchemaSource([{"src_id": 1}])
    destination = SchemaDestination()

    updates = []

    async def async_progress_cb(progress: TransferProgress):
        updates.append(progress)

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        progress=async_progress_cb,
        batch_size=1,
    )

    assert result.records_copied == 1
    assert len(updates) == 1


@pytest.mark.asyncio
async def test_transfer_cancellation():
    """cancel_event stops the transfer and raises CancelledError."""
    source = SchemaSource([{"src_id": i} for i in range(1, 101)])
    destination = SchemaDestination()

    # Slow down writes so cancellation has time to fire
    original_bulk_write = destination.bulk_write

    async def slow_bulk_write(target, records, **kwargs):
        await asyncio.sleep(0.02)
        return await original_bulk_write(target, records, **kwargs)

    destination.bulk_write = slow_bulk_write

    cancel_event = asyncio.Event()

    async def cancel_after_delay():
        await asyncio.sleep(0.05)
        cancel_event.set()

    asyncio.create_task(cancel_after_delay())

    with pytest.raises(asyncio.CancelledError):
        await transfer(
            source,
            destination,
            source_target="src",
            destination_target="dst",
            cancel_event=cancel_event,
            batch_size=10,
            auto_convert=False,
        )


@pytest.mark.asyncio
async def test_transfer_concurrency():
    """concurrency > 1 writes batches in parallel."""
    source = SchemaSource([{"src_id": i} for i in range(1, 11)])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        concurrency=3,
        batch_size=3,
        auto_convert=False,
    )

    assert result.records_copied == 10
    assert result.batches_written == 4
    assert len(destination.written) == 10


@pytest.mark.asyncio
async def test_transfer_result_dataclass():
    """TransferResult is a proper dataclass with all fields."""
    result = TransferResult(
        records_copied=100,
        batches_written=10,
        bytes_copied=5000,
        duration_seconds=1.5,
        records_total=200,
    )
    assert result.records_copied == 100
    assert result.batches_written == 10
    assert result.bytes_copied == 5000
    assert result.duration_seconds == 1.5
    assert result.records_total == 200


def test_transfer_exported_from_package():
    """transfer and TransferResult are exported from multids package."""
    import multids

    assert hasattr(multids, "transfer")
    assert hasattr(multids, "TransferResult")
    assert callable(multids.transfer)
