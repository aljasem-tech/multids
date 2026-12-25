import asyncio
import datetime
import uuid
from decimal import Decimal
from typing import Any

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("aiofiles")
import pyarrow.parquet as pq  # noqa: E402

from multids import transfer  # noqa: E402
from multids.connectors.local import LocalConnector  # noqa: E402
from multids.parquet import ParquetSource, read_parquet, write_parquet  # noqa: E402

pytestmark = pytest.mark.asyncio

UTC = datetime.timezone.utc
DAY = datetime.date(2026, 1, 2)
TIME = datetime.datetime(2026, 1, 2, 3, 4, 5, 6)


@pytest.fixture
def local(tmp_path):
    return LocalConnector(str(tmp_path))


async def read(local, name="a.parquet", **options) -> list[dict[str, Any]]:
    return [row async for row in read_parquet(local, name, **options)]


async def test_every_type_survives(local):
    record = {
        "integer": 2**63 - 1,
        "float": 0.1,
        "text": "ü 世界",
        "binary": b"\x00\xff",
        "flag": True,
        "price": Decimal("12345678901234567890.10"),
        "day": datetime.date(2026, 1, 2),
        "time": datetime.time(1, 2, 3, 4),
        "naive": datetime.datetime(2026, 1, 2, 3, 4, 5, 6),
        "aware": datetime.datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=UTC),
        "duration": datetime.timedelta(days=1, microseconds=1),
        "list": [1, None],
        "object": {"a": 1, "b": {"c": "x"}},
        "nothing": None,
    }
    empty = dict.fromkeys(record)
    assert await write_parquet(local, [record, empty], "a.parquet") == 2
    assert await read(local) == [record, empty]


async def test_uuids_are_written_as_text(local):
    value = uuid.uuid4()
    await write_parquet(local, [{"id": value}], "a.parquet")
    assert await read(local) == [{"id": str(value)}]


@pytest.mark.parametrize("count", [0, 1, 10, 25])
async def test_batches(local, tmp_path, count):
    records = [{"id": number} for number in range(count)]
    assert await write_parquet(local, records, "a.parquet", batch_size=10) == count
    assert pq.ParquetFile(tmp_path / "a.parquet").metadata.num_rows == count
    assert await read(local, batch_size=7) == records


async def test_records_with_different_fields(local):
    await write_parquet(local, [{"a": 1}, {"b": "x"}, {}], "a.parquet")
    assert await read(local) == [{"a": 1, "b": None}, {"a": None, "b": "x"}, {"a": None, "b": None}]


@pytest.mark.parametrize(
    "first,later,message",
    [
        ({"a": 1}, {"a": 1, "b": 2}, "'b' is not in the schema"),
        ({"a": 1}, {"a": "x"}, "does not fit its type int64"),
        ({"a": 1}, {"a": 1.5}, "does not fit its type int64"),
        ({"a": None}, {"a": 1}, "does not fit its type null"),
        ({"a": Decimal("1.5")}, {"a": Decimal("1.55")}, "does not fit its type decimal"),
        ({"a": {"x": 1}}, {"a": {"x": 1, "y": 2}}, "field a.y is not in the schema"),
        ({"a": [{"x": 1}]}, {"a": [{"y": 2}]}, "field a.y is not in the schema"),
        ({"a": [{"x": 1}]}, {"a": [{"x": 2.5}]}, "column 'a.x' has a float value"),
        ({"a": 1}, {"a": Decimal("1.5")}, "has a Decimal value"),
        ({"a": DAY}, {"a": TIME}, "has a datetime value that does not fit its type date32"),
        ({"a": TIME}, {"a": TIME.replace(tzinfo=UTC)}, "does not fit its type timestamp"),
        ({"a": TIME.replace(tzinfo=UTC)}, {"a": TIME}, "does not fit its type timestamp"),
        ({"a": TIME}, {"a": 5}, "has a int value"),
        ({"a": [1]}, {"a": b"x"}, "has a bytes value"),
    ],
)
async def test_a_record_that_does_not_fit_leaves_no_file(local, tmp_path, first, later, message):
    with pytest.raises(ValueError, match=message):
        await write_parquet(local, [first, later], "a.parquet", batch_size=1)
    assert not (tmp_path / "a.parquet").exists()


@pytest.mark.parametrize("value", [2**70, object(), {}, [1, "x"]], ids=["large", "object", "empty", "mixed"])
async def test_values_that_cannot_be_stored(local, value):
    with pytest.raises(ValueError):
        await write_parquet(local, [{"a": value}], "a.parquet")


@pytest.mark.parametrize("values", [[DAY, TIME], [TIME, TIME.replace(tzinfo=UTC)], [TIME.replace(tzinfo=UTC), TIME]])
async def test_mixed_times_are_not_merged(local, values):
    with pytest.raises(ValueError, match="does not fit"):
        await write_parquet(local, [{"a": value} for value in values], "a.parquet")


@pytest.mark.parametrize(
    "kind,value",
    [
        (pa.timestamp("s"), TIME),
        (pa.timestamp("ms"), TIME),
        (pa.time32("s"), TIME.time()),
        (pa.duration("ms"), datetime.timedelta(microseconds=1)),
    ],
)
async def test_a_coarse_type_does_not_cut_values(local, kind, value):
    schema = pa.schema([("a", kind)])
    with pytest.raises(ValueError, match="does not fit"):
        await write_parquet(local, [{"a": value}], "a.parquet", schema=schema)


async def test_a_given_schema(local, tmp_path):
    schema = pa.schema([("id", pa.int32()), ("note", pa.string())])
    await write_parquet(local, [{"id": 1}, {"id": 2, "note": "x"}], "a.parquet", schema=schema, batch_size=1)
    assert pq.read_schema(tmp_path / "a.parquet").types == [pa.int32(), pa.string()]
    assert await read(local, columns=["note"]) == [{"note": None}, {"note": "x"}]
    assert await write_parquet(local, [], "empty.parquet", schema=schema) == 0
    assert pq.read_schema(tmp_path / "empty.parquet").names == ["id", "note"]


async def test_nanoseconds_are_cut(local, tmp_path):
    table = pa.table(
        {
            "at": pa.array([1_001], pa.timestamp("ns", tz="UTC")),
            "for": pa.array([1_001], pa.duration("ns")),
            "time": pa.array([1_001], pa.time64("ns")),
        }
    )
    pq.write_table(table, tmp_path / "a.parquet", version="2.6")
    assert await read(local) == [
        {
            "at": datetime.datetime(1970, 1, 1, microsecond=1, tzinfo=UTC),
            "for": datetime.timedelta(microseconds=1),
            "time": datetime.time(microsecond=1),
        }
    ]


async def test_errors(local, tmp_path):
    (tmp_path / "bad.parquet").write_bytes(b"not parquet")
    with pytest.raises(ValueError, match="not a valid Parquet file"):
        await read(local, "bad.parquet")
    await write_parquet(local, [{"a": 1}], "a.parquet")
    with pytest.raises(ValueError, match="no column 'b'"):
        await read(local, columns=["a", "b"])
    for function in (read(local, batch_size=0), write_parquet(local, [], "x", batch_size=0)):
        with pytest.raises(ValueError, match="batch_size"):
            await function


async def test_cancelling_a_read(local):
    await write_parquet(local, [{"id": number} for number in range(50_000)], "a.parquet")
    task = asyncio.ensure_future(read(local, batch_size=100))
    await asyncio.sleep(0.02)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_transfer(local):
    await write_parquet(local, ({"id": number, "name": "n"} for number in range(5_000)), "a.parquet")
    received: list[Any] = []

    class Destination:
        async def bulk_write(self, target, batch, /, **kwargs):
            received.extend(batch)

    result = await transfer(
        ParquetSource(local, columns=["id"]),
        Destination(),
        source_target="a.parquet",
        destination_target="x",
        batch_size=999,
    )
    assert result.records_copied == 5_000
    assert received[-1] == {"id": 4_999}
