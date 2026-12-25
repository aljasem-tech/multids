import datetime
from decimal import Decimal

import pytest

from multids import transfer
from multids.connectors.local import LocalConnector
from multids.jsonlines import JsonLinesSource, read_json_lines, write_json_lines

pytestmark = pytest.mark.asyncio


class Chunks:
    def __init__(self, data: bytes, size: int):
        self.data, self.size = data, size

    async def read_stream(self):
        for i in range(0, len(self.data), self.size):
            yield self.data[i : i + self.size]

    async def read_bytes(self):
        return self.data


@pytest.mark.parametrize("size", [1, 2, 7, 1000])
async def test_lines_can_be_split_anywhere(size: int):
    data = '{"a": "ü 世界"}\r\n\n  \n[1]\n"\\n"\nnull'.encode()
    assert [value async for value in read_json_lines(Chunks(data, size))] == [{"a": "ü 世界"}, [1], "\n", None]
    assert [value async for value in read_json_lines(Chunks(data + b"\n", size))][-1] is None
    assert [value async for value in read_json_lines(Chunks(b"", size))] == []


async def test_the_line_number_of_an_error_is_reported():
    for data in (b'{}\n\n{"a"\n{}', b'{}\n\n{"a"'):
        with pytest.raises(ValueError, match="line 3 "):
            [value async for value in read_json_lines(Chunks(data, 4))]


async def test_write_and_transfer(tmp_path):
    local = LocalConnector(str(tmp_path))
    records = [{"id": i, "price": Decimal("0.10"), "day": datetime.date(2026, 1, 2)} for i in range(5_000)]
    assert await write_json_lines(local, records, "a.jsonl") == 5_000
    assert (tmp_path / "a.jsonl").read_bytes().count(b"\n") == 5_000
    assert await write_json_lines(local, [], "empty.jsonl") == 0

    received = []

    class Destination:
        async def bulk_write(self, target, batch, /, **kwargs):
            received.extend(batch)

    result = await transfer(
        JsonLinesSource(local), Destination(), source_target="a.jsonl", destination_target="x", batch_size=999
    )
    assert result.records_copied == 5_000
    assert received[-1] == {"id": 4999, "price": "0.10", "day": "2026-01-02"}
