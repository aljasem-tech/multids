import datetime
import inspect
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from multids import transfer
from multids.connectors.local import LocalConnector
from multids.connectors.sync.local import SyncLocalConnector

pytestmark = pytest.mark.asyncio

both = pytest.mark.parametrize("cls", [LocalConnector, SyncLocalConnector], ids=["async", "sync"])


async def _get(value):
    return await value if inspect.isawaitable(value) else value


def _files(path):
    return sorted(file.relative_to(path).as_posix() for file in path.rglob("*") if file.is_file())


@both
@pytest.mark.parametrize("method", ["bulk_write", "upsert"])
async def test_records_become_files_in_the_target_directory(cls, method, tmp_path):
    connector = cls(str(tmp_path))
    records = [
        {"id": 0, "price": Decimal("1.5"), "day": datetime.date(2026, 1, 2)},
        {"key": "raw.bin", "data": b"\x00"},
        {"id": 2, "data": "a", "more": "b"},
    ]
    assert (await _get(getattr(connector, method)("out/", records))).items_written == 3
    assert _files(tmp_path) == ["out/0", "out/2", "out/raw.bin"]
    assert json.loads((tmp_path / "out/0").read_text()) == {"id": 0, "price": 1.5, "day": "2026-01-02"}
    assert json.loads((tmp_path / "out/2").read_text()) == {"id": 2, "data": "a", "more": "b"}
    assert (tmp_path / "out/raw.bin").read_bytes() == b"\x00"

    await _get(connector.delete("out", "0"))
    assert _files(tmp_path) == ["out/2", "out/raw.bin"]
    await _get(getattr(connector, method)("", [{"id": 7}]))
    assert "7" in _files(tmp_path)
    await _get(connector.delete("", "7"))
    assert "7" not in _files(tmp_path)


@both
async def test_a_record_without_a_name_is_rejected(cls, tmp_path):
    for record in ({"name": "a"}, {"id": None}, {"key": ""}):
        with pytest.raises(ValueError, match="'key' or 'id'"):
            await _get(cls(str(tmp_path)).bulk_write("out", [record]))
    assert _files(tmp_path) == []


async def test_batches_of_a_transfer_do_not_replace_each_other(tmp_path):
    source = SimpleNamespace(read=lambda target: [{"id": i} for i in range(10)])
    await transfer(source, LocalConnector(str(tmp_path)), source_target="t", destination_target="out", batch_size=3)
    assert len(_files(tmp_path / "out")) == 10
