import datetime
import inspect
import json
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest

from multids import transfer
from multids.connectors.s3 import S3Connector
from multids.connectors.sync.s3 import SyncS3Connector

pytestmark = pytest.mark.asyncio


@pytest.fixture(params=[S3Connector, SyncS3Connector], ids=["async", "sync"])
def setup(request, monkeypatch):
    connector = request.param.__new__(request.param)
    objects = {}

    def write(data, bucket, key):
        objects[bucket, key] = data

    async def write_async(data, bucket, key):
        write(data, bucket, key)

    monkeypatch.setattr(connector, "write_bytes", write_async if request.param is S3Connector else write)
    return connector, objects


async def _get(value):
    return await value if inspect.isawaitable(value) else value


@pytest.mark.parametrize("method", ["bulk_write", "upsert"])
async def test_records_are_named_by_key_or_id(setup, method):
    connector, objects = setup
    records = [{"id": 0, "n": "é"}, {"key": "raw", "data": b"\x00"}, {"key": "text", "id": 5, "data": "a"}]
    result = await _get(getattr(connector, method)("p/", records, bucket="b"))
    assert result.items_written == 3
    assert json.loads(objects.pop(("b", "p/0"))) == {"id": 0, "n": "é"}
    assert objects == {("b", "p/raw"): b"\x00", ("b", "p/text"): b"a"}


@pytest.mark.parametrize("method", ["bulk_write", "upsert"])
@pytest.mark.parametrize("record", [{"name": "a"}, {"id": None}, {"key": ""}])
async def test_a_record_without_a_name_is_rejected(setup, method, record):
    connector, objects = setup
    with pytest.raises(ValueError, match="'key' or 'id'"):
        await _get(getattr(connector, method)("p", [record], bucket="b"))
    assert objects == {}


async def test_the_bucket_is_required(setup):
    connector, _ = setup
    for method in (connector.bulk_write, connector.upsert):
        with pytest.raises(ValueError, match="bucket"):
            await _get(method("p", [{"id": 1}]))


async def test_batches_of_a_transfer_do_not_replace_each_other(setup):
    connector, objects = setup
    if not isinstance(connector, S3Connector):
        pytest.skip("transfer needs an async connector")
    options: dict[str, Any] = {"destination_kwargs": {"bucket": "b"}, "batch_size": 3}
    source = SimpleNamespace(read=lambda target: [{"id": i} for i in range(10)])
    await transfer(source, connector, source_target="t", destination_target="p", **options)
    assert len(objects) == 10
    source = SimpleNamespace(read=lambda target: [{"name": i} for i in range(10)])
    with pytest.raises(ValueError):
        await transfer(source, connector, source_target="t", destination_target="p", **options)


async def test_values_of_a_database_are_stored(setup):
    connector, objects = setup
    record = {"id": 1, "price": Decimal("1.5"), "day": datetime.date(2026, 1, 2), "data": "a"}
    await _get(connector.bulk_write("p", [record], bucket="b"))
    assert json.loads(objects["b", "p/1"]) == {"id": 1, "price": 1.5, "day": "2026-01-02", "data": "a"}
