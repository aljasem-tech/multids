"""Batch deletes, index_exists and search_after, for the async and the sync connectors."""

from __future__ import annotations

import inspect
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.s3 import S3Connector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector
from multids.connectors.sync.s3 import SyncS3Connector
from multids.errors import ConnectorConnectionError, ConnectorOperationError

pytestmark = pytest.mark.asyncio
both = pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"])


async def _get(value: Any) -> Any:
    """Return a result, or the items of an iterator, from either kind of connector."""
    if inspect.isawaitable(value):
        return await value
    if inspect.isasyncgen(value):
        return [item async for item in value]
    return list(value) if inspect.isgenerator(value) else value


def _s3(is_async: bool, **behaviour: Any) -> tuple[Any, MagicMock]:
    mock = AsyncMock if is_async else MagicMock
    client = MagicMock(delete_objects=mock(**behaviour))
    if not is_async:
        connector: Any = SyncS3Connector.__new__(SyncS3Connector)
        reference = S3Connector(max_retries=2, backoff_factor=0)
        connector.retry_config, connector.telemetry = reference.retry_config, reference.telemetry
        connector._client = client
        return connector, client
    connector = S3Connector(max_retries=2, backoff_factor=0)
    client.__aenter__.return_value = client
    connector._session = MagicMock(client=MagicMock(return_value=client))
    return connector, client


@both
async def test_s3_delete_objects_splits_large_requests(is_async: bool):
    connector, client = _s3(is_async, return_value={})

    result = await _get(connector.delete_objects("b", (f"k{i}" for i in range(2_001))))

    assert (result.items_written, result.failed_items) == (2_001, ())
    sent = [
        [item["Key"] for item in call.kwargs["Delete"]["Objects"]] for call in client.delete_objects.call_args_list
    ]
    assert [len(keys) for keys in sent] == [1_000, 1_000, 1]
    assert [key for keys in sent for key in keys] == [f"k{i}" for i in range(2_001)]


@both
async def test_s3_delete_objects_reports_refused_keys(is_async: bool):
    connector, _ = _s3(is_async, return_value={"Errors": [{"Key": "b", "Code": "AccessDenied", "Message": "no"}]})

    result = await _get(connector.delete_objects("bucket", ["a", "b"]))

    assert result.items_written == 1
    assert result.failed_items == ({"key": "b", "code": "AccessDenied", "message": "no"},)


@both
async def test_s3_delete_objects_edge_cases(is_async: bool):
    connector, client = _s3(is_async, return_value={})

    assert (await _get(connector.delete_objects("b", []))).items_written == 0
    for bucket, keys in (("", ["a"]), ("b", "abc"), ("b", ["a", ""]), ("b", [None])):
        with pytest.raises(ValueError):
            await _get(connector.delete_objects(bucket, keys))
    client.delete_objects.assert_not_called()


@both
async def test_s3_delete_objects_maps_errors(is_async: bool):
    connector, _ = _s3(is_async, side_effect=ConnectionError("down"))
    with pytest.raises(ConnectorConnectionError):
        await _get(connector.delete_objects("b", ["a"]))


async def test_s3_delete_objects_accepts_an_async_source():
    connector, client = _s3(True, return_value={})

    async def keys():
        yield "a"
        yield "b"

    assert (await connector.delete_objects("b", keys())).items_written == 2
    client.delete_objects.assert_awaited_once()


async def test_s3_presigned_url_with_the_real_client(monkeypatch: pytest.MonkeyPatch):
    pytest.importorskip("aioboto3")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    url = await S3Connector(region_name="us-east-1").generate_presigned_url("my-bucket", "my-key")
    assert url.startswith("https://") and "my-key" in url


def _opensearch(is_async: bool, *responses: Any) -> tuple[Any, list[tuple[str, str, dict]]]:
    """Return a connector that answers with ``(status, body)`` pairs, and the requests it sends."""
    connector: Any = (OpenSearchConnector if is_async else SyncOpenSearchConnector)("http://localhost:9200")
    requests: list[tuple[str, str, dict]] = []
    answers = iter(responses)

    def answer(method: str, path: str, **kwargs: Any) -> Any:
        requests.append((method, path, json.loads(json.dumps({k: v for k, v in kwargs.items() if k != "headers"}))))
        status, body = next(answers)
        response = MagicMock(status_code=status, url=path)
        response.json.return_value = body
        if status >= 400:
            response.raise_for_status.side_effect = RuntimeError(f"HTTP {status}")
        return response

    async def answer_async(method: str, path: str, **kwargs: Any) -> Any:
        return answer(method, path, **kwargs)

    connector._request = answer_async if is_async else answer
    return connector, requests


@both
async def test_index_exists(is_async: bool):
    connector, requests = _opensearch(is_async, (200, None), (404, None), (403, None))

    assert await _get(connector.index_exists("i")) is True
    assert await _get(connector.index_exists("i")) is False
    with pytest.raises(ConnectorOperationError):
        await _get(connector.index_exists("i"))
    assert requests[0][:2] == ("HEAD", "/i")


@both
async def test_bulk_delete(is_async: bool):
    error = {"type": "index_not_found_exception"}
    connector, requests = _opensearch(
        is_async,
        (
            200,
            {
                "items": [
                    {"delete": {"_id": "a", "status": 200, "result": "deleted"}},
                    {"delete": {"_id": "é", "status": 404, "result": "not_found"}},
                ]
            },
        ),
        (200, {"errors": True, "items": [{"delete": {"_id": "c", "status": 404, "error": error}}]}),
    )

    result = await _get(connector.bulk_delete("i", ["a", "é", "c"], chunk_size=2, refresh=True))

    assert result.items_written == 1
    assert result.failed_items == ({"id": "c", "status": 404, "error": error},)
    assert [path for _, path, _ in requests] == ["/_bulk?refresh=true"] * 2
    assert requests[0][2]["content"] == (
        '{"delete": {"_index": "i", "_id": "a"}}\n{"delete": {"_index": "i", "_id": "é"}}\n'
    )


@both
async def test_bulk_delete_raises_when_the_request_fails(is_async: bool):
    connector, _ = _opensearch(is_async, (403, None))
    with pytest.raises(ConnectorOperationError):
        await _get(connector.bulk_delete("i", ["a"]))
    with pytest.raises(ValueError):
        await _get(connector.bulk_delete("i", "abc"))


@both
async def test_delete_reports_the_truth_and_escapes_ids(is_async: bool):
    connector, requests = _opensearch(is_async, (200, None), (404, None), (403, None))

    assert (await _get(connector.delete("i", "a/b?c"))).items_written == 1
    assert (await _get(connector.delete("i", "x"))).items_written == 0
    with pytest.raises(ConnectorOperationError):
        await _get(connector.delete("i", "x"))
    assert requests[0][1] == "/i/_doc/a%2Fb%3Fc"


def _page(*values: int) -> tuple[int, dict]:
    return 200, {"hits": {"hits": [{"_id": str(value), "sort": [value]} for value in values]}}


@both
async def test_search_after_reads_every_page(is_async: bool):
    query: dict[str, Any] = {"query": {"match_all": {}}}
    connector, requests = _opensearch(is_async, _page(1, 2, 3), _page(3, 4, 5), _page(5))

    hits = await _get(connector.search_after("i", query, ["id"], page_size=2))

    assert [hit["_id"] for hit in hits] == ["1", "2", "3", "4", "5"]
    bodies = [request[2]["json"] for request in requests]
    assert [body.get("search_after") for body in bodies] == [None, [2], [4]]
    assert bodies[0]["size"] == 3
    assert query == {"query": {"match_all": {}}}


@both
async def test_search_after_continues_and_stops(is_async: bool):
    connector, requests = _opensearch(is_async, _page(8, 9))

    hits = await _get(connector.search_after("i", {}, ["id"], after=[7], page_size=2))

    assert [hit["_id"] for hit in hits] == ["8", "9"]
    assert len(requests) == 1 and requests[0][2]["json"]["search_after"] == [7]


@both
async def test_search_after_refuses_to_skip_hits(is_async: bool):
    connector, _ = _opensearch(is_async, _page(1, 2, 2))
    with pytest.raises(ValueError, match="unique"):
        await _get(connector.search_after("i", {}, ["id"], page_size=2))
    for sort, size in (([], 2), ("id", 2), (["id"], 0)):
        with pytest.raises(ValueError):
            await _get(connector.search_after("i", {}, sort, page_size=size))
