"""OpenSearch answers with status 200 when some shards fail, so the hits of these shards would be missing unnoticed."""

from typing import Any

import pytest

from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector
from multids.errors import ConnectorOperationError

HITS = {"_scroll_id": "s", "hits": {"hits": [{"_id": "1", "_source": {}, "sort": [1]}]}}
FAILED = {**HITS, "_shards": {"total": 5, "successful": 4, "failed": 1}}
TIMED_OUT = {**HITS, "timed_out": True}


class Response:
    status_code = 200

    def __init__(self, data: Any):
        self._data = data

    def raise_for_status(self) -> None: ...

    def json(self) -> Any:
        return self._data


async def _read(is_async: bool, pages: list[Any], method: str) -> list[Any]:
    remaining = iter(pages)

    def answer(http_method: str, path: str, **kwargs: Any) -> Response:
        return Response({} if http_method == "DELETE" else next(remaining))

    async def answer_async(*args: Any, **kwargs: Any) -> Response:
        return answer(*args, **kwargs)

    arguments: Any = ({"query": {}}, ["id"]) if method == "search_after" else ({"query": {}},)
    if is_async:
        connector: Any = OpenSearchConnector("http://localhost:9200")
        connector._request = answer_async
        return [hit async for hit in getattr(connector, method)("i", *arguments)]
    connector = SyncOpenSearchConnector("http://localhost:9200")
    connector._request = answer
    return list(getattr(connector, method)("i", *arguments))


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [True, False])
@pytest.mark.parametrize("page", [FAILED, TIMED_OUT])
@pytest.mark.parametrize("pages_before, method", [(0, "scroll"), (1, "scroll"), (0, "search_after")])
async def test_partial_results_are_an_error(is_async: bool, page: Any, pages_before: int, method: str):
    with pytest.raises(ConnectorOperationError, match="only a part of the hits"):
        await _read(is_async, [HITS] * pages_before + [page], method)


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [True, False])
async def test_complete_results(is_async: bool):
    complete = {**HITS, "timed_out": False, "_shards": {"total": 5, "successful": 5, "skipped": 2, "failed": 0}}
    assert len(await _read(is_async, [complete, complete, {"hits": {"hits": []}}], "scroll")) == 2
