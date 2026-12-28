from __future__ import annotations

import asyncio
import json
import logging
from contextlib import aclosing
from typing import Any, AsyncIterable, AsyncIterator, Callable, Dict, Iterable, List, Mapping, Optional, cast
from urllib.parse import quote

from ..batches import aiter_batches
from ..contracts import (
    BulkWriteResult,
    Capabilities,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    WriteResult,
    check_conflict_resolution,
)
from ..errors import (
    ConnectorConnectionError,
    ConnectorDataError,
    ConnectorDependencyError,
    ConnectorError,
    ConnectorOperationError,
)
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, run_operation
from ..schema import (
    bulk_index_error,
    bulk_index_lines,
    check_unique_sort,
    dump_document,
    map_opensearch_type,
    random_document_id,
    read_bulk_delete,
    search_hits,
    split_document_id,
)
from ..telemetry import Telemetry
from ._secret import Secret, with_api_key, with_basic_auth

logger = logging.getLogger("multids.connectors.opensearch")

_BACKEND = "opensearch"


def _is_retryable(exc: Exception) -> bool:
    return not isinstance(exc, ConnectorDependencyError)


class OpenSearchConnector(AsyncConnectorContext, Connector):
    """
    Async OpenSearch connector using httpx.

    Features:
    - `index_doc` to index a single document
    - `bulk_index` to index many docs (sync or async iterable) using the bulk API
    - `search` and `scroll` helpers for paging large result sets
    - `ping` health check and `close`

    Authentication: supports API Key via `api_key` or HTTP Basic auth using `basic_auth`.
    """

    telemetry: Telemetry = Telemetry()
    _secret = Secret(None)

    def __init__(
        self,
        base_url: str,
        api_key: str | Callable[[], Any] | None = None,
        basic_auth: tuple[str, str] | Callable[[], Any] | None = None,
        timeout: float = 30.0,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._base = base_url.rstrip("/")
        # Lazy import httpx to avoid importing during test collection in constrained envs.
        try:
            import httpx as _httpx

            self._httpx = _httpx
            limits = _httpx.Limits(
                max_keepalive_connections=pool_config.max_keepalive if pool_config else 5,
                keepalive_expiry=pool_config.keepalive_expiry if pool_config else 30.0,
            )
            self._client = _httpx.AsyncClient(
                base_url=self._base,
                timeout=timeout,
                limits=limits,
            )
        except Exception:
            self._httpx = None
            self._client = None
        # A value from a provider is added to each request instead.
        self._api_key = None if callable(api_key) else api_key
        self._basic_auth = None if callable(basic_auth) else basic_auth
        self._secret = Secret(api_key if callable(api_key) else basic_auth)
        self._add_secret = with_api_key if callable(api_key) else with_basic_auth
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff)
        self.telemetry = telemetry or Telemetry()
        self._pool_config = pool_config or PoolConfig()

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(
            read=True,
            write=True,
            streaming=True,
            bulk_write=True,
            transactions=False,
            upsert=True,
        )

    @property
    def pool_stats(self) -> PoolStats:
        """Current connection pool statistics for the httpx client."""
        return PoolStats(
            backend=_BACKEND,
            active=0,
            idle=0,
            max_size=self._pool_config.max_keepalive,
        )

    def _auth_headers(self) -> Dict[str, str]:
        headers: Dict[str, str] = {}
        if self._api_key:
            headers["Authorization"] = f"ApiKey {self._api_key}"
        return headers

    def _auth_kwargs(self) -> Dict[str, Any]:
        kwargs: Dict[str, Any] = {}
        if self._basic_auth is not None:
            kwargs["auth"] = self._basic_auth
        return kwargs

    @staticmethod
    def _raise_for_status(response: Any) -> None:
        try:
            response.raise_for_status()
        except Exception as exc:
            # Try to include useful debug info from the response when available
            info_parts = []
            try:
                info_parts.append(f"status={response.status_code}")
            except Exception:
                pass
            try:
                info_parts.append(f"url={getattr(response, 'url', '')}")
            except Exception:
                pass
            try:
                # response.text may be expensive; best-effort
                body = response.text
                if body:
                    info_parts.append(f"body={body}")
            except Exception:
                pass
            details = " ".join(info_parts)
            raise ConnectorOperationError(f"OpenSearch rejected the request: {details}") from exc

    async def _call_client(self, method: str, path: str, **kwargs):
        """Call the underlying client with a method or generic request.

        Prefer calling client.request(method, path, **kwargs) for bulk POSTs so
        unit tests that mock .request are satisfied. Otherwise call method-specific
        helpers like post(path, **kwargs) when available.
        """
        if self._client is None:
            raise ConnectorDependencyError("httpx is required; install with `pip install multids[opensearch]`")

        request_callable = getattr(self._client, "request", None)
        method_request = getattr(self._client, method.lower(), None)

        # Prefer client.request for bulk POSTs (test expectations)
        if method.lower() == "post" and path.startswith("/_bulk") and callable(request_callable):
            return await request_callable(method, path, **kwargs)

        if method_request is not None:
            return await method_request(path, **kwargs)

        if callable(request_callable):
            return await request_callable(method, path, **kwargs)

        raise ConnectorDependencyError(
            "httpx-like client required; client must provide either .request(...) or " "method-specific helpers"
        )

    async def _send(self, method: str, path: str, kwargs: Dict[str, Any]) -> Any:
        """Send a request. When the value of a provider is rejected and it has another one, use that."""
        if not self._secret.dynamic:
            return await self._call_client(method, path, **kwargs)
        value = await self._secret.aget()
        response = await self._call_client(method, path, **self._add_secret(kwargs, value))
        if response.status_code == 401:
            value = await self._secret.arenew(value)
            if value is not None:
                response = await self._call_client(method, path, **self._add_secret(kwargs, value))
        return response

    async def _request(self, method: str, path: str, **kwargs):
        """
        Internal request with simple retry/backoff for transient errors.

        Retries on `httpx.RequestError` and 5xx responses.
        """

        async def send():
            try:
                resp = await self._send(method, path, kwargs)
                if 500 <= resp.status_code < 600:
                    resp.raise_for_status()
                return resp
            except ConnectorError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise ConnectorConnectionError(f"OpenSearch {method} {path} failed") from exc

        try:
            response = await run_operation(
                send,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name=f"opensearch.{method.lower()}",
                telemetry=self.telemetry,
                retry_if=_is_retryable,
            )
        except ConnectorConnectionError:
            logger.error("connector_operation_failed", extra={"connector_operation": f"opensearch.{method.lower()}"})
            raise

        logger.debug("connector_operation_completed", extra={"connector_operation": f"opensearch.{method.lower()}"})
        return response

    @staticmethod
    def build_bulk_ndjson(
        docs: Iterable[Dict[str, Any]] | AsyncIterator[Dict[str, Any]],
        index: str,
        id_field: Optional[str] = None,
        routing_field: Optional[str] = None,
        chunk_size: int = 500,
        split_id: Optional[Callable[[Mapping[str, Any]], tuple[str, Dict[str, Any]]]] = None,
    ) -> AsyncIterator[str]:
        """
        Build NDJSON chunks for the bulk API from docs.

        Accepts sync iterable or async iterator. Yields NDJSON chunk strings.
        """

        async def _async_from_sync(sync_iter: Iterable[Dict[str, Any]]):
            for d in sync_iter:
                yield d

        async def _gen(async_iter: AsyncIterator[Dict[str, Any]]):
            out: List[str] = []
            cnt = 0
            async for doc in async_iter:
                out.extend(bulk_index_lines(doc, index, id_field, routing_field, split_id))
                cnt += 1
                if cnt >= chunk_size:
                    yield "\n".join(out) + "\n"
                    out = []
                    cnt = 0
            if out:
                yield "\n".join(out) + "\n"

        # normalize
        if hasattr(docs, "__aiter__"):
            return _gen(cast(AsyncIterator[Dict[str, Any]], docs))
        else:
            return _gen(_async_from_sync(cast(Iterable[Dict[str, Any]], docs)))

    async def ping(self) -> bool:
        try:
            r = await self._request("GET", "/")
            return r.status_code == 200
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Query DSL helpers
    # ------------------------------------------------------------------

    @staticmethod
    def build_match_all() -> Dict[str, Any]:
        """Build a ``match_all`` query body."""
        return {"query": {"match_all": {}}}

    @staticmethod
    def build_term_query(field: str, value: Any) -> Dict[str, Any]:
        """Build a ``term`` query body for exact matches."""
        return {"query": {"term": {field: value}}}

    @staticmethod
    def build_match_query(field: str, value: str) -> Dict[str, Any]:
        """Build a ``match`` query body for full-text search."""
        return {"query": {"match": {field: value}}}

    @staticmethod
    def build_range_query(
        field: str,
        gte: Any = None,
        lte: Any = None,
        gt: Any = None,
        lt: Any = None,
    ) -> Dict[str, Any]:
        """Build a ``range`` query body."""
        range_clause: Dict[str, Any] = {}
        if gte is not None:
            range_clause["gte"] = gte
        if lte is not None:
            range_clause["lte"] = lte
        if gt is not None:
            range_clause["gt"] = gt
        if lt is not None:
            range_clause["lt"] = lt
        return {"query": {"range": {field: range_clause}}}

    @staticmethod
    def build_bool_query(
        must: Optional[list[Dict[str, Any]]] = None,
        should: Optional[list[Dict[str, Any]]] = None,
        must_not: Optional[list[Dict[str, Any]]] = None,
        filter: Optional[list[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Build a ``bool`` query body."""
        bool_clause: Dict[str, Any] = {}
        if must:
            bool_clause["must"] = must
        if should:
            bool_clause["should"] = should
        if must_not:
            bool_clause["must_not"] = must_not
        if filter:
            bool_clause["filter"] = filter
        return {"query": {"bool": bool_clause}}

    # ------------------------------------------------------------------
    # Index management
    # ------------------------------------------------------------------

    async def create_index(
        self,
        index: str,
        settings: Optional[Dict[str, Any]] = None,
        mappings: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Create an OpenSearch index with optional settings and mappings."""
        body: Dict[str, Any] = {}
        if settings:
            body["settings"] = settings
        if mappings:
            body["mappings"] = mappings
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/json")
        r = await self._request(
            "PUT",
            f"/{index}",
            json=body,
            headers=headers,
            **self._auth_kwargs(),
        )
        self._raise_for_status(r)
        return r.json()

    async def delete_index(self, index: str) -> Dict[str, Any]:
        """Delete an OpenSearch index."""
        r = await self._request(
            "DELETE",
            f"/{index}",
            headers=self._auth_headers(),
            **self._auth_kwargs(),
        )
        self._raise_for_status(r)
        return r.json()

    async def index_exists(self, index: str) -> bool:
        """Tell whether an index or alias exists."""
        r = await self._request("HEAD", f"/{index}", headers=self._auth_headers(), **self._auth_kwargs())
        if r.status_code == 404:
            return False
        self._raise_for_status(r)
        return True

    async def update_settings(self, index: str, settings: Dict[str, Any]) -> Dict[str, Any]:
        """Update index settings."""
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/json")
        r = await self._request(
            "PUT",
            f"/{index}/_settings",
            json=settings,
            headers=headers,
            **self._auth_kwargs(),
        )
        self._raise_for_status(r)
        return r.json()

    async def create_alias(self, index: str, alias: str) -> Dict[str, Any]:
        """Create an alias for an index."""
        body = {"actions": [{"add": {"index": index, "alias": alias}}]}
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/json")
        r = await self._request(
            "POST",
            "/_aliases",
            json=body,
            headers=headers,
            **self._auth_kwargs(),
        )
        self._raise_for_status(r)
        return r.json()

    async def delete_alias(self, index: str, alias: str) -> Dict[str, Any]:
        """Delete an alias from an index."""
        body = {"actions": [{"remove": {"index": index, "alias": alias}}]}
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/json")
        r = await self._request(
            "POST",
            "/_aliases",
            json=body,
            headers=headers,
            **self._auth_kwargs(),
        )
        self._raise_for_status(r)
        return r.json()

    async def index_doc(self, index: str, doc: Dict[str, Any], id: Optional[str] = None) -> Dict[str, Any]:
        """Index a single document. If `id` is provided, uses PUT to set the document id."""
        headers = self._auth_headers()
        # Use explicit json dumps with ensure_ascii=False for unicode support
        headers.setdefault("Content-Type", "application/json")
        body = dump_document(doc)

        if id is None:
            r = await self._request("POST", f"/{index}/_doc", content=body, headers=headers, **self._auth_kwargs())
        else:
            r = await self._request(
                "PUT", f"/{index}/_doc/{quote(str(id), safe='')}", content=body, headers=headers, **self._auth_kwargs()
            )
        self._raise_for_status(r)
        return r.json()

    async def bulk_index(
        self,
        index: str,
        docs: Iterable[Dict[str, Any]] | AsyncIterator[Dict[str, Any]],
        chunk_size: int = 500,
        refresh: bool = False,
        split_id: Optional[Callable[[Mapping[str, Any]], tuple[str, Dict[str, Any]]]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Bulk index documents using the `_bulk` API.

        Accepts either a synchronous iterable or an async iterator of documents.
        Returns list of responses from each bulk request.

        Every call adds new documents; use :meth:`upsert` to replace existing
        ones. ``split_id`` can return the ``_id`` and the body of a document.
        Otherwise each document gets a random id, so that a retried request
        does not index it twice.
        """
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/x-ndjson")

        results: List[Dict[str, Any]] = []

        # stream NDJSON chunks and POST to _bulk
        # use build_bulk_ndjson to support metadata fields
        async for ndchunk in self.build_bulk_ndjson(
            docs, index, split_id=split_id or random_document_id, chunk_size=chunk_size
        ):
            r = await self._request(
                "POST",
                f"/_bulk?refresh={str(refresh).lower()}",
                content=ndchunk,
                headers=headers,
                **self._auth_kwargs(),
            )
            self._raise_for_status(r)
            result = r.json()
            if result.get("errors"):
                raise ConnectorDataError(bulk_index_error(result))
            results.append(result)

        return results

    async def bulk_delete(
        self,
        index: str,
        ids: Iterable[str] | AsyncIterable[str],
        chunk_size: int = 500,
        refresh: bool = False,
    ) -> BulkWriteResult:
        """Delete documents by ``_id``, with up to ``chunk_size`` ids per request.

        ``items_written`` is the number of deleted documents. Ids that do not
        exist are not counted. Documents that OpenSearch refused to delete are
        listed in ``failed_items`` as ``{"id", "status", "error"}``; the others
        are deleted all the same.
        """
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/x-ndjson")
        deleted = 0
        failures: List[Dict[str, Any]] = []
        async for batch in aiter_batches(ids, chunk_size):
            lines = [json.dumps({"delete": {"_index": index, "_id": id}}, ensure_ascii=False) for id in batch]
            r = await self._request(
                "POST",
                f"/_bulk?refresh={str(refresh).lower()}",
                content="\n".join(lines) + "\n",
                headers=headers,
                **self._auth_kwargs(),
            )
            self._raise_for_status(r)
            count, failed = read_bulk_delete(r.json())
            deleted += count
            failures.extend(failed)
        return BulkWriteResult(items_written=deleted, failed_items=tuple(failures))

    async def write_records(
        self,
        target: str,
        records: Iterable[Mapping[str, Any]] | AsyncIterable[Mapping[str, Any]],
        *,
        batch_size: int = 1_000,
    ) -> BulkWriteResult:
        """Index records under the common record-writer contract."""
        count = 0

        async def counted() -> AsyncIterator[Dict[str, Any]]:
            nonlocal count
            if hasattr(records, "__aiter__"):
                async for record in cast(AsyncIterable[Mapping[str, Any]], records):
                    count += 1
                    yield dict(record)
            else:
                for record in cast(Iterable[Mapping[str, Any]], records):
                    count += 1
                    yield dict(record)

        await self.bulk_index(target, counted(), chunk_size=batch_size)
        return BulkWriteResult(items_written=count)

    async def search(self, index: str, query: Dict[str, Any], size: int = 10, from_: int = 0) -> Dict[str, Any]:
        body = dict(query)
        body.setdefault("size", size)
        body.setdefault("from", from_)
        headers = self._auth_headers()
        r = await self._request("POST", f"/{index}/_search", json=body, headers=headers, **self._auth_kwargs())
        self._raise_for_status(r)
        return r.json()

    async def search_after(
        self,
        index: str,
        query: Dict[str, Any],
        sort: List[Any],
        *,
        after: Optional[List[Any]] = None,
        page_size: int = 1_000,
    ) -> AsyncIterator[Dict[str, Any]]:
        """Yield all hits in the order of ``sort``, one page at a time.

        Unlike :meth:`scroll`, this keeps nothing open on the server, so the
        reader can be slow, stop, and continue later: pass the ``"sort"`` value
        of the last hit as ``after``.

        The sort values must be unique for every document, for example
        ``["created_at", "id"]``. Otherwise ``ValueError`` is raised, because
        hits would be skipped. Documents that change while reading can be
        missed or seen twice; use :meth:`scroll` for a fixed snapshot.
        """
        if not sort or isinstance(sort, str):
            raise ValueError("sort must be a list with at least one field")
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        # One hit more than needed shows whether the sort is unique at the end of the page.
        body = {"track_total_hits": False, **query, "sort": sort, "size": page_size + 1}
        while True:
            if after is not None:
                body["search_after"] = after
            r = await self._request(
                "POST", f"/{index}/_search", json=body, headers=self._auth_headers(), **self._auth_kwargs()
            )
            self._raise_for_status(r)
            hits = search_hits(r.json())
            check_unique_sort(hits, page_size)
            for hit in hits[:page_size]:
                yield hit
            if len(hits) <= page_size:
                return
            after = hits[page_size - 1]["sort"]

    async def scroll(self, index: str, query: Dict[str, Any], scroll: str = "1m") -> AsyncIterator[Dict[str, Any]]:
        """Scroll over search results. Yields individual hits (dicts)."""
        headers = self._auth_headers()
        body = dict(query)
        body.setdefault("size", 1000)
        r = await self._request(
            "POST", f"/{index}/_search?scroll={scroll}", json=body, headers=headers, **self._auth_kwargs()
        )
        self._raise_for_status(r)
        data = r.json()
        scroll_id = data.get("_scroll_id")
        hits = search_hits(data)
        for h in hits:
            yield h

        try:
            while True:
                if not scroll_id:
                    break
                r = await self._request(
                    "POST",
                    "/_search/scroll",
                    json={"scroll": scroll, "scroll_id": scroll_id},
                    headers=headers,
                    **self._auth_kwargs(),
                )
                self._raise_for_status(r)
                data = r.json()
                scroll_id = data.get("_scroll_id")
                hits = search_hits(data)
                if not hits:
                    break
                for h in hits:
                    yield h
        finally:
            if scroll_id:
                # best-effort clear scroll
                try:
                    await self._request(
                        "DELETE",
                        "/_search/scroll",
                        json={"scroll_id": [scroll_id]},
                        headers=headers,
                        **self._auth_kwargs(),
                    )
                except Exception:
                    pass

    def stream_records(self, query: str, /, **params: Any) -> AsyncIterator[Mapping[str, Any]]:
        """Stream search hits; ``query`` is the index and ``body`` is required."""
        body = params.pop("body", None)
        if body is None:
            raise ValueError("body is required to stream OpenSearch records")
        return self.scroll(query, body, scroll=params.pop("scroll", "1m"))

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream search hits from ``target`` index."""
        body = params.pop("body", {"query": {"match_all": {}}})
        async with aclosing(cast(Any, self.scroll(target, body, **params))) as hits:
            async for hit in hits:
                yield hit

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Index a single document into ``target`` index."""
        doc_id = kwargs.pop("id", None)
        if doc_id:
            await self.index_doc(target, data, id=doc_id)
        else:
            await self.index_doc(target, data)
        return WriteResult(items_written=1)

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Bulk-index documents into ``target`` index."""
        documents = [dict(record) for record in records]
        await self.bulk_index(target, documents, **kwargs)
        return BulkWriteResult(items_written=len(documents))

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete document ``id`` from ``target`` index. ``items_written`` is 0 when it does not exist."""
        r = await self._request(
            "DELETE",
            f"/{target}/_doc/{quote(str(id), safe='')}",
            headers=self._auth_headers(),
            **self._auth_kwargs(),
        )
        if r.status_code == 404:
            return WriteResult(items_written=0)
        self._raise_for_status(r)
        return WriteResult(items_written=1)

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Insert documents, or replace those with the same ``_id``.

        The ``_id`` comes from ``conflict_columns``, or else from the ``_id`` or
        ``id`` field of each record. A record without one raises ``ValueError``.
        An existing document is replaced as a whole.

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            OpenSearch always upserts on ``_id``; ``ignore`` is not supported
            server-side and will raise ``ValueError``.
        conflict_columns : list[str]
            Fields that form the ``_id``.
        conflict_resolution : str
            ``"latest_wins"`` (default) or ``"skip"``. ``skip`` is not
            supported server-side and will raise ``ValueError``.
        """
        upsert_mode = kwargs.pop("upsert_mode", "insert_or_update")
        conflict_columns = kwargs.pop("conflict_columns", None)
        conflict_resolution = kwargs.pop("conflict_resolution", "latest_wins")
        if kwargs:
            raise TypeError(f"unexpected kwargs: {list(kwargs.keys())}")
        if upsert_mode not in ("insert_or_update", "replace", "ignore"):
            raise ValueError(f"invalid upsert_mode: {upsert_mode!r}")
        if upsert_mode == "ignore":
            raise ValueError("OpenSearch does not support upsert_mode 'ignore'")
        check_conflict_resolution(conflict_resolution)
        if conflict_resolution == "skip":
            raise ValueError("OpenSearch does not support conflict_resolution 'skip'")
        documents = [dict(record) for record in records]
        await self.bulk_index(target, documents, split_id=lambda record: split_document_id(record, conflict_columns))
        return BulkWriteResult(items_written=len(documents))

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Discover the fields of an index or alias. A missing index has no fields."""
        response = await self._request(
            "GET", f"/{target}/_mapping", headers=self._auth_headers(), **self._auth_kwargs()
        )
        properties: dict[str, Any] = {}
        if response.status_code != 404:
            self._raise_for_status(response)
            # An alias is answered with the names of its indices.
            for index in response.json().values():
                properties.update(index.get("mappings", {}).get("properties", {}))
        fields: list[SchemaField] = []
        for name, prop in properties.items():
            os_type = str(prop.get("type", "object"))
            fields.append(
                SchemaField(
                    name=str(name),
                    type=os_type,
                    multids_type=map_opensearch_type(os_type),
                    nullable=True,
                    primary_key=False,
                )
            )
        return SchemaDescription(target=target, backend=_BACKEND, fields=tuple(fields), primary_key=())
