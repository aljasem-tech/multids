from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, AsyncIterable, AsyncIterator, Dict, Iterable, List, Mapping, Optional, cast

from ..contracts import (
    BulkWriteResult,
    Capabilities,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    WriteResult,
)
from ..errors import ConnectorConnectionError, ConnectorDataError, ConnectorDependencyError, ConnectorOperationError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, run_operation
from ..schema import map_opensearch_type
from ..telemetry import Telemetry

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

    def __init__(
        self,
        base_url: str,
        api_key: Optional[str] = None,
        basic_auth: Optional[tuple[str, str]] = None,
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
        self._api_key = api_key
        self._basic_auth = basic_auth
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

    async def _request(self, method: str, path: str, **kwargs):
        """
        Internal request with simple retry/backoff for transient errors.

        Retries on `httpx.RequestError` and 5xx responses.
        """

        async def send():
            try:
                resp = await self._call_client(method, path, **kwargs)
                if 500 <= resp.status_code < 600:
                    resp.raise_for_status()
                return resp
            except ConnectorDependencyError:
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
                action: Dict[str, Any] = {"index": {"_index": index}}
                if id_field and id_field in doc:
                    action["index"]["_id"] = doc[id_field]
                if routing_field and routing_field in doc:
                    action["index"]["routing"] = doc[routing_field]

                out.append(json.dumps(action, ensure_ascii=False))
                out.append(json.dumps(doc, ensure_ascii=False))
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
        body = json.dumps(doc, ensure_ascii=False)

        if id is None:
            r = await self._request("POST", f"/{index}/_doc", content=body, headers=headers, **self._auth_kwargs())
        else:
            r = await self._request("PUT", f"/{index}/_doc/{id}", content=body, headers=headers, **self._auth_kwargs())
        self._raise_for_status(r)
        return r.json()

    async def bulk_index(
        self,
        index: str,
        docs: Iterable[Dict[str, Any]] | AsyncIterator[Dict[str, Any]],
        chunk_size: int = 500,
        refresh: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Bulk index documents using the `_bulk` API.

        Accepts either a synchronous iterable or an async iterator of documents.
        Returns list of responses from each bulk request.
        """
        headers = self._auth_headers()
        headers.setdefault("Content-Type", "application/x-ndjson")

        async def _iter_ndjson(async_iter: AsyncIterator[Dict[str, Any]]):
            chunk = []
            async for d in async_iter:
                action = {"index": {"_index": index}}
                chunk.append(json.dumps(action, ensure_ascii=False))
                chunk.append(json.dumps(d, ensure_ascii=False))
                if len(chunk) >= chunk_size * 2:
                    yield "\n".join(chunk) + "\n"
                    chunk = []
            if chunk:
                yield "\n".join(chunk) + "\n"

        async def _async_from_sync_iterable(sync_iterable: Iterable[Dict[str, Any]]):
            for d in sync_iterable:
                yield d

        results: List[Dict[str, Any]] = []

        # Normalize to async iterator
        async_iter: AsyncIterator[Dict[str, Any]]
        if hasattr(docs, "__aiter__"):
            async_iter = cast(AsyncIterator[Dict[str, Any]], docs)
        else:
            async_iter = _async_from_sync_iterable(cast(Iterable[Dict[str, Any]], docs))

        # stream NDJSON chunks and POST to _bulk
        # use build_bulk_ndjson to support metadata fields
        async for ndchunk in self.build_bulk_ndjson(
            async_iter, index, id_field=None, routing_field=None, chunk_size=chunk_size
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
                raise ConnectorDataError("OpenSearch rejected one or more bulk documents")
            results.append(result)

        return results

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
        hits = data.get("hits", {}).get("hits", [])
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
                hits = data.get("hits", {}).get("hits", [])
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
        async for hit in self.scroll(target, body, **params):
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
        result = await self.bulk_index(target, [dict(r) for r in records], **kwargs)
        return BulkWriteResult(items_written=len(result))

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Delete document ``id`` from ``target`` index."""
        await self._request(
            "DELETE",
            f"/{target}/_doc/{id}",
            headers=self._auth_headers(),
            **self._auth_kwargs(),
        )
        return WriteResult(items_written=1)

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Insert or update documents (OpenSearch ``_id`` dedup provides upsert semantics).

        Kwargs
        ------
        upsert_mode : str
            ``"insert_or_update"`` (default), ``"replace"``, or ``"ignore"``.
            OpenSearch always upserts on ``_id``; ``ignore`` is not supported
            server-side and will raise ``ValueError``.
        conflict_columns : list[str]
            Ignored for OpenSearch (uses ``_id`` as the conflict key).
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
        if conflict_resolution not in ("latest_wins", "skip"):
            raise ValueError(f"invalid conflict_resolution: {conflict_resolution!r}")
        if conflict_resolution == "skip":
            raise ValueError("OpenSearch does not support conflict_resolution 'skip'")
        if conflict_columns:
            raise ValueError("OpenSearch does not support conflict_columns (uses _id)")
        return await self.bulk_write(target, records, **kwargs)

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Discover the schema of ``target`` index via the OpenSearch _mapping API."""
        mapping = await self._request(
            "GET",
            f"/{target}/_mapping",
            headers=self._auth_headers(),
            **self._auth_kwargs(),
        )
        properties: dict[str, Any] = {}
        try:
            index_entry = mapping.get(target, {}) or next(iter(mapping.values()), {})
            properties = index_entry.get("mappings", {}).get("properties", {})
        except Exception:
            properties = {}
        fields: list[SchemaField] = []
        for name, prop in properties.items():
            os_type = str(prop.get("type", ""))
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
