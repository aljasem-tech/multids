from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from typing import Any, AsyncIterator, Dict, Iterable, Iterator, List, Mapping, Optional

from ..contracts import BulkWriteResult, Capabilities, SchemaDescription, WriteResult
from ..error_mapping import map_botocore_error
from ..errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorOperationError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, is_connection_failure, run_operation
from ..telemetry import Telemetry

_BACKEND = "athena"


def result_columns(result_set: Mapping[str, Any]) -> List[str]:
    """Return the column names of a page of ``get_query_results``."""
    return [column.get("Name") for column in result_set.get("ResultSetMetadata", {}).get("ColumnInfo", [])]


def result_records(result_set: Mapping[str, Any], columns: List[str], *, is_first: bool) -> Iterator[Dict[str, Any]]:
    """Yield the rows of a page. The first page of a ``SELECT`` starts with the column names, which are left out."""
    rows = [[cell.get("VarCharValue") for cell in row.get("Data", [])] for row in result_set.get("Rows", [])]
    if is_first and rows and columns and rows[0] == columns:
        del rows[0]
    for values in rows:
        yield dict(zip(columns, values)) if columns else {str(i): value for i, value in enumerate(values)}


class AthenaError(ConnectorOperationError):
    """Deprecated: raised by older Athena code paths.

    New code raises the specific :mod:`multids.errors` types instead. This alias
    is retained for backward compatibility and is a subclass of
    :class:`~multids.errors.ConnectorOperationError`.
    """


class AthenaConnector(AsyncConnectorContext, Connector):
    """
    Async helper for running Athena queries and streaming results.

    Experimental: tested with a fake client only, not against AWS.

    Minimal, pragmatic implementation that uses `aioboto3` when available.
    Features:
    - start_query: start an Athena query and return execution id
    - wait_query: poll for completion with timeout
    - get_results: paginate `get_query_results` and yield rows as dicts
    - query_stream: convenience to run a SQL and stream results

    Notes:
    - Reuse the connector instance to reuse the underlying boto3 session/client.
    - Always call `close()` when done (or use it as an async context manager).
    """

    telemetry: Telemetry = Telemetry()

    def __init__(
        self,
        region_name: Optional[str] = None,
        workgroup: Optional[str] = None,
        poll_interval: float = 1.0,
        max_wait: float = 300.0,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 60.0,
        telemetry: Telemetry | None = None,
        database: Optional[str] = None,
        output_location: Optional[str] = None,
    ):
        self.region_name = region_name
        self.workgroup = workgroup
        self.database = database
        self.output_location = output_location
        self.poll_interval = poll_interval
        self.max_wait = max_wait
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()
        self._session: Optional[Any] = None
        self._client: Optional[Any] = None
        self._exit_stack: Optional[Any] = None

        try:
            import aioboto3

            self._aioboto3 = aioboto3
        except Exception as e:
            self._aioboto3 = None
            raise ConnectorDependencyError(
                "aioboto3 is required for AthenaConnector; install it with `pip install multids[athena]`"
            ) from e

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(
            read=True,
            write=False,
            streaming=True,
            bulk_write=False,
            transactions=False,
            upsert=False,
        )

    async def _get_client(self):
        """Get or create the cached aioboto3 client."""
        if self._client is not None:
            return self._client

        if self._aioboto3 is None:
            raise ConnectorDependencyError(
                "aioboto3 is required for AthenaConnector; install it with `pip install multids[athena]`"
            )

        self._session = self._aioboto3.Session()
        self._exit_stack = AsyncExitStack()  # type: ignore
        # Enter the client context and keep it open until close() is called
        client_cm = self._session.client("athena", region_name=self.region_name)
        self._client = await self._exit_stack.enter_async_context(client_cm)
        return self._client

    async def close(self) -> None:
        """Close the underlying client and session."""
        if self._exit_stack:
            await self._exit_stack.aclose()
            self._exit_stack = None
            self._client = None
            self._session = None

    async def ping(self) -> bool:
        """Check connectivity by listing workgroups (lightweight)."""
        try:
            client = await self._get_client()
            await client.list_work_groups(MaxResults=1)
            return True
        except Exception:
            return False

    async def start_query(
        self,
        sql: str,
        database: Optional[str] = None,
        output_location: Optional[str] = None,
        encryption_configuration: Optional[Dict] = None,
    ) -> str:
        """Start an Athena query execution and return the execution id.

        ``database`` and ``output_location`` replace those of the connector. A
        query needs an output location, unless its workgroup has one.
        """
        database = database or self.database
        output_location = output_location or self.output_location
        client = await self._get_client()
        params: Dict[str, Any] = {"QueryString": sql}
        if database:
            params["QueryExecutionContext"] = {"Database": database}
        cfg = {}
        if output_location:
            cfg["OutputLocation"] = output_location
        if encryption_configuration:
            cfg["EncryptionConfiguration"] = encryption_configuration
        if cfg:
            params["ResultConfiguration"] = cfg
        if self.workgroup:
            params["WorkGroup"] = self.workgroup

        async def run() -> Dict[str, Any]:
            try:
                return await client.start_query_execution(**params)
            except ConnectorDependencyError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise map_botocore_error(exc, backend=_BACKEND, operation="athena.start_query") from exc

        resp = await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name="athena.start_query",
            telemetry=self.telemetry,
            retry_if=is_connection_failure,
        )
        return resp["QueryExecutionId"]

    async def wait_query(self, query_execution_id: str, timeout: Optional[float] = None) -> Dict[str, Any]:
        """Poll Athena until the query reaches a terminal state."""
        timeout = timeout if timeout is not None else self.max_wait
        client = await self._get_client()
        elapsed = 0.0
        while True:

            async def run() -> Dict[str, Any]:
                try:
                    return await client.get_query_execution(QueryExecutionId=query_execution_id)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_botocore_error(exc, backend=_BACKEND, operation="athena.get_query_execution") from exc

            resp = await run_operation(
                run,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="athena.get_query_execution",
                telemetry=self.telemetry,
                resource=query_execution_id,
                retry_if=is_connection_failure,
            )
            state = resp.get("QueryExecution", {}).get("Status", {}).get("State")
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                return resp
            if elapsed >= timeout:
                # attempt to stop the query
                try:
                    await client.stop_query_execution(QueryExecutionId=query_execution_id)
                except Exception:
                    pass
                raise ConnectorConnectionError(f"Query {query_execution_id} timed out after {timeout}s")
            await asyncio.sleep(self.poll_interval)
            elapsed += self.poll_interval

    async def get_results(self, query_execution_id: str) -> AsyncIterator[Dict[str, Any]]:
        """Yield rows from `get_query_results` as dictionaries keyed by column name."""
        client = await self._get_client()
        paginator_token = None
        columns: List[str] = []
        while True:

            async def run() -> Dict[str, Any]:
                try:
                    if paginator_token:
                        return await client.get_query_results(
                            QueryExecutionId=query_execution_id, NextToken=paginator_token
                        )
                    return await client.get_query_results(QueryExecutionId=query_execution_id)
                except ConnectorDependencyError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise map_botocore_error(exc, backend=_BACKEND, operation="athena.get_query_results") from exc

            resp = await run_operation(
                run,
                config=self.retry_config,
                backend=_BACKEND,
                operation_name="athena.get_query_results",
                telemetry=self.telemetry,
                resource=query_execution_id,
                retry_if=is_connection_failure,
            )

            result_set = resp.get("ResultSet", {})
            columns = columns or result_columns(result_set)
            for record in result_records(result_set, columns, is_first=paginator_token is None):
                yield record

            paginator_token = resp.get("NextToken")
            if not paginator_token:
                break

    async def query_stream(self, sql: str, database: Optional[str] = None) -> AsyncIterator[Dict[str, Any]]:
        """Convenience: run SQL and stream results."""
        qid = await self.start_query(sql, database=database)
        exec_resp = await self.wait_query(qid)
        state = exec_resp.get("QueryExecution", {}).get("Status", {}).get("State")
        if state != "SUCCEEDED":
            reason = exec_resp.get("QueryExecution", {}).get("Status", {}).get("StateChangeReason")
            raise ConnectorOperationError(f"Athena query {qid} did not succeed: {reason or state}")
        async for row in self._aiter_results(qid):
            yield row

    async def _aiter_results(self, qid: str) -> AsyncIterator[Dict[str, Any]]:
        async for r in self.get_results(qid):
            yield r

    stream_records = query_stream

    async def fetch_all(self, sql: str, database: Optional[str] = None) -> List[Dict[str, Any]]:
        rows = []
        async for r in self.query_stream(sql, database=database):
            rows.append(r)
        return rows

    async def to_pandas(self, sql: str, database: Optional[str] = None):
        try:
            import pandas as pd  # type: ignore
        except Exception as e:  # pragma: no cover - optional
            raise ConnectorDependencyError("pandas is required for to_pandas()") from e

        rows = await self.fetch_all(sql, database=database)
        return pd.DataFrame(rows)

    async def read(self, target: str, /, **params: Any) -> Any:
        """Stream query results as record mappings."""
        async for row in self.query_stream(target, **params):
            yield row

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Athena is read-only; write is not supported."""
        raise NotImplementedError("AthenaConnector does not support writes")

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Athena is read-only; bulk_write is not supported."""
        raise NotImplementedError("AthenaConnector does not support bulk writes")

    async def delete(self, target: str, id: str, /, **kwargs: Any) -> WriteResult:
        """Athena is read-only; delete is not supported."""
        raise NotImplementedError("AthenaConnector does not support deletes")

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Athena is read-only; upsert is not supported."""
        raise NotImplementedError("AthenaConnector does not support upserts")

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Athena schema is query-dependent; return an empty schema description."""
        return SchemaDescription(target=target, backend="athena", fields=())
