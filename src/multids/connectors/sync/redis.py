"""Sync Redis connector for caching, lookups and publish/subscribe."""

from __future__ import annotations

import json
from functools import partial
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, TypeVar

from ...batches import iter_batches
from ...contracts import (
    BulkWriteResult,
    Capabilities,
    ObjectInfo,
    ObjectPage,
    ObjectRef,
    PoolConfig,
    RedisMessage,
    SchemaDescription,
    WriteResult,
)
from ...error_mapping import map_redis_error
from ...errors import ConnectorDependencyError, ConnectorError, ConnectorOperationError
from ...interfaces import SyncConnector, SyncConnectorContext
from ...reliability import RetryConfig, is_connection_failure, run_operation_sync
from ...schema import dump_json
from ...telemetry import Telemetry
from .._secret import Secret
from ..redis import _INSTALL_HINT, match_prefix, to_message, ttl_milliseconds, use_password

_BACKEND = "redis"

T = TypeVar("T")


class SyncRedisSubscription:
    """Messages of one or more channels, from :meth:`SyncRedisConnector.subscribe`.

    Iterate over it with ``for``. With ``with``, the subscription is
    active as soon as the block starts, so no later message is missed.
    """

    def __init__(self, connector: "SyncRedisConnector", channels: tuple[str, ...]):
        if not channels:
            raise ValueError("at least one channel is required")
        self._connector = connector
        self._channels = channels
        self._pubsub: Any = None

    def _read(self, ignore: bool) -> Any:
        try:
            return self._pubsub.get_message(ignore_subscribe_messages=ignore, timeout=1.0)
        except Exception as exc:
            # Messages sent in the meantime are lost, so the caller has to know.
            raise map_redis_error(exc, operation="redis.subscribe") from exc

    def __enter__(self) -> "SyncRedisSubscription":
        def subscribe() -> None:
            self.close()
            self._pubsub = self._connector._get_client().pubsub()
            self._pubsub.subscribe(*self._channels)
            confirmed = 0
            while confirmed < len(set(self._channels)):
                message = self._read(ignore=False)
                confirmed += message is not None and message["type"] == "subscribe"

        try:
            self._connector._call("subscribe", subscribe)
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def __iter__(self) -> Iterator[RedisMessage]:
        started_here = self._pubsub is None
        if started_here:
            self.__enter__()
        try:
            while self._pubsub is not None:
                message = self._read(ignore=True)
                if message is not None:
                    yield to_message(message)
        finally:
            if started_here:
                self.close()

    def close(self) -> None:
        """End the subscription."""
        pubsub, self._pubsub = self._pubsub, None
        if pubsub is not None:
            pubsub.close()


class SyncRedisConnector(SyncConnectorContext, SyncConnector):
    """Sync Redis connector.

    Keys are text and values are bytes. Use it next to a transfer: to cache
    lookups with :meth:`cached`, or to announce finished work with
    :meth:`publish`. It is not meant as the source or destination of a bulk
    transfer.
    """

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        password: str | Callable[[], Any] | None = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._url = url
        self._password = None if password is None else Secret(password)
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()
        self._pool_config = pool_config
        self._client: Any = None

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, streaming=True)

    def _get_client(self) -> Any:
        if self._client is None:
            try:
                from redis import BlockingConnectionPool, Redis
                from redis.backoff import NoBackoff
                from redis.retry import Retry
            except ImportError as exc:
                raise ConnectorDependencyError(_INSTALL_HINT) from exc
            timeout = self.retry_config.timeout
            # This library retries, so that a message is never published twice.
            options: dict[str, Any] = {
                "socket_timeout": timeout,
                "socket_connect_timeout": timeout,
                "retry": Retry(NoBackoff(), 0),
            }
            url = self._url
            if self._password is not None:
                url, options["credential_provider"] = use_password(url, self._password)
            if self._pool_config is None:
                self._client = Redis.from_url(url, **options)
            else:
                pool = BlockingConnectionPool.from_url(
                    url,
                    max_connections=self._pool_config.max_size,
                    timeout=self._pool_config.pool_timeout,
                    **options,
                )
                self._client = Redis.from_pool(pool)
        return self._client

    def _renew_password(self) -> bool:
        secret = self._password
        return secret is not None and secret.renew(secret.used) is not None

    def _call(self, name: str, operation: Callable[[], T], *, retry: bool = True) -> T:
        operation_name = f"{_BACKEND}.{name}"

        def run() -> T:
            try:
                try:
                    return operation()
                except Exception as exc:
                    # Redis did not run the command yet when it rejects the password.
                    if type(exc).__name__ != "AuthenticationError" or not self._renew_password():
                        raise
                    return operation()
            except ConnectorError:
                raise
            except Exception as exc:
                raise map_redis_error(exc, operation=operation_name) from exc

        return run_operation_sync(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name=operation_name,
            telemetry=self.telemetry,
            retry=retry,
            retry_if=is_connection_failure,
        )

    # ------------------------------------------------------------------
    # Keys and values
    # ------------------------------------------------------------------

    def _read_batch(self, keys: list[str]) -> list[Optional[bytes]]:
        return self._get_client().mget(keys)

    def _delete_batch(self, keys: list[str]) -> int:
        return self._get_client().delete(*keys)

    def get(self, key: str) -> Optional[bytes]:
        """Return the value of a key, or ``None`` when it does not exist."""
        return self._call("get", lambda: self._get_client().get(key))

    def set(self, key: str, value: bytes | str, ttl: float | None = None) -> None:
        """Store a value. It expires after ``ttl`` seconds, or never."""
        expiry = ttl_milliseconds(ttl)
        self._call("set", lambda: self._get_client().set(key, value, px=expiry))

    def get_json(self, key: str) -> Any:
        """Return the JSON value of a key, or ``None`` when it does not exist."""
        data = self.get(key)
        return None if data is None else json.loads(data)

    def set_json(self, key: str, value: Any, ttl: float | None = None) -> None:
        """Store a value as JSON. Decimals become text and dates ISO 8601 text."""
        self.set(key, dump_json(value), ttl)

    def get_many(self, keys: Iterable[str], batch_size: int = 1_000) -> dict[str, bytes]:
        """Return the values of all keys that exist."""
        found: dict[str, bytes] = {}
        for batch in iter_batches(keys, batch_size):
            values = self._call("get_many", partial(self._read_batch, batch))
            found.update({key: value for key, value in zip(batch, values) if value is not None})
        return found

    def set_many(self, values: Mapping[str, bytes | str], ttl: float | None = None, batch_size: int = 1_000) -> int:
        """Store many values with few requests, and return their number."""
        expiry = ttl_milliseconds(ttl)
        for batch in iter_batches(values, batch_size):

            def write(batch: list[str] = batch) -> None:
                with self._get_client().pipeline(transaction=False) as pipeline:
                    for key in batch:
                        pipeline.set(key, values[key], px=expiry)
                    pipeline.execute()

            self._call("set_many", write)
        return len(values)

    def delete_keys(self, keys: Iterable[str], batch_size: int = 1_000) -> int:
        """Delete keys and return how many of them existed."""
        deleted = 0
        for batch in iter_batches(keys, batch_size):
            deleted += self._call("delete", partial(self._delete_batch, batch))
        return deleted

    def list_keys(self, prefix: str = "", page_size: int = 1_000) -> Iterator[str]:
        """Yield all keys with this prefix. Redis can return a key twice when keys change in the meantime."""
        cursor: Optional[str] = None
        while True:
            page = self.list_object_page(ObjectRef(prefix), cursor=cursor, page_size=page_size)
            for item in page.items:
                yield item.key
            cursor = page.next_cursor
            if cursor is None:
                return

    def cached(self, key: str, load: Callable[[], Any], ttl: float | None = None) -> Any:
        """Return the JSON value of a key. When it is missing, call ``load``, store its result and return it.

        The result is always in its JSON form, so it does not depend on whether it came from the cache:
        a decimal, for example, is text both times. ``None`` is cached as well.
        """
        data = self.get(key)
        if data is None:
            data = dump_json(load()).encode("utf-8")
            self.set(key, data, ttl)
        return json.loads(data)

    # ------------------------------------------------------------------
    # Publish and subscribe
    # ------------------------------------------------------------------

    def publish(self, channel: str, message: bytes | str) -> int:
        """Send a message and return the number of subscribers that received it.

        Redis does not store messages: a subscriber that is not connected
        misses them. After a connection error, the message may or may not have
        been sent; it is not sent again automatically.
        """
        return self._call("publish", lambda: self._get_client().publish(channel, message), retry=False)

    def subscribe(self, *channels: str) -> SyncRedisSubscription:
        """Return the messages of the channels, for use with ``for``.

        A lost connection raises ``ConnectorConnectionError``, because messages
        may have been missed.
        """
        return SyncRedisSubscription(self, channels)

    # ------------------------------------------------------------------
    # Shared contracts
    # ------------------------------------------------------------------

    def read_object(self, ref: ObjectRef) -> bytes:
        data = self.get(ref.key)
        if data is None:
            raise ConnectorOperationError("the Redis key does not exist")
        return data

    def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        self.set(ref.key, data)
        return WriteResult(bytes_written=len(data))

    def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        """Return some keys. ``page_size`` is only a hint for Redis, and a page can be empty before the last one."""
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        position, keys = self._call(
            "scan",
            lambda: self._get_client().scan(int(cursor or 0), match=match_prefix(prefix.key), count=page_size),
        )
        items = tuple(ObjectInfo(key.decode("utf-8")) for key in keys)
        return ObjectPage(items=items, next_cursor=str(position) if int(position) else None)

    def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        return WriteResult(items_written=self.delete_keys([ref.key]))

    def read(self, target: str, /, **params: Any) -> Any:
        """Return the bytes of the key ``target``, or ``None``."""
        return self.get(target)

    def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Store bytes, text or a JSON value under the key ``target``. ``ttl`` is optional."""
        content = data if isinstance(data, bytes) else (data if isinstance(data, str) else dump_json(data)).encode()
        self.set(target, content, **kwargs)
        return WriteResult(bytes_written=len(content))

    def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Not supported: Redis is not a destination for records. Use :meth:`set_many` for many values."""
        raise NotImplementedError("SyncRedisConnector does not support bulk writes; use set_many")

    def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Not supported; see :meth:`bulk_write`."""
        raise NotImplementedError("SyncRedisConnector does not support upserts; use set_many")

    def delete(self, target: str, id: str = "", /, **kwargs: Any) -> WriteResult:
        """Delete the key ``target``, or ``target:id`` when ``id`` is given."""
        return WriteResult(items_written=self.delete_keys([f"{target}:{id}" if id else target]))

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Redis values have no schema; return an empty description."""
        return SchemaDescription(target=target, backend=_BACKEND, fields=())

    def ping(self) -> bool:
        try:
            return bool(self._get_client().ping())
        except Exception:
            return False

    def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            client.close()
