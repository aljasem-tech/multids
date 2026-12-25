"""A small thread-safe connection pool for database drivers that do not have a suitable one."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from ...contracts import PoolConfig, PoolStats
from ...errors import ConnectorConnectionError


class SyncPool:
    """Opens connections when they are needed, up to ``max_size``, and reuses them.

    The connection used last is reused first. A program with one thread therefore keeps working with one connection.
    """

    def __init__(
        self,
        connect: Callable[[], Any],
        config: PoolConfig,
        *,
        is_open: Callable[[Any], bool] = lambda connection: True,
    ):
        self._connect = connect
        self._config = config
        self._is_open = is_open
        self._condition = threading.Condition()
        self._idle: list[Any] = []
        self._size = 0
        self._generation = 0
        #: When each connection was opened, and in which generation.
        self._opened: dict[int, tuple[float, int]] = {}

    def stats(self, backend: str) -> PoolStats:
        with self._condition:
            idle = len(self._idle)
            return PoolStats(backend=backend, active=self._size - idle, idle=idle, max_size=self._config.max_size)

    def _is_fresh(self, connection: Any) -> bool:
        opened, generation = self._opened[id(connection)]
        lifetime = self._config.max_lifetime
        in_time = lifetime is None or time.monotonic() - opened < lifetime
        return generation == self._generation and in_time and self._is_open(connection)

    def _forget(self, connection: Any) -> None:
        del self._opened[id(connection)]
        self._size -= 1
        self._condition.notify()

    @staticmethod
    def _close(connection: Any) -> None:
        try:
            connection.close()
        except Exception:  # It is lost already.
            pass

    def acquire(self) -> Any:
        """Return a connection for the caller only. It must be given back with :meth:`release`."""
        deadline = time.monotonic() + self._config.pool_timeout
        stale = []
        try:
            with self._condition:
                while True:
                    while self._idle:
                        connection = self._idle.pop()
                        if self._is_fresh(connection):
                            return connection
                        self._forget(connection)
                        stale.append(connection)
                    if self._size < self._config.max_size:
                        self._size += 1
                        generation = self._generation
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ConnectorConnectionError(
                            f"all {self._config.max_size} connections are in use; increase max_size, "
                            "or close iterators that are not read to the end"
                        )
                    self._condition.wait(remaining)
        finally:
            for connection in stale:
                self._close(connection)
        try:
            connection = self._connect()
        except BaseException:
            with self._condition:
                self._size -= 1
                self._condition.notify()
            raise
        with self._condition:
            self._opened[id(connection)] = (time.monotonic(), generation)
        return connection

    def release(self, connection: Any, *, broken: bool = False) -> None:
        """Give a connection back. When it is broken, the idle ones are replaced too."""
        with self._condition:
            keep = not broken and self._is_fresh(connection)
            if keep:
                self._idle.append(connection)
                self._condition.notify()
            else:
                self._forget(connection)
        if not keep:
            self._close(connection)
        if broken:
            self.expire()

    @contextmanager
    def connection(self) -> Iterator[Any]:
        """Lend a connection. After an error, its transaction is rolled back."""
        connection = self.acquire()
        broken = False
        try:
            yield connection
        except BaseException:
            try:
                connection.rollback()
            except Exception:
                broken = True
            raise
        finally:
            self.release(connection, broken=broken)

    def expire(self) -> None:
        """Close idle connections now, and the others when they are given back."""
        with self._condition:
            self._generation += 1
            idle, self._idle = self._idle, []
            for connection in idle:
                self._forget(connection)
        for connection in idle:
            self._close(connection)

    close = expire
