"""Connection pools: limits, reuse, broken connections and thread safety."""

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from unittest.mock import MagicMock

import pytest

from multids.config import connector_from_config_section
from multids.connectors.s3 import S3Connector
from multids.connectors.sql import SQLConnectorBase
from multids.connectors.sync._pool import SyncPool
from multids.connectors.sync.s3 import SyncS3Connector
from multids.connectors.sync.sql import SyncSQLConnectorBase
from multids.contracts import PoolConfig
from multids.errors import ConnectorConnectionError


class Connection:
    def __init__(self, fail_rollback=False):
        self.closed = False
        self.rollbacks = 0
        self.fail_rollback = fail_rollback

    def rollback(self):
        self.rollbacks += 1
        if self.fail_rollback:
            raise OSError("connection lost")

    def close(self):
        self.closed = True


def build(**options):
    opened: list[Connection] = []

    def connect():
        opened.append(Connection())
        return opened[-1]

    return SyncPool(connect, PoolConfig(**options), is_open=lambda conn: not conn.closed), opened


def test_the_last_used_connection_is_reused():
    pool, opened = build()
    first, second = pool.acquire(), pool.acquire()
    pool.release(first)
    pool.release(second)
    assert pool.acquire() is second
    assert len(opened) == 2
    stats = pool.stats("x")
    assert (stats.active, stats.idle, stats.max_size) == (1, 1, 10)


def test_a_full_pool_waits_and_then_reports_it():
    pool, _ = build(max_size=1, pool_timeout=0.05)
    connection = pool.acquire()
    with pytest.raises(ConnectorConnectionError, match="all 1 connections are in use"):
        pool.acquire()
    threading.Timer(0.02, pool.release, [connection]).start()
    assert SyncPool.acquire(pool) is connection


def test_a_failed_connect_does_not_use_up_the_pool():
    pool = SyncPool(MagicMock(side_effect=[OSError, OSError, "connection"]), PoolConfig(max_size=1, pool_timeout=0))
    for _ in range(2):
        with pytest.raises(OSError):
            pool.acquire()
    assert pool.acquire() == "connection"


def test_an_error_rolls_back_and_keeps_the_connection():
    pool, opened = build()
    with pytest.raises(ValueError):
        with pool.connection():
            raise ValueError
    assert opened[0].rollbacks == 1
    assert pool.acquire() is opened[0]


def test_a_broken_connection_also_replaces_the_idle_ones():
    pool, opened = build()
    broken, idle, busy = pool.acquire(), pool.acquire(), pool.acquire()
    pool.release(idle)
    pool.release(broken, broken=True)
    assert broken.closed and idle.closed and not busy.closed
    pool.release(busy)  # It was opened before the failure too.
    assert busy.closed
    assert pool.stats("x").active == pool.stats("x").idle == 0
    assert pool.acquire() is opened[3]


def test_a_failed_rollback_marks_the_connection_as_broken():
    connection = Connection(fail_rollback=True)
    pool = SyncPool(lambda: connection, PoolConfig())
    with pytest.raises(ValueError):
        with pool.connection():
            raise ValueError
    assert connection.closed
    assert pool.stats("x").idle == 0


def test_old_and_closed_connections_are_replaced():
    pool, opened = build(max_lifetime=0.02)
    pool.release(pool.acquire())
    time.sleep(0.05)
    second = pool.acquire()
    assert second is not opened[0] and opened[0].closed
    second.close()
    pool.release(second)
    assert pool.acquire() is opened[2]


def test_close_closes_idle_connections_now_and_busy_ones_later():
    pool, _ = build()
    idle, busy = pool.acquire(), pool.acquire()
    pool.release(idle)
    pool.close()
    assert idle.closed and not busy.closed
    pool.release(busy)
    assert busy.closed


def test_threads_never_share_a_connection():
    pool, opened = build(max_size=3)
    in_use: set[int] = set()
    lock = threading.Lock()

    def work(_):
        with pool.connection() as connection:
            with lock:
                assert id(connection) not in in_use
                in_use.add(id(connection))
            time.sleep(0.001)
            with lock:
                in_use.remove(id(connection))

    with ThreadPoolExecutor(12) as executor:
        list(executor.map(work, range(200)))
    assert len(opened) <= 3
    assert pool.stats("x").idle == len(opened)


@pytest.mark.parametrize(
    "options", [{"max_size": 0}, {"min_size": -1}, {"min_size": 5, "max_size": 4}], ids=["max", "min", "order"]
)
def test_invalid_sizes(options):
    with pytest.raises(ValueError):
        PoolConfig(**options)


# --- SQLAlchemy ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "cls,url", [(SQLConnectorBase, "sqlite+aiosqlite:///{}"), (SyncSQLConnectorBase, "sqlite:///{}")]
)
def test_sql_connectors_use_every_setting(cls, url, tmp_path):
    if cls is SQLConnectorBase:
        pytest.importorskip("aiosqlite")
    config = PoolConfig(max_size=2, max_overflow=1, pool_timeout=0.5, max_lifetime=60)
    connector = cls(url.format((tmp_path / "x.db").as_posix()), pool_config=config)
    pool: Any = connector._get_engine().pool
    assert (pool.size(), pool._max_overflow, pool._timeout, pool._recycle) == (2, 1, 0.5, 60)


def test_sql_pool_stats_count_the_connections_in_use(tmp_path):
    connector = SyncSQLConnectorBase(f"sqlite:///{(tmp_path / 'x.db').as_posix()}")
    with connector._get_engine().connect():
        assert (connector.pool_stats.active, connector.pool_stats.idle) == (1, 0)
    assert (connector.pool_stats.active, connector.pool_stats.idle) == (0, 1)
    connector.close()


# --- S3 -----------------------------------------------------------------------------------------------------------


class Session:
    """Counts the clients that are opened and closed."""

    def __init__(self, failures=0):
        self.opened = self.closed = 0
        self.failures = failures
        self.options: dict[str, Any] = {}

    def client(self, name, **options):
        self.options = options
        return self

    async def __aenter__(self):
        await asyncio.sleep(0.01)
        if self.failures:
            self.failures -= 1
            raise OSError("no connection")
        self.opened += 1
        return MagicMock(number=self.opened)

    async def __aexit__(self, *args):
        self.closed += 1


def s3(session, **options):
    connector = S3Connector(**options)
    connector._session = session
    return connector


async def use(connector):
    async with connector._client_cm() as client:
        return client


def test_s3_shares_one_client_until_close():
    session = Session()

    async def main():
        connector = s3(session)
        clients = await asyncio.gather(*[use(connector) for _ in range(10)])
        assert len(set(map(id, clients))) == session.opened == 1
        await connector.close()
        await connector.close()
        assert session.closed == 1
        assert await use(connector) is not clients[0]
        await connector.close()

    asyncio.run(main())


def test_s3_opens_a_client_for_each_event_loop():
    session = Session()
    connector = s3(session)
    first = asyncio.run(use(connector))
    assert asyncio.run(use(connector)) is not first
    assert len(connector._clients) == 1


def test_s3_tries_again_after_a_failure_and_survives_a_cancelled_caller():
    session = Session(failures=1)

    async def main():
        connector = s3(session)
        with pytest.raises(OSError):
            await use(connector)
        first, second = asyncio.ensure_future(use(connector)), asyncio.ensure_future(use(connector))
        await asyncio.sleep(0)
        first.cancel()
        assert (await second).number == 1
        await connector.close()

    asyncio.run(main())


def test_s3_pool_size():
    pytest.importorskip("botocore")
    session = Session()
    asyncio.run(use(s3(session, pool_config=PoolConfig(max_size=33))))
    assert session.options["config"].max_pool_connections == 33
    pytest.importorskip("boto3")
    connector = SyncS3Connector(pool_config=PoolConfig(max_size=33))
    assert connector._client.meta.config.max_pool_connections == 33


# --- Redis and configuration files --------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["redis", "sync.redis"])
def test_redis_pool(kind):
    pytest.importorskip("redis")
    connector = connector_from_config_section(
        kind, {"url": "redis://localhost:1/0", "pool_max_size": 7, "pool_timeout": 2}
    )
    pool = connector._get_client().connection_pool
    assert (pool.max_connections, pool.timeout) == (7, 2)


@pytest.mark.parametrize("kind", ["postgres", "sync.postgres", "s3", "sync.s3"])
def test_pool_settings_in_a_configuration(kind):
    if kind == "sync.s3":
        pytest.importorskip("boto3")
    settings: dict[str, Any] = {"pool_max_size": 7}
    if kind.endswith("postgres"):
        settings.update(dsn="postgresql://localhost/x", pool_min_size=2, pool_timeout=3)
    connector = connector_from_config_section(kind, settings)
    if kind == "sync.s3":
        assert connector._client.meta.config.max_pool_connections == 7
        return
    config = connector._pool._config if kind == "sync.postgres" else connector._pool_config
    assert config.max_size == 7
    if kind.endswith("postgres"):
        assert (config.min_size, config.pool_timeout) == (2, 3)


# --- A lost connection is not used for the next attempt -----------------------------------------------------------


class LostConnectionError(Exception):
    connection_invalidated = True


@pytest.mark.parametrize("attempts,expected", [(1, [{"id": 1}]), (9, ConnectorConnectionError)])
def test_reading_continues_on_another_connection(monkeypatch, attempts, expected):
    monkeypatch.setattr(
        "multids.connectors.sync.sql.map_sqlalchemy_error", lambda *a, **k: ConnectorConnectionError("x")
    )
    connector = SyncSQLConnectorBase("sqlite://", max_retries=2, backoff_factor=0)
    connections = [MagicMock() for _ in range(10)]
    for number, connection in enumerate(connections):
        execute = connection.execution_options.return_value.execute
        execute.side_effect = LostConnectionError if number < attempts else None
        execute.return_value.mappings.return_value = [{"id": 1}]
    connector._engine = MagicMock()
    connector._engine.connect.side_effect = connections
    if expected is ConnectorConnectionError:
        with pytest.raises(ConnectorConnectionError):
            list(connector.fetch_rows("SELECT 1"))
    else:
        assert list(connector.fetch_rows("SELECT 1")) == expected
    used = [connection for connection in connections if connection.execution_options.called]
    assert len(used) == connector._engine.connect.call_count >= 2
    assert all(connection.close.call_count == 1 for connection in used)
