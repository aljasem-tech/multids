"""A password that changes while the connector is in use. See ``sql_backends`` for the configuration."""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from typing import Any, Callable

import pytest
from sql_backends import BACKENDS, VARIABLES, collect, connect, resolve

from multids.contracts import PoolConfig
from multids.errors import ConnectorError
from multids.secret_providers import AWSSecret, SecretProvider, VaultSecret

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]


class Current(SecretProvider):
    value = ""

    def load(self) -> str:
        return self.value


def login(name: str, address: str, user: str, password: str) -> str:
    if name == "mssql":
        return re.sub(r"(?i)PWD=[^;]*", f"PWD={password}", re.sub(r"(?i)UID=[^;]*", f"UID={user}", address))
    return re.sub(r"//[^@/]*@", f"//{user}:{password}@", address)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_rotated_password(backend: str):
    admin = connect(backend)
    name = backend.partition("-")[0]
    user, first, second = f"u{uuid.uuid4().hex[:10]}", f"First-1{uuid.uuid4().hex}", f"Second-2{uuid.uuid4().hex}"
    host = "@'%'" if name == "mysql" else ""
    create, change, drop = {
        "postgres": ("CREATE USER {u} PASSWORD '{p}'", "ALTER USER {u} PASSWORD '{p}'", "DROP USER {u}"),
        "mysql": ("CREATE USER {u} IDENTIFIED BY '{p}'", "ALTER USER {u} IDENTIFIED BY '{p}'", "DROP USER {u}"),
        "mssql": ("CREATE LOGIN {u} WITH PASSWORD='{p}'", "ALTER LOGIN {u} WITH PASSWORD='{p}'", "DROP LOGIN {u}"),
    }[name]

    async def run(statement: str, password: str = "") -> None:
        await resolve(admin.execute(statement.format(u=user + host, p=password)))

    address = os.environ[VARIABLES[name]]
    if backend == "mysql-sync":
        address = address.replace("+asyncmy", "+pymysql")
    if name == "mysql":
        address = re.sub(r"(//[^/]*/)[^?]*", r"\1", address)  # The new user has no access to the database.
    if name == "mssql":
        address = re.sub(r"(?i)DATABASE=[^;]*", "DATABASE=master", address)
    await run(create, first)
    provider = Current(ttl=3600)
    provider.value = login(name, address, user, first)
    connector: Any = type(admin)(provider, pool_config=PoolConfig(max_size=2, max_overflow=0))

    async def read() -> None:
        [row] = await collect(connector.fetch_rows("SELECT 1 AS one"))
        assert row["one"] == 1

    try:
        await read()
        await run(change, second)
        provider.value = login(name, address, user, second)
        # Old connections remain usable. New ones need the new password, long before the cache ends.
        await resolve(connector.close())
        await asyncio.gather(*[read() for _ in range(6)])
        assert provider.cached() == provider.value
    finally:
        await resolve(connector.close())
        await run(drop)
        await resolve(admin.close())


async def test_redis():
    if not os.environ.get("MULTIDS_REDIS_URL"):
        pytest.skip("MULTIDS_REDIS_URL is not set")
    from multids.connectors.redis import RedisConnector
    from multids.connectors.sync.redis import SyncRedisConnector

    url = os.environ["MULTIDS_REDIS_URL"]
    user = f"u{uuid.uuid4().hex}"
    admin = RedisConnector(url)
    server = admin._get_client()
    for cls in (RedisConnector, SyncRedisConnector):
        await server.acl_setuser(user, enabled=True, reset=True, passwords=["+first"], keys=["*"], commands=["+@all"])
        provider = Current(ttl=3600)
        provider.value = "first"
        connector: Any = cls(url.replace("//", f"//{user}@"), password=provider)
        try:
            await resolve(connector.set(user, "x"))
            await resolve(connector.close())
            await server.acl_setuser(user, enabled=True, passwords=["-first", "+second"])
            provider.value = "second"
            assert await resolve(connector.get(user)) == b"x"
        finally:
            await resolve(connector.close())
            await server.delete(user)
            await server.acl_deluser(user)
    await admin.close()


async def test_vault():
    if not os.environ.get("VAULT_ADDR"):
        pytest.skip("VAULT_ADDR is not set")
    import json
    from urllib.request import Request, urlopen

    path = f"it/{uuid.uuid4()}"

    def store(password: str) -> None:
        body = json.dumps({"data": {"user": "ü", "password": password}}).encode()
        headers = {"X-Vault-Token": os.environ["VAULT_TOKEN"]}
        urlopen(Request(f"{os.environ['VAULT_ADDR']}/v1/secret/data/{path}", body, headers, method="POST")).close()

    store("first")
    provider = VaultSecret(path, template="x://{user}:{password}@h")
    assert provider() == "x://%C3%BC:first@h"
    store("second")
    assert provider() == "x://%C3%BC:first@h"
    assert provider.renew(provider()) == "x://%C3%BC:second@h"


async def test_aws():
    if not os.environ.get("MULTIDS_SECRETS_MANAGER_TEST"):
        pytest.skip("MULTIDS_SECRETS_MANAGER_TEST is not set")
    import boto3

    name = f"multids-it-{uuid.uuid4()}"
    client = boto3.client("secretsmanager")
    client.create_secret(Name=name, SecretString='{"password": "first"}')
    try:
        provider = AWSSecret(name, field="password")

        async def until(read: Callable[[], Any], expected: str) -> None:
            """A change can take a few seconds until AWS returns it everywhere."""
            for _ in range(20):
                try:
                    if read() == expected:
                        return
                except ConnectorError:
                    pass
                await asyncio.sleep(1)
            assert read() == expected

        await until(provider, "first")
        client.put_secret_value(SecretId=name, SecretString='{"password": "second"}')
        await until(lambda: provider.renew("first"), "second")
        assert provider() == "second"
    finally:
        client.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
