import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from typing import Any

import pytest

from multids.config import connector_from_config_section
from multids.connectors._secret import Secret
from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector
from multids.errors import ConnectorConnectionError, ConnectorOperationError
from multids.secret_providers import AWSSecret, EnvironmentSecret, FileSecret, SecretProvider, VaultSecret


class Memory(SecretProvider):
    def __init__(self, *values, **options):
        super().__init__(**options)
        self.values = list(values)
        self.reads = 0

    def load(self):
        self.reads += 1
        value = self.values[min(self.reads, len(self.values)) - 1]
        if isinstance(value, Exception):
            raise value
        return value


# --- Values --------------------------------------------------------------------------------------------------------

FIELDS = {"user": "a b", "password": "p@:/?#%}{;=ü", "port": 5432}


def test_fields_and_templates():
    url = Memory(FIELDS, template="postgresql://{user}:{password}@db:{port}/x")()
    assert url == "postgresql://a%20b:p%40%3A%2F%3F%23%25%7D%7B%3B%3D%C3%BC@db:5432/x"
    from sqlalchemy.engine import make_url

    assert (make_url(url).username, make_url(url).password) == ("a b", FIELDS["password"])
    odbc = Memory(FIELDS, template="Server=db,{port};UID={user};PWD={password}")()
    assert odbc == "Server=db,5432;UID=a b;PWD={p@:/?#%}}{;=ü}"
    assert Memory(json.dumps(FIELDS), field="port")() == "5432"
    assert Memory("plain", template="redis://:{value}@x")() == "redis://:plain@x"
    assert Memory("123", field="value")() == "123"


def test_wrong_fields_do_not_show_the_secret():
    for provider in (Memory(FIELDS), Memory(FIELDS, field="x"), Memory("p@ss", template="{x}")):
        with pytest.raises(ConnectorOperationError) as error:
            provider()
        assert "p@" not in str(error.value)
    with pytest.raises(ValueError):
        Memory("x", field="a", template="b")
    with pytest.raises(ValueError):
        Memory("x", ttl=-1)


def test_the_cache():
    provider = Memory("one", "two", "three")
    assert [provider(), provider(), provider.reads] == ["one", "one", 1]
    assert provider.renew("one") == "two"
    assert provider.renew("one") == "two"  # Somebody else has renewed it already.
    assert provider.reads == 2
    assert "two" not in repr(provider)
    uncached = Memory("one", "two", ttl=0)
    assert [uncached(), uncached()] == ["one", "two"]


def test_threads_read_a_value_once():
    provider = Memory("one")
    threads = [threading.Thread(target=provider) for _ in range(20)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert provider.reads == 1


def test_environment_and_file(monkeypatch, tmp_path):
    monkeypatch.setenv("MULTIDS_TEST_SECRET", "one")
    provider = EnvironmentSecret("MULTIDS_TEST_SECRET")
    assert provider() == "one"
    monkeypatch.setenv("MULTIDS_TEST_SECRET", "two")
    assert provider() == "two"
    monkeypatch.delenv("MULTIDS_TEST_SECRET")
    with pytest.raises(ConnectorOperationError, match="MULTIDS_TEST_SECRET is not set"):
        provider()

    path = tmp_path / "password"
    path.write_bytes(b" p \r\n")
    assert FileSecret(path)() == " p "
    with pytest.raises(ConnectorOperationError, match="cannot be read"):
        FileSecret(tmp_path / "missing")()


def test_aws():
    provider = AWSSecret("prod/db", field="password")
    provider._client = SimpleNamespace(get_secret_value=lambda **_: {"SecretString": '{"password": "x"}'})
    assert provider() == "x"
    provider = AWSSecret("prod/db")
    provider._client = SimpleNamespace(get_secret_value=lambda **_: {"SecretBinary": b"x"})
    assert provider() == "x"


# --- Vault ---------------------------------------------------------------------------------------------------------


@pytest.fixture
def vault():
    class Handler(BaseHTTPRequestHandler):
        answers: dict[str, tuple[int, Any]] = {}
        requests: list[Any] = []

        def do_GET(self):  # noqa: N802
            self.requests.append((self.path, dict(self.headers)))
            status, body = self.answers.get(self.path, (404, {"errors": []}))
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/v1/secret/data/db")
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield SimpleNamespace(
        url=f"http://127.0.0.1:{server.server_port}", answers=Handler.answers, requests=Handler.requests
    )
    server.shutdown()
    server.server_close()


def test_vault(vault, monkeypatch):
    vault.answers["/v1/kv/data/prod/my%20db"] = (200, {"data": {"data": {"password": "x"}, "metadata": {}}})
    provider = VaultSecret(
        "prod/my db", mount="kv", url=vault.url + "/", token=lambda: "t", namespace="team", field="password"
    )
    assert provider() == "x"
    headers = {name.lower(): value for name, value in vault.requests[0][1].items()}
    assert (headers["x-vault-token"], headers["x-vault-namespace"]) == ("t", "team")
    monkeypatch.setenv("VAULT_ADDR", vault.url)
    monkeypatch.setenv("VAULT_TOKEN", "t")
    assert VaultSecret("prod/my db", mount="kv", field="password")() == "x"


@pytest.mark.parametrize(
    "answer,error,message",
    [
        ((403, {}), ConnectorOperationError, "status 403"),
        ((302, {}), ConnectorOperationError, "status 302"),
        ((503, {}), ConnectorConnectionError, "status 503"),
        ((200, b"<html>"), ConnectorOperationError, "unexpected answer"),
        ((200, {"data": {"data": None}}), ConnectorOperationError, "was deleted"),
    ],
)
def test_vault_errors(vault, answer, error, message):
    vault.answers["/v1/secret/data/x"] = answer
    with pytest.raises(error, match=message):
        VaultSecret("x", url=vault.url, token="t")()
    assert len(vault.requests) == 1 or answer[0] != 302


def test_vault_is_not_reachable_or_not_configured(monkeypatch):
    monkeypatch.delenv("VAULT_ADDR", raising=False)
    with pytest.raises(ConnectorConnectionError):
        VaultSecret("x", url="http://127.0.0.1:1", token="t")()
    with pytest.raises(ConnectorOperationError, match="VAULT_ADDR"):
        VaultSecret("x", token="t")()
    with pytest.raises(ValueError, match="https"):
        VaultSecret("x", url="file:///etc", token="t")()


# --- Connections ---------------------------------------------------------------------------------------------------


class Server:
    """Accepts one password."""

    def __init__(self, password):
        self.password = password
        self.attempts: list[str] = []

    def connect(self, value):
        self.attempts.append(value)
        if value != self.password:
            raise PermissionError(value)
        return "connection"

    async def aconnect(self, value):
        return self.connect(value)


def both(secret, server):
    return [lambda: secret.connect(server.connect), lambda: asyncio.run(secret.aconnect(server.aconnect))]


@pytest.mark.parametrize("mode", [0, 1], ids=["sync", "async"])
def test_a_changed_value_is_used_after_a_failure(mode):
    server = Server("new")
    assert both(Secret(Memory("old", "new")), server)[mode]() == "connection"
    assert server.attempts == ["old", "new"]


@pytest.mark.parametrize("mode", [0, 1], ids=["sync", "async"])
@pytest.mark.parametrize("second", ["old", OSError("vault is down")])
def test_the_first_error_is_reported(mode, second):
    server = Server("new")
    with pytest.raises(PermissionError):
        both(Secret(Memory("old", second)), server)[mode]()
    assert server.attempts == ["old"]
    with pytest.raises(PermissionError):
        both(Secret("fixed"), server)[mode]()


def test_functions_as_providers():
    values = iter(["old", "new"])
    assert Secret(lambda: next(values)).connect(Server("new").connect) == "connection"

    async def provider():
        return "new"

    assert asyncio.run(Secret(provider).aconnect(Server("new").aconnect)) == "connection"
    with pytest.raises(TypeError, match="not async"):
        Secret(provider).get()


def answer(status):
    return SimpleNamespace(status_code=status, json=lambda: {}, raise_for_status=lambda: None, headers={})


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "options,expected",
    [
        ({"api_key": Memory}, lambda sent: sent["headers"]["Authorization"].removeprefix("ApiKey ")),
        ({"basic_auth": Memory}, lambda sent: ":".join(sent["auth"])),
    ],
)
def test_opensearch_sends_the_current_value(mode, options, expected):
    sent = []

    def request(path, **kwargs):
        sent.append(expected(kwargs))
        return answer(200 if sent[-1] == "u:new:x" else 401)

    async def arequest(path, **kwargs):
        return request(path, **kwargs)

    name = next(iter(options))
    arguments: dict[str, Any] = {name: Memory("u:old", "u:new:x")}
    cls: Any = SyncOpenSearchConnector if mode == "sync" else OpenSearchConnector
    connector = cls("http://x", **arguments)
    connector._client = SimpleNamespace(head=request if mode == "sync" else arequest)

    async def exists():
        return connector.index_exists("i") if mode == "sync" else await connector.index_exists("i")

    assert asyncio.run(exists()) is True
    assert asyncio.run(exists()) is True
    assert sent == ["u:old", "u:new:x", "u:new:x"]


# --- Configuration files -------------------------------------------------------------------------------------------


def test_a_provider_in_a_configuration(monkeypatch):
    monkeypatch.setenv("MULTIDS_TEST_SECRET", "x y")
    setting = {"secret": "environment", "name": "MULTIDS_TEST_SECRET", "template": "postgresql://u:{value}@h/d"}
    connector = connector_from_config_section("postgres", {"dsn": setting, "max_retries": 7})
    assert connector._secret.get() == "postgresql://u:x%20y@h/d"
    assert connector.retry_config.max_retries == 7
    connector = connector_from_config_section(
        "opensearch", {"base_url": "http://x", "basic_auth": {"secret": "vault", "path": "p", "field": "f"}}
    )
    assert connector._secret.dynamic


@pytest.mark.parametrize(
    "settings,message",
    [
        ({"dsn": {"secret": "other"}}, "unknown secret provider"),
        ({"dsn": {"secret": "vault"}}, "needs 'path'"),
        ({"dsn": {"secret": "file", "path": "x", "colour": 1}}, "invalid option"),
        ({"dsn": "x", "max_retries": {"secret": "file", "path": "x"}}, "does not accept"),
    ],
)
def test_wrong_provider_settings(settings, message):
    with pytest.raises(ValueError, match=message):
        connector_from_config_section("postgres", settings)
