"""Read passwords and connection strings from environment variables, files, AWS Secrets Manager or HashiCorp Vault.

A provider takes the place of a connection string or password of a connector::

    dsn = AWSSecret("prod/db", template="postgresql://{username}:{password}@{host}:{port}/{dbname}")
    postgres = PostgreSQLConnector(dsn)

The connector asks the provider whenever it opens a connection, so a rotated password is used without creating the
connector again. Values are cached for ``ttl`` seconds. When a connection fails, the connector reads the value again,
and tries once more if it has changed.

Any function without arguments that returns the value works as a provider too, but nothing caches its values.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Optional
from urllib.parse import quote

from .error_mapping import map_botocore_error
from .errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorOperationError

__all__ = ["AWSSecret", "EnvironmentSecret", "FileSecret", "SecretProvider", "VaultSecret"]

_FIELD = re.compile(r"\{(\w+)\}")


def _escape_odbc(value: str) -> str:
    return "{" + value.replace("}", "}}") + "}" if re.search(r"[;{}=]|^\s|\s$", value) else value


class SecretProvider:
    """Base class. A subclass implements :meth:`load`, which returns text or a mapping of fields.

    Parameters
    ----------
    field:
        Return this field of a secret with several fields.
    template:
        Build the value from fields, for example ``"postgresql://{username}:{password}@db/app"``. A secret that is
        plain text has the field ``value``. Fields are escaped for a URL when the template contains ``://``, and
        for an ODBC connection string otherwise.
    ttl:
        Seconds until the value is read again.
    """

    def __init__(self, *, field: Optional[str] = None, template: Optional[str] = None, ttl: float = 300.0):
        if field is not None and template is not None:
            raise ValueError("use either field or template")
        if ttl < 0:
            raise ValueError("ttl must not be negative")
        self._field = field
        self._template = template
        self._ttl = ttl
        self._lock = threading.Lock()
        self._cache: Optional[tuple[str, float]] = None

    def load(self) -> str | Mapping[str, Any]:
        """Read the secret from where it is stored."""
        raise NotImplementedError

    def cached(self) -> Optional[str]:
        """Return the value when it is known and not too old."""
        cache = self._cache
        return cache[0] if cache is not None and time.monotonic() < cache[1] else None

    def __call__(self) -> str:
        """Return the value, reading it when necessary."""
        with self._lock:
            value = self.cached()
            return self._read() if value is None else value

    def renew(self, used: str) -> str:
        """Return the value again after ``used`` did not work, without the cache."""
        with self._lock:
            value = self.cached()
            # Another thread may have read the new value already.
            return self._read() if value is None or value == used else value

    def _read(self) -> str:
        value = self._convert(self.load())
        self._cache = (value, time.monotonic() + self._ttl)
        return value

    def _convert(self, secret: str | Mapping[str, Any]) -> str:
        if self._field is None and self._template is None:
            if isinstance(secret, str):
                return secret
            raise ConnectorOperationError(f"{self!r} has several fields; set field or template")
        if isinstance(secret, str):
            try:
                fields = json.loads(secret)
            except ValueError:
                fields = None
            if not isinstance(fields, dict):
                fields = {"value": secret}
        else:
            fields = dict(secret)

        def get(name: str) -> str:
            if fields.get(name) is None:
                raise ConnectorOperationError(f"{self!r} has no field {name!r}")
            return str(fields[name])

        if self._template is None:
            return get(str(self._field))
        escape: Callable[[str], str] = (lambda text: quote(text, safe="")) if "://" in self._template else _escape_odbc
        return _FIELD.sub(lambda match: escape(get(match[1])), self._template)

    def _name(self) -> str:
        return ""

    def __repr__(self) -> str:
        # Never show the value.
        return f"{type(self).__name__}({self._name()!r})"


class EnvironmentSecret(SecretProvider):
    """The value of an environment variable."""

    def __init__(self, name: str, **options: Any):
        super().__init__(**{"ttl": 0.0, **options})
        self._variable = name

    def _name(self) -> str:
        return self._variable

    def load(self) -> str:
        try:
            return os.environ[self._variable]
        except KeyError:
            raise ConnectorOperationError(f"the environment variable {self._variable} is not set") from None


class FileSecret(SecretProvider):
    """The content of a file, such as a secret that Docker or Kubernetes mounts. A final line break is removed."""

    def __init__(self, path: str | Path, **options: Any):
        super().__init__(**{"ttl": 10.0, **options})
        self._path = Path(path)

    def _name(self) -> str:
        return str(self._path)

    def load(self) -> str:
        try:
            return self._path.read_text(encoding="utf-8").rstrip("\r\n")
        except (OSError, UnicodeDecodeError) as exc:
            raise ConnectorOperationError(f"{self!r} cannot be read") from exc


class AWSSecret(SecretProvider):
    """A secret in AWS Secrets Manager. Needs ``boto3``, from ``multids[s3]`` or ``multids[sync]``.

    ``client_options`` are passed to the client, for example ``region_name``.
    """

    def __init__(self, secret_id: str, *, client_options: Optional[Mapping[str, Any]] = None, **options: Any):
        super().__init__(**options)
        self._secret_id = secret_id
        self._client_options = dict(client_options or {})
        self._client: Any = None

    def _name(self) -> str:
        return self._secret_id

    def load(self) -> str:
        if self._client is None:
            try:
                import boto3
            except ImportError as exc:
                raise ConnectorDependencyError("boto3 is required; install it with `pip install multids[s3]`") from exc
            self._client = boto3.session.Session().client("secretsmanager", **self._client_options)
        try:
            response = self._client.get_secret_value(SecretId=self._secret_id)
        except Exception as exc:
            raise map_botocore_error(exc, backend="secretsmanager", operation="get_secret_value") from exc
        if "SecretString" in response:
            return response["SecretString"]
        try:
            return response["SecretBinary"].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ConnectorOperationError(f"{self!r} is not text") from exc


class VaultSecret(SecretProvider):
    """A secret in the key-value engine (version 2) of HashiCorp Vault or OpenBao.

    ``url`` and ``token`` default to the environment variables ``VAULT_ADDR`` and ``VAULT_TOKEN``. ``token`` can be
    a provider itself, such as ``FileSecret("/vault/secrets/token")`` for the token that Vault Agent renews.
    """

    def __init__(
        self,
        path: str,
        *,
        mount: str = "secret",
        url: Optional[str] = None,
        token: str | Callable[[], str] | None = None,
        namespace: Optional[str] = None,
        timeout: float = 10.0,
        **options: Any,
    ):
        super().__init__(**options)
        self._path = path.strip("/")
        self._mount = mount.strip("/")
        self._url = url
        self._token = token
        self._namespace = namespace
        self._timeout = timeout

    def _name(self) -> str:
        return f"{self._mount}/{self._path}"

    def load(self) -> Mapping[str, Any]:
        url = self._url or os.environ.get("VAULT_ADDR")
        token = self._token() if callable(self._token) else self._token or os.environ.get("VAULT_TOKEN")
        if not url or not token:
            raise ConnectorOperationError("set url and token, or the variables VAULT_ADDR and VAULT_TOKEN")
        if not url.startswith(("https://", "http://")):
            raise ValueError("url must start with https:// or http://")
        headers = {"X-Vault-Token": token, "X-Vault-Request": "true"}
        if self._namespace:
            headers["X-Vault-Namespace"] = self._namespace
        request = urllib.request.Request(
            f"{url.rstrip('/')}/v1/{quote(self._mount)}/data/{quote(self._path)}", headers=headers
        )
        try:
            with _OPENER.open(request, timeout=self._timeout) as response:
                data = json.load(response)["data"]["data"]
        except urllib.error.HTTPError as exc:
            exc.close()
            if exc.code == 429 or exc.code >= 500:
                raise ConnectorConnectionError(f"vault failed temporarily (status {exc.code})") from exc
            raise ConnectorOperationError(f"vault rejected the request for {self!r} (status {exc.code})") from exc
        except OSError as exc:
            raise ConnectorConnectionError("vault could not be reached") from exc
        except (ValueError, KeyError, TypeError) as exc:
            raise ConnectorOperationError(f"vault sent an unexpected answer for {self!r}") from exc
        if not isinstance(data, dict):
            raise ConnectorOperationError(f"{self!r} was deleted")
        return data


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect would send the token to another server."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)
