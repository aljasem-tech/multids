"""Transfers that are described in a file and run with ``multids run``.

The file holds the connectors, as for :func:`multids.config.load_config`, and the jobs. The options of a job are the
parameters of :func:`multids.transfer`, :func:`multids.sync_changes` and :func:`multids.sync_deletions`.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import shutil
import signal
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, AsyncIterator, Literal, Mapping, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from .config import _ASYNC_CONNECTOR_REGISTRY, _ENV_SUB, _read_file, _substitute_in_dict, connector_from_config_section
from .contracts import SchemaDescription
from .deletions import sync_deletions
from .errors import ConnectorConnectionError, ConnectorError, ConnectorOperationError
from .incremental import _is_query, sync_changes
from .workflows import transfer

__all__ = ["JobFile", "SyncChangesJob", "SyncDeletionsJob", "TransferJob", "check", "load_jobs", "run"]

_SQL = ("postgres", "mysql", "mssql")
_SOURCES = (*_SQL, "athena", "opensearch")
_DESTINATIONS = (*_SQL, "opensearch")

#: The exit code after SIGTERM, as shells report it.
STOPPED = 143

_DURATION = re.compile(r"(\d+)\s*([smhd])")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
_PASSWORD = re.compile(r"(://[^:/@\s]*:)\S+(?=@)|(\bPWD=)[^;\s]+", re.IGNORECASE)


class CreateTableOptions(BaseModel):
    """Options of :func:`multids.create_table` for a job."""

    model_config = ConfigDict(extra="forbid")

    primary_key: Optional[list[str]] = None
    column_types: Optional[dict[str, str]] = None


class _Job(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    destination: str
    source_target: str
    destination_target: str
    source_kwargs: Optional[dict[str, Any]] = None

    def options(self) -> dict[str, Any]:
        """Return the options that are set, without the connectors and the type."""
        return self.model_dump(exclude={"type", "source", "destination"}, exclude_unset=True)


class _CopyJob(_Job):
    destination_kwargs: Optional[dict[str, Any]] = None
    batch_size: int = Field(1_000, gt=0)
    concurrency: int = Field(1, gt=0)
    schema_mapping: Optional[dict[str, str]] = None
    auto_convert: bool = True
    field_types: Optional[dict[str, str]] = None
    create_table: Union[bool, CreateTableOptions] = False


class TransferJob(_CopyJob):
    """Copy all records with :func:`multids.transfer`.

    With ``checkpoint_path``, a job that was interrupted continues where it
    stopped. The file is removed when the job is complete, so the next run
    copies everything again.
    """

    type: Literal["transfer"]
    write_mode: Literal["insert", "upsert"] = "insert"
    validation_mode: Literal["strict", "permissive"] = "permissive"
    checkpoint_path: Optional[str] = None


class SyncChangesJob(_CopyJob):
    """Copy new and changed records with :func:`multids.sync_changes`."""

    type: Literal["sync_changes"]
    cursor_field: str
    state_path: str
    initial: Any = None
    #: A number, or a time such as ``30s``, ``10m``, ``2h`` or ``1d``.
    overlap: Union[int, float, timedelta, None] = None
    write_mode: Literal["insert", "upsert"] = "upsert"

    @field_validator("overlap", mode="before")
    @classmethod
    def _parse_overlap(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        match = _DURATION.fullmatch(value.strip())
        if match is None:
            raise ValueError("use a number, or a time such as 30s, 10m, 2h or 1d")
        return timedelta(**{_UNITS[match[2]]: int(match[1])})


class SyncDeletionsJob(_Job):
    """Remove deleted records with :func:`multids.sync_deletions`."""

    type: Literal["sync_deletions"]
    key_fields: Optional[list[str]] = None
    source_key_fields: Optional[list[str]] = None
    destination_filter: Union[str, dict[str, Any], None] = None
    max_share: float = Field(0.1, ge=0, le=1)
    batch_size: int = Field(500, gt=0)


Job = Union[TransferJob, SyncChangesJob, SyncDeletionsJob]
_JOB_TYPES: dict[str, type[Any]] = {
    "transfer": TransferJob,
    "sync_changes": SyncChangesJob,
    "sync_deletions": SyncDeletionsJob,
}


@dataclass(frozen=True)
class JobFile:
    """The checked content of a file with jobs."""

    #: The sections of the connectors, with the values of environment variables still missing.
    connectors: dict[str, dict[str, Any]]
    jobs: dict[str, Job]

    def connector_type(self, name: str) -> str:
        return self.connectors[name]["type"]

    def connect(self, name: str) -> Any:
        """Create a connector. It connects on first use."""
        section = _with_environment(self.connectors[name], f"connector {name!r}")
        try:
            return connector_from_config_section(section["type"], section.get("settings") or {})
        except ValidationError as exc:
            raise ValueError(f"connector {name!r}: {_problems(exc)}") from None

    def secrets(self) -> list[str]:
        """Return the values that must not be printed."""
        return [
            value
            for section in self.connectors.values()
            for name, value in _substitute_in_dict(section.get("settings") or {}).items()
            if isinstance(value, str) and re.search("password|key|token|credential|connection_string|dsn", name)
        ]


def _problems(exc: ValidationError) -> str:
    """Describe what is wrong without the values, which can hold a password."""
    return "; ".join(
        f"{'.'.join(str(part) for part in error['loc'])}: {error['msg'].removeprefix('Value error, ')}"
        for error in exc.errors(include_url=False, include_input=False, include_context=False)
    )


def _with_environment(data: Any, where: str) -> Any:
    """Replace ``${NAME}``, and raise an error if a variable without a default is missing."""

    def names(value: Any) -> list[str]:
        if isinstance(value, dict):
            value = list(value.values())
        if isinstance(value, list):
            return [name for item in value for name in names(item)]
        if not isinstance(value, str):
            return []
        return [match[1] for match in _ENV_SUB.finditer(value) if match[2] is None and match[1] not in os.environ]

    missing = names(data)
    if missing:
        raise ValueError(f"{where}: the environment variable {missing[0]} is not set")
    return _substitute_in_dict(data)


def _mapping(raw: Mapping[str, Any], name: str) -> dict[str, Any]:
    value = raw.get(name)
    if not isinstance(value, dict) or not value:
        raise ValueError(f"the file needs a section {name!r} with at least one entry")
    return {str(key): section for key, section in value.items()}


def _check_connector(name: str, section: Any) -> None:
    if not isinstance(section, dict) or not isinstance(section.get("type"), str):
        raise ValueError(f"connector {name!r} needs a type, such as postgres")
    unknown = section.keys() - {"type", "settings"}
    if unknown:
        raise ValueError(f"connector {name!r} has an unknown entry {sorted(map(str, unknown))[0]!r}; use settings")
    kind, settings = section["type"], section.get("settings") or {}
    if kind not in _ASYNC_CONNECTOR_REGISTRY:
        known_types = ", ".join(sorted(_ASYNC_CONNECTOR_REGISTRY))
        raise ValueError(f"connector {name!r} has the unknown type {kind!r}; use one of {known_types}")
    known = _ASYNC_CONNECTOR_REGISTRY[kind][1].model_fields
    if not isinstance(settings, dict):
        raise ValueError(f"the settings of connector {name!r} must be a mapping")
    for setting in settings:
        if setting not in known:
            raise ValueError(f"connector {name!r} has no setting {setting!r}; use one of {', '.join(known)}")


def _check_job(name: str, section: Any, connectors: Mapping[str, Mapping[str, Any]]) -> Job:
    if not isinstance(section, dict) or section.get("type") not in _JOB_TYPES:
        raise ValueError(f"job {name!r} needs a type: {', '.join(_JOB_TYPES)}")
    section = _with_environment(section, f"job {name!r}")
    try:
        job: Job = _JOB_TYPES[section["type"]](**section)
    except ValidationError as exc:
        raise ValueError(f"job {name!r}: {_problems(exc)}") from None
    for role, connector, supported in (
        ("source", job.source, _SOURCES),
        ("destination", job.destination, _DESTINATIONS),
    ):
        if connector not in connectors:
            raise ValueError(f"job {name!r}: there is no connector {connector!r}; use one of {', '.join(connectors)}")
        kind = connectors[connector]["type"]
        if kind not in supported:
            raise ValueError(f"job {name!r}: {kind} cannot be the {role} of a job; use {', '.join(supported)}")
    if isinstance(job, _CopyJob) and job.create_table:
        kinds = {connectors[job.source]["type"], connectors[job.destination]["type"]}
        if not kinds <= set(_SQL) or _is_query(job.source_target):
            raise ValueError(f"job {name!r}: create_table needs a table, not a query, and {', '.join(_SQL)}")
    return job


def load_jobs(path: str | Path) -> JobFile:
    """Read and check a file with ``connectors`` and ``jobs``. Nothing is connected.

    Raises ``FileNotFoundError``, or ``ValueError`` with the place and the reason.
    """
    try:
        raw = _read_file(path)
    except ValueError:
        raise
    except FileNotFoundError:
        raise
    except Exception as exc:  # The errors of the YAML parser name the line.
        raise ValueError(f"{path} is not valid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"{path} must hold the sections connectors and jobs")
    unknown = [str(key) for key in raw if key not in ("connectors", "jobs") and not str(key).startswith("x-")]
    if unknown:
        raise ValueError(f"unknown section {unknown[0]!r}; use connectors and jobs")
    connectors = _mapping(raw, "connectors")
    for name, section in connectors.items():
        _check_connector(name, section)
    jobs = {name: _check_job(name, section, connectors) for name, section in _mapping(raw, "jobs").items()}
    return JobFile(connectors, jobs)


# ---------------------------------------------------------------------------
# Running
# ---------------------------------------------------------------------------


class _Documents:
    """An OpenSearch source for ``transfer`` that returns the documents instead of the search hits."""

    def __init__(self, connector: Any):
        self._connector = connector

    async def read(self, target: str, /, **options: Any) -> AsyncIterator[dict[str, Any]]:
        async for hit in self._connector.read(target, **options):
            yield {"_id": hit["_id"], **hit["_source"]}


class _DryRun:
    """A destination that checks the records and counts them instead of writing them."""

    def __init__(self, connector: Any):
        self._connector = connector
        self._schema: Optional[SchemaDescription] = None
        self.statements: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connector, name)

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        self._schema = await self._connector.discover_schema(target)
        return self._schema

    async def execute(self, statement: str, /) -> None:
        self.statements.append(statement)

    async def bulk_write(self, target: str, records: Any, /, **options: Any) -> None:
        if self._schema is None or not self._schema.fields or self._schema.backend == "opensearch":
            return
        columns = {field.name.casefold() for field in self._schema.fields}
        for record in records:
            for name in record:
                if name.casefold() not in columns:
                    raise ValueError(f"the destination table {target!r} has no column {name!r}")

    upsert = bulk_write


async def _copy(job: Union[TransferJob, SyncChangesJob], source: Any, destination: Any, dry_run: bool) -> str:
    options = job.options()
    target = _DryRun(destination) if dry_run else destination
    file_option = "checkpoint_path" if isinstance(job, TransferJob) else "state_path"
    with contextlib.ExitStack() as cleanup:
        path = options.get(file_option)
        if dry_run and path:
            # A dry run starts at the saved position, but must not change it.
            copy = Path(cleanup.enter_context(tempfile.TemporaryDirectory())) / "state"
            if Path(path).exists():
                shutil.copyfile(path, copy)
            options[file_option] = str(copy)
        if isinstance(job, SyncChangesJob):
            result = await sync_changes(source, target, **options)
        else:
            if hasattr(source, "search_after"):
                source = _Documents(source)
            result = await transfer(source, target, **options, resume=path is not None)
            if path and not dry_run:
                Path(path).unlink(missing_ok=True)
    text = f"{'would copy' if dry_run else 'copied'} {_count(result.records_copied)}"
    return "\n".join([text, *(target.statements if isinstance(target, _DryRun) else [])])


def _count(number: int) -> str:
    return f"{number:,} record{'' if number == 1 else 's'}"


async def _run_job(job: Job, source: Any, destination: Any, dry_run: bool) -> str:
    if not isinstance(job, SyncDeletionsJob):
        return await _copy(job, source, destination, dry_run)
    result = await sync_deletions(source, destination, **job.options(), dry_run=dry_run)
    if not dry_run:
        return f"deleted {_count(result.deleted)} of {result.checked:,}"
    examples = [f"  {key}" for key in result.missing[:10]]
    return "\n".join([f"would delete {_count(len(result.missing))} of {result.checked:,}", *examples])


#: What to check for errors that new users often see, by a part of the message of the driver.
_HINTS = (
    (r"refused|1225|connection attempts failed", "nothing listens there; check the host and the port"),
    (r"getaddrinfo|name or service not known|nodename nor servname|name resolution", "check the name of the host"),
    (r"access denied|authentication failed|login failed|role .* does not exist", "check the user and the password"),
    (r"unknown database|database .* does not exist|cannot open database", "check the name of the database"),
    (r"no module named .(mysqldb|pymysql)|asyncio extension", "the url must begin with mysql+asyncmy://"),
    (r"data source name not found|can't open lib", "install the ODBC driver that the connection string names"),
    (r"timed? ?out", "the server did not answer; check the host, the port and the firewall"),
)


def _root_cause(exc: BaseException) -> BaseException:
    """Return the first error of a chain. An error can be its own cause."""
    seen = {id(exc)}
    while True:
        cause = exc.__cause__ or exc.__context__
        if cause is None or id(cause) in seen:
            return exc
        seen.add(id(cause))
        exc = cause


def _explain(exc: BaseException, secrets: list[str]) -> str:
    """Return the message of an error with its first cause and a hint, and without passwords."""
    messages = [str(exc) or type(exc).__name__]
    cause = _root_cause(exc)
    reason = (str(cause).strip() or type(cause).__name__).splitlines()[0]
    if reason not in messages[0]:
        messages.append(reason)
    text = _PASSWORD.sub(lambda match: (match[1] or match[2]) + "***", ": ".join(messages))
    for secret in sorted(filter(None, secrets), key=len, reverse=True):
        text = text.replace(secret, "***")
    if isinstance(exc, (ConnectorError, ImportError)):
        for pattern, hint in _HINTS:
            if re.search(pattern, text, re.IGNORECASE):
                return f"{text} ({hint})"
    return text


class _Connections:
    """The connectors of a run, which are created when a job needs them."""

    def __init__(self, file: JobFile):
        self._file = file
        self._open: dict[str, Any] = {}

    def __getitem__(self, name: str) -> Any:
        if name not in self._open:
            self._open[name] = self._file.connect(name)
        return self._open[name]

    async def close(self) -> None:
        for connector in self._open.values():
            with contextlib.suppress(Exception):
                await connector.close()


@contextlib.asynccontextmanager
async def _stoppable() -> AsyncIterator[None]:
    """Cancel the current task on SIGTERM, which containers get when they are stopped."""
    loop, task = asyncio.get_running_loop(), asyncio.current_task()
    assert task is not None
    try:
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
    except (NotImplementedError, RuntimeError):  # Windows, or not the main thread.
        yield
        return
    try:
        yield
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


async def run(file: JobFile, only: Optional[str] = None, *, dry_run: bool = False) -> int:
    """Run all jobs in the order of the file, or only one, and print a line for each.

    A job that fails does not stop the others. Returns 0 if all succeeded, and
    otherwise 1. A dry run reads and converts the records, but changes nothing.
    """
    if only is not None and only not in file.jobs:
        raise ValueError(f"there is no job {only!r}; use one of {', '.join(file.jobs)}")
    names = [only] if only is not None else list(file.jobs)
    connections, failed = _Connections(file), 0
    async with _stoppable():
        try:
            # Find wrong settings before the first job starts.
            for connector in dict.fromkeys(name for job in names for name in _used(file.jobs[job])):
                _ = connections[connector]
            for name in names:
                job, started = file.jobs[name], time.perf_counter()
                try:
                    message = await _run_job(job, connections[job.source], connections[job.destination], dry_run)
                except asyncio.CancelledError:
                    print(f"{name}: stopped", file=sys.stderr, flush=True)
                    raise
                except Exception as exc:
                    failed += 1
                    print(f"{name}: failed: {_explain(exc, file.secrets())}", file=sys.stderr, flush=True)
                    continue
                first, _, rest = message.partition("\n")
                line = f"{name}: {first} in {time.perf_counter() - started:.1f} s"
                print(line + (f"\n{rest}" if rest else ""), flush=True)
        finally:
            await connections.close()
    return 1 if failed else 0


# ---------------------------------------------------------------------------
# Checking
# ---------------------------------------------------------------------------


def _used(job: Job) -> tuple[str, str]:
    return job.source, job.destination


async def _probe(kind: str, connector: Any) -> None:
    """Open a connection, and raise the error of the driver if that fails."""
    if kind in _SQL:
        async for _ in connector.read("SELECT 1 AS ok"):
            pass
    elif kind == "athena":
        await (await connector._get_client()).list_work_groups(MaxResults=1)
    elif kind == "opensearch":
        response = await connector._request("GET", "/")
        if response.status_code != 200:
            raise ConnectorOperationError(f"OpenSearch answered with the status {response.status_code}")
    elif not await connector.ping():
        raise ConnectorConnectionError("the service cannot be reached, or it rejected the credentials")


async def _columns(connector: Any, target: str) -> Optional[set[str]]:
    """Return the columns of a table, or ``None`` if they cannot be known."""
    if _is_query(target) or not hasattr(connector, "_quote_identifier"):
        return None
    return {field.name for field in (await connector.discover_schema(target)).fields}


async def _table_problems(job: Job, source: Any, destination: Any) -> list[str]:
    problems = []
    found = await _columns(source, job.source_target)
    if found == set():
        problems.append(f"the source table {job.source_target!r} does not exist, or the user has no access to it")
    elif found is not None and isinstance(job, SyncChangesJob) and job.cursor_field not in found:
        problems.append(f"the source table has no column {job.cursor_field!r} (cursor_field)")
    if await _columns(destination, job.destination_target) == set() and not getattr(job, "create_table", False):
        advice = "" if isinstance(job, SyncDeletionsJob) else "; create it, or set create_table: true"
        problems.append(f"the destination table {job.destination_target!r} does not exist{advice}")
    if isinstance(job, SyncChangesJob) and _is_query(job.source_target):
        if job.initial is None or ":since" not in job.source_target:
            problems.append("a query needs the placeholder :since and the option initial")
    return problems


async def check(file: JobFile) -> int:
    """Test every connector and the tables of every job, and print the results.

    Returns 0 if everything works, and otherwise 1.
    """
    connections, broken, failed = _Connections(file), set(), False
    secrets = file.secrets()

    def report(label: str, problems: list[str]) -> None:
        nonlocal failed
        failed = failed or bool(problems)
        for problem in problems or ["ok"]:
            print(f"{label}: {problem}", flush=True)

    try:
        for name in file.connectors:
            try:
                await _probe(file.connector_type(name), connections[name])
                problems = []
            except Exception as exc:
                broken.add(name)
                problems = [_explain(exc, secrets)]
            report(f"connector {name}", problems)
        for name, job in file.jobs.items():
            unavailable = [connector for connector in _used(job) if connector in broken]
            if unavailable:
                report(f"job {name}", [f"not checked, because the connector {unavailable[0]} does not work"])
                continue
            try:
                problems = await _table_problems(job, connections[job.source], connections[job.destination])
            except Exception as exc:
                problems = [_explain(exc, secrets)]
            report(f"job {name}", problems)
    finally:
        await connections.close()
    return 1 if failed else 0
