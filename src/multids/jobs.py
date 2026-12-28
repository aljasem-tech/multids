"""Transfers that are described in a file, and run with ``multids run`` and compared with ``multids compare``.

The file holds the connectors, as for :func:`multids.config.load_config`, and the jobs. The options of a job are the
parameters of :func:`multids.transfer`, :func:`multids.sync_changes` and :func:`multids.sync_deletions`.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any, AsyncIterator, Iterator, Literal, Mapping, Optional, Sequence, Union

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, model_validator

from ._locks import JobIsRunningError, job_lock, lock_path
from .comparison import Comparison, compare
from .config import _ASYNC_CONNECTOR_REGISTRY, _ENV_SUB, _read_file, _substitute_in_dict, connector_from_config_section
from .contracts import SchemaDescription, SchemaField
from .deletions import sync_deletions
from .errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorError, ConnectorOperationError
from .incremental import _is_query, sync_changes
from .jsonlines import JsonLinesSource, write_json_lines
from .parquet import ParquetSource, _write_file, arrow_types, named_types
from .schema import _coerce_value, dump_json, duration_text
from .tables import MSSQL, MYSQL, POSTGRES, _column_changes, _find_tables, _Table
from .workflows import (
    TransferResult,
    _apply_schema_mapping,
    _close_source,
    _create_destination,
    _discover_schema,
    _source_query,
    transfer,
)

__all__ = ["JobFile", "SyncChangesJob", "SyncDeletionsJob", "TransferJob", "check", "compare_jobs", "load_jobs", "run"]

_SQL = ("postgres", "mysql", "mssql")
#: Connectors for files. Their targets are ``bucket/path/name.parquet``, or a path for local files.
_FILES = ("s3", "azure_blob", "gcs", "local")
_SOURCES = (*_SQL, "athena", "opensearch", *_FILES)
_DESTINATIONS = (*_SQL, "opensearch", *_FILES)

#: The exit code after SIGTERM, as shells report it.
STOPPED = 143

_DURATION = re.compile(r"(\d+)\s*([smhd])")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
_PASSWORD = re.compile(r"(://[^:/@\s]*:)\S+(?=@)|(\bPWD=)[^;\s]+", re.IGNORECASE)


#: The pause before the second attempt, in seconds. It doubles with each attempt.
_FIRST_PAUSE = 5.0
#: The longest pause before another attempt, in seconds.
_LONGEST_PAUSE = 300.0
#: How many examples of keys to print.
_EXAMPLES = 10


def _parse_duration(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    match = _DURATION.fullmatch(value.strip())
    if match is None:
        raise ValueError("use a number, or a time such as 30s, 10m, 2h or 1d")
    return timedelta(**{_UNITS[match[2]]: int(match[1])})


#: A time such as ``30s``, ``10m``, ``2h`` or ``1d``, or a number of seconds.
Duration = Annotated[timedelta, BeforeValidator(_parse_duration)]


class CompareOptions(BaseModel):
    """Options of :func:`multids.compare` for a job."""

    model_config = ConfigDict(extra="forbid")

    key_fields: Optional[list[str]] = None
    fields: Optional[list[str]] = None
    destination_filter: Union[str, dict[str, Any], None] = None
    time_tolerance: Optional[Duration] = None
    number_tolerance: Optional[float] = None


class CreateTableOptions(BaseModel):
    """Options of :func:`multids.create_table` for a job."""

    model_config = ConfigDict(extra="forbid")

    primary_key: Optional[list[str]] = None
    column_types: Optional[dict[str, str]] = None


#: Stands for the name of a table in a job with ``tables``.
_TABLE = "{table}"


class _Job(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    destination: str
    source_target: str
    destination_target: str
    source_kwargs: Optional[dict[str, Any]] = None
    #: Names or patterns of tables, instead of ``source_target``. The job does the same for each of them, and
    #: ``{table}`` in the other options stands for the name.
    tables: Optional[Annotated[list[str], Field(min_length=1)]] = None
    #: Names or patterns of tables that ``tables`` matches, but the job must not touch.
    exclude: Annotated[list[str], Field(min_length=1)] = []
    #: How long one attempt may take.
    timeout: Optional[Annotated[Duration, Field(gt=timedelta(0))]] = None
    #: How often to try again after a failure of a database or the network, or a timeout.
    retries: int = Field(0, ge=0)

    @model_validator(mode="before")
    @classmethod
    def _targets_of_tables(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        if data.get("tables") is None:
            if "exclude" in data:
                raise ValueError("exclude needs tables")
            return data
        if "source_target" in data:
            raise ValueError("use either tables or source_target")
        data = {"destination_target": _TABLE, **data, "source_target": _TABLE}
        for name in ("destination_target", "state_path", "checkpoint_path"):
            if isinstance(data.get(name), str) and _TABLE not in data[name]:
                raise ValueError(f"{name} must contain {_TABLE}, because every table needs its own")
        return data

    def options(self) -> dict[str, Any]:
        """Return the options that are set, without the connectors and the type."""
        return self.model_dump(
            exclude={"type", "source", "destination", "timeout", "retries", "compare", "tables", "exclude"},
            exclude_unset=True,
        )


class _CopyJob(_Job):
    destination_kwargs: Optional[dict[str, Any]] = None
    batch_size: int = Field(1_000, gt=0)
    concurrency: int = Field(1, gt=0)
    schema_mapping: Optional[dict[str, str]] = None
    auto_convert: bool = True
    field_types: Optional[dict[str, str]] = None
    create_table: Union[bool, CreateTableOptions] = False
    on_new_column: Optional[Literal["error", "ignore", "add"]] = None
    compare: Optional[CompareOptions] = None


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
    overlap: Annotated[Union[int, float, timedelta, None], BeforeValidator(_parse_duration)] = None
    write_mode: Literal["insert", "upsert"] = "upsert"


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
    #: Where the file is.
    path: str = ""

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
    try:
        _check_options(job, connectors[job.source]["type"], connectors[job.destination]["type"])
    except ValueError as exc:
        raise ValueError(f"job {name!r}: {exc}") from None
    return job


#: Options of a transfer that have no meaning for a file.
_ONLY_FOR_TABLES = {"write_mode", "checkpoint_path", "create_table", "on_new_column", "concurrency", "compare"}


def _check_options(job: Job, source: str, destination: str) -> None:
    """Raise ``ValueError`` for options that do not work together."""
    if job.tables is not None and source not in _SQL:
        raise ValueError(f"tables needs a database as source: {', '.join(_SQL)}")
    for kind, target in ((source, job.source_target), (destination, job.destination_target)):
        if kind in _FILES:
            if not isinstance(job, TransferJob):
                raise ValueError(f"files are only for jobs of the type transfer, not {job.type}")
            _split_file(kind, target)
    if destination in _FILES:
        unusable = job.model_fields_set & _ONLY_FOR_TABLES
        if unusable:
            raise ValueError(f"{min(unusable)} is not for a file as destination, which is always written as a whole")
    elif isinstance(job, _CopyJob):
        _check_table_options(job, source, destination)


def _check_table_options(job: _CopyJob, source: str, destination: str) -> None:
    if source in _FILES and _is_json_lines(job.source_target) and (job.create_table or job.on_new_column == "add"):
        option = "create_table" if job.create_table else "on_new_column: add"
        raise ValueError(f"{option} is not possible for a JSON Lines file, because it has no types; create the table")
    if job.create_table:
        if not {source, destination} <= {*_SQL, *_FILES} or (source in _SQL and _is_query(job.source_target)):
            raise ValueError(f"create_table needs a table, not a query, and {', '.join(_SQL)}")
    if job.on_new_column is not None:
        if destination not in _SQL:
            raise ValueError(f"on_new_column is only for a table as destination: {', '.join(_SQL)}")
        if job.on_new_column == "add" and (source not in (*_SQL, *_FILES) or _is_query(job.source_target)):
            raise ValueError(f"on_new_column: add needs a table, not a query, and {', '.join(_SQL)}")
    if job.retries and job.write_mode == "insert":
        raise ValueError("retries need write_mode: upsert, because another attempt could store records twice")


#: The endings of files with one JSON object in each line.
_JSON_LINES = (".jsonl", ".ndjson")


def _is_json_lines(target: str) -> bool:
    return target.lower().endswith(_JSON_LINES)


def _split_file(kind: str, target: str) -> tuple[tuple[str, ...], str]:
    """Return the arguments before the path, which is the bucket, and the path of a file."""
    if not target.lower().endswith((".parquet", *_JSON_LINES)):
        raise ValueError(f"{target!r} must be the name of a file that ends with .parquet, .jsonl or .ndjson")
    if kind == "local":
        return (), target
    bucket, slash, path = target.partition("/")
    if not bucket or not path:
        raise ValueError(f"{target!r} must begin with the name of the bucket or container: bucket/path/name.parquet")
    return (bucket,), path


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
    return JobFile(connectors, jobs, os.path.abspath(path))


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
        #: Whether the statements add the columns that the table does not have.
        self.adds_columns = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connector, name)

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        self._schema = await self._connector.discover_schema(target)
        return self._schema

    async def execute(self, statement: str, /) -> None:
        self.statements.append(statement)

    async def bulk_write(self, target: str, records: Any, /, **options: Any) -> None:
        if self.adds_columns or self._schema is None or not self._schema.fields:
            return
        if self._schema.backend == "opensearch":
            return
        columns = {field.name.casefold() for field in self._schema.fields}
        for record in records:
            for name in record:
                if name.casefold() not in columns:
                    raise ValueError(f"the destination table {target!r} has no column {name!r}")

    upsert = bulk_write


@dataclass
class _Outcome:
    """What a job did, as a text and as data."""

    text: str
    data: dict[str, Any]
    details: list[str] = field(default_factory=list)
    status: str = "ok"


class _Discard:
    """A destination for a file that is not kept."""

    async def write_stream(self, stream: Any, *args: Any) -> None:
        async for _ in stream:
            pass


class _LocalFile:
    """Replaces a local file in one step, so that nobody sees a part of it."""

    def __init__(self, connector: Any):
        self._connector = connector

    async def write_stream(self, stream: Any, path: str) -> None:
        part = f"{path}.{os.getpid()}.part"
        temporary = self._connector._resolve_path(part)
        try:
            await self._connector.write_stream(stream, part)
            os.replace(temporary, self._connector._resolve_path(path))
        finally:
            temporary.unlink(missing_ok=True)


def _json_value(name: str, value: Any, column: Optional[SchemaField]) -> Any:
    """Return a value that JSON can hold."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        # As text it could not be told from other text, and would be stored wrongly when the file is loaded.
        raise ValueError(
            f"the column {name!r} holds binary data, which JSON Lines cannot store; "
            "use a .parquet file, or set its type with field_types if it is not binary"
        )
    if isinstance(value, timedelta):
        return duration_text(value)
    if column is not None and column.multids_type == "json" and isinstance(value, str):
        return json.loads(value)
    return value


def _file_value(name: str, value: Any, job: TransferJob, column: Optional[SchemaField], json_lines: bool) -> Any:
    """Return the value that belongs to the type of the column."""
    if job.auto_convert:
        if name in (job.field_types or {}):
            value = _coerce_value((job.field_types or {})[name], value)
        elif column is not None and column.multids_type in ("boolean", "datetime"):
            value = _coerce_value(column.multids_type, value, native_type=column.type)
        elif column is not None and column.multids_type == "json" and not json_lines:
            value = value if isinstance(value, (str, type(None))) else dump_json(value)
    return _json_value(name, value, column) if json_lines else value


async def _records_for_file(
    job: TransferJob, source: Any, schema: Optional[SchemaDescription], json_lines: bool = False
) -> AsyncIterator[Any]:
    """Yield the records of the source with the values that belong to the types of the columns."""
    renamed = job.schema_mapping or {}
    fields = {renamed.get(field.name, field.name): field for field in (schema.fields if schema else ())}
    records = source.read(await _source_query(source, job.source_target), **(job.source_kwargs or {}))
    try:
        async for record in records:
            record = _apply_schema_mapping(record, renamed)
            yield {name: _file_value(name, value, job, fields.get(name), json_lines) for name, value in record.items()}
    finally:
        await _close_source(records)


async def _write_parquet(
    job: TransferJob, destination: Any, records: AsyncIterator[Any], args: tuple[str, ...], types: dict[str, Any]
) -> int:
    options = {"compression": "snappy", **(job.destination_kwargs or {})}
    unknown = options.keys() - {"compression"}
    if unknown:
        raise ValueError(f"a file has no option {min(unknown)!r} in destination_kwargs; use compression")
    size = job.batch_size if "batch_size" in job.model_fields_set else 10_000
    try:
        return await _write_file(destination, records, args, None, types, size, options["compression"])
    except ValueError as exc:
        raise ValueError(
            str(exc).replace("pass a schema with a suitable type", "set its type with field_types")
        ) from exc


async def _export(job: TransferJob, kind: str, source: Any, destination: Any, dry_run: bool) -> _Outcome:
    """Write the records to a file. It appears when it is complete."""
    json_lines = _is_json_lines(job.destination_target)
    if json_lines and job.destination_kwargs:
        raise ValueError("a JSON Lines file has no options in destination_kwargs")
    schema = None
    if hasattr(source, "_quote_identifier") and not _is_query(job.source_target):
        schema = await source.discover_schema(job.source_target)
    types: dict[str, Any] = {}
    if job.auto_convert and not json_lines:
        renamed = job.schema_mapping or {}
        if schema is not None:
            types = {renamed.get(name, name): type for name, type in arrow_types(schema).items()}
        types |= named_types(job.field_types or {})
    if dry_run:
        destination = _Discard()
    elif kind == "local":
        destination = _LocalFile(destination)
    if hasattr(source, "search_after"):
        source = _Documents(source)
    bucket, path = _split_file(kind, job.destination_target)
    records = _records_for_file(job, source, schema, json_lines)
    if json_lines:
        count = await write_json_lines(destination, records, *bucket, path)
    else:
        count = await _write_parquet(job, destination, records, (*bucket, path), types)
    return _Outcome(f"{'would copy' if dry_run else 'copied'} {_count(count)}", {"records": count})


async def _copy(job: Union[TransferJob, SyncChangesJob], source: Any, destination: Any, dry_run: bool) -> _Outcome:
    options = job.options()
    target = _DryRun(destination) if dry_run else destination
    if isinstance(target, _DryRun):
        target.adds_columns = job.on_new_column == "add"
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
    return _copy_outcome(result, target.statements if isinstance(target, _DryRun) else [], dry_run)


def _copy_outcome(result: TransferResult, statements: list[str], dry_run: bool) -> _Outcome:
    data: dict[str, Any] = {"records": result.records_copied}
    details = list(statements)
    if statements:
        data["statements"] = statements
    if result.added_columns:
        data["added_columns"] = list(result.added_columns)
        if not dry_run:
            details.append(f"  added columns: {', '.join(result.added_columns)}")
    if result.ignored_columns:
        data["ignored_columns"] = list(result.ignored_columns)
        details.append(
            f"  not copied, because the destination has no such column: {', '.join(result.ignored_columns)}"
        )
    return _Outcome(f"{'would copy' if dry_run else 'copied'} {_count(result.records_copied)}", data, details)


def _count(number: int) -> str:
    return f"{number:,} record{'' if number == 1 else 's'}"


async def _run_job(job: Job, file: JobFile, connections: _Connections, dry_run: bool) -> _Outcome:
    source, destination = _source(job, file, connections), connections[job.destination]
    if isinstance(job, TransferJob) and file.connector_type(job.destination) in _FILES:
        return await _export(job, file.connector_type(job.destination), source, destination, dry_run)
    if not isinstance(job, SyncDeletionsJob):
        return await _copy(job, source, destination, dry_run)
    result = await sync_deletions(source, destination, **job.options(), dry_run=dry_run)
    if not dry_run:
        return _Outcome(
            f"deleted {_count(result.deleted)} of {result.checked:,}",
            {"records": result.deleted, "checked": result.checked},
        )
    examples = list(result.missing[:_EXAMPLES])
    return _Outcome(
        f"would delete {_count(len(result.missing))} of {result.checked:,}",
        {"records": len(result.missing), "checked": result.checked, "examples": examples},
        [f"  {key}" for key in examples],
    )


def _source(job: Job, file: JobFile, connections: _Connections) -> Any:
    """Return the source of a job. A file becomes a source of records."""
    kind = file.connector_type(job.source)
    if kind not in _FILES:
        return connections[job.source]
    if _is_json_lines(job.source_target):
        return _JsonLinesFile(connections[job.source], *_split_file(kind, job.source_target)[0])
    return _ParquetFile(connections[job.source], *_split_file(kind, job.source_target)[0])


class _ParquetFile(ParquetSource):
    """A Parquet source whose target still begins with the bucket."""

    def _path(self, target: str) -> str:
        return target.partition("/")[2] if self._args else target

    async def describe_file(self, target: str, /) -> SchemaDescription:
        return await super().describe_file(self._path(target))

    def read(self, target: str, /, **params: Any) -> AsyncIterator[dict[str, Any]]:
        return super().read(self._path(target), **params)


class _JsonLinesFile(JsonLinesSource):
    """A JSON Lines source whose target still begins with the bucket, and whose lines are all objects."""

    async def read(self, target: str, /, **params: Any) -> AsyncIterator[dict[str, Any]]:
        number = 0
        source: Any = super().read(target.partition("/")[2] if self._args else target, **params)
        async with contextlib.aclosing(source) as records:
            async for record in records:
                number += 1
                if not isinstance(record, dict):
                    raise ValueError(f"record {number} of {target!r} is not a JSON object")
                yield record


@dataclass(frozen=True)
class _Unit:
    """What runs and is reported on its own: a job, or one table of a job."""

    name: str
    job: Job
    table: Optional[str] = None

    @property
    def label(self) -> str:
        return self.name if self.table is None else f"{self.name}/{self.table}"


def _in_path(name: str) -> str:
    """Return a name that can be a part of the name of a file."""
    return re.sub(r'[%\\/:*?"<>|]', lambda match: f"%{ord(match[0]):02X}", name)


def _for_table(job: Job, table: _Table, file: JobFile, source: Any, destination: Any) -> Job:
    """Return the job for one of its tables."""
    kind, name = file.connector_type(job.destination), table.name
    if kind in _FILES:
        target = job.destination_target.replace(_TABLE, _in_path(name))
    elif kind == "opensearch":
        target = job.destination_target.replace(_TABLE, name.lower())
    else:
        schema, dot, last = job.destination_target.rpartition(".")
        if _TABLE in schema:
            raise ValueError(f"destination_target can contain {_TABLE} only in the name of the table")
        last = last.replace(_TABLE, name)
        if kind == "postgres" and file.connector_type(job.source) != "postgres":
            last = last.lower()  # Other names would need quotes in every query.
        target = f"{schema}{dot}{destination._quote_identifier(last)}"
    changes: dict[str, Any] = {"source_target": table.quoted(source), "destination_target": target, "tables": None}
    for option in ("state_path", "checkpoint_path"):
        path = getattr(job, option, None)
        if path is not None:
            changes[option] = path.replace(_TABLE, _in_path(name))
    return job.model_copy(update=changes)


async def _units(name: str, file: JobFile, connections: _Connections, only: Optional[str] = None) -> list[_Unit]:
    """Return the job, or one for each of its tables. ``only`` is the name of a single table."""
    job = file.jobs[name]
    if job.tables is None:
        return [_Unit(name, job)]
    source, destination = connections[job.source], connections[job.destination]
    dialect = {"postgres": POSTGRES, "mysql": MYSQL, "mssql": MSSQL}[file.connector_type(job.source)]
    units = [
        _Unit(name, _for_table(job, table, file, source, destination), table.label)
        for table in await _find_tables(source, dialect, job.tables, job.exclude)
    ]
    for option in ("destination_target", "state_path", "checkpoint_path"):
        used: dict[str, _Unit] = {}
        for unit in units:
            value = getattr(unit.job, option, None)
            if value is not None and used.setdefault(value.casefold(), unit) is not unit:
                raise ValueError(
                    f"{used[value.casefold()].table} and {unit.table} would use the same {option}: {value}"
                )
    if only is None:
        return units
    selected = [unit for unit in units if unit.table == only]
    if not selected:
        raise ValueError(f"the job has no table {only!r}; use one of {', '.join(str(unit.table) for unit in units)}")
    return selected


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


class _Report:
    """Prints the result of each job, as text or as one line of JSON."""

    def __init__(self, file: JobFile, output: str, dry_run: Optional[bool] = None):
        if output not in ("text", "json"):
            raise ValueError("output must be text or json")
        self._json = output == "json"
        self._secrets = file.secrets()
        self._dry_run = dry_run

    def note(self, name: str, text: str) -> None:
        print(f"{name}: {text}", file=sys.stderr, flush=True)

    def explain(self, exc: BaseException) -> str:
        return _explain(exc, self._secrets)

    def finished(self, unit: _Unit, started: float, attempts: int, outcome: _Outcome) -> None:
        seconds = time.perf_counter() - started
        if self._json:
            result: dict[str, Any] = {"job": unit.name}
            if unit.table is not None:
                result["table"] = unit.table
            result |= {"type": unit.job.type, "status": outcome.status}
            if self._dry_run is not None:
                result |= {"dry_run": self._dry_run, "attempts": attempts}
            result |= outcome.data
            result["duration_seconds"] = round(seconds, 3)
            result["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            print(json.dumps(result, default=str), flush=True)
        elif outcome.status in ("failed", "stopped"):
            self.note(unit.label, outcome.text)
        else:
            print("\n".join([f"{unit.label}: {outcome.text} in {seconds:.1f} s", *outcome.details]), flush=True)


def _lasting(exc: Exception) -> bool:
    """Whether another attempt is useless, because the reason is not in a database or the network."""
    return not isinstance(exc, (ConnectorError, OSError)) or isinstance(exc, ConnectorDependencyError)


async def _attempt(job: Job, file: JobFile, connections: _Connections, dry_run: bool) -> _Outcome:
    seconds = job.timeout.total_seconds() if job.timeout is not None else None
    try:
        async with asyncio.timeout(seconds) as limit:
            return await _run_job(job, file, connections, dry_run)
    except TimeoutError:
        if not limit.expired():
            raise
    raise TimeoutError(f"stopped after the timeout of {seconds:g} s")


async def _with_retries(
    name: str, job: Job, file: JobFile, connections: _Connections, dry_run: bool, report: _Report
) -> tuple[int, _Outcome]:
    """Return the number of attempts and the outcome. Only a cancellation is raised."""
    attempt = 0
    while True:
        attempt += 1
        try:
            return attempt, await _attempt(job, file, connections, dry_run)
        except Exception as exc:
            error = report.explain(exc)
            if attempt > job.retries or _lasting(exc):
                return attempt, _Outcome(f"failed: {error}", {"error": error}, status="failed")
        pause = min(_FIRST_PAUSE * 2 ** (attempt - 1), _LONGEST_PAUSE)
        report.note(name, f"attempt {attempt} failed: {error}; trying again in {pause:g} s")
        await asyncio.sleep(pause)


@contextlib.contextmanager
def _locked(name: str, job: Job, file: JobFile, report: _Report) -> Iterator[None]:
    """Hold the lock of a job. If the system does not support locks there, say so and go on."""
    state = getattr(job, "state_path", None) or getattr(job, "checkpoint_path", None)
    lock = job_lock(lock_path(state, f"{file.path}\n{name}"))
    try:
        lock.__enter__()
    except JobIsRunningError:
        raise
    except OSError as exc:
        report.note(name, f"no protection against a second run at the same time: {exc}")
        yield
        return
    try:
        yield
    finally:
        lock.__exit__(None, None, None)


def _selected(file: JobFile, only: Optional[str]) -> tuple[list[str], Optional[str]]:
    """Return the names of the jobs, and the table if ``only`` is ``job/table``."""
    if only is None:
        return list(file.jobs), None
    if only in file.jobs:
        return [only], None
    name, _, table = only.partition("/")
    if table and name in file.jobs and file.jobs[name].tables is not None:
        return [name], table
    raise ValueError(f"there is no job {only!r}; use one of {', '.join(file.jobs)}")


async def _run_unit(
    unit: _Unit, file: JobFile, connections: _Connections, dry_run: bool, report: _Report, places: asyncio.Semaphore
) -> bool:
    """Run a job, or a job for one table, and print the result. Return whether it worked."""
    async with places:
        started, attempts = time.perf_counter(), 1
        try:
            with contextlib.nullcontext() if dry_run else _locked(unit.label, unit.job, file, report):
                attempts, outcome = await _with_retries(unit.label, unit.job, file, connections, dry_run, report)
        except JobIsRunningError as exc:
            attempts, outcome = 0, _Outcome(f"failed: {exc}", {"error": str(exc)}, status="failed")
        except asyncio.CancelledError:
            report.finished(unit, started, attempts, _Outcome("stopped", {}, status="stopped"))
            raise
        report.finished(unit, started, attempts, outcome)
        return outcome.status != "failed"


def _places(job: Job, connections: _Connections, wanted: int) -> int:
    """Return how many tables can be copied at once without using up the connections of a pool."""

    def size(name: str) -> int:
        config = getattr(connections[name], "_pool_config", None)
        return config.max_size if config is not None else wanted

    if job.source == job.destination:
        # Each table reads with one connection or two, and somebody must be able to write.
        return max(1, min(wanted, (size(job.source) - 1) // 2))
    return min(wanted, size(job.source), size(job.destination))


async def run(
    file: JobFile, only: Optional[str] = None, *, dry_run: bool = False, output: str = "text", parallel: int = 1
) -> int:
    """Run all jobs in the order of the file, or only one, and print a line for each.

    A job that fails does not stop the others. Returns 0 if all succeeded, and
    otherwise 1. A dry run reads and converts the records, but changes nothing.
    With ``output="json"``, each line is a JSON object.

    ``only`` is the name of a job, or ``job/table`` for one table of a job with
    ``tables``. ``parallel`` is how many tables of such a job are copied at
    once. The jobs themselves always run one after the other.
    """
    if parallel < 1:
        raise ValueError("parallel must be at least 1")
    (names, table), report = _selected(file, only), _Report(file, output, dry_run)
    connections, failed = _Connections(file), False
    async with _stoppable():
        try:
            # Find wrong settings before the first job starts.
            for connector in dict.fromkeys(name for job in names for name in _used(file.jobs[job])):
                _ = connections[connector]
            for name in names:
                started = time.perf_counter()
                try:
                    units = await _units(name, file, connections, table)
                except Exception as exc:
                    error, failed = report.explain(exc), True
                    outcome = _Outcome(f"failed: {error}", {"error": error}, status="failed")
                    report.finished(_Unit(name, file.jobs[name]), started, 1, outcome)
                    continue
                number = _places(file.jobs[name], connections, parallel) if len(units) > 1 else 1
                if len(units) > number and number < parallel:
                    report.note(name, f"only {number} at once, because pool_max_size does not allow more connections")
                places = asyncio.Semaphore(number)
                async with asyncio.TaskGroup() as group:
                    tasks = [
                        group.create_task(_run_unit(unit, file, connections, dry_run, report, places))
                        for unit in units
                    ]
                failed = failed or not all(task.result() for task in tasks)
        finally:
            await connections.close()
    return 1 if failed else 0


# ---------------------------------------------------------------------------
# Comparing
# ---------------------------------------------------------------------------


def _comparable(job: Job, file: JobFile) -> bool:
    return isinstance(job, _CopyJob) and file.connector_type(job.destination) not in _FILES


async def _compare_options(job: _CopyJob, source: Any, destination: Any) -> dict[str, Any]:
    to_opensearch = hasattr(destination, "search_after")
    names = {"source_target", "destination_target", "source_kwargs", "schema_mapping", "field_types", "auto_convert"}
    options: dict[str, Any] = {name: value for name, value in job.options().items() if name in names}
    if job.compare is not None:
        options |= {name: getattr(job.compare, name) for name in job.compare.model_fields_set}
    if isinstance(job, SyncChangesJob) and _is_query(job.source_target):
        # The query returns the changes since a value. The first one returns everything that was ever copied.
        options["source_kwargs"] = {**(job.source_kwargs or {}), "since": job.initial}
    written = job.destination_kwargs or {}
    if options.get("key_fields") is None and written.get("conflict_columns"):
        options["id_fields" if to_opensearch else "key_fields"] = written["conflict_columns"]
    elif options.get("key_fields") is None and to_opensearch and job.write_mode == "insert":
        # OpenSearch chooses the _id of these documents, so they are recognized by the key of the source.
        schema = await _discover_schema(source, job.source_target) if not _is_query(job.source_target) else None
        if written.get("id_field"):
            options["id_fields"] = [written["id_field"]]
        elif schema is None or not schema.primary_key:
            raise ValueError("no primary key was found; set key_fields in the compare options of the job")
        else:
            options["key_fields"] = [(job.schema_mapping or {}).get(name, name) for name in schema.primary_key]
    return options


async def _ignored_columns(job: _CopyJob, source: Any, destination: Any) -> tuple[list[str], tuple[str, ...]]:
    """Return the columns that the job copies, and those that it leaves out because the destination lacks them."""
    if job.on_new_column != "ignore" or _is_query(job.source_target):
        return [], ()
    stored = {name.casefold() for name in await _columns(destination, job.destination_target) or ()}
    schema = await _discover_schema(source, job.source_target)
    names = [(job.schema_mapping or {}).get(field.name, field.name) for field in (schema.fields if schema else ())]
    return (
        [name for name in names if name.casefold() in stored],
        tuple(name for name in names if name.casefold() not in stored),
    )


def _comparison_outcome(result: Comparison, show_values: bool) -> _Outcome:
    data: dict[str, Any] = {
        "source_records": result.source_records,
        "destination_records": result.destination_records,
        "missing": result.missing,
        "extra": result.extra,
        "different": result.different,
        "duplicates": result.duplicates,
        "fields": result.fields,
        "not_compared": result.not_compared,
    }
    details = [f"  not compared: {', '.join(result.not_compared)}"] if result.not_compared else []
    if result.equal:
        return _Outcome(f"equal, compared {_count(result.source_records)}", data, details, status="equal")
    numbers = [
        f"{number:,} {label}"
        for number, label in (
            (result.missing, "missing"),
            (result.extra, "extra"),
            (result.different, "different"),
            (result.duplicates, "stored more than once"),
        )
        if number
    ]
    if result.fields:
        details.append(
            f"  different fields: {', '.join(f'{name} ({count:,})' for name, count in result.fields.items())}"
        )
    examples: dict[str, Sequence[dict[str, Any]]] = {
        "missing": result.missing_keys,
        "extra": result.extra_keys,
        "duplicate": result.duplicate_keys,
    }
    for label, keys in examples.items():
        details += [f"  {label}: {key}" for key in keys]
        if keys:
            data[f"{label}_keys"] = keys
    differences = []
    for difference in result.differences:
        entry: dict[str, Any] = {"key": difference.key, "fields": difference.fields}
        line = f"  different: {difference.key}: {', '.join(difference.fields)}"
        if show_values:
            entry["values"] = {
                name: {"expected": expected, "stored": stored}
                for name, (expected, stored) in difference.values.items()
            }
            line = f"  different: {difference.key}" + "".join(
                f"\n    {name}: expected {expected!r}, stored {stored!r}"
                for name, (expected, stored) in difference.values.items()
            )
        differences.append(entry)
        details.append(line)
    if differences:
        data["differences"] = differences
    source, stored = result.source_records, result.destination_records
    text = f"{', '.join(numbers)}; the source has {_count(source)} and the destination {stored:,}, compared"
    return _Outcome(text, data, details, status="different")


async def _compare_unit(unit: _Unit, file: JobFile, connections: _Connections, show_values: bool) -> _Outcome:
    job = unit.job
    assert isinstance(job, _CopyJob)
    source, destination = _source(job, file, connections), connections[job.destination]
    options = await _compare_options(job, source, destination)
    copied, ignored = await _ignored_columns(job, source, destination)
    if ignored and options.get("fields") is None:
        options["fields"] = copied
    result = await compare(source, destination, **options, limit=_EXAMPLES)
    return _comparison_outcome(replace(result, not_compared=(*result.not_compared, *ignored)), show_values)


async def compare_jobs(
    file: JobFile, only: Optional[str] = None, *, show_values: bool = False, output: str = "text"
) -> int:
    """Compare the source and the destination of every job that copies records, or of one, and change nothing.

    Prints the number of differences and examples of keys, and the values only
    with ``show_values``. Returns 0 if all are equal, and otherwise 1.
    """
    (names, table), report = _selected(file, only), _Report(file, output)
    if only is None:
        names = [name for name in names if _comparable(file.jobs[name], file)]
    if not names or not _comparable(file.jobs[names[0]], file):
        raise ValueError("only jobs of the type transfer and sync_changes with a database as destination are compared")
    connections, equal = _Connections(file), True
    async with _stoppable():
        try:
            for name in names:
                started = time.perf_counter()
                try:
                    units = await _units(name, file, connections, table)
                except Exception as exc:
                    error, equal = report.explain(exc), False
                    outcome = _Outcome(f"failed: {error}", {"error": error}, status="failed")
                    report.finished(_Unit(name, file.jobs[name]), started, 1, outcome)
                    continue
                for unit in units:
                    started = time.perf_counter()
                    try:
                        outcome = await _compare_unit(unit, file, connections, show_values)
                    except Exception as exc:
                        error = report.explain(exc)
                        outcome = _Outcome(f"failed: {error}", {"error": error}, status="failed")
                    equal = equal and outcome.status == "equal"
                    report.finished(unit, started, 1, outcome)
        finally:
            await connections.close()
    return 0 if equal else 1


# ---------------------------------------------------------------------------
# Checking
# ---------------------------------------------------------------------------


def _used(job: Job) -> tuple[str, str]:
    return job.source, job.destination


async def _probe(kind: str, connector: Any, buckets: Sequence[str] = ()) -> None:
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
    elif buckets:
        # Many users may read their bucket, but not the list of all buckets.
        for bucket in buckets:
            async for _ in connector.list_keys(bucket, page_size=1):
                break
    elif not await connector.ping():
        raise ConnectorConnectionError("the service cannot be reached, or it rejected the credentials")


async def _columns(connector: Any, target: str) -> Optional[set[str]]:
    """Return the columns of a table, or ``None`` if they cannot be known."""
    if _is_query(target) or not hasattr(connector, "_quote_identifier"):
        return None
    return {field.name for field in (await connector.discover_schema(target)).fields}


def _buckets(file: JobFile, connector: str) -> list[str]:
    """Return the buckets that the jobs use with a connector."""
    targets = [
        target
        for job in file.jobs.values()
        for name, target in ((job.source, job.source_target), (job.destination, job.destination_target))
        if name == connector
    ]
    kind = file.connector_type(connector)
    return list(dict.fromkeys(_split_file(kind, target)[0][0] for target in targets)) if kind in _FILES[:3] else []


async def _file_exists(kind: str, connector: Any, target: str) -> bool:
    bucket, path = _split_file(kind, target)
    if not bucket:
        return bool(connector._resolve_path(path).is_file())
    async for key in connector.list_keys(*bucket, prefix=path):
        return bool(key == path)  # The keys are sorted, so the shortest one comes first.
    return False


async def _table_problems(job: Job, source: Any, destination: Any, kind: str) -> list[str]:
    problems = []
    if kind in _FILES and not await _file_exists(kind, source, job.source_target):
        problems.append(f"the source file {job.source_target!r} does not exist")
    found = await _columns(source, job.source_target)
    if found == set():
        problems.append(f"the source table {job.source_target!r} does not exist, or the user has no access to it")
    elif found is not None and isinstance(job, SyncChangesJob) and job.cursor_field not in found:
        problems.append(f"the source table has no column {job.cursor_field!r} (cursor_field)")
    if await _columns(destination, job.destination_target) == set() and not getattr(job, "create_table", False):
        advice = "" if isinstance(job, SyncDeletionsJob) else "; create it, or set create_table: true"
        problems.append(f"the destination table {job.destination_target!r} does not exist{advice}")
    elif not problems and isinstance(job, _CopyJob) and job.create_table and kind in _SQL:
        # Find a missing key or an unknown type before the first run.
        options = job.options()["create_table"]
        tables = job.source_target, job.destination_target
        try:
            await _create_destination(
                source,
                _DryRun(destination),
                *tables,
                options,
                job.schema_mapping,
                job.write_mode,
                job.destination_kwargs,
            )
        except ValueError as exc:
            problems.append(str(exc))
    if isinstance(job, SyncChangesJob) and _is_query(job.source_target):
        if job.initial is None or ":since" not in job.source_target:
            problems.append("a query needs the placeholder :since and the option initial")
    return problems


async def _column_notes(job: Job, source: Any, destination: Any) -> tuple[list[str], list[str]]:
    """Compare the columns of two tables. Return what makes the job fail, and what is good to know."""
    comparable = hasattr(source, "describe_file") or hasattr(source, "_quote_identifier")
    if not isinstance(job, _CopyJob) or not comparable or not hasattr(destination, "_quote_identifier"):
        return [], []
    if _is_query(job.source_target) or not await _columns(destination, job.destination_target):
        return [], []
    types = job.create_table.column_types if isinstance(job.create_table, CreateTableOptions) else None
    changes, statement = await _column_changes(
        source, destination, job.source_target, job.destination_target, types, job.schema_mapping
    )
    problems, notes = [], []
    if changes.missing:
        names = ", ".join(map(repr, changes.missing))
        if job.on_new_column == "add":
            notes.append(f"the next run adds {names}: {statement()}")
        elif job.on_new_column == "ignore":
            notes.append(f"the destination table has no column {names}, so it is not copied")
        else:
            advice = "" if job.on_new_column else ", or set on_new_column to add or ignore"
            problems.append(f"the destination table has no column {names}; add it{advice}")
    if changes.unused:
        notes.append(f"only the destination has {', '.join(map(repr, changes.unused))}; the job does not fill it")
    notes += [
        f"the column {name!r} of the destination may be unsuitable: {reason}; multids does not change it"
        for name, reason in changes.unsuitable.items()
    ]
    return problems, notes


async def _check_unit(unit: _Unit, file: JobFile, connections: _Connections) -> tuple[list[str], list[str]]:
    job = unit.job
    source, destination = connections[job.source], connections[job.destination]
    problems = await _table_problems(job, source, destination, file.connector_type(job.source))
    if problems:
        return problems, []
    return await _column_notes(job, _source(job, file, connections), destination)


async def _check_units(
    name: str, file: JobFile, connections: _Connections, secrets: list[str]
) -> list[tuple[str, list[str], list[str]]]:
    """Return a label, the problems and the notes for the job, or for each of its tables."""
    try:
        units = await _units(name, file, connections)
    except Exception as exc:
        return [(f"job {name}", [_explain(exc, secrets)], [])]
    results = []
    for unit in units:
        try:
            problems, notes = await _check_unit(unit, file, connections)
        except Exception as exc:
            problems, notes = [_explain(exc, secrets)], []
        results.append((f"job {unit.label}", problems, notes))
    return results


async def check(file: JobFile) -> int:
    """Test every connector and the tables of every job, and print the results.

    Returns 0 if everything works, and otherwise 1.
    """
    connections, broken, failed = _Connections(file), set(), False
    secrets = file.secrets()

    def report(label: str, problems: list[str], notes: Sequence[str] = ()) -> None:
        nonlocal failed
        failed = failed or bool(problems)
        for problem in problems or ["ok"]:
            print(f"{label}: {problem}", flush=True)
        for note in notes:
            print(f"{label}: note: {note}", flush=True)

    try:
        for name in file.connectors:
            try:
                await _probe(file.connector_type(name), connections[name], _buckets(file, name))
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
            for label, problems, notes in await _check_units(name, file, connections, secrets):
                report(label, problems, notes)
    finally:
        await connections.close()
    return 1 if failed else 0
