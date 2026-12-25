"""The ``multids`` command: jobs from a file, and small operations on local files.

Exit codes: 0 for success, 1 if a job or a check failed, 2 if the command or the file is wrong, and 130 or 143 if the
program was stopped with Ctrl+C or SIGTERM.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import warnings
from pathlib import Path
from typing import Any

from .connectors.local import LocalConnector
from .workflows import copy_stream


def _load_config(path: str) -> dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read configuration: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("Configuration must be a JSON object")
    return data


def _validate_config(data: dict[str, Any]) -> None:
    command = data.get("command")
    if command not in {"ping", "copy"}:
        raise ValueError("Configuration command must be 'ping' or 'copy'")
    if command == "copy":
        for field in ("source", "destination"):
            value = data.get(field)
            if not isinstance(value, dict) or value.get("connector") != "local" or not value.get("path"):
                raise ValueError(f"copy.{field} must contain connector='local' and a path")


async def _ping(path: str) -> int:
    # Use a sync path check so `multids ping` works with a minimal install
    # (no aiofiles required). The copy command still needs the local extra.
    print(f"local: {'ok' if Path(path).exists() else 'unavailable'}")
    return 0


async def _copy(source: str, destination: str) -> int:
    source_path = Path(source)
    destination_path = Path(destination)
    source_connector = LocalConnector(str(source_path.parent))
    destination_connector = LocalConnector(str(destination_path.parent))
    result = await copy_stream(
        source_connector,
        destination_connector,
        source_args=(source_path.name,),
        destination_args=(destination_path.name,),
    )
    print(f"copied {result.bytes_copied} bytes in {result.chunks_copied} chunks")
    return 0


def _jobs(args: argparse.Namespace) -> int:
    from .errors import ConnectorError
    from .jobs import STOPPED, check, load_jobs, run

    # The errors are printed once, at the end. Without a handler, Python would also print each retry.
    logging.getLogger("multids").addHandler(logging.NullHandler())
    if not sys.warnoptions:
        warnings.simplefilter("ignore")  # Drivers warn when a job is stopped.
    try:
        file = load_jobs(args.file)
        if args.command == "check":
            return asyncio.run(check(file))
        return asyncio.run(run(file, args.job, dry_run=args.dry_run))
    except KeyboardInterrupt:
        return 130
    except asyncio.CancelledError:
        return STOPPED
    except (OSError, ValueError, ConnectorError) as exc:
        print(f"multids {args.command}: {exc}", file=sys.stderr)
        return 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="multids", description="Move data between databases and storage")
    commands = parser.add_subparsers(dest="command", required=True)
    ping = commands.add_parser("ping", help="check a local connector path")
    ping.add_argument("--path", default=".")
    copy = commands.add_parser("copy", help="copy a local file using the streaming workflow")
    copy.add_argument("source")
    copy.add_argument("destination")
    validate = commands.add_parser("validate", help="validate a local-workflow JSON configuration")
    validate.add_argument("config")
    run = commands.add_parser("run", help="run the jobs of a file, one after the other")
    run.add_argument("file", help="a YAML or JSON file with connectors and jobs")
    run.add_argument("job", nargs="?", help="run only this job")
    run.add_argument("--dry-run", action="store_true", help="read and convert the records, but change nothing")
    check = commands.add_parser("check", help="test the connections and tables of a file with jobs")
    check.add_argument("file", help="a YAML or JSON file with connectors and jobs")
    args = parser.parse_args(argv)
    if args.command in ("run", "check"):
        return _jobs(args)

    try:
        if args.command == "ping":
            return asyncio.run(_ping(args.path))
        if args.command == "copy":
            return asyncio.run(_copy(args.source, args.destination))
        data = _load_config(args.config)
        _validate_config(data)
        print("configuration: valid")
        return 0
    except Exception as exc:
        parser.error(str(exc))
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
