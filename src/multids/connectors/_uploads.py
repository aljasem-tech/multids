"""Uploads in parts, and the checkpoint file that lets an interrupted upload continue."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Iterator, Optional

_VERSION = 2


async def asplit(stream: AsyncIterator[bytes], size: int) -> AsyncIterator[bytes]:
    """Regroup a byte stream into parts of exactly ``size`` bytes; only the last one can be shorter."""
    buffer = bytearray()
    async for chunk in stream:
        buffer.extend(chunk)
        while len(buffer) >= size:
            yield bytes(buffer[:size])
            del buffer[:size]
    if buffer:
        yield bytes(buffer)


def split(stream: Iterator[bytes], size: int) -> Iterator[bytes]:
    """Like :func:`asplit`, for a sync stream."""
    buffer = bytearray()
    for chunk in stream:
        buffer.extend(chunk)
        while len(buffer) >= size:
            yield bytes(buffer[:size])
            del buffer[:size]
    if buffer:
        yield bytes(buffer)


def digest_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class UploadCheckpoint:
    """Remembers which parts of an upload are stored, with a digest of their content.

    The caller passes the whole stream again. A part is only skipped when its content is the same as before, so a
    different stream can never be mixed into the object.

    The file has one line for the upload and one for each part. A line that was cut off by a crash is ignored.
    """

    def __init__(self, path: str | os.PathLike[str], resume: bool, target: str, part_size: int):
        self._path = Path(path)
        self._target = target
        self.part_size = part_size
        #: Identifies the upload for the backend. ``None`` when there is nothing to continue.
        self.upload: Optional[str] = None
        #: Digest and backend data of each stored part.
        self.parts: dict[int, tuple[str, Any]] = {}
        if resume:
            self._load()

    def _load(self) -> None:
        try:
            lines = self._path.read_text(encoding="utf-8").splitlines()
            header = json.loads(lines[0])
            if header["version"] != _VERSION or header["target"] != self._target:
                return
            self.part_size, self.upload = int(header["part_size"]), str(header["upload"])
        except (OSError, ValueError, KeyError, IndexError, TypeError):
            return  # There is no usable checkpoint, so the upload starts from the beginning.
        for line in lines[1:]:
            try:
                number, digest, info = json.loads(line)
            except (ValueError, TypeError):
                break
            self.parts[number] = (digest, info)

    def start(self, upload: str) -> None:
        """Write the file for an upload, with the parts that are known to be stored."""
        self.upload = upload
        header = {"version": _VERSION, "target": self._target, "part_size": self.part_size, "upload": upload}
        lines = [header, *([number, *part] for number, part in self.parts.items())]
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._path.with_name(self._path.name + ".tmp")
        temporary.unlink(missing_ok=True)
        # Only for this user: with the upload address of Google, anyone can continue the upload.
        with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as file:
            file.writelines(json.dumps(line) + "\n" for line in lines)
        os.replace(temporary, self._path)

    def restart(self) -> None:
        """Forget the upload, because the backend does not have it any more."""
        self.upload = None
        self.parts.clear()

    def find(self, number: int, digest: str) -> Optional[tuple[str, Any]]:
        """Return the stored part with this number, or ``None`` when it has to be sent."""
        part = self.parts.get(number)
        if part is not None and part[0] != digest:
            self._differs()
        return part

    def finish(self, count: int) -> None:
        """Check that the stream was not shorter than before."""
        if self.parts and max(self.parts) > count:
            self._differs()

    def _differs(self) -> None:
        raise ValueError(
            "the stream differs from the one of the interrupted upload; pass the whole stream again from its "
            f"beginning, or delete {self._path} to start a new upload"
        )

    def add(self, number: int, digest: str, info: Any = None) -> None:
        self.parts[number] = (digest, info)
        with open(self._path, "a", encoding="utf-8") as file:
            file.write(json.dumps([number, digest, info]) + "\n")

    def remove(self) -> None:
        self._path.unlink(missing_ok=True)


async def _settle(tasks: set[asyncio.Task[None]], cancel: bool) -> None:
    for task in tasks:
        if cancel:
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def upload_parts(
    parts: AsyncIterator[bytes],
    send: Callable[[int, bytes], Awaitable[Any]],
    concurrency: int,
    checkpoint: Optional[UploadCheckpoint] = None,
) -> list[Any]:
    """Send the parts, several at a time, and return what ``send`` returned for each one, in order.

    Parts that the checkpoint knows are not sent again. After an error, no request is left running.
    """
    results: dict[int, Any] = {}
    tasks: set[asyncio.Task[None]] = set()

    async def store(number: int, data: bytes, digest: str) -> None:
        results[number] = await send(number, data)
        if checkpoint is not None:
            checkpoint.add(number, digest, results[number])

    number = 0
    try:
        async for data in parts:
            number += 1
            digest = await asyncio.to_thread(digest_of, data) if checkpoint else ""
            stored = checkpoint.find(number, digest) if checkpoint else None
            if stored is not None:
                results[number] = stored[1]
                continue
            tasks.add(asyncio.create_task(store(number, data, digest)))
            if len(tasks) >= concurrency:
                done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
        if checkpoint is not None:
            checkpoint.finish(number)
        await asyncio.gather(*tasks)
    except BaseException as exc:
        # With a checkpoint, let the parts on their way arrive, so that they are not sent again.
        await _settle(tasks, cancel=checkpoint is None or not isinstance(exc, Exception))
        raise
    return [results[index] for index in range(1, number + 1)]
