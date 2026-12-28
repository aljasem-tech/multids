"""A lock that prevents two runs of the same job. The operating system releases it, even if the program is killed."""

from __future__ import annotations

import contextlib
import errno
import hashlib
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Iterator, Optional

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

#: Windows does not let others read a locked byte, so it is far behind the text in the file.
_POSITION = 1 << 30
_HELD = (errno.EACCES, errno.EAGAIN, errno.EDEADLK)


class JobIsRunningError(RuntimeError):
    """Another run of the same job is still active."""


def lock_path(state_path: Optional[str], identity: str) -> Path:
    """Return the file for the lock: next to the state of the job, or else in the directory for temporary files."""
    if state_path:
        path = Path(state_path)
        return path.with_name(path.name + ".lock")
    user = str(os.getuid()) if sys.platform != "win32" else ""
    name = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:24]
    return Path(tempfile.gettempdir()) / f"multids-{user}{'-' if user else ''}{name}.lock"


def _acquire(file: int) -> None:
    if sys.platform == "win32":
        os.lseek(file, _POSITION, os.SEEK_SET)
        try:
            msvcrt.locking(file, msvcrt.LK_NBLCK, 1)
        finally:
            os.lseek(file, 0, os.SEEK_SET)
    else:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _holder(file: int) -> str:
    with contextlib.suppress(OSError):
        text = os.read(file, 200).decode("utf-8", "replace").strip()
        if text:
            return f" ({text})"
    return ""


@contextlib.contextmanager
def job_lock(path: Path) -> Iterator[None]:
    """Hold the lock ``path``. Raises :class:`JobIsRunningError` if another process has it.

    Raises ``OSError`` if locks are not possible there, for example in a directory that is read-only. The file is not
    deleted afterwards: another process could already wait with it, and then two of them would have a lock.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    file = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            _acquire(file)
        except OSError as exc:
            if exc.errno not in _HELD:
                raise
            raise JobIsRunningError(
                f"another run of this job is still active{_holder(file)}, so this one did nothing"
            ) from None
        with contextlib.suppress(OSError):
            os.ftruncate(file, 0)
            os.write(file, f"process {os.getpid()}, since {datetime.now():%Y-%m-%d %H:%M:%S}".encode())
        yield
    finally:
        os.close(file)
