"""The checkpoint file of interrupted uploads. The uploads themselves are tested in ``tests/integration``."""

import asyncio
import os
from typing import Any

import pytest

from multids.connectors._gcs_client import SessionUpload
from multids.connectors._uploads import UploadCheckpoint, asplit, digest_of, split, upload_parts

TARGET = "s3://b/k"


def reopen(path, resume=True, target=TARGET):
    return UploadCheckpoint(path, resume, target, 8)


@pytest.fixture
def path(tmp_path):
    checkpoint = reopen(tmp_path / "new" / "upload", resume=False)
    checkpoint.start("id")
    checkpoint.add(1, "one", {"x": 1})
    checkpoint.add(3, "three")
    return tmp_path / "new" / "upload"


def test_the_file_is_read_again(path):
    checkpoint = UploadCheckpoint(path, True, TARGET, 999)
    assert (checkpoint.upload, checkpoint.part_size) == ("id", 8)
    assert checkpoint.parts == {1: ("one", {"x": 1}), 3: ("three", None)}
    assert checkpoint.find(1, "one") and checkpoint.find(2, "two") is None
    for wrong in (lambda: checkpoint.find(1, "other"), lambda: checkpoint.finish(2)):
        with pytest.raises(ValueError, match="stream differs"):
            wrong()
    checkpoint.finish(3)
    checkpoint.remove()
    assert not path.exists()
    if os.name == "posix":
        checkpoint.start("id")
        assert path.stat().st_mode & 0o777 == 0o600


def test_a_line_that_was_cut_off_is_ignored(path):
    path.write_bytes(path.read_bytes()[:-5])
    checkpoint = reopen(path)
    assert list(checkpoint.parts) == [1]
    checkpoint.start("id")
    checkpoint.add(2, "two")
    assert list(reopen(path).parts) == [1, 2]


@pytest.mark.parametrize(
    "content", ["", "x", "[]", "{}", '{"bucket": "b", "key": "k", "upload_id": "u", "parts": []}']
)
def test_other_files_start_a_new_upload(path, content):
    path.write_text(content)
    assert reopen(path).upload is None


def test_other_targets_and_new_uploads_start_from_the_beginning(path):
    assert reopen(path, target="s3://b/other").upload is None
    assert reopen(path, resume=False).upload is None
    assert reopen(path.with_name("missing")).upload is None


@pytest.mark.parametrize("sizes", [[], [1], [8], [3, 5, 20], [16, 1]])
def test_parts_have_the_same_size_for_every_chunking(sizes):
    data = bytes(range(sum(sizes)))
    chunks, position = [], 0
    for size in sizes:
        chunks.append(data[position : position + size])
        position += size

    async def stream():
        for chunk in chunks:
            yield chunk

    async def collect():
        return [part async for part in asplit(stream(), 8)]

    expected = [data[start : start + 8] for start in range(0, len(data), 8)]
    assert list(split(iter(chunks), 8)) == asyncio.run(collect()) == expected


async def parts(*values):
    for value in values:
        yield value


def test_only_missing_parts_are_sent_and_the_order_is_kept(tmp_path):
    checkpoint = reopen(tmp_path / "x", resume=False)
    checkpoint.start("id")
    checkpoint.add(2, digest_of(b"b"), "stored 2")
    sent = []

    async def main():
        last_sent = asyncio.Event()

        async def send(number, data):
            if number == 3:
                last_sent.set()
            else:
                await last_sent.wait()
            sent.append(number)
            return f"sent {number}"

        return await upload_parts(parts(b"a", b"b", b"c"), send, 4, checkpoint)

    result = asyncio.run(main())
    assert result == ["sent 1", "stored 2", "sent 3"]
    assert sent == [3, 1]
    assert sorted(reopen(tmp_path / "x").parts) == [1, 2, 3]


@pytest.mark.parametrize("resumable", [True, False])
def test_after_an_error_no_request_is_left_running(tmp_path, resumable):
    checkpoint = reopen(tmp_path / "x", resume=False) if resumable else None
    if checkpoint:
        checkpoint.start("id")
    finished = []

    async def send(number, data):
        if number == 1:
            raise OSError("lost")
        await asyncio.sleep(0.05)
        finished.append(number)

    async def main():
        with pytest.raises(OSError):
            await upload_parts(parts(*[b"x"] * 9), send, 3, checkpoint)
        assert len(asyncio.all_tasks()) == 1

    asyncio.run(main())
    assert finished == ([2, 3] if resumable else [])
    if checkpoint:
        assert sorted(reopen(tmp_path / "x").parts) == [2, 3]


# --- Google: a connection that is lost while a part is sent --------------------------------------------------------


class Google:
    """Stores what it is sent. ``faults`` says, for each request, how much arrives before the connection is lost."""

    def __init__(self, faults=()):
        self.data = b""
        self.complete = False
        self.faults = list(faults)

    def start_session(self, bucket, key):
        return "https://session"

    def session_offset(self, url):
        return None if self.complete else len(self.data)

    def head(self, bucket, key):
        return len(self.data), 1

    def _put_range(self, url, data, content_range):
        span, _, total = content_range.partition("/")
        if data:
            assert span == f"{len(self.data)}-{len(self.data) + len(data) - 1}"
        arrives = self.faults.pop(0) if self.faults else None
        self.data += data[:arrives]
        self.complete = total != "*" and len(self.data) == int(total)
        if arrives is not None:
            raise ConnectionError("lost")
        return len(self.data), self.complete


@pytest.mark.parametrize(
    "faults", [[], [0], [3], [8], [None, 0, 5], [None, None, 0], [None, None, 4], [8, None, 8], [2, 2, 2, 2, 2]]
)
def test_google_continues_after_a_lost_connection(tmp_path, faults):
    google: Any = Google(faults)
    checkpoint = reopen(tmp_path / "x", resume=False)
    upload = SessionUpload(google, "b", "k", checkpoint)
    upload.open()
    data = b"abcdefgh" b"ijklmnop" b"qrst"
    for start in range(0, len(data), 8):
        part = data[start : start + 8]
        upload.check(part)
        for _ in range(10):
            try:
                upload.send(part, last=start == 16)
                break
            except ConnectionError:
                pass
    assert google.complete and google.data == data


def test_google_does_not_continue_with_unknown_bytes(tmp_path):
    google: Any = Google()
    google.data = b"x" * 20
    checkpoint = reopen(tmp_path / "x", resume=False)
    checkpoint.start("https://old")
    checkpoint.add(1, "digest")
    upload = SessionUpload(google, "b", "k", checkpoint)
    upload.open()
    assert (checkpoint.upload, checkpoint.parts) == ("https://session", {})
