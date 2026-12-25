import pytest

from multids.connectors._uploads import UploadCheckpoint
from multids.connectors.s3 import S3Connector
from multids.connectors.sync.s3 import SyncS3Connector
from multids.errors import ConnectorError


class FailingClient:
    def __init__(self):
        self.uploads = {}
        self._upload_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def create_multipart_upload(self, Bucket, Key):  # noqa: N803
        uid = "upload-1"
        self.uploads[uid] = []
        return {"UploadId": uid}

    async def upload_part(self, Bucket, Key, PartNumber, UploadId, Body):  # noqa: N803
        self._upload_calls += 1
        if hasattr(Body, "read"):
            data = Body.read()
        else:
            data = Body
        # succeed only for the first call, then raise to simulate interruption
        if self._upload_calls > 1:
            raise Exception("simulated network error")
        etag = f"etag-{PartNumber}"
        self.uploads[UploadId].append({"PartNumber": PartNumber, "ETag": etag, "Size": len(data)})
        return {"ETag": etag}

    async def list_parts(self, Bucket, Key, UploadId):  # noqa: N803
        parts = self.uploads.get(UploadId, [])
        # adapt shape to what S3 would return
        return {"Parts": [{"PartNumber": p["PartNumber"], "ETag": p["ETag"], "Size": p["Size"]} for p in parts]}

    async def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):  # noqa: N803
        return {"Completed": MultipartUpload}

    async def abort_multipart_upload(self, Bucket, Key, UploadId):  # noqa: N803
        self.uploads.pop(UploadId, None)


class CompletingClient:
    def __init__(self, existing_parts):
        self.uploads = {}
        self.existing_parts = existing_parts

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def list_parts(self, Bucket, Key, UploadId):  # noqa: N803
        return {"Parts": self.existing_parts}

    async def upload_part(self, Bucket, Key, PartNumber, UploadId, Body):  # noqa: N803
        if hasattr(Body, "read"):
            data = Body.read()
        else:
            data = Body
        etag = f"etag-{PartNumber}"
        self.uploads.setdefault(UploadId, []).append((PartNumber, len(data)))
        return {"ETag": etag}

    async def create_multipart_upload(self, Bucket, Key):  # noqa: N803
        uid = "upload-1"
        self.uploads[uid] = []
        return {"UploadId": uid}

    async def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):  # noqa: N803
        return {"Completed": MultipartUpload}


@pytest.mark.asyncio
async def test_resume_from_checkpoint(tmp_path):
    chk = tmp_path / "upload.chk"

    conn = S3Connector(part_size=1024, max_concurrency=2, enforce_min_part_size=False)

    failing = FailingClient()

    class Ctx:
        def __init__(self, client):
            self._client = client

        async def __aenter__(self):
            return self._client

        async def __aexit__(self, exc_type, exc, tb):
            return False

    # Patch session to return failing client context
    conn._session = type("S", (), {"client": lambda self, *a, **k: Ctx(failing)})()

    async def gen():
        for _ in range(4):
            yield b"x" * 800

    # First attempt should raise due to simulated failure, but leave a checkpoint
    with pytest.raises(Exception):
        await conn.write_stream(gen(), bucket="b", key="k", checkpoint_path=str(chk), force_multipart=True)

    assert chk.exists(), "checkpoint file should exist after partial upload"
    checkpoint = UploadCheckpoint(chk, True, "s3://b/k", 1024)
    assert checkpoint.upload == "upload-1"
    existing_parts = [
        {"PartNumber": info["PartNumber"], "ETag": info["ETag"], "Size": info["size"]}
        for _, info in checkpoint.parts.values()
    ]
    assert existing_parts
    completing = CompletingClient(existing_parts)
    await conn.close()
    conn._session = type("S", (), {"client": lambda self, *a, **k: Ctx(completing)})()

    # Resume should complete without raising
    await conn.write_stream(gen(), bucket="b", key="k", resume=True, checkpoint_path=str(chk))

    # Only the missing parts are sent, with their own numbers.
    assert sorted(completing.uploads["upload-1"]) == [(2, 1024), (3, 1024), (4, 128)]
    # checkpoint should be removed on success
    assert not chk.exists()


class SyncClient:
    """An S3 client whose third part fails until ``broken`` is cleared."""

    def __init__(self) -> None:
        self.parts: dict[int, bytes] = {}
        self.sent: list[int] = []
        self.completed: list[dict] = []
        self.objects: dict[str, bytes] = {}
        self.broken = True
        self.gone = False

    def put_object(self, Bucket, Key, Body):  # noqa: N803
        self.objects[Key] = Body

    def create_multipart_upload(self, Bucket, Key):  # noqa: N803
        self.parts = {}
        self.gone = False
        return {"UploadId": "u"}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):  # noqa: N803
        if self.broken and PartNumber == 3:
            raise RuntimeError("interrupted")
        self.sent.append(PartNumber)
        self.parts[PartNumber] = Body
        return {"ETag": f"e{PartNumber}"}

    def list_parts(self, Bucket, Key, UploadId):  # noqa: N803
        if self.gone:
            error = RuntimeError("gone")
            error.response = {"Error": {"Code": "NoSuchUpload"}}  # type: ignore[attr-defined]
            raise error
        return {}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):  # noqa: N803
        self.completed = MultipartUpload["Parts"]
        self.objects[Key] = b"".join(self.parts[part["PartNumber"]] for part in self.completed)


@pytest.mark.parametrize("gone, sent", [(False, [3]), (True, [1, 2, 3])])
def test_sync_upload_continues(tmp_path, gone, sent):
    client, path = SyncClient(), tmp_path / "checkpoint"
    connector = SyncS3Connector(part_size=4)
    connector._client = client
    with pytest.raises(ConnectorError):
        connector.write_stream(iter([b"aaaabb", b"bbcc"]), "b", "k", checkpoint_path=str(path))
    assert client.objects == {} and path.exists()

    client.broken, client.gone, client.sent = False, gone, []
    if not gone:
        with pytest.raises(ValueError, match="stream differs"):
            connector.write_stream(iter([b"other data"]), "b", "k", checkpoint_path=str(path), resume=True)
    connector.write_stream(iter([b"aaaabbbbcc"]), "b", "k", checkpoint_path=str(path), resume=True)
    assert client.sent == sent
    assert client.objects == {"k": b"aaaabbbbcc"}
    assert client.completed == [{"PartNumber": n, "ETag": f"e{n}"} for n in (1, 2, 3)]
    assert not path.exists()


@pytest.mark.parametrize("data", [b"", b"abc", b"abcd"])
def test_sync_small_object_needs_no_multipart_upload(tmp_path, data):
    connector = SyncS3Connector(part_size=4)
    connector._client = client = SyncClient()
    connector.write_stream(iter([data]), "b", "k", checkpoint_path=str(tmp_path / "checkpoint"))
    assert client.objects == {"k": data} and client.sent == []
