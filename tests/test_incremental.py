import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from multids import sync_changes
from multids.contracts import Capabilities
from multids.incremental import SyncState

pytestmark = pytest.mark.asyncio

DAY = datetime(2026, 1, 1)


class Table:
    """A source with a SQL-like ``read``, and a destination with a key."""

    capabilities = Capabilities(read=True, write=True, upsert=True)

    def __init__(self, rows: Any = ()):
        self.rows = {row["id"]: row for row in rows}
        self.queries: list[tuple[str, Any]] = []
        self.written: list[int] = []
        self.fail_after: int | None = None

    def _quote_identifier(self, name: str) -> str:
        return f"[{name}]"

    async def read(self, query: str, since: Any = None):
        self.queries.append((query, since))
        rows = [row for row in self.rows.values() if since is None or (row["v"] is not None and row["v"] >= since)]
        for row in sorted(rows, key=lambda row: (row["v"] is not None, row["v"])):
            yield row

    async def upsert(self, target: str, records: Any, /, **kwargs: Any) -> None:
        if self.fail_after is not None and len(self.written) >= self.fail_after:
            raise ConnectionError("lost")
        for record in records:
            self.rows[record["id"]] = record
            self.written.append(record["id"])


def _sync(source: Any, destination: Any, path: Any, **options: Any) -> Any:
    options = {"source_target": "t", "destination_target": "t", "cursor_field": "v", **options}
    return sync_changes(source, destination, state_path=str(path), **options)


def _rows(count: int, start: int = 0) -> list[dict[str, Any]]:
    return [{"id": i, "v": DAY + timedelta(days=i)} for i in range(start, start + count)]


async def test_only_changes_are_copied(tmp_path):
    source, destination, path = Table(_rows(10)), Table(), tmp_path / "state.json"
    result = await _sync(source, destination, path, batch_size=3)
    assert (result.records_copied, result.cursor) == (10, DAY + timedelta(days=9))
    assert source.queries == [("SELECT * FROM t ORDER BY [v]", None)]

    destination.written.clear()
    source.rows.update({20: {"id": 20, "v": DAY + timedelta(days=20)}, 3: {"id": 3, "v": DAY + timedelta(days=21)}})
    result = await _sync(source, destination, path)
    assert source.queries[-1] == ("SELECT * FROM t WHERE [v] >= :since ORDER BY [v]", DAY + timedelta(days=9))
    # Record 9 has the last value, so it is copied again.
    assert destination.written == [9, 20, 3] and destination.rows == source.rows
    assert result.cursor == DAY + timedelta(days=21)


async def test_records_added_later_with_the_same_value_are_found(tmp_path):
    source, destination = Table([{"id": 1, "v": 5}]), Table()
    await _sync(source, destination, tmp_path / "s")
    source.rows[2] = {"id": 2, "v": 5}
    await _sync(source, destination, tmp_path / "s")
    assert set(destination.rows) == {1, 2}


async def test_an_overlap_finds_late_commits_and_keeps_the_position(tmp_path):
    source, destination, path = Table(_rows(10)), Table(), tmp_path / "s"
    await _sync(source, destination, path)
    del source.rows[9]
    source.rows[50] = {"id": 50, "v": DAY + timedelta(days=7, hours=1)}
    result = await _sync(source, destination, path, overlap=timedelta(days=3))
    assert 50 in destination.rows
    assert result.cursor == DAY + timedelta(days=9)
    for overlap in (3, "1 day"):
        with pytest.raises(ValueError, match="overlap"):
            await _sync(source, destination, path, overlap=overlap)


@pytest.mark.parametrize("concurrency", [1, 3])
async def test_an_interrupted_sync_continues(tmp_path, concurrency):
    source, destination, path = Table(_rows(30)), Table(), tmp_path / "s"
    destination.fail_after = 12
    with pytest.raises(ConnectionError):
        await _sync(source, destination, path, batch_size=4, concurrency=concurrency)
    copied = SyncState(str(path), "t", "v").load()
    assert all(row["id"] in destination.rows for row in source.rows.values() if copied and row["v"] <= copied)
    destination.fail_after = None
    result = await _sync(source, destination, path, batch_size=4)
    assert destination.rows == source.rows
    assert result.records_copied < 30


async def test_a_query_needs_a_start(tmp_path):
    source, destination = Table([{"id": i, "v": i} for i in range(5)]), Table()
    query = "SELECT * FROM t WHERE v >= :since ORDER BY v"
    await _sync(source, destination, tmp_path / "s", source_target=query, initial=2)
    assert destination.written == [2, 3, 4] and source.queries == [(query, 2)]
    with pytest.raises(ValueError, match="initial"):
        await _sync(source, destination, tmp_path / "s", source_target=query)
    with pytest.raises(ValueError, match=":since"):
        await _sync(source, destination, tmp_path / "s", source_target="SELECT x::since FROM t", initial=2)


async def test_wrong_sources_are_rejected(tmp_path):
    class Unsorted(Table):
        async def read(self, query, since=None):
            for value in (1, 3, 2):
                yield {"id": value, "v": value}

    with pytest.raises(ValueError, match="sorted"):
        await _sync(Unsorted(), Table(), tmp_path / "a")
    with pytest.raises(ValueError, match="no field"):
        await _sync(Table([{"id": 1, "v": 1}]), Table(), tmp_path / "b", cursor_field="other")
    with pytest.raises(ValueError, match=":since"):
        await _sync(object(), Table(), tmp_path / "c")


async def test_empty_values_are_copied_once(tmp_path):
    source, destination, path = Table([{"id": 1, "v": None}, {"id": 2, "v": 4}]), Table(), tmp_path / "s"
    assert (await _sync(source, destination, path)).cursor == 4
    assert set(destination.rows) == {1, 2}
    empty = Table([{"id": 1, "v": None}])
    assert (await _sync(empty, Table(), tmp_path / "e")).cursor is None
    assert not (tmp_path / "e").exists()


async def test_opensearch_documents(tmp_path):
    class Index:
        def __init__(self):
            self.bodies = []

        def search_after(self):
            raise AssertionError

        async def read(self, index, body):
            self.bodies.append(body)
            yield {"_id": "a", "_index": index, "_source": {"v": "2026-01-01", "n": 1}}

    source, destination = Index(), Table()

    async def add_id(record):
        return {"id": record.pop("_id"), **record}

    for _ in range(2):
        await _sync(source, destination, tmp_path / "s", transform=add_id)
    assert destination.rows == {"a": {"id": "a", "v": "2026-01-01", "n": 1}}
    assert source.bodies[1] == {"query": {"range": {"v": {"gte": "2026-01-01"}}}, "sort": [{"v": "asc"}]}


async def test_progress_and_cancellation(tmp_path):
    source, destination, seen, event = Table(_rows(10)), Table(), [], asyncio.Event()

    def progress(snapshot):
        seen.append(snapshot.records_copied)
        if len(seen) == 2:
            event.set()

    with pytest.raises(asyncio.CancelledError):
        await _sync(source, destination, tmp_path / "s", batch_size=2, progress=progress, cancel_event=event)
    assert seen == [2, 4]
    assert SyncState(str(tmp_path / "s"), "t", "v").load() == DAY + timedelta(days=3)


@pytest.mark.parametrize(
    "value",
    [
        datetime(2026, 1, 2, 3, 4, 5, 678901),
        datetime(2026, 1, 2, tzinfo=timezone(timedelta(hours=2))),
        date(2026, 1, 2),
        7,
        Decimal("1.10"),
        1.5,
        "2026",
        b"\x00\xff",
    ],
)
async def test_the_state_keeps_the_type(tmp_path, value):
    state = SyncState(str(tmp_path / "s"), "t", "v")
    assert state.load() is None
    state.save(value)
    loaded = state.load()
    assert loaded == value and type(loaded) is type(value)
    state.clear()
    assert state.load() is None


async def test_a_wrong_state_file_is_rejected(tmp_path):
    path = tmp_path / "s"
    SyncState(str(path), "t", "v").save(1)
    with pytest.raises(ValueError, match="another sync"):
        SyncState(str(path), "other", "v").load()
    data = json.loads(path.read_text())
    path.write_text(json.dumps({**data, "value": "x"}))
    with pytest.raises(ValueError, match="damaged"):
        SyncState(str(path), "t", "v").load()
    for value in (True, object()):
        with pytest.raises(ValueError, match="type"):
            SyncState(str(path), "t", "v").save(value)
