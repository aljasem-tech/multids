import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest

from multids import sync_deletions
from multids.connectors.sync.sql import SyncSQLConnectorBase
from multids.contracts import BulkWriteResult, SchemaDescription
from multids.deletions import DeletionLimitError, _comparable
from multids.errors import ConnectorDataError

pytest.importorskip("sqlalchemy")
pytestmark = pytest.mark.asyncio


class Database(SyncSQLConnectorBase):
    """A SQLite database with one table, ``t``."""

    def __init__(self, path: Any, columns: str = "id INTEGER PRIMARY KEY, area TEXT", rows: Any = ()):
        super().__init__(f"sqlite:///{path.as_posix()}")
        self.statements: list[str] = []
        self.on_read: Any = None
        super().execute(f"CREATE TABLE t ({columns})")
        if rows:
            self.write_records("t", rows)

    def read(self, query: str, /, **params: Any) -> Any:
        if self.on_read:
            self.on_read()
        yield from super().read(query, **params)

    def execute(self, statement: str, **params: Any) -> Any:
        self.statements.append(statement)
        return super().execute(statement, **params)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        columns = self.fetch_rows(f"PRAGMA table_info({target})")
        key = tuple(column["name"] for column in columns if column["pk"])
        return SchemaDescription(target=target, backend="sqlite", fields=(), primary_key=key)

    def ids(self) -> list[Any]:
        return [row["id"] for row in self.fetch_rows("SELECT id FROM t ORDER BY 1")]


def _rows(*ids: Any, area: str = "x") -> list[dict[str, Any]]:
    return [{"id": id, "area": area} for id in ids]


@pytest.fixture
def pair(tmp_path: Any) -> Any:
    source = Database(tmp_path / "a.db", rows=_rows(*range(100)))
    destination = Database(tmp_path / "b.db", rows=_rows(*range(107)))
    yield source, destination
    source.close()
    destination.close()


def _run(source: Any, destination: Any, **options: Any) -> Any:
    return sync_deletions(source, destination, **{"source_target": "t", "destination_target": "t", **options})


async def test_records_that_are_gone_are_deleted(pair: Any):
    source, destination = pair
    result = await _run(source, destination, batch_size=3)
    assert (result.checked, result.deleted, len(destination.statements)) == (107, 7, 3)
    assert sorted(key["id"] for key in result.missing) == list(range(100, 107))
    assert destination.ids() == source.ids() == list(range(100))
    again = await _run(source, destination)
    assert (again.checked, again.missing, again.deleted, again.share) == (100, (), 0, 0)


async def test_a_dry_run_only_reports(pair: Any):
    source, destination = pair
    result = await _run(source, destination, dry_run=True, max_share=0)
    assert (len(result.missing), result.deleted) == (7, 0)
    assert result.share == pytest.approx(7 / 107)
    assert len(destination.ids()) == 107


async def test_too_many_deletions_are_refused(pair: Any):
    source, destination = pair
    with pytest.raises(DeletionLimitError, match="7 of 107 .* nothing was deleted") as error:
        await _run(source, destination, max_share=0.06)
    assert (error.value.missing, error.value.checked) == (7, 107)
    source.execute("DELETE FROM t")
    with pytest.raises(DeletionLimitError):
        await _run(source, destination, max_share=0.99)
    assert len(destination.ids()) == 107
    assert (await _run(source, destination, max_share=1)).deleted == 107


async def test_keys_that_never_match_are_an_error(pair: Any):
    """For example, another key field, which would delete everything."""
    source, destination = pair
    with pytest.raises(ValueError, match="no key of the source"):
        await _run(source, destination, source_target="SELECT id + 1000 AS id FROM t", max_share=1)
    assert len(destination.ids()) == 107


async def test_a_record_that_is_added_meanwhile_is_kept(pair: Any):
    source, destination = pair

    def add() -> None:
        source.on_read = None
        source.write_records("t", _rows(500))
        destination.write_records("t", _rows(500))

    source.on_read = add
    assert (await _run(source, destination)).deleted == 7
    assert destination.ids()[-1] == 500


async def test_a_record_that_the_first_pass_missed_is_kept(pair: Any):
    """A database can skip a row that moves while the table is read."""
    source, destination = pair
    source.execute("DELETE FROM t WHERE id = 50")
    passes = []

    def restore() -> None:
        passes.append(1)
        if len(passes) == 2:
            source.write_records("t", _rows(50))

    source.on_read = restore
    result = await _run(source, destination)
    assert {"id": 50} not in result.missing and result.deleted == 7
    assert 50 in destination.ids()


async def test_only_a_part_of_the_destination(pair: Any):
    source, destination = pair
    destination.write_records("t", _rows(200, 201, area="other"))
    await _run(source, destination, destination_filter="area = 'x' OR area = 'y'")
    assert destination.ids() == [*range(100), 200, 201]


async def test_a_query_with_parameters_and_other_names(pair: Any):
    source, destination = pair
    result = await _run(
        source,
        destination,
        source_target="SELECT id AS number FROM t WHERE id < :limit",
        source_kwargs={"limit": 98},
        source_key_fields=["number"],
    )
    assert result.deleted == 9
    assert destination.ids() == list(range(98))


async def test_composite_keys(tmp_path: Any):
    columns = "a INTEGER, b TEXT, PRIMARY KEY (a, b)"
    rows = [{"a": a, "b": b} for a in range(20) for b in ("x", "y")]
    source = Database(tmp_path / "a.db", columns, [row for row in rows if row != {"a": 3, "b": "y"}])
    destination = Database(tmp_path / "b.db", columns, rows)
    result = await _run(source, destination)
    assert result.missing == ({"a": 3, "b": "y"},)
    assert result.deleted == 1
    source.close()
    destination.close()


async def test_similar_and_empty_keys_are_never_deleted(tmp_path: Any):
    source = Database(tmp_path / "a.db", "id TEXT", [{"id": id} for id in ("ABC", "é", "7", None)])
    destination = Database(tmp_path / "b.db", "id TEXT", [{"id": id} for id in ("abc ", "e", "007", None, "gone")])
    result = await _run(source, destination, key_fields=["id"], max_share=0.2)
    assert result.missing == ({"id": "gone"},)
    assert result.deleted == 1
    source.close()
    destination.close()


async def test_records_with_similar_keys_are_all_deleted(tmp_path: Any):
    source = Database(tmp_path / "a.db", "id TEXT PRIMARY KEY", [{"id": "x"}])
    destination = Database(tmp_path / "b.db", "id TEXT PRIMARY KEY", [{"id": id} for id in ("x", "a", "A")])
    assert (await _run(source, destination, max_share=1)).deleted == 2
    assert destination.ids() == ["x"]
    source.close()
    destination.close()


async def test_comparable_values():
    id = uuid.uuid4()
    for equal in ((1, Decimal("1.00"), "1", "01", True), (id, str(id).upper()), (date(2026, 1, 2), "2026-01-02")):
        assert len({_comparable(value) for value in equal}) == 1
    assert _comparable(b"\x01") == _comparable(memoryview(b"\x01")) != _comparable(1)
    different = [0, 10, 100, "1.5", "-1", "a", "ab", "", "1e2", "nan", 2**70, 2**70 + 1]
    assert len({_comparable(value) for value in different}) == len(different)
    assert _comparable("-0") == _comparable(0)
    for value in (1.5, datetime(2026, 1, 1)):
        with pytest.raises(ValueError, match="cannot be compared safely"):
            _comparable(value)


class Search:
    """An OpenSearch index that holds ``_id`` and the document."""

    def __init__(self, documents: dict[str, dict[str, Any]]):
        self.documents = documents
        self.bodies: list[Any] = []
        self.failed: tuple[Any, ...] = ()

    def search_after(self) -> None: ...

    async def read(self, index: str, /, *, body: Any) -> Any:
        self.bodies.append(body)
        for id, document in list(self.documents.items()):
            fields = body["_source"]
            yield {"_id": id, **({"_source": {f: document[f] for f in fields if f in document}} if fields else {})}

    async def bulk_delete(self, index: str, ids: Any, chunk_size: int) -> BulkWriteResult:
        for id in ids:
            del self.documents[id]
        return BulkWriteResult(items_written=len(ids), failed_items=self.failed)


async def test_opensearch_as_destination(pair: Any):
    source, _ = pair
    search = Search({str(i): {} for i in range(105)})
    query = {"term": {"kind": "x"}}
    result = await _run(source, search, destination_filter=query)
    assert (result.checked, result.deleted, len(search.documents)) == (105, 5, 100)
    assert search.bodies == [{"query": query, "_source": False}]
    search.documents["500"] = {}
    search.failed = ({"id": "500", "status": 403},)
    with pytest.raises(ConnectorDataError, match="403"):
        await _run(source, search)


async def test_opensearch_ids_of_composite_keys(tmp_path: Any):
    source = Database(tmp_path / "a.db", "a INTEGER, b TEXT, PRIMARY KEY (a, b)", [{"a": 1, "b": "é"}])
    from multids.schema import split_document_id

    ids = [split_document_id({"a": a, "b": "é"}, ["a", "b"])[0] for a in (1, 2)]
    search = Search({id: {} for id in ids})
    assert (await _run(source, search, max_share=0.5)).missing == ({"_id": ids[1]},)
    source.close()


async def test_opensearch_as_source(pair: Any):
    _, destination = pair
    search = Search({f"doc {i}": {"id": i} for i in range(105)})
    assert (await _run(search, destination)).deleted == 2
    search.documents["other"] = {}
    destination.write_records("t", _rows(300))
    with pytest.raises(ValueError, match="have no field 'id'"):
        await _run(search, destination)


@pytest.mark.parametrize(
    "options, message",
    [
        ({"max_share": 1.5}, "max_share"),
        ({"batch_size": 0}, "batch_size"),
        ({"key_fields": "id"}, "must be a list"),
        ({"key_fields": []}, "must be a list"),
        ({"key_fields": ["id", "area"], "source_key_fields": ["id"]}, "same number"),
        ({"destination_filter": {"match_all": {}}}, "a condition for SQL"),
        ({"destination_target": "SELECT * FROM t"}, "must be a table"),
        ({"source_target": "SELECT area FROM t"}, "have no field 'id'"),
    ],
)
async def test_wrong_options(pair: Any, options: dict[str, Any], message: str):
    with pytest.raises(ValueError, match=message):
        await _run(*pair, **options)
    assert len(pair[1].ids()) == 107


async def test_unsupported_connectors_and_tables_without_a_key(pair: Any, tmp_path: Any):
    source, destination = pair
    with pytest.raises(ValueError, match="not supported as destination"):
        await _run(source, object())
    with pytest.raises(ValueError, match="needs a query"):
        await _run(object(), destination)
    without_key = Database(tmp_path / "c.db", "id INTEGER", [{"id": 1}])
    with pytest.raises(ValueError, match="pass key_fields"):
        await _run(source, without_key)
    without_key.close()
