"""compare() between two SQLite databases, and with a fake OpenSearch."""

from __future__ import annotations

import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from multids import compare, transfer
from multids.comparison import _canonical, _Column
from multids.connectors.sync.sql import SyncSQLConnectorBase
from multids.contracts import SchemaDescription, SchemaField
from multids.schema import map_opensearch_type, map_sql_type

pytest.importorskip("sqlalchemy")
pytestmark = pytest.mark.asyncio

COLUMNS = "id INTEGER PRIMARY KEY, name TEXT, price DOUBLE, area TEXT"


class Database(SyncSQLConnectorBase):
    """A SQLite database with one table, ``t``."""

    def __init__(self, path: Any, rows: Any = (), columns: str = COLUMNS):
        super().__init__(f"sqlite:///{path.as_posix()}")
        self.reads: list[str] = []
        self.on_read: Any = None
        super().execute(f"CREATE TABLE t ({columns})")
        if rows:
            self.write_records("t", rows)

    def read(self, query: str, /, **params: Any) -> Any:
        self.reads.append(query)
        if self.on_read:
            self.on_read(len(self.reads))
        yield from super().read(query, **params)

    def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        columns = list(self.fetch_rows(f"PRAGMA table_info({target})"))
        fields = tuple(SchemaField(c["name"], c["type"], map_sql_type(c["type"])) for c in columns)
        return SchemaDescription(target, "sqlite", fields, tuple(c["name"] for c in columns if c["pk"]))


def _rows(*ids: int, **values: Any) -> list[dict[str, Any]]:
    return [{"id": id, "name": f"ü {id}", "price": id / 10, "area": "x", **values} for id in ids]


@pytest.fixture
def make(tmp_path: Any) -> Any:
    databases: list[Database] = []

    def create(*args: Any, **options: Any) -> Database:
        databases.append(Database(tmp_path / f"{len(databases)}.db", *args, **options))
        return databases[-1]

    yield create
    for database in databases:
        database.close()


def _compare(source: Any, destination: Any, **options: Any) -> Any:
    return compare(source, destination, **{"source_target": "t", "destination_target": "t", **options})


async def test_a_copy_is_equal(make: Any):
    source, destination = make(_rows(*range(1000))), make()
    await transfer(source, destination, source_target="t", destination_target="t")
    result = await _compare(source, destination)
    assert result.equal
    assert (result.source_records, result.destination_records) == (1000, 1000)
    assert result.compared == ("id", "name", "price", "area") and result.not_compared == ()
    # Equal sides are read only once.
    assert len(destination.reads) == 1


async def test_each_kind_of_difference(make: Any):
    source, destination = make(_rows(*range(100))), make(_rows(*range(3, 105)))
    destination.execute("UPDATE t SET name = 'other', price = NULL WHERE id = 50")
    destination.execute("UPDATE t SET name = 'Ü 60' WHERE id = 60")
    result = await _compare(source, destination)
    assert not result.equal
    assert (result.missing, result.extra, result.different, result.duplicates) == (3, 5, 2, 0)
    assert result.missing_keys == ({"id": 0}, {"id": 1}, {"id": 2})
    assert sorted(key["id"] for key in result.extra_keys) == [100, 101, 102, 103, 104]
    first, second = result.differences
    assert (first.key, first.fields) == ({"id": 50}, ("name", "price"))
    assert first.values == {"name": ("ü 50", "other"), "price": (5.0, None)}
    assert (second.key, second.fields) == ({"id": 60}, ("name",))
    assert result.fields == {"name": 2, "price": 1}
    assert "other" not in repr(result)


async def test_the_limit_applies_to_the_examples_and_not_to_the_numbers(make: Any):
    source, destination = make(_rows(*range(300))), make(_rows(*range(100, 500), area="y"))
    result = await _compare(source, destination, limit=2)
    assert (result.missing, result.extra, result.different) == (100, 200, 200)
    assert len(result.missing_keys) == len(result.extra_keys) == len(result.differences) == 2
    assert all(difference.values == {"area": ("x", "y")} for difference in result.differences)
    none = await _compare(source, destination, limit=0)
    assert (none.missing, none.extra, none.different, none.missing_keys) == (100, 200, 200, ())
    assert none.fields == {"area": 200}


async def test_records_that_were_written_twice(make: Any):
    source = make(_rows(1, 2, 3))
    destination = make(_rows(1, 2, 2, 2, 3, 9, 9), columns=COLUMNS.replace(" PRIMARY KEY", ""))
    with pytest.raises(ValueError, match="no primary key was found for 't'; pass key_fields"):
        await _compare(source, destination)
    result = await _compare(source, destination, key_fields=["id"])
    assert (result.duplicates, result.extra, result.missing, result.different) == (2, 1, 0, 0)
    assert result.duplicate_keys == ({"id": 2}, {"id": 9})
    with pytest.raises(ValueError, match="more than one source record has the same id"):
        await _compare(destination, source)


async def test_records_that_change_meanwhile_are_not_reported(make: Any):
    source, destination = make(_rows(*range(10))), make(_rows(*range(10)))

    def change(reads: int) -> None:
        if reads == 1:  # The source was read already.
            for database in (source, destination):
                database.write_records("t", _rows(77))
                database.execute("UPDATE t SET name = 'new' WHERE id = 5")
                database.execute("DELETE FROM t WHERE id = 7")

    destination.on_read = change
    result = await _compare(source, destination)
    assert result.equal and len(destination.reads) == 2


async def test_options_of_the_transfer(make: Any):
    source = make(_rows(1, 2))
    destination = make(
        columns="order_id INTEGER PRIMARY KEY, NAME TEXT, price TEXT, area TEXT, added TEXT DEFAULT 'z'"
    )

    async def shout(record: Any) -> Any:
        return {**record, "name": record["name"].upper()}

    options: dict[str, Any] = {"schema_mapping": {"id": "order_id"}, "transform": shout}
    await transfer(source, destination, source_target="t", destination_target="t", **options)
    result = await _compare(source, destination, **options)
    assert result.equal
    assert result.not_compared == ("added",)
    without = await _compare(source, destination, schema_mapping={"id": "order_id"})
    assert without.fields == {"NAME": 2}
    with pytest.raises(ValueError, match="has no column 'id'; use schema_mapping"):
        await _compare(source, destination)


async def test_chosen_fields_queries_and_filters(make: Any):
    source, destination = make(_rows(1, 2, 3)), make(_rows(2, 3, area="y") + _rows(8, area="z"))
    options: dict[str, Any] = {"source_target": "SELECT * FROM t WHERE id > :low", "source_kwargs": {"low": 1}}
    result = await _compare(
        source, destination, **options, fields=["name", "price"], destination_filter="area <> 'z' AND area <> 'a :b'"
    )
    assert result.equal and result.not_compared == ("area",)
    assert (result.source_records, result.destination_records) == (2, 2)


async def test_lost_digits_are_reported_unless_they_are_allowed(make: Any):
    exact = Decimal("12345678901234.567891")

    class Exact(Database):
        def read(self, query: str, /, **params: Any) -> Any:
            for row in super().read(query, **params):
                yield {**row, "price": exact}

    source, destination = make(_rows(1)), make()
    source.__class__ = Exact
    await transfer(source, destination, source_target="t", destination_target="t")
    result = await _compare(source, destination)
    assert result.fields == {"price": 1}
    assert result.differences[0].values["price"][0] == exact
    assert (await _compare(source, destination, number_tolerance=0.01)).equal
    assert not (await _compare(source, destination, number_tolerance=Decimal("0.0000001"))).equal


async def test_times_that_are_two_hours_off_are_found(make: Any):
    moment = datetime(2024, 7, 1, 10, 30, tzinfo=timezone(timedelta(hours=2)))

    class Moments(Database):
        stored = moment

        def read(self, query: str, /, **params: Any) -> Any:
            for row in super().read(query, **params):
                yield {**row, "at": self.stored}

    columns = "id INTEGER PRIMARY KEY, at DATETIME"
    source, destination = make([{"id": 1}], columns), make([{"id": 1}], columns)
    source.__class__ = destination.__class__ = Moments
    for stored, tolerance, equal in (
        (datetime(2024, 7, 1, 8, 30), None, True),
        (moment.astimezone(timezone.utc), None, True),
        (datetime(2024, 7, 1, 10, 30), None, False),  # The offset was dropped.
        (datetime(2024, 7, 1, 10, 30), timedelta(hours=1), False),
        (datetime(2024, 7, 1, 8, 30, 0, 400_000), None, False),
        (datetime(2024, 7, 1, 8, 30, 0, 400_000), timedelta(seconds=1), True),
        (None, timedelta(days=9), False),
    ):
        destination.stored = stored
        assert (await _compare(source, destination, time_tolerance=tolerance)).equal is equal, stored


async def test_empty_tables(make: Any):
    empty, full = make(), make(_rows(1, 2))
    assert (await _compare(empty, make())).equal
    result = await _compare(empty, full)
    assert (result.source_records, result.extra) == (0, 2)
    result = await _compare(full, empty)
    assert (result.destination_records, result.missing) == (0, 2)


async def test_wrong_arguments(make: Any):
    source, destination = make(_rows(1)), make(columns="id INTEGER PRIMARY KEY, name TEXT")
    wrong: list[tuple[dict[str, Any], str]] = [
        ({}, "has no column 'price'"),
        ({"destination_target": "other"}, "'other' does not exist in the destination"),
        ({"destination_target": "SELECT 1"}, "must be a table or an index"),
        ({"destination_filter": {"match_all": {}}}, "must be a condition for SQL"),
        ({"key_fields": "id"}, "must be lists"),
        ({"fields": "name"}, "fields must be a list"),
        ({"fields": []}, "fields must be a list"),
        ({"fields": ["nome"]}, "has no column 'nome'"),
        ({"id_fields": ["id"]}, "only for the _id"),
        ({"limit": -1}, "limit must not"),
        ({"number_tolerance": -1}, "tolerance must not"),
        ({"time_tolerance": timedelta(-1)}, "tolerance must not"),
    ]
    for options, message in wrong:
        with pytest.raises(ValueError, match=message):
            await _compare(source, destination, **options)
    with pytest.raises(ValueError, match="object is not supported as destination"):
        await _compare(source, object())


class Index:
    """An index that holds the documents as OpenSearch returns them."""

    def __init__(self, documents: dict[str, dict[str, Any]], **types: str):
        self.documents = documents
        self.types = types

    async def search_after(self) -> None: ...

    async def index_exists(self, index: str) -> bool:
        return index == "t"

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        fields = tuple(SchemaField(name, kind, map_opensearch_type(kind)) for name, kind in self.types.items())
        return SchemaDescription(target, "opensearch", fields if target == "t" else ())

    async def read(self, target: str, /, body: Any = None) -> Any:
        wanted = (body or {}).get("_source")
        for id, document in self.documents.items():
            source = {name: value for name, value in document.items() if wanted is None or name in (wanted or ())}
            yield {"_id": id, "_source": source}


async def test_documents(make: Any):
    source = make(_rows(1, 2))
    documents = {str(row["id"]): dict(row) for row in _rows(1, 2)}
    index = Index(documents, id="long", name="text", price="float", area="keyword")
    result = await _compare(source, index)
    assert result.equal and result.compared == ("_id", "id", "name", "price", "area")
    assert (await _compare(source, index, id_fields=["id"])).equal
    documents["2"]["name"] = "other"
    documents["9"] = documents.pop("1")
    result = await _compare(source, index)
    assert (result.missing_keys, result.extra_keys) == (({"_id": "1"},), ({"_id": "9"},))
    assert result.fields == {"name": 1}
    with pytest.raises(ValueError, match="'other' does not exist"):
        await _compare(source, index, destination_target="other")

    back = await _compare(index, source, schema_mapping={"_id": "id"}, fields=["area"])
    assert (back.missing_keys, back.extra_keys, back.different) == (({"id": 9},), ({"id": 1},), 0)


async def test_documents_with_different_fields(make: Any):
    index = Index({"1": {"a": 1}, "2": {"b": "x"}}, a="long", b="text")
    destination = make([{"id": 1, "a": 1}, {"id": 2, "b": "x"}], columns="id INTEGER PRIMARY KEY, a INT, b TEXT")
    options: dict[str, Any] = {"schema_mapping": {"_id": "id"}}
    assert (await _compare(index, destination, **options)).equal
    index.documents["2"]["hidden"] = 1
    with pytest.raises(ValueError, match="have a field 'hidden'; name the fields"):
        await _compare(index, destination, **options)
    assert (await _compare(index, destination, **options, fields=["a", "b"])).equal


@pytest.mark.parametrize(
    "one,other",
    [
        (1.5, Decimal("1.50")),
        (True, 1),
        (100, Decimal("1E+2")),
        (0.0, Decimal("-0.00")),
        (float("nan"), Decimal("NaN")),
        (timedelta(hours=1, microseconds=5), time(1, 0, 0, 5)),
        (b"a", memoryview(b"a")),
        ({"a": [1, None], "b": 2.0}, {"b": 2, "a": [1.0, None]}),
        (uuid.UUID(int=5), str(uuid.UUID(int=5))),
    ],
)
async def test_equal_values(one: Any, other: Any):
    assert _canonical(one) == _canonical(other)


@pytest.mark.parametrize(
    "one,other",
    [
        (None, ""),
        (None, 0),
        ("a", "A"),
        ("a", "a "),
        ("a", "á"),
        ("1", 1),
        (b"a", "a"),
        (2**53, 2**53 + 1),
        (0.1, Decimal("0.1000000000000000055")),
        (float("inf"), float("-inf")),
        (date(2024, 1, 1), date(2024, 1, 2)),
        ([1, 2], [2, 1]),
        ([1, 2], ["1", 2]),
        ({"a": None}, {}),
        (timedelta(days=1), timedelta(days=2)),
    ],
)
async def test_different_values(one: Any, other: Any):
    assert _canonical(one) != _canonical(other)


async def test_differences_between_databases_without_a_meaning():
    def column(stored: str, source: str = "text", backend: str = "postgres", decoded: Any = (False, False)) -> Any:
        fields = [SchemaField("c", kind, map_sql_type(kind)) for kind in (stored, source)]
        return _Column("c", fields[0], fields[1], backend, decoded, (None, None))

    def same(col: Any, expected: Any, stored: Any) -> bool:
        return col.close(col.plain(expected, stored=False), col.plain(stored, stored=True))

    guid = "6F9619FF-8B86-D011-B42D-00C04FC964FF"
    assert same(column("char", "uniqueidentifier"), guid, uuid.UUID(guid))
    assert not same(column("char"), guid, guid.lower())
    assert same(column("character"), "ab   ", "ab") and not same(column("text"), "ab   ", "ab")
    assert same(column("json"), '{"a":1.0,"b":[]}', '{"b": [], "a": 1}')
    assert not same(column("json"), '{"a": 1}', '{"a": "1"}')
    assert not same(column("json"), "null", None)
    # psycopg2 returns the text 5 for the JSON "5", and the other drivers return it with quotes.
    assert same(column("jsonb", "json", decoded=(True, False)), "5", '"5"')
    assert not same(column("jsonb", "json", decoded=(True, False)), "5", "5")
    assert same(column("real"), 0.1, 0.10000000149011612)
    assert same(column("float", backend="sql"), 123456.789, 123457.0)
    assert not same(column("float", backend="mssql"), 123456.789, 123457.0)
