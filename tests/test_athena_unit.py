import pytest


class DummyClient:
    def __init__(self):
        self._started = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def start_query_execution(self, **kwargs):
        return {"QueryExecutionId": "qid-123"}

    async def get_query_execution(self, QueryExecutionId=None):  # noqa: N803
        return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

    async def get_query_results(self, QueryExecutionId=None, NextToken=None):  # noqa: N803
        # header + two rows
        return {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "col1"}, {"Name": "col2"}]},
                "Rows": [
                    {"Data": [{"VarCharValue": "col1"}, {"VarCharValue": "col2"}]},
                    {"Data": [{"VarCharValue": "r1c1"}, {"VarCharValue": "r1c2"}]},
                    {"Data": [{"VarCharValue": "r2c1"}, {"VarCharValue": "r2c2"}]},
                ],
            }
        }


class DummyAioboto3:
    def Session(self):  # noqa: N802
        class DummySession:
            def client(self, service_name, region_name=None):
                assert service_name == "athena"
                return DummyClient()

        return DummySession()


@pytest.mark.asyncio
async def test_athena_query_stream(monkeypatch):
    # patch aioboto3 client factory
    monkeypatch.setitem(__import__("sys").modules, "aioboto3", DummyAioboto3())
    # Alternative patch: place a module named aioboto3 in sys.modules
    import sys

    sys.modules["aioboto3"] = DummyAioboto3()

    from multids.connectors.athena import AthenaConnector

    a = AthenaConnector()
    rows = []
    async for r in a.query_stream("SELECT 1"):
        rows.append(r)

    assert len(rows) == 2
    assert rows[0]["col1"] == "r1c1"


def test_athena_only_leaves_out_the_header():
    from multids.connectors.athena import result_columns, result_records

    def page(*rows):
        cells = [[{} if value is None else {"VarCharValue": value} for value in row] for row in rows]
        columns = [{"Name": "name"}, {"Name": "id"}]
        return {"ResultSetMetadata": {"ColumnInfo": columns}, "Rows": [{"Data": row} for row in cells]}

    columns = result_columns(page())
    assert columns == ["name", "id"]
    first = list(result_records(page(("name", "id"), ("name", "1"), (None, "2")), columns, is_first=True))
    assert first == [{"name": "name", "id": "1"}, {"name": None, "id": "2"}]
    # A later page has no header, so a row that looks like one is data.
    assert list(result_records(page(("name", "id")), columns, is_first=False)) == [{"name": "name", "id": "id"}]
    # The result of SHOW TABLES has no header at all.
    assert list(result_records(page(("a", "b")), columns, is_first=True)) == [{"name": "a", "id": "b"}]


def test_athena_uses_the_database_and_output_location_of_the_connector():
    import asyncio

    from multids.connectors.athena import AthenaConnector

    calls = []

    class Client(DummyClient):
        async def start_query_execution(self, **kwargs):
            calls.append(kwargs)
            return {"QueryExecutionId": "q"}

    connector = AthenaConnector(database="sales", output_location="s3://b/p/")
    connector._client = Client()

    async def main():
        await connector.start_query("SELECT 1")
        await connector.start_query("SELECT 1", database="other", output_location="s3://c/")

    asyncio.run(main())
    assert [call["QueryExecutionContext"]["Database"] for call in calls] == ["sales", "other"]
    assert [call["ResultConfiguration"]["OutputLocation"] for call in calls] == ["s3://b/p/", "s3://c/"]
