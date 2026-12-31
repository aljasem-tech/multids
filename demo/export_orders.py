import asyncio
import sys

from multids.connectors.local import LocalConnector
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.s3 import S3Connector
from multids.jsonlines import write_json_lines

QUERY = "SELECT * FROM orders ORDER BY id LIMIT 10000"


async def main(where):
    async with PostgreSQLConnector("postgresql://demo:demo@127.0.0.1:5433/warehouse") as postgres:
        if where == "s3":
            store, target = S3Connector(region_name="eu-central-1"), ("my-bucket", "orders.jsonl")
        else:
            store, target = LocalConnector(base_path="."), ("orders.jsonl",)
        async with store:
            count = await write_json_lines(store, postgres.read(QUERY), *target)
    print(f"{count:,} orders -> {where}: {'/'.join(target)}")


asyncio.run(main(sys.argv[1]))
