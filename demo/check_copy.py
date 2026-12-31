import asyncio

from multids import compare
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://demo:demo@127.0.0.1:3307/shop") as mysql,
        PostgreSQLConnector("postgresql://demo:demo@127.0.0.1:5433/warehouse") as postgres,
    ):
        result = await compare(mysql, postgres, source_target="orders", destination_target="orders")
    print(f"MySQL:      {result.source_records:,} orders")
    print(f"PostgreSQL: {result.destination_records:,} orders")
    print(f"missing {result.missing}, extra {result.extra}, different {result.different}")
    print("The copy is identical" if result.equal else "The copy differs")


asyncio.run(main())
