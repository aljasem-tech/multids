import asyncio

from multids import create_table, transfer
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector


def show(p):
    if p.batches_written % 10 == 0:
        print(f"{p.records_copied:>9,} orders copied", flush=True)


async def main():
    async with (
        MySQLConnector("mysql+asyncmy://demo:demo@127.0.0.1:3307/shop") as mysql,
        PostgreSQLConnector("postgresql://demo:demo@127.0.0.1:5433/warehouse") as postgres,
    ):
        await create_table(mysql, postgres, source_target="orders", destination_target="orders")
        result = await transfer(
            mysql,
            postgres,
            source_target="SELECT * FROM orders ORDER BY id",
            destination_target="orders",
            write_mode="upsert",
            checkpoint_path="orders.checkpoint.json",
            resume=True,
            progress=show,
        )
    print(f"Done: {result.records_copied:,} orders copied in this run")


asyncio.run(main())
