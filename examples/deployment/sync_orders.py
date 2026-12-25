"""Copy new and changed orders from MySQL to PostgreSQL. Run it on a schedule."""

import asyncio
import logging
import os
import signal

from multids import sync_changes
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector
from multids.secret_providers import FileSecret

SECRETS = os.environ.get("SECRETS_DIR", "/run/secrets")
STATE = os.environ.get("STATE_DIR", "/state")

# The passwords are files, so a changed password is used without a restart.
mysql_url = FileSecret(f"{SECRETS}/mysql_password", template="mysql+asyncmy://sync:{value}@mysql:3306/shop")
postgres_url = FileSecret(f"{SECRETS}/postgres_password", template="postgresql://sync:{value}@postgres:5432/shop")


async def main() -> None:
    # Containers are stopped with SIGTERM. The state is saved after each batch, so the next run continues there.
    task = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)

    async with MySQLConnector(mysql_url) as mysql, PostgreSQLConnector(postgres_url) as postgres:
        result = await sync_changes(
            mysql,
            postgres,
            source_target="orders",
            destination_target="orders",
            cursor_field="changed_at",
            state_path=f"{STATE}/orders.json",
        )
    logging.info("copied %s orders", result.records_copied)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
