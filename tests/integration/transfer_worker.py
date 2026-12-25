"""Run a transfer in its own process, so a test can kill it. Used by test_transfer_integration.py."""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from sql_backends import connect  # noqa: E402

from multids.workflows import transfer  # noqa: E402


async def main() -> None:
    source_backend, destination_backend, source_table, destination_table, checkpoint, crash_after = sys.argv[1:]
    source, destination = connect(source_backend), connect(destination_backend)
    upsert = destination.upsert
    batches = 0

    async def upsert_then_crash(*args, **kwargs):
        """Die after the commit, but before the checkpoint is saved."""
        nonlocal batches
        result = await upsert(*args, **kwargs)
        batches += 1
        if batches == int(crash_after):
            os._exit(9)
        return result

    destination.upsert = upsert_then_crash
    await transfer(
        source,
        destination,
        source_target=f"SELECT * FROM {source_table} ORDER BY id",
        destination_target=destination_table,
        batch_size=50,
        checkpoint_path=checkpoint,
        resume=True,
        write_mode="upsert",
    )
    await source.close()
    await destination.close()


asyncio.run(main())
