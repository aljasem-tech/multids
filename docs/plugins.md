# Write your own connector

A connector for another backend can live in its own package. `transfer` and the other workflows accept it like a
built-in one, because they only look at its methods.

## The methods a connector needs

| Method                                     | Needed for                                                        |
|--------------------------------------------|-------------------------------------------------------------------|
| `close()`, `ping()`                        | Every connector                                                   |
| `read(source, **params)`                   | A source of `transfer`; yields records as dictionaries            |
| `bulk_write(target, records, **kwargs)`    | A destination of `transfer`; returns a `BulkWriteResult`          |
| `upsert(target, records, **kwargs)`        | `transfer(write_mode="upsert")`; must replace records with the same key |
| `discover_schema(target)`                  | Optional; enables type conversion and renaming by schema          |
| `capabilities`                             | A `Capabilities` object that says what the connector supports     |

Raise only errors from `multids.errors`, and never catch `asyncio.CancelledError` without raising it again.

## A complete example

This connector keeps its records in memory:

```python
import asyncio

from multids import transfer
from multids.contracts import BulkWriteResult, Capabilities
from multids.interfaces import AsyncConnectorContext, Connector
from multids.plugins import create_connector, register_connector


@register_connector("memory", backend="memory")
class MemoryConnector(AsyncConnectorContext, Connector):
    capabilities = Capabilities(read=True, write=True, bulk_write=True, upsert=True)

    def __init__(self):
        self.tables = {}

    async def ping(self):
        return True

    async def close(self):
        pass

    async def read(self, source, /, **params):
        for record in list(self.tables.get(source, {}).values()):
            yield dict(record)

    async def bulk_write(self, target, records, /, **kwargs):
        records = [dict(record) for record in records]
        self.tables.setdefault(target, {}).update({record["id"]: record for record in records})
        return BulkWriteResult(items_written=len(records))

    upsert = bulk_write


async def main():
    async with create_connector("memory") as source, create_connector("memory") as destination:
        await source.bulk_write("numbers", [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}])
        result = await transfer(source, destination, source_target="numbers", destination_target="copy")
        assert result.records_copied == 2
        assert destination.tables["copy"] == source.tables["numbers"]


asyncio.run(main())
```

`@register_connector` makes the connector available by name in the current program.

## Publish it as a package

Declare the class as an entry point in the `pyproject.toml` of your package:

```toml
[project]
name = "multids-memory"
version = "0.1.0"
dependencies = ["multids"]

[project.entry-points."multids.connectors"]
memory = "multids_memory:MemoryConnector"
```

Users install the package and load all installed connectors once at startup:

```python
from multids.plugins import discover_connectors, list_connectors

discover_connectors()
print(sorted(list_connectors()))
```

A built-in connector always keeps its name; an entry point with the same name is ignored. An entry point that cannot be
imported is skipped as well, so check `list_connectors()` if yours is missing.
