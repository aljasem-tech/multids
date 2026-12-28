# Data movement workflows

`multids.workflows` provides the small amount of orchestration needed to make connectors useful together. It does not
create or close connectors; callers retain ownership of their lifecycle and credentials.

The shorter examples below use `local`, `s3`, `mysql`, `postgres` and `opensearch` for connectors that already exist. For
complete programs, see [Transfer recipes](recipes.md).

## Copy an object without buffering it

`copy_stream` passes the source byte stream straight into the destination writer. `source_args` and `destination_args`
are the positional arguments each connector expects after the stream argument.

```python
from multids.connectors.local import LocalConnector
from multids.connectors.s3 import S3Connector
from multids.workflows import copy_stream

local = LocalConnector(base_path="./exports")
s3 = S3Connector(region_name="eu-central-1")

result = await copy_stream(
    local,
    s3,
    source_args=("daily/events.jsonl",),
    destination_args=("my-bucket", "exports/events.jsonl"),
)
print(result.bytes_copied, result.chunks_copied)
```

The example is equally useful for S3-to-local copies; swap the connectors and arguments. The entire object is never held
in memory by the workflow helper.

## Transform and batch records

Record helpers accept either an `Iterable` or an `AsyncIterable`. Mapping and filtering accept normal or async
functions. `concurrency` bounds active async work and still preserves source order.

```python
from multids.workflows import batch_records, filter_records, map_records

async def enrich(row):
    return {**row, "normalized": row["name"].strip().lower()}

rows = [{"name": "Alice"}, {"name": "Bob"}, {"name": " "}]
enriched = map_records(rows, enrich, concurrency=10)
valid = filter_records(enriched, lambda row: bool(row["normalized"]))

async def write_batch_somewhere(batch):
    ...  # forward each batch to a destination connector

async for batch in batch_records(valid, size=500):
    await write_batch_somewhere(batch)
```

## Practical destinations

Wrap a connector-specific bulk operation in a small batch writer and use
`copy_records` to obtain a success summary.

```python
from multids.workflows import copy_records

# Athena -> SQL
async def insert_rows(batch):
    await mysql.bulk_insert("events", batch)

summary = await copy_records(athena.query_stream("SELECT * FROM events"), insert_rows)

# SQL -> OpenSearch
async def index_rows(batch):
    await opensearch.bulk_index("events", batch)

summary = await copy_records(mysql.fetch_rows("SELECT * FROM events"), index_rows, batch_size=500)
```

### JSON Lines from object storage to OpenSearch

```python
from multids.jsonlines import read_json_lines
from multids.workflows import copy_records

async def index_rows(batch):
    await opensearch.bulk_index("events", batch)

records = read_json_lines(s3, "my-bucket", "exports/events.jsonl")
summary = await copy_records(records, index_rows, batch_size=500)
```

`write_json_lines` does the opposite, and `JsonLinesSource` is a source for `transfer()`. They also work with Azure Blob
Storage, Google Cloud Storage and local files.

## Transfer a table and resume after a failure

`transfer` reads records from one connector and writes them to another. It converts values to the destination's column
types, writes in batches, and saves its position after each batch.

```python
from multids import transfer

result = await transfer(
    mysql,
    postgres,
    source_target="SELECT * FROM orders ORDER BY id",
    destination_target="orders",
    batch_size=1_000,
    checkpoint_path="orders.checkpoint.json",
    resume=True,
    write_mode="upsert",
)
print(result.records_copied)
```

If the process stops, run the same code again. Three things together make sure that no record is lost or duplicated:

- **`ORDER BY` a unique column.** A resumed transfer skips records by position, so the order must not change.
- **`resume=True` with a `checkpoint_path`.** Without `resume=True`, the transfer starts again and deletes the checkpoint.
- **`write_mode="upsert"` with a primary key on the destination.** The process can stop after a batch was committed but
  before the checkpoint was saved. That batch is written again on resume, and an upsert makes this harmless. For another
  key, pass `destination_kwargs={"conflict_columns": ["order_no"]}`.

A damaged checkpoint file raises `ValueError` instead of silently starting again.

### How values are converted

- Exact decimals stay exact. Values that would lose data, such as `3.7` for an integer column, are passed on unchanged,
  so the database decides whether to accept them.
- Dates and times are converted to UTC when only one side stores a UTC offset. A time without an offset is taken as UTC.
- JSON columns accept dictionaries and lists. MySQL, SQL Server and async PostgreSQL return JSON as text; sync
  PostgreSQL returns Python objects.
- OpenSearch receives decimals as numbers, dates as ISO 8601 text and binary values as Base64 text.

## Create the destination table

With `create_table=True`, `transfer` and `sync_changes` create the destination table if it does not exist. The source must
be the name of a table, and both sides PostgreSQL, MySQL or SQL Server:

```python
from multids import transfer

result = await transfer(
    mysql,
    postgres,
    source_target="orders",
    destination_target="orders",
    create_table=True,
    write_mode="upsert",
)
```

To see the statement first, or to create the table separately, call `create_table`:

```python
from multids import create_table

preview = await create_table(
    mysql,
    postgres,
    source_target="orders",
    destination_target="orders",
    column_types={"total": "NUMERIC(12, 2)"},
    dry_run=True,
)
print(preview.sql)
```

- **An existing table is never changed or dropped**, even if its columns differ.
- **Copied:** the names and types of the columns, which of them can be empty, and the primary key. **Not copied:** indexes,
  foreign keys, defaults, checks and generated values. Add what you need before you use the table.
- **Every type can hold the values of the source.** Some are therefore larger: `INT UNSIGNED` of MySQL becomes `BIGINT`,
  and text columns get twice the length in SQL Server, which counts an emoji as two characters.
- **If no type is certain, `ValueError` names the column**, for example for arrays, or for a `NUMERIC` without precision that
  goes to MySQL. Choose the type with `column_types`.
- **Text in the primary key** is compared exactly in MySQL and SQL Server, so `a` and `A` stay two records. It holds up to
  768 characters in MySQL and 450 in SQL Server, or 255 and 450 if the source has no limit. Longer values raise an error.
- `primary_key=["order_no"]` sets another key, for example if the source has none. An upsert needs one.

In `transfer` and `sync_changes`, set these options with a dictionary:
`create_table={"primary_key": ["order_no"], "column_types": {"total": "NUMERIC(12, 2)"}}`.

## When the source gets a new column

By default, multids sends every field to the database. If the destination table has no such column, the database rejects the
record and the transfer stops. Choose something else with `on_new_column`, in `transfer`, `sync_changes` and jobs:

| Value | What happens with a field that has no column |
|-------|----------------------------------------------|
| `"error"` | `ValueError` names it before the record is written. |
| `"ignore"` | It is left out, and named in `result.ignored_columns`. |
| `"add"` | The column is added first, and named in `result.added_columns`. |

`"add"` needs a table as source, not a query, the same databases as `create_table`, and no `transform`. To see or run the
statement yourself, call `add_columns`:

```python
from multids import add_columns

changes = await add_columns(
    mysql,
    postgres,
    source_target="orders",
    destination_target="orders",
    dry_run=True,
)
print(changes.sql, changes.unused, changes.unsuitable)
```

- **Records that are already in the copy have no value in a new column** until they are copied again. `sync_changes` copies
  only records whose `cursor_field` changed. To fill the column, delete the state file and run it once more.
- **Nothing is ever dropped or changed.** If the source loses a column, the old one stays, and new records have no value in
  it. If it must not be empty, the database rejects them: allow empty values, or drop the column.
- **A column that has become too small is not changed.** `changes.unsuitable` names the column and the reason, for example
  after `VARCHAR(20)` became `VARCHAR(200)` in the source. Change its type in the destination yourself.
- A renamed column is a new one for multids. Rename it in the destination, too, or use `schema_mapping`.

## Copy only what has changed

`sync_changes` copies the records that are new or changed since its last run. Run it as often as you like:

```python
from multids import sync_changes

result = await sync_changes(
    mysql,
    postgres,
    source_target="orders",
    destination_target="orders",
    cursor_field="created_at",
    state_path="orders.state.json",
)
print(result.records_copied)
```

The first run copies everything. The last value of `cursor_field` is saved in `state_path` after each batch, and the next
run starts there.

- **The field must grow with every change**, like `updated_at` or a version number. Add an index for it.
- **Not found:** deleted records (see the next section), and changes that leave the field as it is or empty.
- **Long transactions:** a record gets its time when it is changed but is visible only after the commit. If transactions
  can overlap a run, pass `overlap=timedelta(minutes=10)` to copy the last minutes again. Upserts make that harmless.
- **The source** is a table or an OpenSearch index. It can also be a query with the placeholder `:since`, which needs
  `initial`: `SELECT * FROM orders WHERE created_at >= :since ORDER BY created_at`.

## Remove what was deleted

`sync_deletions` compares the keys of both sides and deletes the records from the destination that are no longer in the
source. Run it after `sync_changes`, for example once a day, and not at the same time:

```python
from multids import sync_deletions

preview = await sync_deletions(
    mysql, postgres, source_target="orders", destination_target="orders", dry_run=True
)
print(f"{len(preview.missing)} of {preview.checked} would be deleted", preview.missing[:10])

result = await sync_deletions(mysql, postgres, source_target="orders", destination_target="orders", max_share=0.05)
print(result.deleted)
```

The destination is a SQL table or an OpenSearch index. It must hold only records of this source; otherwise, limit the
comparison with `destination_filter="region = 'EU'"`, or with a query for OpenSearch.

**What protects your data**

- If more than `max_share` of the records would go (10% by default), nothing is deleted and `DeletionLimitError` is
  raised. An empty source therefore deletes nothing.
- If both sides have no key in common, nothing is deleted, whatever `max_share` is. That points to a wrong key field.
- Before deleting, all keys of the source are read a second time to confirm that the records are gone.
- Keys that a database could consider equal, such as `a` and `A` or `7` and `007`, count as equal. In rare cases, a
  deleted record stays because of this.

**Keys:** the primary key of the destination, or `_id` for OpenSearch, is used. For others, pass `key_fields`, and
`source_key_fields` if they have other names in the source. Keys can be numbers, text, UUIDs, dates or bytes. Times and
floating point numbers raise `ValueError`, because databases round them differently.

**Cost:** each run reads all keys of both sides, and holds those of the destination in memory: about 300 MB for one
million records.

**A query as source** must return every record that belongs into the destination. If a filter in the query leaves some
out, they are deleted.

## Compare source and destination

`compare` reads both sides, changes nothing, and tells you whether the copy is right:

```python
from multids import compare

result = await compare(mysql, postgres, source_target="orders", destination_target="orders")
if not result.equal:
    print(result.missing, "missing,", result.extra, "extra,", result.different, "different")
    print(result.fields)  # how many records differ in each field
    print(result.missing_keys[:10], result.differences[:10])
```

It converts each source record as `transfer` does and compares the result with what is stored. So pass the same
`schema_mapping`, `field_types`, `auto_convert` and `transform` as for the transfer. The source is a table, an index, a
query or a `ParquetSource`; the destination is a SQL table or an OpenSearch index.

**What counts as equal**

- The same value in another type: `1.5` and `Decimal("1.50")`, a UUID and its text, JSON with another order of keys, or the
  same moment with another offset. As everywhere in `multids`, times without an offset are taken as UTC.
- Columns of single precision, such as `REAL`, are compared with six digits, because not every driver returns more.
- Everything else must be the same, including upper and lower case and accents. Values that the destination could not store
  exactly are reported, for example microseconds in a `DATETIME` of SQL Server. To accept them, set `time_tolerance`
  (a `timedelta`) or `number_tolerance`.

**Records that change meanwhile:** if there are differences, both sides are read a second time, and only what still differs
is reported. For a table with many changes, compare up to a point in time: use a query as `source_target`, and the same
condition as `destination_filter`.

**Keys:** the primary key of the destination is used, or `_id` for OpenSearch. For others, pass `key_fields`, as the
destination names them. If the `_id` was formed from other fields than `id`, name them in `id_fields`.

**Memory and logs:** the keys and a hash of each record are held in memory, not the records. A million records need about
165 MB, or 560 MB if all of them differ. `result.differences` holds the values that differ, but printing the result
does not show them. There are at most 100 examples of each kind; change that with `limit`.

`compare` does not repair anything. Use `transfer` with `write_mode="upsert"` for missing and different records, and
[`sync_deletions`](#remove-what-was-deleted) for extra ones.

## Parquet files

`ParquetSource` makes Parquet files in object storage or on disk a source for `transfer`:

```python
from multids import transfer
from multids.connectors.local import LocalConnector
from multids.parquet import ParquetSource, write_parquet

local = LocalConnector()
await write_parquet(local, [{"id": number, "name": f"name {number}"} for number in range(10, 20)], "events.parquet")

result = await transfer(
    ParquetSource(local),
    postgres,
    source_target="events.parquet",
    destination_target="events",
)
```

With `create_table=True`, the destination table gets the columns of the file. A Parquet file has no primary key, so name it if
the table needs one: `create_table={"primary_key": ["id"]}`.

For S3, use `ParquetSource(s3, "my-bucket")`. In the other direction, write a query to a file with
`await write_parquet(s3, postgres.stream_records("SELECT * FROM events"), "my-bucket", "events.parquet")`. See
[Usage](usage.md#parquet-files) for the types of the columns.

## Large writes

`write_records`, `bulk_write` and `bulk_insert` read their input in batches, so a generator with millions of records
does not have to fit in memory. The SQL connectors write all batches of one call in a **single transaction**: a failure
leaves none of them in the table. The connector's `timeout` applies to each batch, not to the whole write.

A very large transaction can strain the database. To commit after every batch instead, use `transfer` or `copy_records`.

`upsert` loads all of its input into memory; use `transfer(..., write_mode="upsert")` for large inputs.

## Failures, cancellation, and checkpoints

The helpers propagate exceptions and `asyncio.CancelledError`; they do not silently retry or swallow a failed
destination write. A failed stream may leave a partial destination object, while records in batches submitted before the
failure remain written. Use idempotent destination writes where possible.

For uploads to S3, Azure and Google Cloud that can continue, pass `checkpoint_path` and `resume` through
`destination_kwargs` in `copy_stream`, and copy the same source again after a failure. Parts that are stored already are
compared with the source and not sent again. Without a checkpoint, a failed upload to S3 is removed.

Both `copy_stream` and `copy_records` accept an optional `checkpoint` callback that is invoked with the cumulative
result after each chunk/batch. Use it to persist a resume offset for your own destination:

```python
from multids.workflows import copy_records

async def write_batch(batch):
    ...  # write the batch to its destination

async def save_offset(result):
    ...  # persist result.records_copied somewhere durable

records = ({"id": number} for number in range(2_000))
summary = await copy_records(records, write_batch, batch_size=500, checkpoint=save_offset)
```

Retries and per-attempt timeouts are handled by the connectors themselves (see `multids.reliability`): read and
statement operations are retried with exponential backoff on transient failures, while non-idempotent bulk writes
(`bulk_insert`, `write_records`) are bounded by a timeout but not retried, to avoid duplicating rows.
