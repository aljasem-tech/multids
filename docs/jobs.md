# Jobs without code

Describe your databases and transfers in a file, and run them with `multids run`. This suits schedulers such as cron,
Docker or Kubernetes. The [Quickstart](quickstart.md) shows a complete example.

```yaml
connectors:
  shop:
    type: mysql
    settings:
      url: mysql+asyncmy://sync:${SHOP_PASSWORD}@shop.example.com:3306/shop
  warehouse:
    type: postgres
    settings:
      dsn: postgresql://sync:${WAREHOUSE_PASSWORD}@warehouse.example.com:5432/warehouse

jobs:
  orders:
    type: sync_changes
    source: shop
    destination: warehouse
    source_target: orders
    destination_target: orders
    cursor_field: changed_at
    state_path: /var/lib/multids/orders.json
    create_table: true
  deleted-orders:
    type: sync_deletions
    source: shop
    destination: warehouse
    source_target: orders
    destination_target: orders
```

## Commands

| Command | What it does |
|---------|--------------|
| `multids check jobs.yaml` | Tests every connector and whether the tables of the jobs exist, and explains what is wrong. It changes nothing. |
| `multids run jobs.yaml` | Runs all jobs in the order of the file. A job that fails does not stop the others. |
| `multids run jobs.yaml orders` | Runs one job. `shop/customers` runs one table of a job with [many tables](#many-tables). |
| `multids run jobs.yaml --parallel 4` | Copies up to four tables of a job with many tables at once. |
| `multids compare jobs.yaml` | [Compares source and destination](#compare) of the jobs that copy records, or of one job. It changes nothing. |
| `multids run jobs.yaml --dry-run` | Reads and converts all records and shows how many would be copied or deleted, and the statement for a new table. It changes nothing, not even the state file. |

Results go to the standard output, and errors to the standard error output. The exit code tells a scheduler what
happened:

| Exit code | Meaning | Is another attempt useful? |
|-----------|---------|----------------------------|
| 0 | Everything worked. | |
| 1 | A job or a check failed, or `compare` found differences. The other jobs ran. | Yes, if the reason was temporary |
| 2 | The command or the file is wrong. No job ran. | No |
| 130, 143 | Stopped with Ctrl+C or `SIGTERM`. | Yes, the next run continues |

## Monitoring

With `--output json`, `run` and `compare` print one JSON object per job and line, for a log system or a script:

```json
{"job": "orders", "type": "sync_changes", "status": "ok", "dry_run": false, "attempts": 1, "records": 1204, "duration_seconds": 3.412, "finished_at": "2026-12-28T04:00:07+00:00"}
```

`status` is `ok`, `failed` or `stopped`, and `error` holds the reason of a failure. For `sync_deletions`, `records` are the
deleted records and `checked` those that were compared. Passwords are replaced by `***`. A wrong file or command is reported
as text on the standard error output, with the exit code 2.

## Compare

`multids compare jobs.yaml` proves that a copy is right:

```text
orders: 3 missing, 1 different; the source has 5,120 records and the destination 5,117, compared in 0.9 s
  different fields: total (1)
  missing: {'id': 5118}
  missing: {'id': 5119}
  missing: {'id': 5120}
  different: {'id': 17}: total
```

It compares [what the job would write](workflows.md#compare-source-and-destination) with what is stored. The output contains
keys, but no other values unless you add `--show-values`. Run it after `multids run`: records that changed since then are
differences, too. If deleted records are not removed by a `sync_deletions` job, they are reported as extra.

A job can have options for the comparison:

```yaml
    compare:
      key_fields: [order_no]       # if the destination table has no primary key
      fields: [order_no, total]    # compare only these
      time_tolerance: 1s           # if the destination rounds times
      number_tolerance: 0.01
      destination_filter: "region = 'EU'"
```

## Connectors

A job reads from `mysql`, `postgres`, `mssql`, `athena`, `opensearch` or a [file](#files), and writes to all of
them except `athena`. The settings are the parameters of the connector:

| Type | Usual settings |
|------|----------------|
| `mysql` | `url`: `mysql+asyncmy://user:password@host:3306/database` |
| `postgres` | `dsn`: `postgresql://user:password@host:5432/database` |
| `mssql` | `dsn`: an ODBC connection string, such as `DRIVER={ODBC Driver 18 for SQL Server};SERVER=host,1433;DATABASE=shop;UID=user;PWD=password` |
| `opensearch` | `base_url`, `basic_auth_username`, `basic_auth_password` or `api_key` |
| `s3` | `region_name`, `endpoint_url`. The credentials come from the environment, as for other AWS tools. |
| `azure_blob` | `connection_string`, or `account_url` and `credential` |
| `gcs` | `project`, `credentials_path` |
| `local` | `base_path`: the directory of the files |
| `athena` | `region_name`, `workgroup`, `database`, `output_location` |

**Passwords** do not belong into the file. Use `${NAME}` for an environment variable, or `${NAME:default}` with a default
value. If a password contains characters such as `@` or `/`, they must be escaped in a URL. A
[secret provider](usage.md#passwords-that-change) does that for you, and reads from files, AWS or Vault:

```yaml
settings:
  url:
    secret: file # or aws, vault, environment
    path: /run/secrets/shop_password
    template: mysql+asyncmy://sync:{value}@shop.example.com:3306/shop
```

## Jobs

Every job needs `type`, `source`, `destination`, `source_target` and `destination_target`, or [`tables`](#many-tables) instead of
the targets. A source target is the name of a
table or index, or a query. Everything else is optional unless the table says so, and works like the parameter of the same
name in Python:

| Type | Options |
|------|---------|
| [`transfer`](workflows.md) | `write_mode` (`insert` or `upsert`), `checkpoint_path`, `validation_mode` |
| [`sync_changes`](workflows.md#copy-only-what-has-changed) | `cursor_field` and `state_path` (both required), `initial`, `overlap`, `write_mode` |
| `transfer` and `sync_changes` | [`create_table`](workflows.md#create-the-destination-table), [`on_new_column`](workflows.md#when-the-source-gets-a-new-column), `schema_mapping`, `field_types`, `batch_size`, `concurrency`, `auto_convert`, `destination_kwargs`, `source_kwargs` |
| `transfer` and `sync_changes` to a database | [`compare`](#compare) |
| All | [`timeout`, `retries`](#timeouts-and-retries) |
| [`sync_deletions`](workflows.md#remove-what-was-deleted) | `max_share`, `key_fields`, `source_key_fields`, `destination_filter`, `batch_size`, `source_kwargs` |

- **`transfer` copies everything in each run.** With `checkpoint_path`, an interrupted run continues where it stopped, and the
  file is removed at the end. This needs a query with `ORDER BY` a unique column. Use `write_mode: upsert` if the
  destination already has the records.
- **`overlap`** is a time such as `30s`, `10m`, `2h` or `1d`, or a number if the cursor is one.
- **`initial`** can be a time without quotes: `initial: 2024-01-31 00:00:00`.
- **`create_table`** is `true`, or has options: `create_table: {primary_key: [order_no], column_types: {total: "NUMERIC(12, 2)"}}`.
- **`on_new_column`** is `error`, `ignore` or `add`. `multids check` names the columns that differ, and shows the statement that
  `add` would run.
- **OpenSearch as source** returns the fields of each document, and its ID as `_id`. Rename it for a SQL table with
  `schema_mapping: {_id: id}`.

### Many tables

With `tables`, one job does the same for many tables of a database:

```yaml
jobs:
  shop:
    type: sync_changes
    source: shop
    destination: warehouse
    tables: ["*"]                          # or names: [orders, customers, "invoice_*"]
    exclude: ["tmp_*", sessions]
    destination_target: staging.{table}    # the default is {table}
    cursor_field: updated_at
    state_path: /var/lib/multids/{table}.json
    create_table: true
    on_new_column: add
```

- **Patterns:** `*` stands for any characters and `?` for one. Upper and lower case are the same. A name without a schema means
  the default schema; `sales.*` means all tables of another one. Views are only copied if you write their full name.
- **`{table}`** stands for the name of the table. `destination_target`, `state_path` and `checkpoint_path` must contain it,
  because each table needs its own. All other options are the same for every table. If a table needs others, exclude it and
  give it its own job.
- **Each table is reported on its own**, as `shop/orders`, or with `"table": "orders"` in the JSON output. It also has its own
  lock, `timeout` and `retries`. A table that fails does not stop the others. New tables are found in every run.
- **`multids check` lists the tables** and names those that cannot be copied, for example because they have no primary key.
- **Names** are quoted, so a table can be called `order`. If the destination is PostgreSQL and the source another database,
  the new names are in lower case.
- **`--parallel N`** copies several tables at once. It helps most if the databases are slow to answer. If they are not, one
  Python process soon does as much as it can: in our test with two local databases, four tables at once were about 25%
  faster than one, and eight not faster than four. Each needs about 4 MB more memory. The number never exceeds what
  `pool_max_size` of the connectors allows. Jobs always run one after the other.

### Timeouts and retries

```yaml
    timeout: 30m
    retries: 3
```

- **`timeout`** stops a job that takes longer. It applies to each attempt.
- **`retries`** is how often a job is tried again after a timeout or an error of a database or the network. The first pause is
  5 seconds, and each one is twice as long as the one before, up to 5 minutes. Wrong options and values are not tried again.
- A job continues where it stopped: `sync_changes` always, and `transfer` with `checkpoint_path`.
- A job that copies into a database with `write_mode: insert` cannot have `retries`, because another attempt could store
  records twice. Use `upsert`.

### One run at a time

If a job is started while it is still running, the second run fails with the exit code 1 and changes nothing. This uses a lock
of the operating system, so nothing has to be cleaned up after a crash.

The lock is a file next to `state_path` or `checkpoint_path`. It therefore also works between containers that share this
directory, if the file system supports locks. Jobs without such a file are only protected on the same computer. On
Kubernetes, also set `concurrencyPolicy: Forbid`. The `.lock` files are empty or a few bytes long, and stay.

## Files

A `transfer` job can read a file, or write one. The target is `bucket/path/name.parquet`, or a path for `local`. The ending
decides about the format:

- **Parquet** (`.parquet`) keeps the types of the columns. It needs `multids[parquet]`.
- **[JSON Lines](#json-lines-files)** (`.jsonl` or `.ndjson`) has one JSON object in each line.

### Parquet files

```yaml
connectors:
  warehouse:
    type: postgres
    settings: {dsn: "${WAREHOUSE}"}
  storage:
    type: s3
    settings: {region_name: eu-central-1}

jobs:
  export-orders:
    type: transfer
    source: warehouse
    destination: storage
    source_target: SELECT * FROM orders WHERE total > 0
    destination_target: my-bucket/exports/orders.parquet
  load-orders:
    type: transfer
    source: storage
    destination: warehouse
    source_target: my-bucket/exports/orders.parquet
    destination_target: orders_copy
    create_table: {primary_key: [id]}
```

- **A file is always written as a whole**, and replaces the one with the same name. It appears when it is complete, so a
  run that fails leaves the old one. Such a job can have `retries`, but no `checkpoint_path`, `write_mode` or `create_table`.
- **The types of the columns** come from the table. For a query, they come from its first 10,000 records. If a column
  is empty in all of them, set its type: `field_types: {shipped_at: datetime}`.
- JSON columns and UUIDs become text, because Parquet has no types for them that every tool reads.
- `batch_size` is the number of records in memory (10,000), and `destination_kwargs: {compression: zstd}` sets another
  compression than `snappy`.

### JSON Lines files

Use them like Parquet files, with these differences:

- **The file has no types.** `create_table` and `on_new_column: add` are therefore not possible when you load it. The values are
  converted to the types of the destination table.
- Decimals and times are written as text, so that they stay exact. JSON columns become part of the object.
- **Binary data is an error**, because JSON cannot hold it. Use Parquet, or a query without these columns. If a query returns a
  MySQL `BIT(1)`, set its type: `field_types: {active: boolean}`.

For own conversions with a `transform` function, write a [program](recipes.md).
