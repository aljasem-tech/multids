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
| `multids run jobs.yaml orders` | Runs one job. |
| `multids run jobs.yaml --dry-run` | Reads and converts all records and shows how many would be copied or deleted, and the statement for a new table. It changes nothing, not even the state file. |

Results go to the standard output, and errors to the standard error output. The exit code tells a scheduler what
happened:

| Exit code | Meaning | Is another attempt useful? |
|-----------|---------|----------------------------|
| 0 | Everything worked. | |
| 1 | A job or a check failed. The other jobs ran. | Yes, if the reason was temporary |
| 2 | The command or the file is wrong. No job ran. | No |
| 130, 143 | Stopped with Ctrl+C or `SIGTERM`. | Yes, the next run continues |

## Connectors

A job reads from `mysql`, `postgres`, `mssql`, `athena` or `opensearch`, and writes to all of them except `athena`. The
settings are the parameters of the connector:

| Type | Usual settings |
|------|----------------|
| `mysql` | `url`: `mysql+asyncmy://user:password@host:3306/database` |
| `postgres` | `dsn`: `postgresql://user:password@host:5432/database` |
| `mssql` | `dsn`: an ODBC connection string, such as `DRIVER={ODBC Driver 18 for SQL Server};SERVER=host,1433;DATABASE=shop;UID=user;PWD=password` |
| `opensearch` | `base_url`, `basic_auth_username`, `basic_auth_password` or `api_key` |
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

Every job needs `type`, `source`, `destination`, `source_target` and `destination_target`. A source target is the name of a
table or index, or a query. Everything else is optional unless the table says so, and works like the parameter of the same
name in Python:

| Type | Options |
|------|---------|
| [`transfer`](workflows.md) | `write_mode` (`insert` or `upsert`), `checkpoint_path`, `validation_mode` |
| [`sync_changes`](workflows.md#copy-only-what-has-changed) | `cursor_field` and `state_path` (both required), `initial`, `overlap`, `write_mode` |
| `transfer` and `sync_changes` | [`create_table`](workflows.md#create-the-destination-table), `schema_mapping`, `field_types`, `batch_size`, `concurrency`, `auto_convert`, `destination_kwargs`, `source_kwargs` |
| [`sync_deletions`](workflows.md#remove-what-was-deleted) | `max_share`, `key_fields`, `source_key_fields`, `destination_filter`, `batch_size`, `source_kwargs` |

- **`transfer` copies everything in each run.** With `checkpoint_path`, an interrupted run continues where it stopped, and the
  file is removed at the end. This needs a query with `ORDER BY` a unique column. Use `write_mode: upsert` if the
  destination already has the records.
- **`overlap`** is a time such as `30s`, `10m`, `2h` or `1d`, or a number if the cursor is one.
- **`initial`** can be a time without quotes: `initial: 2024-01-31 00:00:00`.
- **`create_table`** is `true`, or has options: `create_table: {primary_key: [order_no], column_types: {total: "NUMERIC(12, 2)"}}`.
- **OpenSearch as source** returns the fields of each document, and its ID as `_id`. Rename it for a SQL table with
  `schema_mapping: {_id: id}`.
- **Do not run a job twice at the same time**, because both would use the same state file. With cron, use `flock`.

For own conversions with a `transform` function, write a [program](recipes.md).
