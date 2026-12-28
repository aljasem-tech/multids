# When to use multids

`multids` moves data between databases, object storage, OpenSearch and local files from Python code. This page helps you
decide whether it fits your task.

## Good fits

- **Copying tables between different databases**, for example MySQL to PostgreSQL, with type conversion and resume after
  a failure.
- **Loading files into a database or a search index**, for example JSON Lines or Parquet from S3, Azure or Google Cloud
  into OpenSearch.
- **Keeping a copy up to date**, by copying new and changed rows every few minutes, for one table or
  [all tables of a database](jobs.md#many-tables).
- **Services that use several data sources** and want the same method names, error types, retries and timeouts for all
  of them.
- **Scripts and jobs that need no extra infrastructure.** It is a library: there is no server, scheduler or agent.

## Poor fits

| You need                                             | Use instead                                              |
|------------------------------------------------------|----------------------------------------------------------|
| One database only, with models and relations         | SQLAlchemy, or the database driver itself                |
| Joins, aggregations and analysis in memory           | pandas, Polars or DuckDB                                 |
| Hundreds of ready-made sources, such as SaaS APIs    | Airbyte, Meltano or dlt                                  |
| Schedules, dependencies between jobs, a dashboard    | Airflow, Dagster or Prefect; they can run `multids` code |
| Processing spread over many machines                 | Spark                                                    |
| Continuous replication of every change               | Debezium, or the replication built into the database     |
| The fastest possible copy between two PostgreSQL servers | `pg_dump` and `pg_restore`                           |

## What to know before you start

- **Only simple tables are created for you.** `create_table=True` copies columns, types and the primary key, but no
  indexes, foreign keys or defaults. OpenSearch creates an index on the first write.
- **Deleted rows need a second step.** `transfer` and `sync_changes` copy rows. `sync_deletions` removes the others, but
  reads all keys of both sides. For very large tables or deletions within seconds, use change data capture.
- **You can check the result.** [`compare`](workflows.md#compare-source-and-destination) finds records that are missing or
  different. It reads both sides completely.
- **SQL is not translated.** Queries and placeholders work the same way on every connector, but the SQL itself must suit
  the database.
- **Redis is a helper, not a destination.** Use it to cache lookups or announce finished work, not to store large tables.
- **Athena support is read-only and experimental.** It has not been tested against AWS.

Next: [Transfer recipes](recipes.md) or the [Quickstart](quickstart.md).
