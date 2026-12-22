# table2parquet

![table2parquet workflow infographic](assets/table2parquet-infographic.svg)

Archive selected MySQL root records and their dependent rows to Parquet using
DuckDB's MySQL extension. Root table, relationships, and selection predicates
are configured in JSON; related tables are exported child-first.

## Requirements

- Python 3.12 or newer
- uv
- A MySQL database with the tables configured in `config/archive.json`

## Configure

Set connection details in the environment; credentials are not stored in JSON.
DuckDB's MySQL extension uses `MYSQL_PWD` for the password:

```powershell
$env:MYSQL_HOST = "localhost"
$env:MYSQL_TCP_PORT = "3306"
$env:MYSQL_DATABASE = "mydb"
$env:MYSQL_USER = "root"
$env:MYSQL_PWD = "password"
```

The same connection values can be supplied as CLI arguments:

```powershell
uv run table2parquet `
  --mysql-host localhost `
  --mysql-port 3306 `
  --mysql-database mydb `
  --mysql-user root `
  --mysql-password password
```

CLI values take precedence over the corresponding environment variables.
`--host`, `--port`, `--database`, `--user`, and `--password` are accepted as
short aliases. Host and port are optional unless required by your MySQL setup.

Edit `config/archive.json` to set the root table, its unique key, selection
predicates, output directory, and child-to-parent relationships. The checked-in
`root_entity` and `child_entity` names are placeholders; replace them and their
keys with names from your schema.

For the purchase-order schema, see [config/sample_archive.json](config/sample_archive.json).
Its empty `predicates` array selects all purchase orders. `invoice_line` is
traversed through `invoice`, and `shipment_line` through `shipment_notice`;
their `line_id` foreign keys remain in exported rows but are not configured as
additional parent relationships.

Each entry in `predicates` filters a column on the root table. Predicates are
combined with `AND`; supported operators are `=`, `!=`, `<>`, `<`, `<=`, `>`,
`>=`, `IN`, `NOT IN`, `IS NULL`, and `IS NOT NULL`. Values are bound as query
parameters rather than interpolated into SQL. Use `{"days_ago": 365}` as a
relative date value, evaluated from the current date when the job runs. For
example:

```json
"predicates": [
  {"column": "state", "operator": "=", "value": "ARCHIVABLE"},
  {"column": "created_at", "operator": "<", "value": {"days_ago": 365}}
]
```

Identifiers must be simple MySQL table or column names. Each relationship's
`join_key` must be the parent's unique key and the child's foreign key, with
the same column name in both tables.

## Purchase-order test example

This illustration uses the sample rows from
`test_purchase_order_graph_exports_selected_root_and_dependent_rows`. The
`ARCHIVABLE` predicate selects purchase order 1 and its dependent rows; order 2
and its rows are excluded.

![Purchase-order archive test data and relationship paths](assets/purchase-order-example.svg)

## Run

Install the project dependencies:

```powershell
uv sync
```

The CLI performs the initial DuckDB setup by running `INSTALL mysql` and
`LOAD mysql` before starting the archive operation.

Archive to Parquet without deleting source rows:

```powershell
uv run table2parquet
```

To also delete archived rows from MySQL, after successful Parquet export and
validation, explicitly opt in:

```powershell
uv run table2parquet --delete
```

Each run writes a new timestamped directory under `archive/`, with one
Parquet file per table and root-key batch. Child tables are exported and
deleted before their parents. The MySQL extension is installed by DuckDB on
first run.

The Parquet files are published before deletion. This means a failed delete
leaves the source data in MySQL as well as the archive copy, rather than
removing data before an archive is available. The file publication and MySQL
transaction cannot be one atomic transaction. Before using `--delete`, pause
application writes for the selected root records (including dependent rows)
so data cannot change between export and deletion.

Run the focused tests with `uv run python -m unittest discover -s tests`.