# Snowflake Emulator (Rust)

A local emulation of Snowflake's SQL API v2 and the internal wire protocol used by
`snowflake-connector-python`, built with **axum**, **Apache DataFusion 55**, and
**Delta Lake** (`delta-rs`).

Point Snowflake clients at this service for local development and tests. Data is
stored in per-table Delta Lake directories, so tables survive restarts and every
mutation is a real Delta commit.

## Status

Implemented:

- `POST /session/v1/login-request`, `POST /session`, `POST /session/logout-request`,
  `POST /session/token`
- `POST /queries/v1/query-request` (including `describeOnly`, Arrow results, JSON
  DML results, bind parameters, and `executemany` array bindings)
- `POST /queries/v1/abort-request`, `GET /queries/{id}/result`,
  `GET /monitoring/queries/{id}`
- `POST /api/v2/statements`, `GET /api/v2/statements/{handle}`,
  `POST /api/v2/statements/{handle}/cancel`
- `CREATE/DROP DATABASE`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`,
  `CREATE TABLE AS SELECT`, `ALTER TABLE ... ADD COLUMN`, `TRUNCATE TABLE`
- `INSERT`, `SELECT`, `UPDATE`, `DELETE` through DataFusion
- Snowflake type mapping for numeric, string, binary, boolean, date/time,
  semi-structured, geospatial, and vector-compatible columns
- Read-through `INFORMATION_SCHEMA` views: `TABLES`, `COLUMNS`, `SCHEMATA`,
  `VIEWS`, `DATABASES`
- Stages: `CREATE/DROP/SHOW/DESCRIBE STAGE`, `PUT`, `GET`, `LIST`, `REMOVE`, and
  `COPY INTO <table> FROM @stage` for named (`@stage`), user (`@~`), and table
  (`@%table`) stages with CSV and Parquet files

Not implemented yet:

- `MERGE`
- `SHOW` metadata beyond tables/databases/schemas/stages
- `SELECT ... FROM @stage`, `COPY INTO ... FROM (SELECT ...)` transformations,
  `COPY INTO <location>` (unload), and `ON_ERROR` values other than
  `ABORT_STATEMENT`/`CONTINUE`
- Loading JSON/XML/Avro/ORC staged files, `COPY INTO` file formats beyond
  `TYPE`, `SKIP_HEADER` (`0`/`1`), `FIELD_DELIMITER`, and `COMPRESSION`
- `PUT`/`GET` against remote clients: file transfer uses `locationType:
  LOCAL_FS`, so the emulator and the client must share a filesystem
- `PUT`/`GET` through the SQL API (`/api/v2/statements` rejects them, as Snowflake
  does)
- User-defined functions, stored procedures, tasks, pipes
- Privileges and roles beyond session display values
- Snowflake-specific functions such as `IFF`, `OBJECT_CONSTRUCT`, or `QUALIFY`
- `TIMESTAMP_LTZ` display after `ALTER SESSION SET TIMEZONE` in an existing
  `snowflake-connector-python` connection (the driver caches the login timezone;
  reconnect to pick up a new default)

## Getting started

```bash
cargo run -- --host 127.0.0.1 --port 8000
```

```bash
curl -X POST http://localhost:8000/api/v2/statements \
  -H 'Content-Type: application/json' \
  -d '{"statement": "SELECT 1 AS x"}'
```

Using the Python connector:

```python
import snowflake.connector

con = snowflake.connector.connect(
    user="test_user",
    password="test_password",
    account="test_account",
    host="127.0.0.1",
    port=8000,
    protocol="http",
    disable_ocsp_checks=True,
)
cur = con.cursor()
cur.execute("CREATE OR REPLACE TABLE t (a INT, b VARCHAR)")
cur.execute("INSERT INTO t VALUES (1, 'hello')")
cur.execute("SELECT * FROM t")
print(cur.fetchall())
```

## Configuration

On first run a config file is created at
`$XDG_CONFIG_HOME/snowflake-emulator/config.toml` (or
`~/.config/snowflake-emulator/config.toml`).

```toml
[server]
host = "127.0.0.1"
port = 8000

[snowflake]
default_database = "EMULATOR_DB"
default_schema = "PUBLIC"
default_warehouse = "EMULATOR_WH"
default_role = "ACCOUNTADMIN"

[storage]
path = "" # empty -> $XDG_DATA_HOME/snowflake-emulator

[statements]
max_cached_statements = 500

[sessions]
max_sessions = 1000
```

Environment variables override the file using the `SNOWFLAKE_EMULATOR_` prefix and
`__` for nested keys:

```bash
SNOWFLAKE_EMULATOR_SERVER__PORT=9000 \
SNOWFLAKE_EMULATOR_STORAGE__PATH=/tmp/sfemu \
cargo run
```

CLI flags: `--host`, `--port`, `--storage-path` (alias `--db-path`).

## Storage

Each table lives at:

```text
<storage>/<database>/<schema>/<table>/
  _delta_log/
  .sfemu_schema.json
  *.parquet
```

`.sfemu_schema.json` preserves the declared Snowflake types (for example
`NUMBER(38,0)` vs `NUMBER(10,2)`, or `TIMESTAMP_LTZ(6)`) that Delta's Arrow schema
alone cannot recover.

Stages store their files outside the Delta log:

```text
<storage>/<database>/<schema>/<stage>/
  .sfemu_stage.json          # stage definition (format, URL, comment)
  *.csv[.gz]|*.parquet
<storage>/__sfemu_users__/<user>/          # @~ user stage files
<storage>/<database>/<schema>/<table>/__stage__/   # @%table files
```

## Stages

`PUT` and `GET` answer with `stageInfo.locationType = "LOCAL_FS"` and a directory
under the storage root. `snowflake-connector-python` then moves the bytes itself,
so no S3/Azure/GCS emulation is involved and no client-side encryption is
negotiated:

```python
cur.execute("CREATE STAGE my_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
cur.execute("PUT file:///tmp/data/*.csv @my_stage")
cur.execute("LIST @my_stage")
cur.execute("COPY INTO my_table FROM @my_stage")
cur.execute("GET @my_stage file:///tmp/downloaded/")
cur.execute("REMOVE @my_stage")
```

Behaviour worth knowing:

- `PUT` expands `file://` globs server-side, honours `AUTO_COMPRESS` (default
  `TRUE`, so files are uploaded as `.csv.gz`) and `OVERWRITE`/`PARALLEL`.
- Stage paths are supported everywhere (`@stage/sub/dir`), and stage names may be
  schema- or database-qualified (`@db.schema.stage`).
- `COPY INTO` supports `FILES = (...)`, `PATTERN = '...'`, `ON_ERROR
  = 'ABORT_STATEMENT' | 'CONTINUE'`, and `FILE_FORMAT` overrides. CSV columns are
  matched to table columns by position, Parquet columns by name; `COPY INTO t
  (a, b)` selects and reorders target columns.
- Staged values are cast strictly: a value that does not fit the target type
  fails the statement (or the file, under `ON_ERROR='CONTINUE'`) instead of
  becoming `NULL`.
- `TIMESTAMP_TZ`/`TIMESTAMP_LTZ` columns interpret staged timestamps in the
  session `TIMEZONE`, and `TIMESTAMP_TZ` also stores the resulting offset.
- `LIST`/`REMOVE`/`COPY INTO` report the staged path (`STAGE/file.csv`), and
  `md5` is emitted as an empty string rather than computed.
- Files the emulator itself keeps (`.sfemu_*.json`) are hidden from listings.
- `SHOW STAGES` ignores an `IN SCHEMA`/`IN DATABASE` qualifier and lists the
  stages of the session schema.

## Types and precision

Explicit precision/scale is preserved in the catalog, `DESCRIBE TABLE`, SQL API
metadata, `INFORMATION_SCHEMA.COLUMNS`, and `SELECT` result metadata.

- `NUMBER(p,s)`: precision `1..38`, scale `0..37`, and `s <= p`. `NUMBER(p)` is
  `(p,0)`; bare `NUMBER` is `(38,0)`. Invalid declarations are rejected.
- `INT`/`INTEGER`/`BIGINT`/`SMALLINT`/`TINYINT`/`BYTEINT` are fixed
  `NUMBER(38,0)` and reject explicit precision/scale.
- `VARCHAR(n)`/`STRING(n)`/`TEXT`/`CHAR(n)`/`BINARY(n)`/`VARBINARY(n)` preserve
  declared lengths. `CHAR` defaults to `VARCHAR(1)` and is not space-padded.
  `VARCHAR` defaults to 16,777,216 and is capped at 134,217,728; `BINARY` defaults
  to 8,388,608 and is capped at 67,108,864. Longer declarations are rejected.
- `TIME(p)`, `TIMESTAMP(p)`, `TIMESTAMP_NTZ(p)`, `TIMESTAMP_LTZ(p)`,
  `TIMESTAMP_TZ(p)`, and `DATETIME(p)` accept precision `0..9` (default `9`).
  `DATETIME` is stored as `TIMESTAMP_NTZ`; a bare `TIMESTAMP` resolves to
  `TIMESTAMP_NTZ`.
- `TIMESTAMP(0..6)` is stored at microsecond resolution and emitted at the declared
  precision (`s`/`ms`/`us` buckets for the connector). `TIMESTAMP(7..9)` uses
  Delta's nanosecond timestamp type and preserves nanosecond Arrow values.
- `TIME(p)` is stored as `Int64` nanoseconds in Delta and exposed as Arrow
  `Time64(Nanosecond)`; inserts, updates, deletes, and connector encoding all use
  the declared precision.
- `NUMBER(5,10)` and `NUMBER(38,38)` are rejected, matching Snowflake’s documented
  limits (`s <= 37`, and SnowConvert documents that `s > p` is unsupported).
- Text values inserted into `BINARY` columns use Snowflake's default hex binary
  input format; binary binds carry already-decoded bytes.
- `ALTER TABLE ... ADD COLUMN` supports `TIME` and `TIMESTAMP_TZ`, including the
  `TIME` nanosecond storage and hidden `TIMESTAMP_TZ` offset fields.
- CTAS preserves declared type metadata (`TIME` precision, `VARIANT`, binary
  length, timestamp kind) and per-row `TIMESTAMP_TZ` offsets.

`TIMESTAMP_TZ` storage and behavior:

- Stored as two Delta fields: the UTC instant plus a hidden `__sf_offset_<column>`
  integer holding minutes east of UTC.
- `SELECT *`, direct column projections, aliases, and the connector Arrow result
  preserve the per-row offset.
- `INSERT ... VALUES` captures explicit offsets from string literals and string
  binds; naive timestamps use the session `TIMEZONE` offset.
- `INSERT ... SELECT` carries the source offset through direct `TIMESTAMP_TZ`
  columns, offset-bearing string / cast literals, and TZ-returning expressions
  (`DATEADD`, `DATE_TRUNC`, `+ INTERVAL`, `CASE`, `COALESCE`, and unions). A
  computed TZ source with no source offset is rejected instead of silently using
  the session offset.
- The hidden offset is stripped from `rowType`, `DESCRIBE`, `SHOW`, and
  `INFORMATION_SCHEMA.COLUMNS`.
- `TIMESTAMP_TZ` casts work in `SELECT` expressions:
  `'2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ`, `CAST(... AS TIMESTAMP_TZ)`, and
  `TIMESTAMP_TZ '...'`. An offset in the literal wins; a naive literal uses the
  session `TIMEZONE`.
- `snowflake-connector-python` binds a timezone-aware Python `datetime` as
  `TIMESTAMP_NTZ`, so its original offset is not sent to the server. To preserve
  a non-session offset, pass an explicit SQL string literal, or bind a string:

  ```python
  cur.execute("INSERT INTO events VALUES (%s, '2024-01-01 10:00:00 +0100')", (1,))
  cur.execute("INSERT INTO events VALUES (%s, %s)", (1, "2024-01-01 10:00:00 +0100"))
  ```

  An aware Python `datetime` still stores the correct instant, but displays at
  the session `TIMEZONE` offset. The string-literal / string-bind workaround
  applies to `INSERT ... VALUES`; an `INSERT ... SELECT` source that needs an
  offset must be a `TIMESTAMP_TZ` column or an offset-bearing literal, because
  the offset is resolved while rewriting the source projection.
- Offset-sensitive SQL is rewritten for direct `TIMESTAMP_TZ` columns and
  computed values, including nested `CASE`, `COALESCE`, and TZ-returning
  functions:
  - `EXTRACT` / `DATE_PART`
  - `TIMEZONE_HOUR` / `TIMEZONE_MINUTE`
  - `TO_CHAR` / `TO_VARCHAR` / `CAST AS VARCHAR`
  - `CAST AS TIMESTAMP_NTZ` / `CAST AS DATE`
  - `DATE_TRUNC`, `DATEADD`, `DATEDIFF`
  - `+ INTERVAL` / `- INTERVAL` in `SELECT` and `UPDATE`
- `UPDATE` assignments that set a new offset, preserve the existing offset for
  interval-style updates, and rewrite offset-sensitive `WHERE` predicates.
- `DISTINCT`, `GROUP BY`, `MIN`/`MAX`, and `UNION` deduplicate on the UTC instant
  and exclude hidden offsets from the key. The displayed offset is deterministic:
  the minimum offset in each group (for `MIN` and `MAX` too), and the minimum
  offset across the deduplicated union.

Session behavior:

- The default session `TIMEZONE` is `America/Los_Angeles`.
- `ALTER SESSION SET TIMEZONE = '...'` updates the server-side session timezone.
  The Python connector caches the login `TIMEZONE`, so its `TIMESTAMP_LTZ`
  rendering updates only on a new connection.
- `ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'TIMESTAMP_LTZ' | 'TIMESTAMP_TZ' |
  'TIMESTAMP_NTZ'` controls how a bare `TIMESTAMP` is resolved in DDL.
- `ALTER SESSION UNSET ...` restores the configured defaults.

## INFORMATION_SCHEMA

`INFORMATION_SCHEMA` is a read-only schema in every database. Its views are
computed **at scan time** from the live catalog and the current Delta snapshot;
nothing is materialized. This matches Snowflake's documented
"no ingestion latency" behavior for the Information Schema.

- `TABLES.ROW_COUNT` comes from Delta `numRecords` statistics.
- `TABLES.BYTES` is the sum of live Delta `size_bytes` (compressed Parquet).
- `CREATED` / `LAST_ALTERED` come from Delta commit timestamps.
- `TABLES`, `VIEWS`, and `SCHEMATA` include the Information Schema's own objects.
- Writes to `INFORMATION_SCHEMA` are rejected.

## Tests

Rust-side:

```bash
cargo test --all-targets
```

Connector compatibility (requires `snowflake-connector-python` and `pytest`):

```bash
# using the sibling Python emulator's environment
PYTHON=../snowflake-emulator/.venv/bin/python make test-python
```

The suite starts the compiled binary on a free port with a temporary storage
directory, then exercises login, typed CRUD, row counts, `DESCRIBE`, Arrow
results, bind parameters, `executemany`, `USE DATABASE`, and `INFORMATION_SCHEMA`.

Stage coverage lives in `crates/snowflake-emulator/tests/stage.rs` and drives the
engine directly: it asserts the `PUT`/`GET` transfer payloads, plays the driver's
part by copying files in and out of `stageInfo.location`, and covers `LIST`,
`REMOVE`, `COPY INTO` (CSV, gzipped CSV, Parquet, `FILES`/`PATTERN`/`ON_ERROR`,
column reordering, `TIMESTAMP_TZ` offsets), stage persistence across restarts,
and stage/table namespace collisions.
