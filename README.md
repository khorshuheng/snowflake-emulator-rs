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
  `CREATE TABLE AS SELECT`, `CREATE TABLE ... LIKE`, `CREATE TABLE ... CLONE`,
  `ALTER TABLE ... ADD COLUMN`, `TRUNCATE TABLE`
- `CREATE TABLE` column metadata: `NOT NULL`, `DEFAULT`, `COMMENT`, `PRIMARY KEY`,
  `UNIQUE`, `CHECK`, `REFERENCES`, and a `DESCRIBE TABLE` that reports them
- `AUTOINCREMENT`/`IDENTITY` columns generate their next value when a column is
  omitted from an `INSERT`
- `CREATE OR ALTER TABLE` (creates the table, or adds the columns it declares)
  and `CREATE TABLE t (a, b) AS SELECT ...` (a CTAS column list without types)
- `CREATE TABLE` requires the database and schema to exist, and `USE` validates
  the namespace; `CREATE DATABASE` creates the `PUBLIC` schema like Snowflake
- `CREATE [TRANSIENT] TABLE` properties that are stored and surfaced by
  `SHOW TABLES`: table kind, `COMMENT`, `CLUSTER BY`, `DATA_RETENTION_TIME_IN_DAYS`
- Session-scoped `TRANSIENT`/`TEMPORARY` tables, `CREATE [TRANSIENT] SCHEMA` and
  `CREATE [TRANSIENT] DATABASE`, with the kind reported by `SHOW TABLES` and
  `INFORMATION_SCHEMA`; temporary tables are kept outside the permanent storage
  tree and dropped when the session ends
- Quoted identifiers keep their case: `CREATE TABLE "MixedCase" ("ColA" INT)`
  is created, described, and selected as written
- `INSERT`, `SELECT`, `UPDATE`, `DELETE` through DataFusion
- Snowflake type mapping for numeric, string, binary, boolean, date/time,
  semi-structured, geospatial, and vector-compatible columns
- The date and time function family: `DATEADD`/`DATEDIFF` (with `TIMEADD`,
  `TIMEDIFF`, `TIMESTAMPADD`, `TIMESTAMPDIFF`), `DATE_TRUNC`, `TRUNC` on
  date/time values, `DATE_PART`/`EXTRACT` and the named part functions
  (`YEAR`, `DAYOFWEEK`, `WEEKISO`, …), `ADD_MONTHS`, `MONTHS_BETWEEN`,
  `LAST_DAY`, `NEXT_DAY`, `PREVIOUS_DAY`, `DAYNAME`, `MONTHNAME`, `TIME_SLICE`,
  the `*_FROM_PARTS` constructors, `TO_DATE`/`TO_TIME`/`TO_TIMESTAMP[_LTZ|_NTZ|_TZ]`
  with their `TRY_` variants, `CONVERT_TIMEZONE`, and the `CURRENT_*`/`SYSDATE`
  clock functions — all with Snowflake's documented return types, part aliases,
  ISO-like week semantics, and the `WEEK_START`, `WEEK_OF_YEAR_POLICY`,
  `TWO_DIGIT_CENTURY_START`, `*_INPUT_FORMAT` and `*_OUTPUT_FORMAT` session
  parameters (output formats apply to the JSON API; drivers fetch typed values)
- `TIMESTAMP_NTZ` / `TIMESTAMP_LTZ` casts (`'…'::TIMESTAMP_NTZ`,
  `CAST(… AS TIMESTAMP_LTZ)`), which `sqlparser` cannot hand to DataFusion
- Read-through `INFORMATION_SCHEMA` views: `TABLES`, `COLUMNS`, `SCHEMATA`,
  `VIEWS`, `DATABASES`
- Stages: `CREATE/DROP/SHOW/DESCRIBE STAGE`, `PUT`, `GET`, `LIST`, and `REMOVE`
  for named (`@stage`), user (`@~`), and table (`@%table`) stages
- Staged files are queryable: `SELECT ... FROM @stage` (including joins, CTAS and
  `INSERT ... SELECT`), `COPY INTO <table> FROM @stage`, `COPY INTO <table> FROM
  (SELECT ...)` transformations, and `COPY INTO <location>` unloads, for CSV,
  JSON and Parquet files
- `SHOW COLUMNS` (whole session schema, `IN TABLE`/`IN SCHEMA`/`IN DATABASE`/
  `IN ACCOUNT`, `LIKE`, `STARTS WITH`, `LIMIT ... FROM`) with the Snowflake
  `data_type` JSON payload and a BOOLEAN `null?` column

Not implemented yet:

- `MERGE`
- `SHOW` metadata beyond tables/databases/schemas/columns/stages
- Staged XML, Avro, and ORC files, named file format objects (`FILE_FORMAT =>
  'format_name'`), and `COPY INTO ... PARTITION_BY`
- `PUT`/`GET` against remote clients: file transfer uses `locationType:
  LOCAL_FS`, so the emulator and the client must share a filesystem
- `PUT`/`GET` through the SQL API (`/api/v2/statements` rejects them, as Snowflake
  does)
- Sequence objects (`CREATE SEQUENCE`, `seq.NEXTVAL`). `AUTOINCREMENT` values are
  tracked in memory per table column (seeded once from the column maximum), so
  they survive deletes but not a restart
- Governance clauses on `CREATE TABLE` (`WITH ROW ACCESS POLICY`, `WITH TAG`,
  masking/projection policies, aggregation/storage lifecycle policies) and
  `COPY GRANTS` are rejected rather than silently ignored, because the emulator
  has no privilege or policy model
- Quoted identifiers resolve case-insensitively: `"MixedCase"` and `MixedCase`
  reach the same object, and two objects whose names differ only by case cannot
  coexist
- User-defined functions, stored procedures, tasks, pipes
- Privileges and roles beyond session display values
- Snowflake-specific functions outside the semi-structured and date/time
  families (for example `IFF` or `QUALIFY`)
- The full Snowflake format model (`YYYY`/`MON`/`FF[n]`/`TZHTZM`/quoted
  literals are supported; `TZD` zone abbreviations and locale-dependent forms
  are not)
- `INTERVAL` data types and interval constants; `DATE ± integer` works, and
  `DATEADD` covers the arithmetic that intervals would express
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
  *.parquet
```

The declared Snowflake types (for example `NUMBER(38,0)` vs `NUMBER(10,2)`,
`TIMESTAMP_LTZ(6)`, or `VARIANT`) and the table properties cannot be recovered
from Delta's Arrow schema, so they live in a `.sfemu_schema.json` sidecar:

```text
<storage>/<database>/<schema>/<table>/
  _delta_log/
  *.parquet
  .sfemu_schema.json
```

The same metadata is mirrored into the Delta table property `sfemu.column_types`
and read back from there when no sidecar is present, so tables written by older
builds keep their declared types.

## Table kinds

The three Snowflake table kinds are distinguished:

| Kind      | DDL                                    | Lifetime               | `SHOW TABLES.kind` | `TABLE_TYPE`      |
| --------- | -------------------------------------- | ---------------------- | ------------------ | ----------------- |
| Permanent | `CREATE TABLE`                         | until dropped          | `TABLE`            | `BASE TABLE`      |
| Transient | `CREATE TRANSIENT TABLE`               | until dropped          | `TRANSIENT`        | `BASE TABLE`      |
| Temporary | `CREATE TEMP/TEMPORARY/VOLATILE TABLE` | end of its session     | `TEMPORARY`        | `TEMPORARY TABLE` |

Temporary tables follow Snowflake's session semantics: they are invisible to
other sessions, they shadow a permanent table with the same name (reads, writes
and `DROP TABLE` affect only the temporary table), and they are purged when the
session ends. They live outside the database tree, one directory per session:

```text
<storage>/.sf_temp/<session token>/<database>/<schema>/<table>/
```

`CREATE TRANSIENT DATABASE` / `CREATE TRANSIENT SCHEMA` record their kind in a
`.sfemu_transient` marker file inside the database or schema directory, and
databases and schemas are restored on startup even when they hold no tables.

The emulator does not implement Time Travel, Fail-safe, or `UNDROP`, so the only
observable difference between permanent and transient tables is the reported
kind.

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
cur.execute("SELECT $1, $2 FROM @my_stage/data.csv")
cur.execute("COPY INTO my_table FROM (SELECT $1::INT, UPPER($2) FROM @my_stage)")
cur.execute("COPY INTO @export FROM (SELECT * FROM my_table) FILE_FORMAT=(TYPE=PARQUET)")
cur.execute("GET @my_stage file:///tmp/downloaded/")
cur.execute("REMOVE @my_stage")
```

Behaviour worth knowing:

- `PUT` expands `file://` globs server-side, honours `AUTO_COMPRESS` (default
  `TRUE`, so files are uploaded as `.csv.gz`) and `OVERWRITE`/`PARALLEL`.
- Stage paths are supported everywhere (`@stage/sub/dir`), and stage names may be
  schema- or database-qualified (`@db.schema.stage`).
- `COPY INTO` supports `FILES = (...)`, `PATTERN = '...'`, `SIZE_LIMIT`,
  `FILE_FORMAT` overrides, and the full `ON_ERROR` set: `CONTINUE` (the
  default), `SKIP_FILE`, `SKIP_FILE_<n>`, `SKIP_FILE_<n>%`, and
  `ABORT_STATEMENT`. CSV columns are matched to table columns by position,
  Parquet columns by name; `COPY INTO t (a, b)` selects and reorders target
  columns. Copy options the emulator does not implement (`VALIDATION_MODE`,
  `PURGE`, `FORCE`, `INCLUDE_QUERY_ID`, ...) are rejected instead of ignored.
- Staged values are cast strictly: a value that does not fit the target type
  rejects that row (`CONTINUE`), the whole file (`SKIP_FILE*`), or the statement
  (`ABORT_STATEMENT`) instead of becoming `NULL`. A partially loaded file reports
  `PARTIALLY_LOADED` with `rows_parsed`/`rows_loaded`/`errors_seen`.
- Structural mismatches are file-level failures, not row errors: a file with
  more or fewer columns than the target is reported as `LOAD_FAILED` (or aborts
  the statement under `ABORT_STATEMENT`) unless
  `ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE` asks for truncation. Only files whose
  name ends in the format's extension are loaded (`mycsv` is ignored).
- `FILE_FORMAT` understands `TYPE`, `SKIP_HEADER`, `FIELD_DELIMITER`,
  `RECORD_DELIMITER`, `FIELD_OPTIONALLY_ENCLOSED_BY`, `ESCAPE`,
  `ESCAPE_UNENCLOSED_FIELD`, `NULL_IF`, `EMPTY_FIELD_AS_NULL`, `TRIM_SPACE`,
  `SKIP_BLANK_LINES`, `ERROR_ON_COLUMN_COUNT_MISMATCH`, `COMPRESSION`
  (`AUTO`/`GZIP`/`BZ2`/`ZSTD`/`BROTLI`/`DEFLATE`/`RAW_DEFLATE`/`NONE`),
  `BINARY_FORMAT` (`HEX`/`BASE64`/`UTF8`), `DATE_FORMAT`, `TIME_FORMAT`,
  `TIMESTAMP_FORMAT`, `ENCODING`, `FILE_EXTENSION`, and the JSON options
  `MULTI_LINE`, `STRIP_OUTER_ARRAY`, `STRIP_NULL_VALUES`. Snowflake date pictures
  (`YYYY-MM-DD`, `DD/MM/YYYY`, `HH24:MI:SS`, `FF3`, ...) are translated to the
  equivalent `chrono` format, including offset pictures (`TZHTZM`, `TZH:TZM`),
  whose values keep their own UTC offset in `TIMESTAMP_TZ` columns.
- Staged files are relations: `SELECT ... FROM @stage[/path]` reads the stage's
  files with the stage's file format (or an inline
  `(FILE_FORMAT => (TYPE=CSV, SKIP_HEADER=1))` override, comma- or space
  separated). CSV and JSON columns are `TEXT`/`VARIANT` and can be addressed by
  position (`$1`, `$2`), by header name, or by Parquet column name.
  `METADATA$FILENAME` (the file path relative to the stage) and
  `METADATA$FILE_ROW_NUMBER` are available per row, and are only loaded when the
  statement mentions them. `$n` always refers to the *first* stage in the
  statement when several are joined, and every file of a stage is read with the
  first file's column names. An existing stage with no matching files reads as an
  empty relation (`SELECT COUNT(*)` is `0`, `COPY INTO` loads nothing); a stage
  path that does not exist is an error.
- `COPY INTO <table> FROM (SELECT ...)` loads a query over a stage, so
  `$1::INT`, `UPPER($2)`, `WHERE`, and joins all work; the result is projected
  onto the target columns by position or by an explicit column list.
- `COPY INTO @stage[/path] FROM <table> | (SELECT ...)` unloads rows to the stage
  as `.csv.gz` (default), `PARQUET`, or JSON, honouring `HEADER` (default
  `TRUE`), `SINGLE`, `MAX_FILE_SIZE` (CSV/JSON, split on batch boundaries),
  `OVERWRITE`, and `COMPRESSION`. It reports `file`/`size`/`row_count`/`row_parsed`.
  A single-column JSON unload writes the raw value per line; a wider source is
  written as one JSON object per row with `TEXT` values. Only `SINGLE`,
  `OVERWRITE`, `HEADER`, and `MAX_FILE_SIZE` apply; other copy options are
  rejected.
- `TIMESTAMP_TZ`/`TIMESTAMP_LTZ` columns interpret staged timestamps in the
  session `TIMEZONE`, and `TIMESTAMP_TZ` also stores the resulting offset.
- `LIST`/`REMOVE`/`COPY INTO` report the staged path (`STAGE/file.csv`), and
  `md5` is emitted as an empty string rather than computed.
- Each staged file is read into memory in full (and parsed into rows), so a very
  large file needs multiples of its size; `SIZE_LIMIT` bounds how much a single
  `COPY INTO` reads.
- A quoted empty field (`""`) stays an empty string; `EMPTY_FIELD_AS_NULL` only
  converts *unenclosed* empty fields, and `SKIP_BLANK_LINES` skips only truly
  empty lines, not records whose fields are all empty.
- `FIELD_DELIMITER` accepts any single character (including non-ASCII), and
  `RECORD_DELIMITER` any string; `ESCAPE_UNENCLOSED_FIELD` applies inside
  unenclosed fields (Snowflake's default backslash is honoured, so `\N` is still
  the default `NULL_IF` value).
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

## Semi-structured types

`VARIANT`, `OBJECT`, and `ARRAY` columns are supported end to end: DDL,
`DESCRIBE TABLE`, `INFORMATION_SCHEMA.COLUMNS`, inserts, updates, traversal,
casts, JSON functions, and CTAS.

Storage is compact canonical JSON text in a Delta `STRING` field:

- object keys are sorted ascending, so equal documents compare equal as text and
  `DISTINCT` / `GROUP BY` / joins behave;
- separators are compact and whitespace is dropped;
- the declared type is preserved per column, so a restart keeps `VARIANT`,
  `OBJECT`, and `ARRAY` distinct instead of degrading them to `VARCHAR`.

Writes are strict: a value inserted into a semi-structured column must be valid
JSON, `OBJECT` columns reject non-object documents, and `ARRAY` columns reject
non-array documents. Duplicate object keys are rejected, matching `PARSE_JSON`'s
default behaviour:

```sql
INSERT INTO events VALUES ('{"b": 1, "a": 2}');   -- stored as {"a":2,"b":1}
INSERT INTO events VALUES ('not json');           -- error 100132: Error parsing JSON
INSERT INTO events VALUES ('"plain text"');       -- a JSON string value
```

Traversal and casts:

```sql
SELECT v:customer[0].name        FROM t;   -- dot notation, 0-based index
SELECT v['customer'][0]['name']  FROM t;   -- bracket notation
SELECT v:"company name"          FROM t;   -- quoted keys, case sensitive
SELECT v:salesperson.name::VARCHAR, v:price::NUMBER FROM t;
SELECT GET_PATH(v, 'customer[0].name') FROM t;
SELECT '[1,2]'::VARIANT, '{"a":1}'::OBJECT;   -- casts *to* a semi-structured type
```

`::VARIANT` (and `::JSON`) is the `::` spelling of `TO_VARIANT`: it wraps the
value, so `'[1,2]'::VARIANT` is the string `"[1,2]"` and **not** equal to
`PARSE_JSON('[1,2]')`. `::ARRAY`/`::OBJECT` validate the document shape.

`v:key` returns `VARIANT`, so string values keep their quotes until you cast
them (`::VARCHAR` strips them and maps JSON null to SQL NULL). A missing key or
out-of-range index is SQL NULL; JSON `null` is a distinct value — it renders as
`null`, satisfies `IS_NULL_VALUE`, reports `TYPEOF` `NULL_VALUE`, and is *not*
`IS NULL`.

Bracket keys can be literals, dynamic expressions, or double-quoted identifiers:

```sql
SELECT v['a'], v[0], v[$1], v["a b"] FROM t;   -- $1 binds the key at runtime
```

Comparisons follow Snowflake's type-sensitive rules: the SQL operand is compared
as JSON, so `v:a = 'x'` matches a JSON string, `v:a = <varchar column>` works the
same way, and `v:a = '1'` does **not** match the JSON number `1`. `IN`, `NOT IN`,
`LIKE` and `ILIKE` are supported on variant expressions.

Functions: `PARSE_JSON`, `TRY_PARSE_JSON`, `TO_VARIANT`, `TO_JSON`,
`OBJECT_CONSTRUCT`, `OBJECT_CONSTRUCT_KEEP_NULL`, `OBJECT_KEYS`, `TYPEOF`,
`IS_OBJECT`, `IS_ARRAY`, `IS_NULL_VALUE`, `STRIP_NULL_VALUE`, `OBJECT_INSERT`,
`GET`, `GET_PATH`, `AS_OBJECT`, `AS_ARRAY`, `AS_VARCHAR`, `TO_ARRAY`,
`TO_OBJECT`.

Array functions are complete apart from `BITMAP_TO_ARRAY` (which needs
Snowflake's bitmap binary format) and the structured types:

```sql
SELECT [1, 2, 3];                              -- ARRAY constant, ARRAY type
SELECT ARRAY_SORT([3, 1, 2]);                  -- [1,2,3]
SELECT ARRAY_CONTAINS(2, [1, 2]);              -- TRUE
SELECT ARRAY_SLICE([0,1,2,3], 1, -1);          -- [1,2]
SELECT ARRAYS_TO_OBJECT(['a','b'], [1, 2]);    -- {"a":1,"b":2}
SELECT ARRAYS_ZIP([1,2], ['a']);               -- [{"$1":1,"$2":"a"},{"$1":2,"$2":null}]
SELECT '[1,2]'::ARRAY;                         -- validates and canonicalises
```

- `OBJECT_CONSTRUCT`/`_KEEP_NULL`/`OBJECT_INSERT` wrap their value arguments
  the way the array functions wrap elements: a VARCHAR that looks like a
  document (`'[1]'`) stays a string, a variant expression keeps its value, and
  `_KEEP_NULL` keeps a SQL NULL value as JSON null. Keys are read as values as
  well, so a variant string key is the key itself rather than its JSON text.
- Scalars: `ARRAY_CONSTRUCT` (including `ARRAY_CONSTRUCT()` → `[]`),
  `ARRAY_CONSTRUCT_COMPACT`, `ARRAY_CONSTRUCT_STRUCTURED`, `ARRAY_APPEND`,
  `ARRAY_PREPEND`, `ARRAY_CAT`, `ARRAY_COMPACT`, `ARRAY_CONTAINS`,
  `ARRAY_DISTINCT`, `ARRAY_EXCEPT`, `ARRAY_FLATTEN`, `ARRAY_GENERATE_RANGE`,
  `ARRAY_INSERT`, `ARRAY_INTERSECTION`, `ARRAY_MAX`, `ARRAY_MIN`,
  `ARRAY_POSITION`, `ARRAY_REMOVE`, `ARRAY_REMOVE_AT`, `ARRAY_REPEAT`,
  `ARRAY_REVERSE`, `ARRAY_SIZE`, `ARRAY_SLICE`, `ARRAY_SORT`, `ARRAYS_OVERLAP`,
  `ARRAYS_TO_OBJECT`, `ARRAYS_ZIP`.
- Aggregates: `ARRAY_AGG` (with `DISTINCT` and
  `WITHIN GROUP (ORDER BY …)`), `ARRAY_UNIQUE_AGG`, `ARRAY_UNION_AGG` (multiset
  union), `ARRAY_SUM` (element-wise, across rows). All work as window functions.
- `ARRAY_EXCEPT`/`ARRAY_INTERSECTION`/`ARRAY_UNION_AGG` use multiset semantics,
  and numbers compare across representations (`5` = `5.00`, but `'5'` is a
  string). Array results are canonical JSON text, so they chain into `FLATTEN`,
  `ARRAY_SIZE`, and the `AS_*`/`TO_*` casts.

`FLATTEN` is supported for both the table-function and lateral forms:

```sql
SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{"a":1, "b":[77,88]}'))) f;
SELECT id, f.key, f.value FROM persons p, LATERAL FLATTEN(INPUT => p.v) f;
SELECT f.index, f.value FROM t, LATERAL FLATTEN(INPUT => v, PATH => 'tags') f;
```

- `INPUT`, `PATH`, `OUTER`, `RECURSIVE`, and `MODE` are honored, with or without
  named arguments (`FLATTEN(v, 'tags', TRUE)` also works).
- Output columns are `SEQ`, `KEY`, `PATH`, `INDEX`, `VALUE`, `THIS`; `*` expands
  to the source columns followed by those six.
- Chained flattens work because each level is a derived table:
  `FROM t, LATERAL FLATTEN(INPUT => t.v) f, LATERAL FLATTEN(INPUT => f.value:items) f1`.
- `OUTER => TRUE` yields one all-NULL row for an empty object/array; `RECURSIVE`
  walks nested containers and `MODE` selects object keys, array elements, or both.
  An unknown `MODE` is rejected, and `PATH => NULL` matches nothing.
- SQL NULL input yields no rows (Snowflake does not document this case).
- `FLATTEN` works in `SELECT`, `CREATE TABLE AS SELECT`, `INSERT ... SELECT`, and
  nested subqueries.

Writes and `PARSE_JSON` enforce Snowflake's 128 MB per-value limit; `NUMBER(p,s)`
casts scale the decimal text as an `i128` and round half away from zero, so
precision is preserved up to 38 digits (out-of-range integer casts raise an
error, and an oversized exponent is rejected instead of being materialised).

Known limitations:

- `ARRAY_CONSTRUCT(NULL)` stores JSON `null`; Snowflake's internal `undefined`
  element has no JSON representation. Consequently the functions documented to
  ignore SQL NULL elements (`ARRAY_MAX`, `ARRAY_MIN`, `ARRAY_SUM`) also ignore
  JSON nulls, and `ARRAY_INSERT` pads with JSON null.
- Structured types (`ARRAY(INTEGER)`, `MAP`) are not modelled:
  `ARRAY_CONSTRUCT_STRUCTURED` builds a mixed-type semi-structured array and
  `ARRAY_SUM` accepts any numeric array.
- `BITMAP_TO_ARRAY` raises — there is no bitmap binary format, and no `BITMAP_*`
  aggregate that could produce one.
- A single array result is capped at 10 M elements. `ARRAY_REPEAT`,
  `ARRAY_INSERT` (padding) and `ARRAY_GENERATE_RANGE` raise above that instead of
  materialising the array, because the 128 MB value limit is only checked once
  the elements already exist.
- `ARRAY_SUM` over a group whose arrays are all empty returns NULL (Snowflake
  does not document that case); a group of only NULL arrays is also NULL.
- `CREATE TABLE AS SELECT` runs the same rewrites as `SELECT`, but has a
  pre-existing defect outside this layer: when a selection contains a
  `TIMESTAMP_TZ` column followed by another column, the hidden offset field is
  stored in place of that column (`CREATE TABLE g AS SELECT ts, v FROM src`
  reads back the offset minutes where `v` should be). `INSERT ... SELECT` is
  unaffected.
- DataFusion requires unique projection expression names, so the same expression
  cannot appear twice in one select list (`SELECT 1, 1` fails too). Alias
  equivalent variant accesses, e.g. `SELECT v['a'] AS x, v["a"] AS y`.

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
- `TABLES.TABLE_TYPE`, `IS_TRANSIENT`, and `IS_TEMPORARY` report the real table
  kind (`BASE TABLE` / `TEMPORARY TABLE`), and `SCHEMATA.IS_TRANSIENT` /
  `DATABASES.IS_TRANSIENT` the namespace kind.
- `TABLES` and `COLUMNS` include the temporary tables of the querying session
  (and only that session). A temporary table that shadows a permanent one is
  reported once, as the temporary one.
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
column reordering, `TIMESTAMP_TZ` offsets), stage relations (`SELECT`, joins,
CTAS, `INSERT ... SELECT`), `COPY INTO ... FROM (SELECT ...)` transformations,
unloads, file-format options, JSON/VARIANT loads, stage persistence across
restarts, and stage/table namespace collisions.

`tests/connector/test_stages.py` repeats the stage flows through
`snowflake-connector-python`: a `URL = 'file://...'` stage covers querying,
loading and unloading for any connector, while `PUT`/`GET` transfers run when the
driver still supports `locationType: LOCAL_FS` (connector 3.x) and are skipped on
newer releases.
