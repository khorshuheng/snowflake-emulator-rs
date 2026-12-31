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
  `POST /session/token`, `POST /session/token-request` (ISSUE/RENEW)
- `POST /queries/v1/query-request` (including `describeOnly`, Arrow results, JSON
  DML results, bind parameters, and `executemany` array bindings)
- `POST /queries/v1/abort-request`, `GET /queries/{id}/result`,
  `GET /monitoring/queries/{id}`
- `POST /api/v2/statements`, `GET /api/v2/statements/{handle}`,
  `POST /api/v2/statements/{handle}/cancel`
- `CREATE/DROP DATABASE`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`,
  `CREATE TABLE AS SELECT`, `CREATE TABLE ... LIKE` and `... CLONE`
  (including `CLONE ... AT|BEFORE`), `TRUNCATE TABLE`
- `ALTER TABLE`: `ADD [IF NOT EXISTS]`/`DROP [IF EXISTS]`/`RENAME COLUMN`,
  `ALTER COLUMN` (type, `NOT NULL`, default, comment), `RENAME TO`,
  `SWAP WITH`, add/drop/rename constraints, `SET`/`UNSET` table properties,
  `CLUSTER BY` / `DROP CLUSTERING KEY`, and `ALTER TABLE IF EXISTS`; added
  `DEFAULT`/`AUTOINCREMENT` columns populate existing rows and inline
  constraints on the new column are kept
- `CREATE OR ALTER TABLE` reconciles to the declared target state: columns are
  added, dropped, retyped, and constraints/clustering/properties updated
- `CREATE TABLE t (a, b) AS SELECT ...` (a CTAS column list without types)
- `CREATE TABLE` column metadata: `NOT NULL`, `DEFAULT`, `COMMENT`, `PRIMARY KEY`,
  `UNIQUE`, `CHECK`, `REFERENCES`, and a `DESCRIBE TABLE` that reports them in the
  documented 13-column set, with `NULL` (not `''`) for a field the column does not
  have — including `policy name`/`privacy domain`/`write default`, since
  there is no policy model; `DESC STAGE` reports an unset property as a blank cell,
  as its own example shows
- `CHECK` and `NOT NULL` are enforced on `INSERT`, `UPDATE`, `COPY INTO`, and
  the copy an `ALTER TABLE` rebuild performs; `PRIMARY KEY`, `UNIQUE` and
  `FOREIGN KEY` stay metadata, as Snowflake documents for standard tables, and
  adding a `CHECK` validates the rows already in the table
- `AUTOINCREMENT`/`IDENTITY` columns generate their next value when a column is
  omitted from an `INSERT`; the clause is validated (`DEFAULT` and
  `AUTOINCREMENT` are mutually exclusive — also through `ALTER COLUMN … SET
  DEFAULT` — a zero or non-integer `START`/`INCREMENT` is refused, and
  `NUMBER`/`INT`/`FLOAT` are the allowed types), a reservation that would leave
  the 64-bit range fails the statement instead of wrapping, and both
  `DESCRIBE TABLE`/`SHOW COLUMNS` and the `INFORMATION_SCHEMA.COLUMNS`
  `IS_IDENTITY`/`IDENTITY_*` fields report it. An identity column is not
  implicitly `NOT NULL`, matching `SHOW COLUMNS`' documented output
- `CREATE TABLE` requires the database and schema to exist, and `USE` validates
  the namespace; `CREATE DATABASE` creates the `PUBLIC` schema like Snowflake
- `CREATE [TRANSIENT] TABLE` properties that are stored and surfaced by
  `SHOW TABLES`: table kind, `COMMENT`, `CLUSTER BY`, `DATA_RETENTION_TIME_IN_DAYS`
- Session-scoped `TEMPORARY`/`VOLATILE` tables, `CREATE [TRANSIENT] SCHEMA` and
  `CREATE [TRANSIENT] DATABASE`, with the kind reported by `SHOW TABLES` and
  `INFORMATION_SCHEMA`; temporary tables are kept outside the permanent storage
  tree and dropped when the session ends, while `TRANSIENT` tables stay durable
- Session **variables** (`SET`, `SET (a, b) = (…, …)`, `UNSET`, `SHOW VARIABLES
  [LIKE …]`, `$name`, `GETVARIABLE(...)`, and `IDENTIFIER(...)`/`TABLE(...)` name
  arguments). `SHOW`/`DESCRIBE`/`COPY INTO`/`LIST` results and the `status` row use
  Snowflake's lower-case labels (`value`, `file`, `status`), while a column the
  user names keeps identifier casing (`SELECT 1 AS x` → `X`, `SELECT 1 AS "Mixed
  Case"` → `Mixed Case`), including a view's own output columns and a
  `CREATE VIEW v (a, b)` column list. `SHOW TABLES`/`DATABASES`/`SCHEMAS`/`COLUMNS`/`STAGES`
  honour `LIKE '<pattern>'` (case-insensitive, `%`/`_`) against the command's
  identifying name column — `column_name` for `SHOW COLUMNS`, whose table is
  chosen with `IN TABLE`. The scope and pagination clauses follow each page's own
  set: `SHOW TABLES`/`SCHEMAS` resolve `IN { ACCOUNT | DATABASE [<db>] |
  SCHEMA [<schema>] }` (a bare `<schema>` name too), `SHOW COLUMNS` resolves its
  `IN TABLE`/`VIEW`/`SCHEMA`/`DATABASE`/`ACCOUNT` scope and validates it, the
  tables/schemas/databases pages page with `LIMIT <n> [ FROM '<name>' ]` and the
  case-sensitive `STARTS WITH '<prefix>'`, and a scope that does not exist is an
  error while an existing empty one answers the full header with no rows. A
  clause the statement does not document, `SHOW TERSE`(whose `created_on` column
  this emulator does not have) and `SHOW EXTENDED`/`FULL`/`EXTERNAL` are errors
  naming the clause instead of being silently ignored. `SHOW VIEWS` lists view
  definitions in the documented 13 columns (`text` is the stored `SELECT`,
  `is_secure` follows the sidecar, `created_on` is a `TIMESTAMP_LTZ` in the
  session timezone), `SHOW OBJECTS` lists tables and views in the documented
  sixteen columns (deduplicated by name when no `IN` clause is given),
  `SHOW WAREHOUSES` reports the configured warehouse from the static model (no
  sizing or lifecycle is modelled, so the lifecycle timestamps are empty), and
  `SHOW COLUMNS` describes a view as well as a table: the
  view's output columns come from planning its body, so they carry the view's own
  spelling and Snowflake types, and a view whose body no longer resolves reports
  `View '<name>' is invalid.`
  A variable keeps the type its expression produces, so `$v + 1` is
  arithmetic on the value, and it lives exactly as long as its session; the
  documented name and 16 KB value limits apply, and an `IDENTIFIER()` argument is
  always resolved as a name, never as SQL. See
  [docs/session-variables.md](docs/session-variables.md)
- Session **parameters** from `ALTER SESSION SET`/`UNSET` (`TIMEZONE`,
  `TIMESTAMP_TYPE_MAPPING`, the `WEEK_*`, `TWO_DIGIT_CENTURY_START` and
  `ERROR_ON_NONDETERMINISTIC_*` settings, and the date/time input and output
  formats) and from the login request's `SESSION_PARAMETERS`, which clients send
  instead of `ALTER SESSION`. A parameter the emulator does not implement is an
  error rather than a silent no-op, the whole `ALTER SESSION` list is validated
  before any option is applied, and the login response echoes the session's live
  values so the driver caches the right ones
- Quoted identifiers keep their case: `CREATE TABLE "MixedCase" ("ColA" INT)`
  is created, described, and selected as written, and a reference resolves
  against that stored spelling exactly — an unquoted identifier folds to upper
  case, so `SELECT * FROM MixedCase` against that table answers
  `002003 Object 'MIXEDCASE' does not exist or not authorized.`
- `INSERT`, `SELECT`, `UPDATE`, `DELETE` through DataFusion
- `MERGE INTO` with `WHEN MATCHED ... THEN UPDATE`/`DELETE`, `WHEN NOT MATCHED
  ... THEN INSERT`, `AND` predicates evaluated in clause order, and
  `UPDATE`/`INSERT ALL BY NAME`; the three-column `MERGE` output reports the
  inserted/updated/deleted counts Snowflake does, and
  `ERROR_ON_NONDETERMINISTIC_MERGE` (default `TRUE`) decides whether a target row
  matched by several updating source rows is an error
- Snowflake query syntax, normalised onto DataFusion's planner (see
  [Query syntax](#query-syntax))
- Snowflake type mapping for numeric, string, binary, boolean, date/time,
  semi-structured, geospatial, and vector-compatible columns
- The BOOLEAN type end to end: `BOOLAND`/`BOOLOR`/`BOOLXOR`/`BOOLNOT` (which
  round fractions, unlike the operators), `TO_BOOLEAN`/`TRY_TO_BOOLEAN` over text,
  numbers and BOOLEAN values, `IS_BOOLEAN`/`AS_BOOLEAN` over VARIANT, the
  accept list applied both explicitly and implicitly, ternary logic, casts in
  both directions (`CAST(TRUE AS NUMBER)` is `1`, `CAST(2.5 AS BOOLEAN)` is
  `TRUE`, `CAST(1.5::FLOAT AS BOOLEAN)` is an error), the implicit conversions
  behind `SELECT 2 AND 0.3`/`NOT -0.4`/`TRUE = 1` and the errors where a
  predicate or `CASE` condition is not BOOLEAN, the `||` rule that separates
  boolean values from boolean predicates, and `SYSTEM$TYPEOF` — behaviour
  checked against a live Snowflake account (see
  [Logical data types](#logical-data-types))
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
- The aggregate function family: every page of
  `sql-reference/functions-aggregation` except the Cortex AI aggregates and the
  VECTOR aggregates — general (`COUNT_IF`, `MODE`, `MAX_BY`, `MIN_BY`,
  `PERCENTILE_DISC`, `KURTOSIS`, `SKEW`, the `VARIANCE` aliases), bitwise,
  boolean, `HASH_AGG`, the bitmap family, HyperLogLog/DataSketches, MinHash with
  `APPROXIMATE_SIMILARITY`, `APPROX_TOP_K`, `APPROX_PERCENTILE`, `GROUPING_ID`
  and `AGG` in semantic views (see [Aggregate functions](#aggregate-functions))
- Read-through `INFORMATION_SCHEMA` views: `TABLES`, `COLUMNS`, `SCHEMATA`,
  `VIEWS`, `DATABASES`, `STAGES`, `FUNCTIONS`, `FILE_FORMATS`, `SEQUENCES`
- Transactions: `BEGIN`/`COMMIT`/`ROLLBACK` (and `BEGIN … NAME`), writes staged
  in a per-session copy of the table so a rollback restores it exactly, DDL that
  commits the transaction first, `AUTOCOMMIT` (including a statement opening one
  implicitly), `TRANSACTION_ABORT_ON_ERROR`, `LOCK_TIMEOUT` and a waiting claim
  per table, `CURRENT_TRANSACTION()`/`LAST_TRANSACTION()`, `SHOW TRANSACTIONS`,
  `DESCRIBE TRANSACTION` and `SYSTEM$ABORT_TRANSACTION` — see
  [docs/transactions.md](docs/transactions.md)
- User-defined functions with a SQL handler — `CREATE [OR REPLACE] [SECURE] FUNCTION`
  (argument defaults, `RETURNS <type>` or `RETURNS TABLE (...)`), `DROP FUNCTION`,
  `SHOW [USER] FUNCTIONS`, and `DESCRIBE FUNCTION` — stored per schema and
  reported with Snowflake's columns, with `TEMP` functions scoped to the session.
  A scalar call inlines the body (projection, `WHERE`, `ORDER BY`, `INSERT`,
  `UPDATE`, `DELETE`, `MERGE`), and a `RETURNS TABLE` function runs in a `FROM`
  clause as a derived table (uncorrelated arguments only). The other handler
  languages, external functions and correlated table functions are rejected by
  name;
  see [docs/user-defined-functions.md](docs/user-defined-functions.md)
- Stages: `CREATE/DROP/SHOW/DESCRIBE STAGE`, `ALTER STAGE … SET FILE_FORMAT = ( … )` /
  `SET COMMENT = '…'` (the sidecar is rewritten in place, so `CREATED` and the
  data directory survive; `RENAME`, `TAG`, `UNSET` and the external-stage
  parameters are rejected by name), `PUT`, `GET`, `LIST`, and `REMOVE`
  for named (`@stage`), user (`@~`), and table (`@%table`) stages
- Named file formats: `CREATE [OR REPLACE] FILE FORMAT [IF NOT EXISTS] <name>
  [TYPE = CSV | JSON | PARQUET] [options] [COMMENT = '...']`, `DROP FILE
  FORMAT [IF EXISTS]`, `SHOW FILE FORMATS` (`LIKE`, `IN ACCOUNT`/`IN
  DATABASE`/`IN SCHEMA`, including a bare schema name) and
  `INFORMATION_SCHEMA.FILE_FORMATS`. Like `PUT`/`GET` and the function family,
  these statements have no `sqlparser` grammar and must be the whole request
- Sequences: `CREATE [OR REPLACE] SEQUENCE [IF NOT EXISTS] <name> [WITH] [START
  [WITH] [=] n] [INCREMENT [BY] [=] n] [ORDER | NOORDER] [COMMENT = '...']`,
  `DROP SEQUENCE [IF EXISTS] <name> [CASCADE | RESTRICT]`, `SHOW SEQUENCES`
  (`LIKE`, `STARTS WITH`, `LIMIT ... FROM`, `IN { ACCOUNT | DATABASE |
  SCHEMA }`) and `INFORMATION_SCHEMA.SEQUENCES`. `<seq>.NEXTVAL` works in a
  query, `INSERT ... VALUES`, `INSERT ... SELECT` and a column `DEFAULT`,
  returns a distinct value per row and per call, shares one counter across
  sessions and persists the next value in a schema sidecar so a restart
  continues where the last statement stopped. The counter is a 64-bit signed
  integer; an allocation that would leave the range fails the statement instead
  of wrapping. `START` and `INCREMENT` accept signed 64-bit integers, a zero
  increment is refused, and `OR REPLACE` resets the new version to `START`.
- Staged files are queryable: `SELECT ... FROM @stage` (including joins, CTAS and
  `INSERT ... SELECT`), `COPY INTO <table> FROM @stage`, `COPY INTO <table> FROM
  (SELECT ...)` transformations, and `COPY INTO <location>` unloads, for CSV,
  JSON and Parquet files
- `SHOW COLUMNS` (whole session schema, `IN TABLE`/`IN SCHEMA`/`IN DATABASE`/
  `IN ACCOUNT`, `LIKE`, `STARTS WITH`, `LIMIT ... FROM`) with the Snowflake
  `data_type` JSON payload and a BOOLEAN `null?` column
- `SHOW [TERSE] PRIMARY KEYS | UNIQUE KEYS [ IN { ACCOUNT | DATABASE [<db>] |
  SCHEMA [<schema>] | TABLE [<name>] } ]` in the nine columns live answers
  (`created_on`, `database_name`, `schema_name`, `table_name`, `column_name`,
  `key_sequence`, `constraint_name`, `rely`, `comment`): one row per key column in
  declaration order, the declared or generated constraint name, a bare `IN` name
  read as a table, and the database scope as the default. `TERSE` has no effect,
  `rely` reports `false`/`true`, and a constraint's `comment` is NULL because
  the emulator records no constraint comments.
- `SHOW [TERSE] IMPORTED KEYS [ IN … ]` in the seventeen-column
  reference shape (`pk_*`, `fk_*`, `key_sequence`, `update_rule`, `delete_rule`,
  `fk_name`, `pk_name`, `deferrability`, `rely`, `comment`), resolving the
  parent key's columns and name from the referenced table's sidecar. A foreign
  key with non-default referential actions (`ON DELETE CASCADE`, `MATCH
  SIMPLE`, ...) is accepted but not recorded, as live answers. `SHOW FOREIGN
  KEYS` is not answered — live rejects it as a syntax error. The same
  sidecar backs `INFORMATION_SCHEMA.TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`,
  `CONSTRAINT_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS` and
  `CHECK_CONSTRAINTS`; see [docs/constraints.md](docs/constraints.md).
- Optional basic authentication: `login-request` credentials, session-token
  validation on the wire endpoints, and a static SQL API bearer token. Identifiers
  that would escape their storage path component, and identifiers starting with
  `.` (where the emulator keeps its own per-schema state), are rejected.

Not implemented yet:

- `SHOW EXPORTED KEYS` (the reverse direction of `SHOW IMPORTED KEYS`)
- `CREATE SCHEMA`/`DATABASE ... CLONE ... AT|BEFORE`, `UNDROP`, and
  `CREATE TABLE ... USING TEMPLATE`
- `ALTER TABLE` actions with no emulator model: data metric functions, search
  optimization, masking/projection/row-access/aggregation policies, tags, and
  `ALTER CONSTRAINT ... RELY`; `SWAP WITH` only between permanent tables in the
  same schema
- `CREATE OR ALTER SCHEMA`/`DATABASE`/`VIEW`
- `CHANGES` across a table rebuild (the pre-rebuild snapshots are not stitched
  into one change stream)
- `SHOW STAGES IN SCHEMA`/`IN DATABASE` filters (the stage list is the session
  schema's)
- Staged XML, Avro, and ORC files, the `format_options` column of `SHOW FILE
  FORMATS`, `ALTER`/`DESCRIBE FILE FORMAT`, and `COPY INTO ... PARTITION_BY`
- `PUT`/`GET` against remote clients: file transfer uses `locationType:
  LOCAL_FS`, so the emulator and the client must share a filesystem
- `PUT`/`GET` through the SQL API (`/api/v2/statements` rejects them, as Snowflake
  does)
- The rest of the sequence surface: `GETNEXTVAL` as a table function,
  `ALTER SEQUENCE`, `DESCRIBE SEQUENCE` and `CREATE OR ALTER SEQUENCE` are
  rejected by name (Snowflake has no `CURRVAL`). `AUTOINCREMENT`/`IDENTITY`
  values persist with the table directory, start at their declared `START`, and
  follow the `ORDER`/`NOORDER` cache-block rules of named sequences
- Governance clauses on `CREATE TABLE` (`WITH ROW ACCESS POLICY`, `WITH TAG`,
  masking/projection policies, aggregation/storage lifecycle policies) and
  `COPY GRANTS` are rejected rather than silently ignored, because the emulator
  has no privilege or policy model
- A quoted **column** is indistinguishable from an unquoted one once it reaches
  the plan, so `"MiXeD"` and `MIXED` are one column. Object names are resolved
  exactly, and two *tables* or *views* whose names differ only by case coexist
  (`"MiXeD"` and `MIXED` are two objects, each read by its own spelling) — a
  second object is stored under a key derived from its spelling. A **schema** or
  **database** still holds one object per folded name, so two namespaces
  differing only by case cannot coexist
- Correlated user-defined table functions (`JOIN TABLE(f(t.col))`), tasks and
  pipes
- Stored procedures beyond the SQL subset: Snowflake Scripting (`BEGIN … END`
  blocks, variables, loops, cursors, RESULTSETs, exceptions), `RETURNS TABLE`,
  OUT parameters, `ALTER PROCEDURE`, `COMMENT ON PROCEDURE`, and non-SQL
  languages (Java, Python, JavaScript, Scala). The supported subset —
  `CREATE`/`DROP`/`SHOW`/`DESCRIBE PROCEDURE` and `CALL` with single-statement
  SQL bodies — is documented in [docs/stored-procedures.md](docs/stored-procedures.md)
- `SESSION_CONTEXT`/`SYS_CONTEXT`, `SETVARIABLE`/`SET_SESSION_CONTEXT`, schema
  variables (`SET <schema>.<name> = …`), and session variables of a type the
  emulator has no literal form for (`ARRAY`, `OBJECT`, `GEOGRAPHY`,
  `GEOMETRY` — `VARIANT` works). The gaps, each with its reason, are listed in
  [docs/session-variables.md](docs/session-variables.md#5-known-gaps)
- Privileges and roles beyond session display values
- Snowflake-specific functions outside the semi-structured, date/time, string and
  aggregate families, and the Cortex AI aggregates (`AI_AGG`,
  `AI_SUMMARIZE_AGG`) and VECTOR aggregates (`VECTOR_AVG`, `VECTOR_MAX`,
  `VECTOR_MIN`, `VECTOR_SUM`), which need a model or a VECTOR type
- The full Snowflake format model (`YYYY`/`MON`/`FF[n]`/`TZHTZM`/quoted
  literals are supported; `TZD` zone abbreviations and locale-dependent forms
  are not)
- `INTERVAL` data types and interval constants; `DATE ± integer` works, and
  `DATEADD` covers the arithmetic that intervals would express
- A `LATERAL` inline view outside the shapes below: more than one correlation
  equality, an outer reference in its projection alongside its own row source, or
  a `LIMIT`/`FETCH` (`JOIN LATERAL FLATTEN` works too)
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

## Building without network access

Every crates.io dependency is vendored in the `vendor` submodule
([snowflake-emulator-rs-vendor](https://github.com/khorshuheng/snowflake-emulator-rs-vendor)),
so the build needs no index and no network:

```bash
make build-offline   # git submodule update --init vendor, then build from it
make release-offline # the same, in release
make test-offline    # cargo-nextest against the vendored sources
```

`build-offline` is `cargo --config .cargo/config.vendored.toml build --locked
--offline`: the config file, not the default `config.toml`, is what points
crates.io at `vendor/`, so an ordinary `make build` still resolves from the
index and a dependency added without re-vendoring fails `build-offline` instead
of every build. `--locked` ties `vendor/` to `Cargo.lock` — the submodule holds
exactly the graph of the committed lock (465 crates, 712 MB, 78 MB to clone) and
is regenerated with `cargo vendor --locked`.

What an offline machine still needs is toolchain and system packages, not
crates: the Rust toolchain `rust-toolchain.toml` selects, `clang` and `mold`
(`.cargo/config.toml` links the test binaries with `-fuse-ld=mold`), a C/C++
compiler and `cmake` (`aws-lc-sys`, `zstd-sys`, `bzip2`, `liblzma-sys` compile
C), and `cargo-nextest` for any `test` target. Two targets stay online-only:
`make test-python` resolves its wheels from PyPI through `uv`, and `make deny`
fetches the RustSec database on first run.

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
# Idle sessions are reaped after this many seconds. 0 disables expiry.
idle_timeout_secs = 14400
# Absolute session lifetime; renewal cannot extend it. 0 disables the cap.
max_lifetime_secs = 86400

[maintenance]
# Background compaction of small data files, in seconds. 0 disables it.
interval_secs = 30
# Files are bin-packed back to this size once they outnumber bytes/this.
target_file_size_mb = 64
# A table with fewer files than this is left alone.
min_files = 8
# Tables examined per pass, so maintenance cannot stall a statement.
tables_per_tick = 64

[auth]
# Empty username/password accepts any credentials (local development).
username = ""
password = ""
# Optional bearer token required by the SQL API (/api/v2/statements).
api_token = ""
```

Environment variables override the file using the `SNOWFLAKE_EMULATOR__` prefix
and `__` for nested keys:

```bash
SNOWFLAKE_EMULATOR__SERVER__PORT=9000 \
SNOWFLAKE_EMULATOR__STORAGE__PATH=/tmp/sfemu \
SNOWFLAKE_EMULATOR__AUTH__USERNAME=alice \
SNOWFLAKE_EMULATOR__AUTH__PASSWORD=secret \
cargo run
```

CLI flags: `--host`, `--port`, `--storage-path` (alias `--db-path`).

## Sessions and authentication

The emulator implements the Snowflake session model, not just an identifier:

- `login-request` issues an opaque **session token**, a separate stable
  **master token**, and a stable numeric `sessionId`. The query endpoints only
  accept session tokens minted by the emulator; an unknown, closed, evicted, or
  expired token gets Snowflake error `390112` (SQL state `08001`). A failed
  `RENEW` returns `390114`. Tokens are never used as filesystem paths, and
  identifiers that would escape their path component (for example quoted
  `../` names) are rejected.
- `POST /session/token-request` with `{"requestType": "RENEW"}` and the master
  token rotates the session token while preserving the session, its parameters,
  and its temporary tables. `ISSUE` (or `POST /session/token` with no body)
  creates a new session.
- Sessions expire after `sessions.idle_timeout_secs` of inactivity (default 4
  hours) and have an absolute `sessions.max_lifetime_secs` cap (default 24
  hours) that renewal cannot extend. The reaper drops the session and its
  temporary tables. At `sessions.max_sessions`, the least-recently-used **idle**
  session is evicted; sessions with a statement in flight are never evicted.
  The gateway token responses report both configured lifetimes.
- Requests without an `Authorization` header run in a throwaway session that is
  discarded when the request finishes. Two tokenless callers do not share
  session parameters or temporary tables. When `auth.username`/`auth.password`
  is configured, tokenless query requests are rejected with `390100`.
- Result, monitoring, and abort endpoints require the session token that owns
  the statement (results are bound to the stable master token, so a session-token
  renewal does not break retrieval).
- Session parameters come from two places: `ALTER SESSION SET`/`UNSET` while the
  session runs, and the login request's `SESSION_PARAMETERS` object, which is how
  a client's `session_parameters={…}` (or JDBC/ODBC connection properties) arrive.
  A name the emulator does not implement is ignored at login — clients send many
  that only concern the client — while an unimplemented parameter in `ALTER
  SESSION` is an error. The login response reports the session's live values, so
  the driver's cached `TIMEZONE` matches the server. SQL variables (`SET ...`)
  are separate from parameters and belong to one session; see
  [docs/session-variables.md](docs/session-variables.md).
- The SQL API (`/api/v2/statements`) is stateless like Snowflake's: every
  request runs in a fresh session, and the body's `database`, `schema`,
  `warehouse`, and `role` apply only to that request. Temporary tables do not
  survive across SQL API calls. Set `auth.api_token` to require
  `Authorization: Bearer <api_token>` on those endpoints; when only login
  credentials are configured, a login-issued session token is accepted instead.
- With `auth.username`/`auth.password` set, `login-request` rejects mismatched
  credentials with error `390100` (SQL state `28000`), and `POST /session/token`
  ISSUE is disabled so it cannot bypass the login. Leaving both empty keeps the
  permissive local-development behavior.

Authentication is intentionally minimal: there are no roles or privileges, and
OAuth/key-pair JWTs are not validated. Env overrides use a double underscore
after the prefix, e.g. `SNOWFLAKE_EMULATOR__AUTH__USERNAME`.

### SQL API request parameters

A `POST /api/v2/statements` body may carry a `parameters` object. It applies to
that request only - the SQL API session is discarded when the response is sent,
so the next request without it renders the defaults again. A name the emulator
does not implement is ignored (clients send many that only concern the client);
a value it cannot honour is a `422` naming the parameter, with SQL state `22023`
and code `100177`. The formats are parsed by the same picture engine
`ALTER SESSION SET` drives, so a per-request picture and a session picture render
one value the same way.

| Parameter | Effect | Default |
| --- | --- | --- |
| `MULTI_STATEMENT_COUNT` | Number of statements the request may carry; `0` accepts any number | unset (any number) |
| `TIMEZONE` | Zone the statement executes in | the session's `TIMEZONE` (`America/Los_Angeles`) |
| `DATE_OUTPUT_FORMAT` | Picture for `DATE` cells in `data[]` | `YYYY-MM-DD` |
| `TIME_OUTPUT_FORMAT` | Picture for `TIME` cells | `HH24:MI:SS` |
| `TIMESTAMP_OUTPUT_FORMAT` | Fallback picture for `TIMESTAMP_*` cells | `YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM` |
| `TIMESTAMP_LTZ_OUTPUT_FORMAT` | Picture for `TIMESTAMP_LTZ` only | unset (falls back to `TIMESTAMP_OUTPUT_FORMAT`) |
| `TIMESTAMP_NTZ_OUTPUT_FORMAT` | Picture for `TIMESTAMP_NTZ` only | `YYYY-MM-DD HH24:MI:SS.FF3` |
| `TIMESTAMP_TZ_OUTPUT_FORMAT` | Picture for `TIMESTAMP_TZ` only | unset (falls back to `TIMESTAMP_OUTPUT_FORMAT`) |
| `BINARY_OUTPUT_FORMAT` | `HEX` or `BASE64` for `BINARY` cells | `HEX` |

Only `data[]` changes: `resultSetMetaData.rowType` keeps the declared wire type,
so a client that parses by position sees the same columns. A picture the parser
cannot express (`QQ`), a value that is not a string, `BINARY_OUTPUT_FORMAT` other
than `HEX`/`BASE64`, an unknown `TIMEZONE`, or a negative
`MULTI_STATEMENT_COUNT` fails the request instead of silently answering with the
default picture.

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

## Table statistics

`SHOW TABLES` and `INFORMATION_SCHEMA.TABLES` report a table's row count, size and
creation/changed timestamps. Those numbers are kept in a sidecar next to the table
(`.sfemu_stats.json`), which records the transaction-log version it describes; the
sidecar is rewritten whenever a statement writes to the table and while the catalog
loads at startup (where the table handle is already open).

Parsing each table's Delta transaction log on every metadata query would make
those queries grow with the number of commits; the sidecar is what keeps them
flat, and a per-process map keyed on the sidecar file it read keeps repeat
queries cheap. A sidecar whose version does not match the log is recomputed, so a
missed refresh costs speed rather than correctness.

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
session ends (logout, idle expiry, capacity eviction, or process exit). They
live outside the database tree, one directory per server-minted session
identity:

```text
<storage>/.sf_temp/<session id>/<database>/<schema>/<table>/
```

`DROP DATABASE`/`DROP SCHEMA` removes the temporary tables that live idle
sessions hold in that namespace. A session with a statement in flight is skipped
so its temp files are never unlinked under a running scan; its temp tables are
removed when the session ends. Temporary tables created through the SQL API live
only for that request, because the SQL API has no session continuation.

`CREATE TRANSIENT DATABASE` / `CREATE TRANSIENT SCHEMA` record their kind in a
`.sfemu_transient` marker file inside the database or schema directory, and
databases and schemas are restored on startup even when they hold no tables.

Time Travel reads (`AT`/`BEFORE` on a table, and `CHANGES`) and
`CREATE ... CLONE` are implemented; Fail-safe and `UNDROP` are not. Temporary
and transient tables have no Time Travel history.

Stages store their files outside the Delta log. A named stage has a directory of
its own, under the schema rather than in the table it is named after: Snowflake
gives a stage its own namespace, so a table, a named stage and that table's stage
may all be called `dup` — read as `dup`, `@dup` and `@%dup`.

```text
<storage>/<database>/<schema>/.sfemu_stages/<stage>/
  .sfemu_stage.json          # stage definition (format, URL, comment)
  *.csv[.gz]|*.parquet
<storage>/__sfemu_users__/<user>/          # @~ user stage files
<storage>/<database>/<schema>/<table>/__stage__/   # @%table files
```

A stage directory left in the old layout (`<schema>/<stage>/`) is moved into
`.sfemu_stages/` when the catalog loads, so stages created before the move are
found where they are expected.

## Stages

`PUT` and `GET` answer with `stageInfo.locationType = "LOCAL_FS"` and a directory
under the storage root, and return **no result columns**: the transfer metadata
is in the response `data` (`stageInfo`, `autoCompress`, `src_locations`, …) and
the client moves the bytes itself, so no S3/Azure/GCS emulation is involved and
no client-side encryption is negotiated:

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
- A read resolves its file format in a fixed order: the inline `FILE_FORMAT`
  options, then the format named by `FILE_FORMAT => 'name'` / `FORMAT_NAME =
  'name'` (in a `COPY INTO` clause or a stage reference), then the stage's own
  `FILE_FORMAT`, then - when nothing stated a `TYPE` - the staged files'
  extensions. A location that mixes formats is an error naming the types found,
  and a named format whose `TYPE` cannot read the files it was pointed at is an
  error too, instead of a zero-row load. A named format's `TYPE` defaults to
  `CSV`, as `CREATE FILE FORMAT` documents, so naming one always pins the type.
  Snowflake documents `FORMAT_NAME` and `TYPE` as mutually exclusive and leaves
  the combination undefined; the emulator resolves it by layering the inline
  options over the named format's, which is also what the Python sibling does. A format's definition is a sidecar under the
  schema (`.sfemu_file_formats/<name>/.sfemu_file_format.json`), so it survives a
  restart, is dropped with its schema or database, and never appears as a table.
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
  onto the target columns by position or by an explicit column list. On a
  row-local single-stage transform the `ON_ERROR` row policies apply here too: a
  rejected row is reported in the result and leaves no identity or sequence gap;
  joins, grouping, ordering and limits keep a row error at statement level.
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

## Logical data types

`BOOLEAN` is supported through DDL, `DESCRIBE TABLE`, `INFORMATION_SCHEMA`,
`GROUP BY`/`ORDER BY`/`IN`/`BETWEEN`/set operations, and the wire as an Arrow
boolean. The functions and the conversion rules — which page each behaviour comes
from, where the rounding differs from the operators, why a predicate is never
coerced, and what is still different — are in
[docs/logical-types.md](docs/logical-types.md), whose expectations were also
checked against a live Snowflake account.

```sql
SELECT NOT 'yes', 2 AND 0.3, TRUE = 1;          -- false, true, true
SELECT 1 WHERE 1;                               -- 002034: not a predicate
SELECT CASE WHEN 'true' THEN 'a' END;           -- 001038: expected BOOLEAN
SELECT 'A' || (0 = 1);                          -- 001044: predicate in ||
SELECT BOOLAND('0.3', 1), BOOLAND(2, 0.3);      -- false, false (text/number)
SELECT TO_BOOLEAN(0), TO_BOOLEAN('yes'), TRY_TO_BOOLEAN('maybe');  -- false,true,NULL
SELECT BOOLAND(1, -2), BOOLAND(0, NULL), BOOLNOT(NULL);           -- true,false,NULL
SELECT NULL::BOOLEAN AND TRUE, FALSE OR NULL, NOT NULL;            -- NULL, NULL, NULL
SELECT CAST(TRUE AS NUMBER), CAST(2.5 AS BOOLEAN);                 -- 1, true
SELECT SYSTEM$TYPEOF(TO_BOOLEAN('yes'));                           -- BOOLEAN[SB1]
```

- One accept list (`true/t/yes/y/on/1`, `false/f/no/n/off/0`, trimmed,
  case-insensitive) serves both explicit conversion and the implicit coercion of
  an `AND`/`OR`/`NOT` operand or a comparison side: `NOT 'yes'` is FALSE.
  `CAST`/`TO_BOOLEAN` follow it too, so `TO_BOOLEAN('1.0')` is an error.
- A predicate is never coerced: `SELECT 1 WHERE 1` is `002034`, `CASE WHEN 1` is
  `001038`, `IFF(1, …)` is `001044`, and `SUM(TRUE)` is `001044`.
- `BOOLAND`/`BOOLOR`/`BOOLXOR`/`BOOLNOT` take numbers (text is read as a number,
  so `BOOLAND('0.3', 1)` is FALSE), round fractions before the zero test
  (`BOOLAND(2, 0.3)` is FALSE) and follow the pages' NULL rules; `AND`/`OR`/`NOT`
  do not round (`2 AND 0.3` is TRUE), which is the workaround the pages print.
- Implicit BOOLEAN conversions are inserted by `engine/bool_rewrite.rs`, which
  learns the declared types of the statement's columns from one catalog pass
  shared with the semi-structured rewriter.
- A boolean *value* concatenates implicitly (`'A' || TRUE`, `'A' || b`,
  `'A' || BOOLAND(1, 1)`), a boolean *predicate* does not: `'A' || (0 = 1)` raises
  `001044 (42P13) Invalid argument types for function '||': (VARCHAR(1), BOOLEAN)`.
- `SYSTEM$TYPEOF` reproduces the pages' spellings for literals and for BOOLEAN/
  NUMBER/VARCHAR/FLOAT columns; other types report an unsupported feature rather
  than a guessed suffix.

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

The storage form is compact, but a whole document returned in a result column is
rendered with Snowflake's two-space indentation; a JSON scalar (`true`, `3`,
`"a"`) keeps its compact spelling.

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

A `CASE` over a semi-structured branch — and therefore `COALESCE`, `NVL`,
`IFNULL` and `IFF`, which are written as a `CASE` first
(`engine/conditional_rewrite.rs`) — takes Snowflake's type for the pair: the branch
that does not belong to it is converted, so `COALESCE(v:flag, FALSE)` is `VARIANT`
(`true`/`false` as JSON text) while `COALESCE(v:name, 'x')` is `VARCHAR` holding
`a`, not `"a"`. That rewrite is also what makes `COALESCE(v:path, FALSE)` plan at
all: DataFusion's own `coalesce` needs one type for its arguments and refuses the
pair as `coalesce(Utf8, Boolean)`.

Bracket keys can be literals, dynamic expressions, or double-quoted identifiers:

```sql
SELECT v['a'], v[0], v[$1], v["a b"] FROM t;   -- $1 binds the key at runtime
```

Comparisons follow Snowflake's type-sensitive rules: the SQL operand is compared
as JSON, so `v:a = 'x'` matches a JSON string, `v:a = <varchar column>` works the
same way, and `v:a = '1'` does **not** match the JSON number `1`. `IN`, `NOT IN`,
`LIKE` and `ILIKE` are supported on variant expressions.

Functions: `PARSE_JSON` (with the optional `'s'`/`'d'` duplicate-key
parameter), `TRY_PARSE_JSON`, `TO_VARIANT`, `TO_JSON`, `CHECK_JSON`,
`OBJECT_CONSTRUCT`, `OBJECT_CONSTRUCT_KEEP_NULL`, `OBJECT_KEYS`, `TYPEOF`,
`IS_OBJECT`, `IS_ARRAY`, `IS_NULL_VALUE`, `STRIP_NULL_VALUE`, `OBJECT_INSERT`,
`OBJECT_DELETE`, `OBJECT_PICK`, `OBJECT_AGG`, `GET`, `GET_PATH`,
`GET_IGNORE_CASE`, `IS_DATE`/`IS_DATE_VALUE`, `IS_TIME`, `IS_TIMESTAMP_NTZ`,
`IS_TIMESTAMP_LTZ`, `IS_TIMESTAMP_TZ`, `IS_BINARY`, `IS_CHAR`, `AS_OBJECT`,
`AS_ARRAY`, `AS_VARCHAR`/`AS_CHAR`, `AS_BOOLEAN`, `AS_INTEGER`,
`AS_DOUBLE`/`AS_REAL`, `AS_DATE`, `AS_TIME`, `AS_TIMESTAMP_NTZ`,
`AS_TIMESTAMP_LTZ`, `AS_TIMESTAMP_TZ`, `AS_BINARY`, `TO_ARRAY`, `TO_OBJECT`.

A typed value inside a `VARIANT` (a `DATE`, `TIME`, `TIMESTAMP_*` or `BINARY`
wrapped by `TO_VARIANT` or `::VARIANT`) is stored as a JSON string with an
internal type tag: the tag is derived from the cast's Arrow type and is removed
on every output path (wire, Arrow, unload and `SHOW VARIABLES`), so the client
sees the ordinary JSON string `"2024-10-10"`. A user string starting with the
private marker character is escaped so it cannot pose as a tagged scalar.
`TYPEOF` reports the stored type (`DATE`, `TIME`,
`TIMESTAMP_NTZ`, `TIMESTAMP_TZ`, `BINARY`) and the `IS_*`/`AS_*` typed family
reads that tag; an untagged JSON string is `VARCHAR`, so
`IS_DATE(TO_VARIANT('2020-01-01'))` is `false`. `TIMESTAMP_LTZ` and
`TIMESTAMP_TZ` share one stored tag (and one Arrow type) in a `VARIANT`: both
predicates answer alike, both casts match, and `TYPEOF` reports
`TIMESTAMP_TZ`. Existing `VARIANT` columns written before the tag are untagged
strings and must be recreated (`docs/semi-structured-types.md` §10).

`GET_PATH` accepts `:` wherever `.` is allowed (`'vehicle[0]:make'`), and a
quoted key that contains one stays literal (`v:"a:b"`). `ARRAY_CONSTRUCT()` and
`OBJECT_CONSTRUCT()` take no arguments and return `[]` / `{}`.

`OBJECT_CONSTRUCT(*)` (with `* ILIKE '<pattern>'` and `* EXCLUDE …`) expands
the row source's own columns into key/value pairs, the same walk `SELECT *`
uses; keys keep the column's Snowflake-visible spelling and a source whose
columns cannot be enumerated is an error rather than `{}`.

`OBJECT_INSERT`/`OBJECT_DELETE`/`OBJECT_PICK`/`OBJECT_AGG` split the documented
work: `OBJECT_PICK` also accepts one `ARRAY` of keys, `OBJECT_DELETE` takes the
keys as arguments only, and `OBJECT_AGG` ignores a NULL key or value, raises
`Duplicate field key '…'` on a repeated key, and returns `{}` for a group with no
rows (the choice `ARRAY_AGG` makes here for `[]`).

The `IS_*` predicates widen towards the more general numeric type — an INTEGER
is also a DECIMAL and a DOUBLE — while `AS_*` is strict: an INTEGER is not a
DOUBLE, `AS_VARCHAR` accepts the VARCHAR type alone, and a type mismatch returns
NULL rather than an error. `AS_INTEGER` is `NUMBER(38,0)`, so a 30-digit JSON
integer survives it and anything past 38 digits raises.

Array functions are complete apart from the structured types:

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
  `ARRAY_DISTINCT` (and the legacy spelling `ARRAY_UNIQUE`), `ARRAY_EXCEPT`,
  `ARRAY_FLATTEN`, `ARRAY_GENERATE_RANGE`, `ARRAY_INSERT`, `ARRAY_INTERSECTION`,
  `ARRAY_MAX`, `ARRAY_MIN`, `ARRAY_POSITION`, `ARRAY_REMOVE`, `ARRAY_REMOVE_AT`,
  `ARRAY_REPEAT`, `ARRAY_REVERSE`, `ARRAY_SIZE`, `ARRAY_SLICE`, `ARRAY_SORT`,
  `ARRAYS_OVERLAP`, `ARRAYS_TO_OBJECT`, `ARRAYS_ZIP`.
- `ARRAY_FLATTEN(arr, depth)` accepts the legacy depth argument for compatibility
  only: Snowflake's documented signature is `ARRAY_FLATTEN(arr)` (one level). The
  depth must be a constant between 1 and 10; a computed depth is rejected, and
  flattening stops once the elements are no longer arrays.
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
- `BITMAP_TO_ARRAY` reads the payload the `BITMAP_*` aggregates produce
  (`docs/aggregate-functions.md`).
- A single array result is capped at 10 M elements. `ARRAY_REPEAT`,
  `ARRAY_INSERT` (padding) and `ARRAY_GENERATE_RANGE` raise above that instead of
  materialising the array, because the 128 MB value limit is only checked once
  the elements already exist.
- `ARRAY_SUM` over a group whose arrays are all empty returns NULL (Snowflake
  does not document that case); a group of only NULL arrays is also NULL.
- A select list may repeat a name (`SELECT 1, 1`, `SELECT 1 AS a, 2 AS a`), but
  a table's or a view's column list may not: `CREATE TABLE … AS` and
  `CREATE VIEW` reject one that does, where Snowflake's own wording is not
  reproduced. A bare column keeps its qualifier, so `SELECT a, t.a FROM t` still
  fails as a duplicate projection name.
- Not implemented over array **columns**: `FILTER`/`TRANSFORM`/`REDUCE` work over
  array literals (see below); a `VARIANT`/`ARRAY` column and a NULL array are recorded
  defects, `engine/lambda.rs`, not silently degraded.
- `CHECK_JSON` reports the JSON parser's message rather than Snowflake's wording;
  `PARSE_JSON` rejects the `undefined`/trailing-comma arrays that appear in some
  doc examples (`[1, ,77]`), because a sparse array has no JSON form.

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
- Session tokens, renewal, idle expiry, and the SQL API's per-request sessions
  are described under [Sessions and authentication](#sessions-and-authentication).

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

## Metadata functions

`GET_DDL('<type>', '<name>' [, <fully_qualified>])` returns the `CREATE`
statement that recreates a table or a view, rendered from the catalog on every
call — so a table altered, cloned or created by `CTAS` reports the shape it has
now. `TABLE` and `VIEW` are interchangeable, `ICEBERG_TABLE` and `DYNAMIC_TABLE`
answer a base table's DDL, and every other object type answers the not-found
error live gives for it. See [docs/metadata-functions.md](docs/metadata-functions.md)
for the rendering rules (live's own spacing, tabs and modifier order) and where
the output differs.

## Views

`CREATE [OR REPLACE] [SECURE] VIEW <name> [(<columns>)] AS <query>`, `DROP VIEW`
and `SELECT` from a view are supported. A definition is stored as
`<storage>/<database>/<schema>/<view>/.sfemu_view.json` and expanded when the view
is referenced, so views are late-bound: replacing or altering a base table is
reflected by the next query, views can be nested, and a definition that no longer
resolves fails at query time. A view's unqualified table names resolve against
the schema that holds the view, as in Snowflake (the body is qualified when the
view is created; older definitions are qualified when expanded). `CREATE VIEW`
validates the body (unknown objects and a column count that does not match are
rejected) without running it, and a table and a view cannot share a name. A
declared column list (`CREATE VIEW v (a, b) AS …`) renames the body's output
columns, and each column keeps the spelling Snowflake reports: a quoted alias as
written, an unquoted alias folded to upper case, an unaliased column with its
source's spelling. Views appear in `SHOW OBJECTS` with kind
`VIEW` and in `INFORMATION_SCHEMA.VIEWS` with their definition.

A view body may use a `WITH` clause (`sql-reference/constructs/with`): the bindings
are resolved when the view is created and again each time it is expanded, and a
binding shadows a base table of the same name, as it does in Snowflake.
`CREATE RECURSIVE VIEW v (a, b) AS (anchor UNION ALL recursive)` is stored as the
recursive CTE it stands for — `WITH RECURSIVE v (a, b) AS (…) SELECT * FROM v` —
so the body may name the view itself (`sql-reference/sql/create-view`, "Recursive
views"). The column list is optional: without one the view takes the anchor
branch's names, and its spelling.

A recursive column's type comes from both branches, so a bare `NULL` in the anchor
takes the type the recursive branch produces. The type is inferred before the
statement is planned (`engine/recursive_typing`), because the planner types a
recursive column from the anchor alone, which would answer NULL for every row
instead. It covers every statement that can hold a recursive CTE — a query, an
`INSERT` source, an `UPDATE`/`DELETE`/`MERGE` row source or subquery, a CTAS body
— and the numbers, text, boolean, date, time and `TIMESTAMP_NTZ` types. A view is
typed once when it is created and stores the cast, so reading it plans its body
once.

A column is reported rather than answered as NULL when no type can be read from
the recursive branch (it only re-emits the anchor's `NULL`) or when the type has
no cast target this engine plans (`BINARY`, `TIMESTAMP_LTZ`, `TIMESTAMP_TZ`, the
semi-structured types); cast the anchor's `NULL` (`CAST(NULL AS INTEGER)`) in
those cases.

Materialized views and `ALTER VIEW` are not implemented.

## Schema changes and constraints

Constraints follow Snowflake's split for standard tables: `NOT NULL` and
`CHECK` are enforced on every write (`INSERT`, `UPDATE`, `COPY INTO`, and the
internal copy an `ALTER TABLE` rebuild performs), while `PRIMARY KEY`, `UNIQUE`
and `FOREIGN KEY` are recorded and reported by `DESCRIBE TABLE` but not
enforced. A `CHECK` evaluates to `FALSE` and raises `CHECK constraint '…' is
violated.`; `NULL` passes, as it does in Snowflake. A `CHECK` expression is
rewritten through the engine's function and identifier passes before it is
stored for enforcement, so `LEFT`/`SUBSTR`/`RLIKE`, quoted mixed-case columns,
and numeric casts behave exactly as they do in a `SELECT`. An expression that
cannot be planned, or is not boolean, is rejected by `CREATE TABLE` /
`ALTER TABLE ... ADD CONSTRAINT` instead of leaving a table that rejects every
write; adding a constraint validates the rows already present.

Delta has no column-mapping mode here, so the schema changes that cannot be
expressed as metadata — `DROP COLUMN`, `RENAME COLUMN`, a data type change,
and `SET`/`DROP NOT NULL` — rebuild the table: the new definition is staged next
to it, the rows are copied through a projection, and the old table is replaced
only if the copy succeeds. `ADD COLUMN` is metadata-only for a nullable column
with no default; a column added with a `DEFAULT`, with `AUTOINCREMENT`, or with
`NOT NULL` is populated for the rows already present (the default, the next
sequence values, or a clean failure for `NOT NULL` without a default). Inline
constraints on an added column are kept, and the default of a column added with
one cannot be dropped later (`alter-table-column`). Comments, other
constraints, clustering, and table properties are metadata-only.
`CREATE OR ALTER TABLE` uses the same machinery to reach the declared target
state.

`ALTER COLUMN ... SET DATA TYPE` follows Snowflake's rule: the target type must
be `NUMBER` or a text type, and a text column can only widen. A column in a
clustering key cannot be renamed; dropping it removes it from `CLUSTER BY`.

`CREATE TABLE ... CLONE` copies the source definition (columns, constraints,
clustering key, comment, retention) and its data, and `CLONE ... AT|BEFORE`
resolves the clause through the same Time Travel mapping as a query. A clone is
staged before the target is replaced, so a table can replace itself with a clone
(e.g. a Time Travel restore); cloning from a schema/database that does not exist
is rejected before anything is removed. `CREATE SCHEMA ... CLONE` and
`CREATE DATABASE ... CLONE` copy the child tables, views, and stages.
`CREATE TABLE ... LIKE` copies columns, constraints, and the clustering key, but
no data.

A rebuild rewrites the table's data, but it keeps Time Travel history: the old
table (its Delta log, data, and schema sidecar) is moved to a hidden
`.sf_history` directory under the schema before the replacement is swapped in,
and `AT`/`BEFORE` queries for a point before the rebuild open that snapshot with
the schema it had then. `BEFORE`/`AT` points that land on a rebuild's internal
staging versions resolve to the pre-rebuild snapshot instead of an empty table.
`CREATE TABLE ... CLONE ... AT|BEFORE` uses the same history-aware resolution,
including cloning a point before a rebuild; cloning at the current version also
works. Snapshots are purged once they leave the table's
`DATA_RETENTION_TIME_IN_DAYS` window (temporary/transient tables keep none) when
the table is loaded, written, or rebuilt, and they are discarded when the table
is dropped or replaced. Purging is serialized with Time Travel readers through
the table lock. Repeated rebuilds keep one full copy per rebuild until
the retention window purges it. `CHANGES` across a rebuild is not stitched from
the snapshots.

Statements take per-table locks: DML and reads hold the read side for the
duration of the statement and a schema rewrite holds the write side, so a
rebuild waits for in-flight statements and new statements wait for the rebuild
instead of writing into the table that is about to be replaced. Only the
statement's **targets** take the write side; tables it reads (`CLONE`/`LIKE`
sources, a view body, a CTAS source) take the read side, so a replacing DDL does
not stop writers on its sources. View reads are expanded to their base tables
(in the view's schema) before locking. Every table statement also holds its
schema/database read locks; `DROP SCHEMA`/`DROP DATABASE` take the namespace's
write lock, `CREATE SCHEMA` its schema lock, and `DROP VIEW` the view's write
lock. A rebuild copies through a worker with a larger stack and yields the tokio
worker while it does so.

## Correlated subqueries

Snowflake evaluates a correlated scalar subquery once per outer row
(<https://docs.snowflake.com/en/user-guide/querying-subqueries>), wherever the
expression sits. DataFusion decorrelates it only in a projection item and in a
filter, so `engine/correlated_rewrite.rs` moves it into the query's row source
first: the `FROM` becomes a derived table carrying the value as a hidden
`__sf_corr_N` column, the clause reads that column, and the derived table reuses
the row source's own alias so every qualified reference still resolves. When the
row source is a join, the factor the subquery's correlation names is the one
wrapped. The result
layer drops a `__sf_`-prefixed column, so the client and any consumer (a CTAS, an
`INSERT … SELECT`) sees the columns the statement asked for.

| Position | Behaviour |
| --- | --- |
| `SELECT` list, `WHERE`, `CASE`/`COALESCE`, a `HAVING` scalar | evaluated, as it always was, with a bare outer name resolved to its enclosing row source |
| an aggregate argument (`SUM((SELECT …))`) | evaluated per row, then aggregated |
| a window function's argument or `PARTITION BY` | evaluated per row |
| a `GROUP BY` expression, or a `GROUP BY` on the item's alias | evaluated per row, then grouped |
| an `ORDER BY` expression | evaluated per row, into the row source; the projection keeps its own columns |
| a plain `UPDATE … SET c = (SELECT …)` | see [docs/dml.md](docs/dml.md#update-with-a-subquery) |
| a `JOIN … ON` condition | the factor the subquery reads carries the value, so the condition sees it per joined row |
| a projection or aggregate argument over a join | same: the value comes from the one factor the subquery names |
| `EXISTS`/`IN` in a projection item, a `GROUP BY` key or a sort key | rewritten as a count of the subquery's rows first, so it is evaluated per row, correlated or not |

`EXISTS`, `NOT EXISTS`, `IN`, `NOT IN`, `ANY` and `ALL` subqueries are evaluated
correlated or not, as live does. An `ORDER BY` inside one of them is dropped when
the subquery has no row limit — a row set carries no order, and live answers the
shape — while a `LIMIT` there keeps its own order, since live answers
`IN (SELECT … ORDER BY … LIMIT 2)` by that order.

A set subquery in a position the planner does not decorrelate — a `SELECT` item, a
`GROUP BY` key, a sort key, an aggregate or window argument — is rewritten before
planning, because live evaluates those as well: `EXISTS (q)` becomes
`(SELECT COUNT(*) > 0 …)` and `IN (q)` a `CASE` over row counts, which the scalar
subquery machinery then evaluates per outer row. The count reads the body in place
— its own `FROM` and `WHERE`, where the planner decorrelates the correlation — or
carries it whole behind a derived table, which keeps the body's grouping, row limit
and set modifiers. An `IN` operand stays outside the subquery's scope whenever the
body allows it, because a bare column name moved inside would resolve to the
subquery's own column. `WHERE`, `HAVING` and a join's `ON` are left alone — a
semi-join is the better plan. `IN` keeps three-valued logic: an unknown answer
stays NULL, and an empty set answers FALSE even when the operand is a column that
holds NULL.

Two shapes are refused with live's own error rather than a plan message:

* `002031 (42601)` `Unsupported subquery type cannot be evaluated` for a
  correlated scalar that cannot be shown to return one row (no aggregate over the
  correlated rows, or an explicit `GROUP BY`), and for a correlated subquery of
  any kind carrying a `LIMIT`/`FETCH`.
* `002024 (42601)` `[…] is not a valid order by expression` for a correlated
  scalar in the `ORDER BY` of a `DISTINCT` or aggregating query, which live
  refuses because such a query may only sort by its select list. The bracketed
  expression is the statement after this engine's aggregate rewrite, so it may
  show an internal spelling such as `sf_agg_numeric` where live shows `SUM(…)`.

What the set-subquery rewrite declines, because a count cannot express it: a
correlated body carrying `HAVING` or with no `FROM` at all, a correlated body
grouped by `ROLLUP`/`CUBE`/`GROUPING SETS` (which live refuses too), and a
correlated `IN` whose operand is a bare column name — moved into the subquery's
scope, that name would resolve to the subquery's own column.

What is deliberately not refused, because live refusals make a query *fail* and
this engine would rather answer: a global aggregate ordered by a correlated
scalar is refused here (the value would have to be evaluated after the grouping)
while live answers one row.

A subquery that names *both* sides of a join has no single row to be computed
against and is refused with `002031`, as live refuses it. A correlation nested
two levels is lifted when the enclosing scalar query is a stateless one-row
`SELECT` (its body is inlined first); otherwise the enclosing query is subject to
the same single-row rule as any other correlated scalar.

Two shapes live evaluates are still refused here and are tracked as separate
tasks: a correlated predicate over an aggregate that is not an equality
(`o.amt > c.thr` instead of `o.cid = c.id`), and a correlated scalar over a
`UNION ALL` CTE or derived-table row source, which can hit a planner or type
error.

## Correlated `LATERAL`

DataFusion has no lateral join, so the shapes live evaluates are rewritten
(`engine/select_rewrite.rs`):

```sql
FROM customers c, LATERAL (
       SELECT amount FROM orders o WHERE o.customer_id = c.id) latest
-- becomes a join on the correlation key
```

Supported: one correlation equality in the inline view's `WHERE` with a projection
over the inner row, a projection of the outer row only (`LATERAL (SELECT c.id)`),
and an aggregate over the correlated rows (`COUNT(*)`, `SUM(…)`). The last two are
inlined rather than joined — a derived table cannot read the outer row, and an
aggregate has to answer `0` for an outer row with no match — the aggregate as a
correlated scalar subquery, which reads `0` on its own.

The inline view needs no alias, as live's syntax has none: its columns keep their
own names (`SELECT * FROM t, LATERAL (SELECT t.a + 1)` answers `T.A + 1`, an
unnamed `COUNT(*)` answers `COUNT(*)`), an alias keeps those names and `lv(c)`
renames them, and only a view the statement named can be referenced by name. A
bare name that both the inline view and its row source carry is `002028 ambiguous
column name`, resolved against the row source's real columns — a row-generating
table function's outputs (`FLATTEN`, `SPLIT_TO_TABLE`) and a user-defined table
function's declared `RETURNS TABLE(...)` columns included. A factor whose columns
cannot be known before planning (a stage relation, `PIVOT`, `MATCH_RECOGNIZE`)
refuses the name instead of guessing at it.

Several laterals chain, each reading the previous one, and an inline view is a
scope of its own: its names are not in scope inside a nested subquery, so a
subquery's own row sources resolve first.

Every spelling without an `ON` clause — `, LATERAL (…)`, `CROSS JOIN LATERAL`,
`JOIN`/`INNER JOIN`/`LEFT JOIN LATERAL` — is the comma form: an outer row the
inline view does not match is dropped for a projection and counted `0` for an
aggregate. `LIMIT`/`FETCH` under correlation is `002031 (42601)`.

The `ON`-carrying spellings follow live cell for cell, because live refuses spells
its own page calls equivalent (`INNER JOIN LATERAL` is the comma form there):
`INNER JOIN … ON` answers `000603` for a correlated projection, `LEFT JOIN … ON`
executes that one NULL-filled on the unmatched outer row, and the rest of the
`ON` cells answer `002031`/`000603` per shape. Anything outside these shapes keeps
a clear error rather than a guess.

## Semantic views

`CREATE [OR REPLACE] SEMANTIC VIEW` stores logical tables, the relationships
between them, and named facts, dimensions and metrics
(`sql-reference/sql/create-semantic-view`). `sqlparser` has no grammar for it, so
the statement is parsed from its text and kept as a sidecar
(`.sfemu_semantic_view.json`) next to the schema's tables.

```sql
CREATE OR REPLACE SEMANTIC VIEW sales_view
  TABLES (o AS orders PRIMARY KEY (id), c AS customers PRIMARY KEY (id))
  RELATIONSHIPS (o (customer_id) REFERENCES c (id))
  FACTS (o.amount AS o.amount)
  DIMENSIONS (o.region AS o.region, c.name AS c.name)
  METRICS (o.revenue AS SUM(o.amount), o.total_orders AS COUNT(*));

SELECT * FROM SEMANTIC_VIEW(sales_view METRICS revenue DIMENSIONS region);
```

- The requested metrics/facts/dimensions are substituted by their definitions and
  planned as one `SELECT … GROUP BY` over the logical tables, joined along the
  declared relationships. Metrics aggregate, facts and dimensions do not.
- The `WHERE` inside `SEMANTIC_VIEW(...)` takes the semantic names (they are
  substituted by their definitions) and can also use table columns directly.
- `DROP SEMANTIC VIEW` works; a name cannot be reused while it exists.
- Ignored because they do not change results: `LABELS`, `WITH SYNONYMS`, `TAG`
  and the AI/Cortex clauses. Not supported: window-function metrics,
  `NON ADDITIVE BY`, `USING (relationship)`, and `SHOW`/`DESCRIBE SEMANTIC VIEW`.

## Resampling

`RESAMPLE` fills the gaps in a time series (`sql-reference/constructs/resample`).
`sqlparser` cannot parse the clause, so it is lifted out of the statement text and
the rows are resampled in the emulator:

```sql
SELECT * FROM sensor RESAMPLE(USING unixtime INCREMENT BY 1);
SELECT * FROM temps  RESAMPLE(USING observed INCREMENT BY INTERVAL '5 minutes'
                              PARTITION BY city
                              METADATA_COLUMNS IS_GENERATED() AS gen, BUCKET_START());
```

- Input rows are returned unchanged; a bucket with no input row contributes one
  generated row whose time column is the bucket start, partition columns keep their
  values, and all other columns are `NULL`.
- Buckets are aligned to 1970-01-01 (numeric increments divide the value,
  `INTERVAL` increments divide the timestamp's own ticks), so the alignment matches
  Snowflake for both `NUMBER` and `TIMESTAMP_NTZ` time columns.
- `PARTITION BY` resamples each combination independently; `METADATA_COLUMNS`
  adds `IS_GENERATED()` and/or `BUCKET_START()`.
- `RESAMPLE` is applied before the statement's `WHERE`, as documented.
- Intervals of months, quarters or years are rejected: they cannot be expressed as
  a fixed number of seconds.

## Row pattern recognition

`MATCH_RECOGNIZE` is a backtracking regular-expression match over rows, which SQL
cannot express, so the emulator runs it itself (`engine/match_recognize.rs`) and
exposes the result:

- `PARTITION BY` and `ORDER BY` split and order the input.
- `PATTERN` supports symbols, concatenation, alternation, grouping and the greedy
  quantifiers `*`, `+`, `?`, `{n}`, `{n,}`, `{,m}` and `{n,m}`; matching backtracks
  like a regular-expression engine, as the documentation describes.
- `DEFINE` predicates assign symbols to rows; a symbol that appears only in the
  pattern matches every row.
- `MEASURES` supports `FIRST`, `LAST`, the aggregates `SUM`/`AVG`/`MIN`/`MAX`/
  `COUNT`, `MATCH_NUMBER()` and `CLASSIFIER()`. A bare expression is taken from the
  match's last row (the current row in `ALL ROWS PER MATCH`).
- `ONE ROW PER MATCH` (default) returns the partition columns and the measures;
  `ALL ROWS PER MATCH` returns the input columns and the measures.
- `AFTER MATCH SKIP` supports `PAST LAST ROW` (default), `TO NEXT ROW`, and
  `TO [FIRST|LAST] <symbol>`.

Not supported, and reported as errors rather than guessed: `PERMUTE`, exclusion
`{- ... -}`, the `^`/`$` boundary symbols, reluctant quantifiers, `PREV`/`NEXT`
navigation in `DEFINE`, `OMIT EMPTY MATCHES` and `WITH UNMATCHED ROWS`.
`LAG`/`LEAD` inside `DEFINE` are rejected by DataFusion's window expression
implementation.

## Time Travel and change tracking

Tables are Delta tables, so every write leaves a version behind and the history is
already on disk. `AT` / `BEFORE` read one of those versions
(<https://docs.snowflake.com/en/sql-reference/constructs/at-before>):

```sql
SELECT * FROM orders AT(TIMESTAMP => '2024-05-01 09:00:00'::TIMESTAMP_TZ);
SELECT * FROM orders BEFORE(STATEMENT => '0190f8…');
SELECT * FROM orders AT(OFFSET => -3600);          -- seconds relative to now
```

- `TIMESTAMP` picks the newest version committed at or before that instant;
  `OFFSET` is a number of seconds relative to now; `STATEMENT` resolves to the
  commit made by that statement of the current session (`BEFORE(STATEMENT)`
  steps one version back). Timestamps use the session timezone for literals
  without one.
- The result has the schema the table had *then*: a column added afterwards is
  not selected, as in Snowflake.
- The retention window is the table's `DATA_RETENTION_TIME_IN_DAYS` (one day for
  permanent tables, zero for transient and temporary ones). Expired versions
  fail with "Time Travel data has expired". Files outside the window are purged
  when Time Travel resolves a version — vacuuming lists the whole table directory,
  so it is not paid on every write.
- `CHANGES(...) AT(...) [END(...)]` returns the rows that differ between two
  versions with `_METADATA$ACTION`, `_METADATA$ISUPDATE` and
  `_METADATA$ROW_ID`. Tables have no enforced primary keys, so — as Snowflake
  documents for a table without one — an update appears as a `DELETE` plus an
  `INSERT` with `_METADATA$ISUPDATE = FALSE`.
- `TABLE(RESULT_SCAN('<statement id>'))` and
  `TABLE(RESULT_SCAN(LAST_QUERY_ID()))` re-read one of the last ten results of
  the session. Both the statement history and those results live in memory, so
  they do not survive a restart.

## Aggregate functions

Every documented aggregate answers a query except the Cortex AI aggregates and
the VECTOR aggregates. The details — which doc page each behaviour comes from,
the syntax the pages forbid, and the deviations — are in
[docs/aggregate-functions.md](docs/aggregate-functions.md).

```sql
SELECT COUNT_IF(amount > 100), MODE(region), MAX_BY(id, amount) FROM orders;
SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY amount) FROM orders;
SELECT LISTAGG(DISTINCT region, ',') WITHIN GROUP (ORDER BY region) FROM orders;
SELECT HLL(customer_id), APPROXIMATE_SIMILARITY(mh) FROM events;
SELECT BITMAP_COUNT(BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(id))) FROM events;
```

- `LISTAGG` is an aggregate of its own, so `DISTINCT`, `WITHIN GROUP` and the
  empty delimiter all work, and an all-NULL group returns the empty string while a
  group with no rows stays NULL.
- `LISTAGG`, `PERCENTILE_CONT` and `PERCENTILE_DISC` also have their documented
  *window* form, `WITHIN GROUP (ORDER BY …) OVER ( [PARTITION BY …] )`. DataFusion
  refuses that combination outright, so `engine/window_rewrite.rs` moves the
  ordering into the `OVER` clause and pins the frame to the whole partition —
  which is why the window form is the one place a `LISTAGG` may carry several
  ordering keys. The two sub-clauses the pages rule out there (`ORDER BY` inside
  `OVER`, an explicit frame) are rejected. A descending `WITHIN GROUP` for the
  percentiles becomes `1 - p`, the same inversion the aggregate accumulators do,
  so both forms agree.
- `MEDIAN`/`PERCENTILE_CONT` declare `NUMBER(38, s + 3)` for a fixed-point
  argument, which is the scale the doc examples print.
- `RATIO_TO_REPORT(x) OVER (…)` is an internal window function
  (`engine/window_rewrite.rs` + `engine/num_udf.rs`), so `x` is evaluated once
  per row even when it is volatile; an `ORDER BY` inside `OVER` is allowed but
  ignored as the page says, an explicit frame is rejected, and a partition whose
  sum is zero yields NULL.
- `AVG`, `SUM`, `STDDEV`, `VAR_*`, `MEDIAN`, `CORR`, `COVAR_*` and `REGR_*` apply
  Snowflake's implicit VARCHAR-to-number cast.
- `DISTINCT` and `ORDER BY` inside `OVER` are rejected on the pages that forbid
  them, and so is `OVER` on the aggregates with no window form (`MAX_BY`,
  `MIN_BY`, `SKEW`).
- The sketch families keep the exact values inside their states, so estimates are
  exact and `HLL(x) = HLL_ESTIMATE(HLL_ACCUMULATE(x))` holds; the states are not
  DataSketches-compatible and grow with cardinality. The bitmap payload follows
  the index-vector layout the bitmap user guide prints.

## Query syntax

`SELECT` is normalised before planning (`engine/select_rewrite.rs`), because
`sqlparser`'s Snowflake dialect parses more than DataFusion can plan. The
rewrites follow the documentation under `sql-reference/constructs`:

- `SELECT *` with `ILIKE`, `EXCLUDE`, `REPLACE`, and `RENAME`, expanded from the
  row source's *own* columns (a derived table's projection, not its base table's
  catalog columns). The keyword order is `ILIKE`, `EXCLUDE`, `REPLACE`,
  `RENAME`, and combining `ILIKE` with `EXCLUDE` is rejected.
- `TOP <n>` becomes `LIMIT`; `TOP ... PERCENT` and `TOP ... WITH TIES` (and the
  `FETCH` equivalents) become a row-number wrapper. Percentage row counts round
  up, ties include every row sharing the boundary rank, and `NULL`/`''`/`$$$$`
  mean "no limit".
- `ORDER BY ALL` expands to the select list; it is rejected when the list
  aggregates, as Snowflake does. `COLLATE` is policed by the string layer: the
  binary/case-sensitive specs the emulator already implements are accepted, and a
  case-insensitive spec fails instead of silently ordering differently.
- `MINUS` is treated as `EXCEPT`; `FETCH FIRST/NEXT` becomes `LIMIT`.
- `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` default to *the whole window* as
  their frame, not the ANSI `UNBOUNDED PRECEDING … CURRENT ROW`: the page calls
  the default out as non-compliant, and under the ANSI one `LAST_VALUE` silently
  degrades to the current row's value. The frame is written out explicitly by
  `engine/window_rewrite.rs`, so an explicit frame of the user's still wins.
- A view body, a CTE and a derived table name every unaliased expression
  projection after its own text before anything is planned: the outer query has to
  know those names up front, and the guess the wildcard expansion made
  (`upper`) did not match the name the planner gives the field (`upper(src.g)`),
  so `SELECT *` over such a source — and therefore every view over an expression
  — failed with "No field named upper". A bare column reference keeps the column's
  own name.
- Output column names: an explicit alias wins, and an unaliased expression is
  named after the source text the user wrote, upper-cased in full (`SELECT v + 1`
  reports `V + 1`, `SELECT 1+1` reports `1+1`, `SELECT UPPER(g)` reports
  `UPPER(G)`, `SELECT 'hello world'` reports `'HELLO WORLD'`), which is
  Snowflake's rule — including the whitespace and newlines the source had
  (`engine/source_text.rs` reads them from the token stream, because the
  statement is re-serialised before it is planned). A bare column reference keeps
  the column's own name.
- A select list may repeat a name (`SELECT 1, 1`, `SELECT a, a FROM t`,
  `SELECT SUM(1), SUM(1)`), and every copy is reported under that name. A derived
  table, a CTE and a view body may too (`SELECT * FROM (SELECT 1, 1)`). The plan
  carries an internal name instead — `__sfproj_0`, `a:1` — because DataFusion
  rejects a projection whose expression names repeat, and `engine/query_names.rs`
  restores the client-visible name from a map alongside `cursor.description`. A
  reference to a repeated name is refused, as live refuses it:
  `SELECT 1 AS a, 2 AS a ORDER BY a` is `002028 (42601) ambiguous column name
  'A'` (`ORDER BY ALL` and a positional `ORDER BY` name no column, so both are
  fine). A row source's repeated name is addressable by nothing —
  `SELECT q.x FROM (SELECT a AS x, g AS x FROM t) q` is the same `002028`, and
  `q.*` still reports both columns.
- `CREATE TABLE … AS` and `CREATE VIEW` store one column per name, so they take
  the names from an explicit column list or from the select list, and reject a
  select list that does not supply them: an unaliased expression is
  `002022 (42601) Missing column specification` and a repeated name is
  `002025 (42S21) duplicate column name`, both as live reports them. A plain
  `SELECT` is unaffected.
- `QUALIFY` filters after the window functions and before `DISTINCT` and
  `ORDER BY`, and may name a select-list alias. The same module settles the two
  points DataFusion gets wrong: it rejects a query whose only window function is
  in the select list (Snowflake accepts it, so a tautological
  `ROW_NUMBER() OVER () > 0` is added to satisfy the check), and it reads
  `QUALIFY` as an ordinary column or table alias although
  `sql-reference/reserved-keywords` reserves the word — every alias position is
  checked, and a double-quoted `"qualify"` stays legal. A query with no window
  function in either place is still rejected, as documented.
- `WHERE` reads the select list as lateral aliases: a bare name means a row
  source's column when one has that name and the projection aliased to it
  otherwise, whose expression takes the name's place (`a + 1 AS b … WHERE b > 2`
  filters on `a + 1`, in one operand, so `b * 2` is `(a + 1) * 2`). Snowflake
  documents the form from the select list's side — the similarity value is aliased
  in the `SELECT` list and filtered on in the predicate
  (`user-guide/snowflake-cortex/vector-embeddings`) — and the precedence from the
  other, in `sql-reference/sql/select`'s warning against aliasing a column with
  the name of another column the query references. DataFusion resolves the
  aliases of `GROUP BY`, `HAVING`, `QUALIFY` and `ORDER BY` but plans `WHERE`
  against the row sources alone, so `engine/select_rewrite.rs` writes the
  predicate out. A qualified name never reads the select list, a name inside a
  subquery belongs to that subquery, and a `SELECT` whose row source's columns
  cannot be known before planning (`UNNEST`, `JSON_TABLE`, a table function no
  rewrite here handles) keeps its predicate as written. The names `* RENAME` and
  `* REPLACE` give a column are not in it either: they are invented by the
  wildcard expansion, which runs after.
- `$<col_position>` reads the n-th column of the `FROM` clause.
- `$<name>` reads a session variable (`SET <name> = <expr>`); the substitution
  happens after parsing, so a variable's value is a value and never syntax, and
  the value keeps the type its expression produced. `IDENTIFIER(<name>)` and
  `TABLE(<name>)` use a variable as an object name, and `GETVARIABLE('<NAME>')`
  reads one by name. See [docs/session-variables.md](docs/session-variables.md).
- `SAMPLE`/`TABLESAMPLE` sample per row: a percentage is a hash predicate, and
  `n ROWS` orders by the same hash and takes `n`. `SEED` is deterministic per
  row; without it a fresh seed is drawn per execution. `SYSTEM`/`BLOCK` share
  the per-row implementation, so block-level sampling is approximated.
- `CONNECT BY` becomes a recursive CTE carrying `LEVEL`, `CONNECT_BY_ROOT` and
  `SYS_CONNECT_BY_PATH`; `WHERE` filters the hierarchy (documented order), and
  recursion stops at level 1000. Only a single table or view is supported as the
  hierarchical source.
- `PIVOT` becomes conditional aggregation (`SUM(CASE WHEN ...)`), including the
  documented `_<aggregate alias>` suffix and `DEFAULT ON NULL`. `FOR ... IN
  (ANY | <subquery>)` is rejected. `UNPIVOT` becomes `UNION ALL`, with
  `EXCLUDE NULLS` as the default.
- `ASOF JOIN ... MATCH_CONDITION` becomes a left join plus a row-number filter.
  It needs a single join in the `FROM` clause and cannot be combined with
  `DISTINCT`, `GROUP BY` or aggregates.
- `TABLE(GENERATOR(ROWCOUNT => n))` becomes a recursive CTE; `SEQ4()`/`SEQ8()`
  read its row counter. `IDENTIFIER('...')` resolves the object name at rewrite
  time. `LIMIT <n> FROM '<query_id>'` drops the resumption clause.
- `SELECT ... INTO :var` reports that it is Snowflake Scripting only.

## Tests

Rust-side (engine in-process):

```bash
make setup-nextest   # once per machine; `pacman -S cargo-nextest` is quicker
make test            # cargo-nextest
cargo test --all-targets
```

`make test` runs the suite under [cargo-nextest](https://nexte.st), which runs
each test in its own process. The suite is a single integration binary
(`tests/it/main.rs` plus one module per topic), so the two runners are within
noise of each other and nextest's remaining advantage is isolation: a hard crash
costs one test rather than the run. Neither runner sees a doctest here — every
fence in the source is tagged `sql` — so `cargo test --all-targets` remains the
plain-runner reference. The measurements that chose one binary over one per topic
file are in the commit that merged them (`git log --grep it-binary`).

The build links with mold (`.cargo/config.toml`), because the test binary embeds
the library and DataFusion's debug info and a `src/` change relinks it.

A test thread gets 2 MiB of stack by default and an unoptimized statement chain
needs more, so the crate stays at `opt-level = 0` and `.cargo/config.toml` sets
`RUST_MIN_STACK = 4 MiB` through cargo's `[env]`, which `make test`, a bare
`cargo test` and `cargo run` all inherit. The value is not `force`d, so an
exported `RUST_MIN_STACK` wins and `RUST_MIN_STACK=1048576 make test` is the
quickest way to tell a stack regression from an ordinary failure — the suite
overflows there and is green at 2 MiB. A binary started outside cargo (a release
build, a container entrypoint) gets the 2 MiB default back, since a thread's
stack size is not something optimization changes; the engine's own frame was
reduced for that reason, not only to lower the requirement.

The remaining stack goes to DataFusion's planner, which recurses once per nesting
level of the query; nothing in the suite nests deep enough to matter.

Connector compatibility, managed with [uv](https://docs.astral.sh/uv/):
`pyproject.toml` declares the dev group and `uv.lock` pins it.

```bash
make setup-python    # uv sync: creates .venv from the lock (uv hardlinks its cache)
make test-python     # uv run --frozen python -m pytest tests/connector -n auto
uv run pytest        # the same, for anything that types `pytest` directly
```

`pyproject.toml` sets `addopts = "-n auto"`, so a plain `python -m pytest` from the
repository root is parallel too; `-n 0` runs serially when debugging a failure.

Run `make setup-python` in each checkout or worktree — do not copy a `.venv` between
them: the console scripts embed the interpreter path and the hardlinks turn into
real copies, which is how a stale `pytest` shebang happens. To put the environment
somewhere else (CI, a shared cache), set `UV_PROJECT_ENVIRONMENT`; uv honours it for
both `sync` and `run`.

The suite starts the compiled binary on a free port with a temporary storage
directory, then exercises what only a real driver can see: login and session
parameters, `cursor.description` wire types, Arrow results, bind-parameter shapes,
error mapping, and multi-session temporary tables. `pytest-xdist` runs one worker
(and therefore one emulator) per worker; `make test-python PYTEST_WORKERS=8` pins
the count, and
`make test-python PYTHON=/path/to/python` runs against another interpreter.

`AGENTS.md` records which behaviour belongs in which suite; the short version is
that SQL semantics go in Rust and the client side of the wire goes in Python.

Session coverage lives in `crates/snowflake-emulator/tests/it/session.rs`
(token validation, renewal, idle and absolute expiry, capacity eviction,
ephemeral sessions, path-component validation, namespace cascades) and
`tests/it/http_session.rs` (credential check, token gating over HTTP, result
ownership, SQL API auth and per-request sessions).

Stage coverage lives in `crates/snowflake-emulator/tests/it/stage.rs` and drives the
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
