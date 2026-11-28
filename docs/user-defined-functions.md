# User-defined functions: the SQL handler surface

Plan of record. §1 is the starting point and what the branch answers today;
§5–§6 are the semantics and the order they land in.

**Landed so far (P1, P2, the metadata half of P3, P4 and P5):** `CREATE [OR REPLACE]
[SECURE] FUNCTION`, `DROP FUNCTION`, `SHOW [USER] FUNCTIONS`, `DESCRIBE
FUNCTION`, the storage sidecar, and the named rejections for everything outside
the SQL handler. A created function is stored, listed, described and dropped —
and a call now runs the body: `SELECT f(1)` inlines the definition, so a scalar
SQL UDF works in a projection, `WHERE`, `ORDER BY`, `INSERT … VALUES`,
`INSERT … SELECT`, `UPDATE`, `DELETE` and `MERGE`, and a `RETURNS TABLE`
function runs in a `FROM` clause as a derived table. A **correlated** table
function argument is refused by name (§5.8, §9.1).

**Scope.** SQL handlers only: a scalar SQL UDF and a tabular SQL UDF (UDTF).
Every other variation is *rejected by name*, not left to fail as a parse error:
Java, JavaScript, Python and Scala handlers, `CREATE EXTERNAL FUNCTION`,
user-defined aggregate functions (UDAF), vectorized UDF/UDTF, and the clauses
that only exist to run foreign code or reach the network (`HANDLER`,
`RUNTIME_VERSION`, `IMPORTS`, `PACKAGES`, `API_INTEGRATION`, `SECRETS`,
`TARGET_PATH`, `EXTERNAL_ACCESS_INTEGRATIONS`).

Evidence markers, as in `docs/string-functions.md` and `docs/aggregate-functions.md`:

- **[docs]** — read on `docs.snowflake.com` (page named).
- **[live]** — run against a live Snowflake account (`SELECT CURRENT_VERSION()`
  returned `10.42.104`); the statement is in §11.
- **[code]** — read in this repository (`file:line`).
- **[inferred]** — read off a doc *example* rather than a stated rule.
- **[open]** — not settled by the docs; the choice is stated here.

---

## 1. Current state (probed against a running emulator)

### 1.1 Before this branch

Everything below failed at the `sqlparser` stage, so the emulator could not even
report what it was missing.

| Statement | Result today |
|---|---|
| `CREATE [OR REPLACE] [SECURE] FUNCTION f(x NUMBER) RETURNS NUMBER AS 'x+1'` | `001003` `expected an object type after CREATE, found: FUNCTION` |
| `CREATE AGGREGATE FUNCTION …` | same, `found: AGGREGATE` |
| `CREATE EXTERNAL FUNCTION …` | `001003` `Expected: TABLE, found: FUNCTION` |
| `CREATE FUNCTION … LANGUAGE JAVA\|SCALA …` | same as the first row |
| `CREATE FUNCTION tf(x NUMBER) RETURNS TABLE (a NUMBER) …` | same as the first row |
| `ALTER FUNCTION f SET COMMENT = 'c'` | `100132` `Unsupported SQL statement` (sqlparser parses, engine does not) |
| `DESCRIBE FUNCTION f(NUMBER)` | `001003` `Expected: end of statement, found: f` |
| `COMMENT ON FUNCTION f(NUMBER) IS 'c'` | `001003` `Expected: IS, found: (` |
| `SHOW USER FUNCTIONS` | `100132` `SHOW [VARIABLE] is not supported unless information_schema is enabled` |
| `SHOW FUNCTIONS` | `100132` `table '…information_schema.parameters' not found` |
| `DROP FUNCTION f(NUMBER)` | `100132` `Execution error: Function does not exist` (DataFusion, not Snowflake) |
| `DROP FUNCTION IF EXISTS f(NUMBER)` | `200`, no rows — DataFusion accepts and forgets |
| `SELECT f(1)` | `100132` `Invalid function 'f'.` + a DataFusion "did you mean" hint |
| `SELECT * FROM TABLE(f(1))` | `100132` `Unsupported ast node TableFunction … in create_relation` |
| `SELECT * FROM INFORMATION_SCHEMA.FUNCTIONS` | `100132` `table … functions not found` |
| `SELECT sf_str_substr('abcdef',1,2)` | `'ab'` — the internal UDF namespace is user-reachable |

The `DROP FUNCTION` rows are the only ones that reach DataFusion's own
function DDL, and only because the name is unknown to the parser's object-type
branch. `handler/statements.rs:64` rebuilds the `SessionContext` on every
statement, so the DataFusion function registry is per statement and a
`DROP FUNCTION` of an internal `sf_*` name has no lasting effect [code].

`README.md:131` already lists "User-defined functions, stored procedures,
tasks, pipes" as not implemented.

### 1.2 On this branch

| Statement | Result now |
|---|---|
| `CREATE [OR REPLACE] [SECURE] FUNCTION f(x NUMBER) RETURNS NUMBER AS 'x+1'` | `Function ADDONE successfully created.` |
| `CREATE FUNCTION IF NOT EXISTS …` | `Function F() already exists, statement succeeded.` |
| `CREATE FUNCTION f(x NUMBER, …)` a second signature | stored as an overload beside the first |
| `CREATE OR REPLACE FUNCTION …` | replaces that signature's body |
| `DROP FUNCTION f(NUMBER)` / `IF EXISTS` | removes one overload / succeeds quietly |
| `SHOW USER FUNCTIONS [LIKE] [IN SCHEMA\|DATABASE\|ACCOUNT]` | the 21 live columns, user functions only; the default scope is the current schema, as the service behaves |
| `SHOW FUNCTIONS` | same list; the built-ins are not modelled ([open], §9.3) |
| `DESCRIBE FUNCTION f(NUMBER)` | `signature` / `returns` / `language` / `body` rows, `(X NUMBER)` and the declared return type |
| `CREATE FUNCTION … LANGUAGE JAVA\|SCALA\|PYTHON\|JAVASCRIPT` | `Java UDFs are not supported by this emulator; only a SQL handler is` |
| `CREATE [AGGREGATE\|EXTERNAL] FUNCTION …` | rejected by name (§7) |
| `CREATE TEMP FUNCTION …` | stored in the session's namespace: listed and described in that session, invisible to another, gone when it ends (§5.6) |
| `STRICT` / `RETURNS NULL ON NULL INPUT` | accepted and ignored, as the service does (§5.4) |
| `MEMOIZABLE` | accepted and reported as `is_memoizable = 'Y'`; no result cache (§5.5) |
| `CREATE FUNCTION f(NUMBER(10,2))` then `f(NUMBER(20,4))` | `Object 'F' already exists.` — constraints are not part of the signature [live] |
| a trailing `--`/`/* */` comment after the body | accepted (trailing SQL is not) |
| `SHOW … IN DATABASE\|SCHEMA <missing>` | `does not exist or not authorized` |
| `CREATE FUNCTION "MixedCase" …` | stored and reported as `MixedCase`; either spelling resolves |
| `CREATE TABLE ".sfemu_functions" …` | rejected: a leading `.` is reserved for the emulator's own per-schema state |
| `DROP SCHEMA` / `DROP DATABASE` | forgets the schema's functions, views and semantic views with its stages |
| `SELECT f(1)` | **works** — the body is inlined at the call site (§5.7) |
| `SELECT * FROM TABLE(f(1))` | **works** — the body becomes a derived table named by the declared columns (§5.8) |
| `COMMENT ON FUNCTION f(NUMBER) IS '…'` | sets the description (the scanner handles it; `sqlparser` cannot) |
| `ALTER FUNCTION … SET COMMENT\|SECURE` / `RENAME TO` | changes one overload; `LOG_LEVEL`/`TRACE_LEVEL`/`MAX_BATCH_ROWS` are accepted and record nothing |
| `INFORMATION_SCHEMA.FUNCTIONS` | the live 38-column view, including the session's temporary functions |
| a required argument after an optional one | `required argument B cannot follow optional argument A`, as a live account answers (`000946`) |
| a quoted column in a body (`SELECT "x" FROM t`) | reads the column, not an argument of the same name |

## 2. The parser is the real gate

`CREATE FUNCTION` never reaches the engine. `sqlparser` 0.62's
`Parser::parse_create_function` dispatches only for Hive, Postgres, Generic,
DuckDB and BigQuery dialects (`sqlparser-0.62.0/src/parser/mod.rs:5584`), so
`SnowflakeDialect` falls through to "expected an object type after CREATE".
`Statement::CreateFunction` exists in the AST and DataFusion can plan it
(`datafusion-sql-55.2.0/src/statement.rs:1328`), but this dialect cannot produce
it [code].

Two options were considered:

- **Swap dialects for this statement.** Rejected: the Snowflake dialect is what
  makes `::` casts, `QUALIFY`, `TOP`, `* ILIKE` and the rest parse elsewhere;
  a second parse under `GenericDialect` would accept `RETURNS` but reject the
  body, and the body is a Snowflake query.
- **A text-level scanner for this statement**, in the style of
  `engine::stage::parse_text_command` and the `INSERT`/`COPY INTO` text paths.
  **Chosen.** It is bounded: one statement head, then the body is handed to
  `Parser::parse_sql(&SnowflakeDialect, …)` as-is.

The scanner has to know four lexical facts from the page [docs
`sql-reference/sql/create-function`] [code]:

- the body is delimited by single quotes or `$$`, and inside single quotes a
  literal quote is doubled — so the scanner cannot simply split on the first
  `AS`;
- `AS` is part of the *definition*, so `AS` may appear inside the body;
- the definition is limited to 1 MB;
- `OR REPLACE` and `IF NOT EXISTS` are mutually exclusive.

## 3. Target surface

| Surface | Phase | State |
|---|---|---|
| `CREATE [OR REPLACE] [SECURE] FUNCTION name(args…) RETURNS <type>` | P1–P2 | **done** |
| `… RETURNS TABLE (col type, …)` | P5 | **done** — called as a derived table (§5.8) |
| `arg type [DEFAULT <literal\|expression>]` | P2 | **done** (defaults stored, applied at the call site in P4) |
| `[NOT] NULL`, `VOLATILE`, `IMMUTABLE`, `COMMENT =`, `COPY GRANTS` | P2 | **done** — `NOT NULL` and the volatility hints are accepted and ignored (§5.1, §5.5) |
| `AS '<body>'` / `AS $$body$$` | P2 | **done**, body kept as text |
| `DROP FUNCTION name(arg_types…)` / `IF EXISTS` | P3 | **done** |
| `SHOW USER FUNCTIONS [LIKE] [IN SCHEMA\|DATABASE\|ACCOUNT]` | P3 | **done**; `SHOW FUNCTIONS` answers from the same list |
| `DESCRIBE FUNCTION name(arg_types…)` | P3 | **done** |
| `CREATE OR ALTER FUNCTION` | P3 | **done**, treated as `OR REPLACE` for the same signature |
| `ALTER FUNCTION … SET COMMENT\|SECURE` / `RENAME TO` | P3 | **done**; other `SET` properties are accepted and ignored |
| `COMMENT ON FUNCTION name(arg_types…) IS '…'` | P3 | **done** |
| `INFORMATION_SCHEMA.FUNCTIONS` | P3 | **done** (there is no `INFORMATION_SCHEMA.PARAMETERS` in Snowflake) |
| `SELECT f(…)`, `f(…)` in `WHERE`/`ORDER BY`/`HAVING`, nested calls | P4 | **done** |
| named arguments at the call site (`f(x => 1)`) | P4 | **done** |
| `SELECT … FROM TABLE(f(…))`, `FROM f(…) [AS t]` | P5 | **done**; uncorrelated arguments only, §5.8 |
| `TEMP` / `TEMPORARY FUNCTION` | P2 | **done** — session-scoped, beside the temporary tables (§5.6) |
| `MEMOIZABLE` | P2 | **done** — accepted and reported (§5.5) |
| `AGGREGATE`, any `LANGUAGE` other than `SQL`, `EXTERNAL` | — | **rejected**, §7 |

The SHOW column list is 20 columns, not the 21 the first draft claimed; the page
lists `created_on`, `name`, `schema_name`, `is_builtin`, `is_aggregate`,
`is_ansi`, `min_num_arguments`, `max_num_arguments`, `arguments`, `description`,
`catalog_name`, `is_table_function`, `valid_for_clustering`, `is_secure`,
`secrets`, `external_access_integrations`, `is_external_function`, `language`,
`is_memoizable`, `is_data_metric` [docs `show-user-functions`].

## 4. Where the code goes

| Piece | Location |
|---|---|
| Statement scanner, property parsing, language rejection | new `engine/function_parse.rs` |
| Stored definition + sidecar | new `catalog/function.rs`, beside `catalog/view.rs` |
| Load/list/drop over the catalog | `catalog/mod.rs` (next to `define_view`/`view_definitions`) |
| `TEMP FUNCTION` storage | `catalog/temp.rs` (the session's namespace, beside the temporary tables) |
| DDL and metadata statements | `engine/mod.rs` (`execute_statement`; the view arms at `:1241` are the template) |
| `CREATE`-time body validation | `engine/mod.rs:1446`, beside the view validation |
| Call-site inlining | new `engine/udf_rewrite.rs` |
| Signature parsing for `DROP`/`DESCRIBE`/`ALTER` | `engine/function_parse.rs` |
| `StatementKind` entries | `model/result.rs:63` (`CreateFunction`, `DropFunction`, `ShowFunctions`, `DescribeFunction`) |
| `INFORMATION_SCHEMA` rows | `catalog/information_schema.rs:25` (the `InfoSchemaView` enum) |
| Tests | `crates/snowflake-emulator/tests/it/udf.rs` (DDL/metadata), module unit tests in each new file |
| This document | `docs/user-defined-functions.md` |

Reused rather than rebuilt: `ast_helpers::function_expr` (`engine/ast_helpers.rs:18`)
for building calls, `select_rewrite::qualify_view_tables`
(`engine/select_rewrite.rs:1648`) for resolving a body's unqualified table
names against the function's schema, `expand_view`
(`engine/select_rewrite.rs:1730`) and `Scope`'s depth guard
(`engine/select_rewrite.rs:81`, limit 32) for nesting, and
`declared_from_plan` for the projection's declared type.

## 5. Semantics to implement

### 5.1 Body

- A SQL UDF body is **an expression or a SELECT expression** [docs
  `udf-sql-scalar-functions`], and the same text is the UDTF's query for
  `RETURNS TABLE` [docs `udf-sql-tabular-functions`]. The body is stored as
  text, like a view (`catalog/view.rs`), so the tables it names are read at call
  time.
- `CURRENT_DATABASE()` / `CURRENT_SCHEMA()` inside a body return the database
  and schema **that contain the function**, not the caller's [docs
  `create-function`]. The emulator registers both as session constants
  (`engine/session.rs:415`), so expansion rewrites them in the body to the
  function's namespace.
- DDL and DML are not supported inside a UDF [docs `sql-reference/ddl-udf`], and
  dynamic SQL referring to objects (`IDENTIFIER(…)`) is not supported [docs
  `udf-sql-limitations`]. Both are rejected when the body is parsed.
- `NOT NULL` on the return value is not enforced for SQL UDFs [docs
  `create-function`] — accepted and ignored.
- Type constraints on arguments and return values are ignored for SQL UDFs:
  `NUMBER` precision/scale and `VARCHAR` length do not constrain or coerce
  [docs `udf-sql-limitations`]. They do not identify the overload either: a live
  account rejects `f(NUMBER(20,4))` after `f(NUMBER(10,2))` with `Object 'F'
  already exists`, and `DESC FUNCTION f(NUMBER)` finds a function declared
  `NUMBER(10,2)`; `VARCHAR(10)`/`VARCHAR(20)` collapse the same way, and
  `INT` collapses onto `NUMBER` [live]. The stored text keeps the declaration,
  and `DESCRIBE` prints it back: `signature` is `(X NUMBER)` (constraints
  dropped, argument names folded), `returns` is the declared type
  (`NUMBER(10,2)`, `VARCHAR(10)`, `NUMBER(38,0)` for a bare `NUMBER`) [live].
  A table return is normalized like a signature:
  `TABLE (SEQ NUMBER, LABEL VARCHAR)` [live].

### 5.2 Arguments

- Up to 500 input arguments for a scalar function [docs
  `udf-sql-scalar-functions`].
- `DEFAULT <literal|expression>` makes an argument optional; optional arguments
  must come after all required ones [docs `udf-stored-procedure-arguments`], and
  the create is refused otherwise — `required argument B cannot follow optional
  argument A`, the message a live account returns with `000946` [live].
- The call site may pass arguments by position or by name (`f(x => 1)`) [docs
  `udf-calling-sql`]; an omitted optional argument takes its default.
- `min_num_arguments`/`max_num_arguments` in `SHOW USER FUNCTIONS` are both the
  **declared** argument count, not the required/optional range: a function
  declared `(x NUMBER, y NUMBER DEFAULT 7)` reports `2, 2` [live].
- An optional argument still counts for `DESCRIBE`/`DROP`: with that same
  function, `DESC FUNCTION f(NUMBER)` does **not** exist and
  `DESC FUNCTION f(NUMBER, NUMBER)` does [live].

### 5.3 Overloading (decision: argument-type directed)

A function is identified and resolved by **name plus argument types** [docs
`create-function`], so `f(NUMBER)` and `f(NUMBER, VARCHAR)` coexist, and
`DROP`/`DESCRIBE`/`ALTER` name the signature with argument types. Coercion is
allowed at the point of resolution: the docs' own example is
`DESC FUNCTION multiply(number, number)` matching a function declared
`NUMBER(38,0), NUMBER(38,0)` [docs `desc-function`], and a live account accepts
`NUMBER`, `NUMBER(10,2)` and `NUMBER(38,0)` interchangeably in that position
[live]. The key is therefore built from [`SnowflakeType::signature_type`], which
renders `NUMBER`/`VARCHAR`/`BINARY`/`TIME`/`TIMESTAMP_*` without their
precision, scale or length.

Resolution algorithm (P4):

1. Candidates are the functions in the resolved namespace with that name
   (schema-qualified if given; otherwise the session's database/schema).
2. Drop candidates whose arity cannot accept the call
   (`required ≤ given ≤ total`).
3. Score each surviving candidate per argument: exact declared type beats
   implicit coercion beats literal adoption. The emulator has no Arrow schema
   at rewrite time, so the argument type comes from the declared-type
   machinery it already owns (declared column types of the base tables, and the
   literal's own type otherwise) — the same constraint
   `docs/number-functions.md` records for declared types.
4. A unique best score wins; a tie is an error, not a guess.
5. If no candidate survives, the error keeps Snowflake's shape rather than
   DataFusion's: `Invalid function 'F'` with the signature the caller wrote.

Optional arguments cannot disambiguate overloads: creating `f(INTEGER DEFAULT 0)`
when `f(INTEGER)` exists fails with `Cannot overload FUNCTION 'F' as it would
cause ambiguous FUNCTION overloading.` [docs
`udf-stored-procedure-arguments`]. The same check runs on `CREATE`.

### 5.4 NULL handling

`STRICT` / `RETURNS NULL ON NULL INPUT` **is not supported for SQL UDFs**;
they always behave as `CALLED ON NULL INPUT` [docs `create-function`]. A live
account *accepts the syntax and ignores it*: a STRICT function whose body is
`coalesce(x, 42)` returns `42` for a NULL argument, and
`INFORMATION_SCHEMA.FUNCTIONS.IS_NULL_CALL` reports `NO` [live]. The clause is
accepted and ignored here for the same reason — rejecting it would refuse a
statement the service runs.

### 5.5 Volatility and `MEMOIZABLE` (decisions recorded)

`VOLATILE` is the default and `IMMUTABLE` is accepted as a hint; neither changes
evaluation, since the body is inlined either way [docs `create-function`].

`MEMOIZABLE` is **accepted and reported** (`is_memoizable = 'Y'`), as a live
account does [live]. What it asks for is a per-query result cache, gated on the
`USE_CACHED_RESULT` session parameter, with a 10 KB per-session limit [docs
`udf-sql-scalar-functions`]; the emulator runs the body on every call, so the
results are unaffected and only the performance is missing. Storing the flag is
the compatible choice — the clause changes no answer — and a cache, if it is
ever wanted, is a query-scoped map keyed by the constant argument tuple.

### 5.6 Temporary functions (implemented)

`CREATE [OR REPLACE] TEMP|TEMPORARY FUNCTION` stores the definition in the
session's namespace, beside the temporary tables (`catalog/temp.rs`), not in the
catalog's sidecars. A live account shows exactly that scope: the function is
listed and callable in the creating session, and a second session sees neither
the function nor its row in `SHOW USER FUNCTIONS` [live]. Consequences:

- it shadows a permanent function of the same signature for that session, and
  `DROP FUNCTION` removes the temporary one first, revealing the permanent one;
- `DROP SCHEMA`/`DROP DATABASE` take it with the schema, like a temporary table;
- nothing is written to the storage root, and it is gone when the session ends.

### 5.7 Scalar inlining (P4)

`f(args)` is replaced at rewrite time with the stored body, arguments
substituted, defaults filled, and the body's table references qualified against
the function's schema — the mechanism `select_rewrite` already uses for views
(`engine/select_rewrite.rs:1730`), not a `ScalarUDFImpl`. That choice is what
makes the documented shapes work without new machinery:

- a subquery body (`AS 'select count(*) from users'`) becomes a scalar
  subquery, valid anywhere an expression is;
- a body referencing an argument by name is substituted *before* planning, so
  there is no correlation problem to solve;
- the body then flows through the existing family rewrites, so
  `CREATE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS 'LPAD(x, 5)'` also picks up
  the string-function rewrites.

Ordering: the UDF expansion runs **before** the family rewrites
(`num_rewrite`, `str_rewrite`, `dt_rewrite`, …) in `execute_statement`, so an
inlined body is rewritten like hand-written SQL. Nested user functions expand
under the `Scope` depth guard, and a function that reaches itself is reported as
recursive rather than as a depth error.

The projection's declared type is the function's `RETURNS` type, declared
through the existing `declared_from_plan` path so `cursor.description` reports
it; the inlined expression is not cast, per §5.1's "type constraints are
ignored".

### 5.8 UDTFs (implemented, uncorrelated)

`RETURNS TABLE (col type, …) AS '<select>'`, called in `FROM` as
`TABLE(f(x))` or `f(x)`, optionally aliased [docs
`udf-sql-tabular-functions`]. The body is inlined as a derived table:

- the body's `SELECT` (or `UNION`) becomes the derived table's query, so it goes
  through the query rewrites like any other;
- the **declared** column names ride on the derived table's column alias
  (`… AS (seq, label)`), so `SELECT *` and `t.seq` both see them; a caller's own
  alias (`v(q, w)`) wins;
- a plain `SELECT` body is checked against the declared column count, and a
  `SELECT *` body is refused because it cannot name the columns;
- a scalar function used in a table position (`TABLE(addone(1))`) is rejected
  with "is not a table function".

**Correlated arguments are refused by name.** The docs' own example passes a
join column (`from fashion f join table(favorite_colors(f.year)) fav`) [docs
`udf-sql-tabular-functions`, inferred], and DataFusion cannot plan a correlated
`TableFactor::Function` — the limitation already recorded for `FLATTEN`
(`docs/semi-structured-types.md:564`); `flatten_rewrite` escapes it with a
projection-level `UNNEST`, which does not generalize to an arbitrary SELECT
body. An argument that reads a column of the outer query therefore returns
`Unsupported feature: a correlated table function argument is not implemented …
(NUMBERS(X NUMBER)): x.a reads a column of the outer query`. The general escape
is §9 entry 1.

## 6. Phases

**P1 — scanner.** ✅ `engine/function_parse.rs`: head, argument list with
defaults, `RETURNS` (scalar type or table column list), property clauses, body
with both delimiters; `LANGUAGE` other than `SQL`, `AGGREGATE`, `EXTERNAL`,
`TEMP`, `MEMOIZABLE` and `STRICT` produce named rejections. The comma splitter
moved to `engine/text_scan.rs` (`split_top_level_commas`) and `semantic_view.rs`
now uses that one, which also fixes its `''` handling. 14 module tests plus the
engine-level cases in §10.

**P2 — catalog.** ✅ `catalog/function.rs` (one sidecar per function *name*,
holding every overload, under `.sfemu_functions/<name>/`; the dot-prefix keeps
the table, view and semantic-view loaders out), loaded where views load, keyed by
`name(arg_type,…)` lower-cased. Declared types go through
`SnowflakeType::from_sql`, so `f(BANANA)` is rejected exactly as `CREATE TABLE`
rejects it. A created function survives a restart. **Not** done here: the
`CREATE`-time body *plan* (the body is parsed when it is called, §8), the
DML/DDL-inside-a-body rejection, and the dynamic-SQL rejection.

**P3 — DDL and metadata.** ✅ `CREATE`/`DROP`/`ALTER`/`COMMENT ON`/`SHOW USER
FUNCTIONS`/`SHOW FUNCTIONS`/`DESCRIBE FUNCTION`/`CREATE OR ALTER`, the
`StatementKind` entries and the `INFORMATION_SCHEMA.FUNCTIONS` view are all in.
A review of this phase fixed five things it exposed:
`DROP SCHEMA`/`DROP DATABASE` forget functions, views and semantic views with
their stages (a dropped function used to answer `SHOW`/`DESCRIBE` and was
written back to disk by the next create); dot-prefixed object names are rejected
so a table cannot claim the function store; a trailing comment no longer makes
`CREATE FUNCTION` "a second statement"; the sidecar read-modify-write is
serialized per function name and written through a temporary file with a
rename; and a describe-only request answers with an empty result instead of a
parser error. `SHOW FUNCTIONS` is emulator output — it has to be, because
DataFusion's version reads `information_schema.parameters` and reports the wrong
shape anyway. A second review found and fixed four more: an ignored `SET`
property (the logging/batching ones) was recorded as `SECURE`; a body's *quoted*
identifier was substituted by an argument of the same name; the create-time
return-type check rejected a `NULL` body; and `rename_function` locked only the
source name. It also added the missing rule that a required argument may not
follow an optional one.

**§9.0 — a body whose expression holds a subquery.** ✅ fixed in the same
release: the function pass lifts each scalar subquery out of the expression,
rewrites it as its own statement (views expanded, calls inlined) and puts it
back, so `AS '(SELECT a FROM one_view) + 1'` works. The view pass still does not
walk projection subqueries — that remains the general limitation, worked around
here rather than in `select_rewrite`.

**P4 — scalar calls.** ✅ `engine/udf_rewrite.rs`: argument-type resolution
(§5.3), defaults, named arguments, inlining, namespace qualification, recursion
guard. The pass runs on both sides of the view pass, and on `DELETE` and `MERGE`
before their planners run (a `DELETE` predicate is evaluated to choose the
delete's shape). A body is prepared **once per definition** — parsed, pinned to
the function's namespace, its tables qualified there, then the same rewrites a
hand-written query gets — and substituting the call's arguments is a pure syntax
step at the call site. No cast is applied: a live account reports the *body's*
type for a call (`RETURNS NUMBER AS 'x'` describes as precision 1 for `f(1)`)
and rejects a body whose type does not match the declaration at `CREATE`
(`090207 Declared return type … is incompatible with actual return type …`), so
the declaration constrains the body, it does not convert the result.

**P5 — UDTF.** ✅ `RETURNS TABLE` inlining for uncorrelated calls, `TABLE(f(x))`
and `f(x)` in `FROM`, declared output columns (via the derived table's column
alias, so a `UNION` body and a caller's own column aliases both work). A
correlated argument is refused by name; that is §9.1.

**P6 — record.** This document gains its "what landed" sections (coverage table,
fixes, deviations, tests) in the shape of `docs/aggregate-functions.md`, and
`README.md`'s not-implemented list shrinks.

## 7. Rejected by name

Each of these must produce an `EmulatorError::Unsupported` that says what is
missing, not a parser error and not silence:

| Input | Why it is out |
|---|---|
| `LANGUAGE JAVA`, `SCALA`, `PYTHON`, `JAVASCRIPT` | needs a foreign runtime and, for staged code, a stage import mechanism |
| `CREATE EXTERNAL FUNCTION` | needs an API integration, a proxy service and network calls |
| `CREATE AGGREGATE FUNCTION`, vectorized `UDF`/`UDTF` | Python-only in Snowflake [docs `udf-overview`] |
| `HANDLER`, `RUNTIME_VERSION`, `IMPORTS`, `PACKAGES`, `TARGET_PATH`, `SECRETS`, `EXTERNAL_ACCESS_INTEGRATIONS` | exist only to feed the above |
| `STRICT` / `RETURNS NULL ON NULL INPUT` on a SQL handler | §5.4 |
| `CREATE PROCEDURE`, `CALL` | stored procedures, a separate feature |

## 8. Deliberate deviations

- **The return-type check is best effort, and only at `CREATE`.** Snowflake
  refuses a body whose type family does not match the declaration
  (`090207 Declared return type 'VARCHAR(3)' is incompatible with actual return
  type 'NUMBER(38,0)'` [live]), and the emulator now does the same: the body is
  planned once at `CREATE` with each argument replaced by
  `CAST(NULL AS <declared type>)`, and a family mismatch — number against text,
  boolean against number — is refused with the same message and code. What it
  cannot see is a body the planner cannot resolve yet (a view or table created
  later); that CREATE is accepted and the call fails, or, where the body does
  resolve, returns the body's value, because nothing re-checks the declaration at
  call time. `CREATE FUNCTION f() RETURNS NUMBER AS 'no_such_column'` is still
  accepted, since no plan can be made. This matches the existing view behaviour, which is
  likewise late-bound for columns (verified: `CREATE VIEW v AS SELECT
  nosuchcol FROM t` succeeds, `SELECT * FROM v` fails) while unknown *tables*
  are rejected at create. Recorded as a deviation rather than fixed, because
  early binding needs a planner context at `CREATE` that views deliberately do
  not use.
- **No privilege model.** `SECURE` is stored and reported; it hides nothing,
  because there are no roles to hide it from (`README.md:132`). The owner
  column in `INFORMATION_SCHEMA.FUNCTIONS` reports the session role.
  `COPY GRANTS` is accepted and ignored.
- **SHOW column headers are upper-cased.** `StringArray` results go through
  `ResultColumn::from_arrow`, which applies `snowflake_name`; every SHOW in the
  emulator reports `CREATED_ON`, not Snowflake's `created_on`. Repo-wide, not
  specific to functions.
- **`arguments` and `description` follow the live values.** `arguments` is
  `NAME(types) RETURN type`, `NAME(NUMBER, DEFAULT NUMBER) RETURN NUMBER` when
  an argument is optional, and `… RETURN TABLE (SEQ NUMBER, V VARCHAR)` for a
  UDTF [live]; `description` is the function's `COMMENT` or the literal
  `user-defined function` [live].
- **`SHOW FUNCTIONS` lists user functions only**, with `is_builtin = 'N'`; the
  emulator has no authoritative list of the built-ins it exposes
  [open] — see §9 entry 3.
- **`SHOW USER FUNCTIONS` has 21 columns, and min/max are integers.** The
  live command ends with `is_ai_function` (reported `N` here) and types
  `min_num_arguments`/`max_num_arguments` as numbers; every SHOW in this
  emulator builds text columns, so ordering and values match while the wire
  type of those two is `text`.
- **The default `SHOW` scope follows the service, not the page.**
  `show-user-functions` says a database in use makes the default the database
  ("the same effect as specifying `IN DATABASE`"); a live account lists only
  the *current schema* [live] — a function in a sibling schema of the same
  database is absent until `IN SCHEMA`/`IN DATABASE` is written. The emulator
  follows the observed behaviour.
- **`MEMOIZABLE` promises a cache that does not exist.** The clause is accepted
  and reported, and the body runs on every call; only the performance is
  missing, and no result changes.
- **The duplicate-signature error is `002002 Object '<NAME>' already exists.`**
  That is the live text and code [live], and what the emulator now returns; a
  missing namespace keeps the generic
  `Object '…' does not exist or not authorized.` where the service names the
  kind (`Schema 'DB.S' …`) [live].
- **The signature key is constraint-free.** A function declared
  `f(NUMBER(10,2))` is found by `DESCRIBE FUNCTION f(NUMBER)` and cannot coexist
  with `f(NUMBER(20,4))` [live]; the same holds for `VARCHAR` length and for
  `INT` versus `NUMBER`. `INT` and `NUMBER` do collapse onto one signature,
  because the emulator renders both as `NUMBER`.
- **A duplicate unaliased table-function call is refused with a different
  message.** Two calls of one table function in a `FROM` clause both take the
  function's name as their implicit alias — Snowflake refuses that with
  `002027 duplicate alias 'TF2'`, the emulator with `100132 Schema error:
  Schema contains duplicate qualified field name`. Both are errors for the same
  input, so the implicit alias is kept as Snowflake derives it rather than made
  unique [live].
- **A leading `.` is reserved for object names.** Function sidecars live in
  `<database>/<schema>/.sfemu_functions/<name>/`, beside the tables, so any
  object name starting with `.` would share that directory — a table named
  `.sfemu_functions` had `DROP TABLE` delete every function definition in the
  schema. `validate_path_identifier` rejects dot-prefixed database, schema,
  table, stage and user names. Snowflake has no such rule; the namespace is the
  emulator's.

## 9. Open questions

1. **Correlated UDTF arguments — deliberately not implemented yet.** P5 shipped
   the uncorrelated case and refuses the correlated one by name (§5.8). The
   escape that is *not* available is `flatten_rewrite`'s: `UNNEST` expands an
   array in a projection, which does not generalize to an arbitrary SELECT body.

   The shape that would work, and what it costs:

   1. collect the outer row sources of the enclosing `Select` and run
      `SELECT DISTINCT <arg exprs> FROM <those sources>` through the engine
      (the emulator executes its own statements, so this is feasible);
   2. for each distinct tuple, substitute it into the prepared body and emit
      `SELECT <literals> AS k…, <declared columns>` from it;
   3. replace the factor with the `UNION ALL` of those, and add
      `t.k = a.x` to the enclosing join's `ON` (or to the `WHERE` for a comma
      join), which is what makes the correlation a join key instead of a
      cross product.

   Step 1 is a full scan of the outer relation at rewrite time, step 3 mutates
   the enclosing join, and the whole thing re-enters `execute` while the outer
   statement holds its table locks. Each of those is a way to return a wrong
   answer rather than an error, so it is a design of its own — not a flag on
   what shipped. Until then the refusal names the argument that reads the outer
   query, which is the behaviour a test pins.
2. **The `sf_*` namespace.** Internal UDFs are user-callable today
   (`SELECT sf_str_substr('abcdef',1,2)` returns `'ab'`). Either reject a user
   function whose name starts with `sf_`, or let the user definition shadow the
   internal one. [open] — recommend rejecting with a clear message, and
   revisiting whether the internals should be renamed.
3. **`SHOW FUNCTIONS` completeness.** Listing only user functions is a visible
   deviation. A curated list of the built-ins the emulator actually answers is
   possible but is its own maintenance task.
4. **`TIME`/`TIMESTAMP` precision in a signature.** Verified for NUMBER,
   VARCHAR and BINARY only; whether `TIME(3)` and `TIME(9)` identify different
   overloads is untested, so the key keeps their precision.

## 10. Tests

Rust only (`crates/snowflake-emulator/tests/it/udf.rs`), driving `Engine::execute`
as the other suites do. Sixty engine-level cases are in place for P1–P5,
including the state-lifecycle ones the review asked for (dropped schema, reserved
dot-name, trailing comment, current-schema default, missing namespace, quoted
name), the live-verified signature rules (`INT` ≡ `NUMBER`, constraints not
part of the signature, `STRICT` accepted, `SHOW … arguments` shape), and the
session scope of `TEMP FUNCTION`/`MEMOIZABLE`, and the call site (positional,
named and defaulted arguments, overloads by literal type, a body that calls a
rewritten built-in, a query body as a scalar subquery, a body reading a view,
`CURRENT_SCHEMA()` inside a body, an argument shadowing a column, a temporary
function shadowing at the call site, calls in `INSERT`/`UPDATE`/`DELETE`/`MERGE`,
the recursion error, and the table function (a `TABLE(…)` call, the
`f(…)` form with an alias, the declared columns, a caller's column aliases, a
`UNION` body, a scalar function in table position, the column-count mismatch and
the correlated-argument refusal), `ALTER`/`COMMENT ON`, the information-schema
row, the return-type check (a mismatched family refused, the compatible cases
accepted, a `NULL` body accepted, and a body the planner cannot see yet
accepted), the ignored `ALTER` properties, a quoted column in a body, the
argument-order rule, `LAST_ALTERED`, and a rename into a name that already has
another overload:

- a `&[(&str, &str)]` table of `(call, expected value)` for inlining: argument
  substitution, defaults, named arguments, nesting, a body that calls a
  rewritten built-in;
- one case per accepted `CREATE` shape and per rejection in §7, asserting the
  error text;
- overload resolution: exact match, coercion, ambiguous → error, optional
  arguments cannot disambiguate;
- `DESCRIBE`/`SHOW`/`INFORMATION_SCHEMA` column sets;
- persistence across a session rebuild, and a recursive function reported as
  recursive;
- UDTF: uncorrelated join, declared output column types.

Connector suite (`tests/connector/`) only for what the Rust layer cannot see:
the declared `RETURNS` type in `cursor.description`, and the driver exception
(`errno`, `sqlstate`) for an unknown function and for `SELECT * FROM v` over a
view that calls one.

## 11. The live probes

Run against a live account (`CURRENT_VERSION()` = `10.42.104`) in a scratch
database that was dropped afterwards. Each line is a statement, and the
observation is what the service answered.

```sql
-- Signature identity drops the type constraints.
CREATE FUNCTION sig_num(x NUMBER(10,2)) RETURNS NUMBER AS '1';
DESC FUNCTION sig_num(NUMBER);            -- exists: signature '(X NUMBER)'
DESC FUNCTION sig_num(NUMBER(38,0));      -- exists: same function
CREATE FUNCTION sig_num(y NUMBER(20,4)) RETURNS NUMBER AS '2';
                                          -- 002002 Object 'SIG_NUM' already exists.
CREATE FUNCTION sig_vc(x VARCHAR(10)) RETURNS VARCHAR AS 'x';
CREATE FUNCTION sig_vc(y VARCHAR(20)) RETURNS VARCHAR AS 'y';
                                          -- 002002 Object 'SIG_VC' already exists.
CREATE FUNCTION sig_int(x INT) RETURNS NUMBER AS '1';
CREATE FUNCTION sig_int(y NUMBER) RETURNS NUMBER AS '2';
                                          -- 002002 Object 'SIG_INT' already exists.
DROP FUNCTION sig_num(NUMBER);            -- 'SIG_NUM successfully dropped.'

-- Declaration versus normalization in the output.
CREATE FUNCTION r_num(x NUMBER) RETURNS NUMBER(10,2) AS 'x';
DESC FUNCTION r_num(NUMBER);              -- signature '(X NUMBER)', returns 'NUMBER(10,2)'
CREATE FUNCTION r_vc(x VARCHAR) RETURNS VARCHAR(10) AS 'x';
DESC FUNCTION r_vc(VARCHAR);              -- signature '(X VARCHAR)', returns 'VARCHAR(10)'
CREATE FUNCTION tf(x NUMBER, s VARCHAR) RETURNS TABLE (seq NUMBER, label VARCHAR(10), ts TIMESTAMP_NTZ)
  AS 'SELECT 1, ''a'', NULL';
DESC FUNCTION tf(NUMBER, VARCHAR);
  -- returns 'TABLE (SEQ NUMBER, LABEL VARCHAR, TS TIMESTAMP_NTZ)'

-- SHOW USER FUNCTIONS: 21 columns, `arguments` carries the return, and the
-- declared arity is what min/max report.
SHOW USER FUNCTIONS;
  -- created_on … is_memoizable, is_data_metric, is_ai_function
  -- arguments 'R_VC(VARCHAR) RETURN VARCHAR'
CREATE FUNCTION with_default(x NUMBER, y NUMBER DEFAULT 7) RETURNS NUMBER AS 'x';
SHOW USER FUNCTIONS LIKE 'WITH_DEFAULT';
  -- arguments 'WITH_DEFAULT(NUMBER, DEFAULT NUMBER) RETURN NUMBER', min/max 2, 2
DESC FUNCTION with_default(NUMBER);        -- does not exist
DESC FUNCTION with_default(NUMBER, NUMBER); -- exists
SELECT with_default(1), with_default(1, 2); -- 8, 3

-- STRICT is accepted and ignored.
CREATE FUNCTION strict_fn(x NUMBER) RETURNS NUMBER STRICT AS 'coalesce(x, 42)';
SELECT strict_fn(NULL);                    -- 42
  -- INFORMATION_SCHEMA.FUNCTIONS.IS_NULL_CALL = 'NO'

-- TEMP and MEMOIZABLE exist.
CREATE TEMP FUNCTION temp_scope(x NUMBER) RETURNS NUMBER AS 'x';
  -- listed and callable in this session, unknown to a second session
CREATE FUNCTION memo_fn(x NUMBER) RETURNS NUMBER MEMOIZABLE AS '1';
  -- is_memoizable = 'Y'

-- Scope, comments, quoted names, errors.
CREATE SCHEMA s2; CREATE FUNCTION s2.only_in_s2() RETURNS NUMBER AS '1';
USE SCHEMA public;
SHOW USER FUNCTIONS;                       -- current schema only: only_in_s2 absent
SHOW USER FUNCTIONS IN SCHEMA s2;          -- lists it
CREATE FUNCTION trailing() RETURNS NUMBER AS '1'  -- note
CREATE FUNCTION trailing2() RETURNS NUMBER AS '1'; -- note   -- both accepted
CREATE FUNCTION "MixedCase"(x NUMBER) RETURNS NUMBER AS '1';
SHOW USER FUNCTIONS LIKE 'Mixed%';         -- name 'MixedCase'
SHOW USER FUNCTIONS IN SCHEMA no_such;     -- 002003 Schema 'DB.NO_SUCH' does not exist…
SHOW USER FUNCTIONS IN DATABASE no_such;   -- 002003 Database 'NO_SUCH_DB' does not exist…
CREATE TABLE clash (a INT);                -- a table and a function may share a name
CREATE FUNCTION clash(x NUMBER) RETURNS NUMBER AS '1';
```
