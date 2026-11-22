# User-defined functions: the SQL handler surface

Plan of record. §1 is the starting point and what the branch answers today;
§5–§6 are the semantics and the order they land in.

**Landed so far (P1, P2, and the metadata half of P3):** `CREATE [OR REPLACE]
[SECURE] FUNCTION`, `DROP FUNCTION`, `SHOW [USER] FUNCTIONS`, `DESCRIBE
FUNCTION`, the storage sidecar, and the named rejections for everything outside
the SQL handler. A created function is stored, listed, described and dropped —
but **calling one still fails** (`Invalid function`): the call-site rewrite is
P4, and nothing here executes a body yet.

**Scope.** SQL handlers only: a scalar SQL UDF and a tabular SQL UDF (UDTF).
Every other variation is *rejected by name*, not left to fail as a parse error:
Java, JavaScript, Python and Scala handlers, `CREATE EXTERNAL FUNCTION`,
user-defined aggregate functions (UDAF), vectorized UDF/UDTF, and the clauses
that only exist to run foreign code or reach the network (`HANDLER`,
`RUNTIME_VERSION`, `IMPORTS`, `PACKAGES`, `API_INTEGRATION`, `SECRETS`,
`TARGET_PATH`, `EXTERNAL_ACCESS_INTEGRATIONS`).

Evidence markers, as in `docs/string-functions.md` and `docs/aggregate-functions.md`:

- **[docs]** — read on `docs.snowflake.com` (page named).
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
| `SHOW USER FUNCTIONS [LIKE] [IN SCHEMA\|DATABASE\|ACCOUNT]` | the 20 documented columns, user functions only; the default scope is the database, as the page states |
| `SHOW FUNCTIONS` | same list; the built-ins are not modelled ([open], §9.3) |
| `DESCRIBE FUNCTION f(NUMBER)` | `signature` / `returns` / `language` / `body` rows |
| `CREATE FUNCTION … LANGUAGE JAVA\|SCALA\|PYTHON\|JAVASCRIPT` | `Java UDFs are not supported by this emulator; only a SQL handler is` |
| `CREATE [AGGREGATE\|EXTERNAL\|TEMP] FUNCTION …` | rejected by name (§7) |
| `MEMOIZABLE`, `STRICT` / `RETURNS NULL ON NULL INPUT` | rejected with the reason (§5.4, §5.5) |
| a trailing `--`/`/* */` comment after the body | accepted (trailing SQL is not) |
| `SHOW … IN DATABASE\|SCHEMA <missing>` | `does not exist or not authorized` |
| `CREATE FUNCTION "MixedCase" …` | stored and reported as `MixedCase`; either spelling resolves |
| `CREATE TABLE ".sfemu_functions" …` | rejected: a leading `.` is reserved for the emulator's own per-schema state |
| `DROP SCHEMA` / `DROP DATABASE` | forgets the schema's functions, views and semantic views with its stages |
| `SELECT f(1)` | still `Invalid function 'f'` — P4 |
| `ALTER FUNCTION`, `COMMENT ON FUNCTION`, `INFORMATION_SCHEMA.FUNCTIONS` | still unimplemented (`Unsupported` / not found) |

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
| `… RETURNS TABLE (col type, …)` | P5 | stored and described; not callable |
| `arg type [DEFAULT <literal\|expression>]` | P2 | **done** (defaults stored, applied at the call site in P4) |
| `[NOT] NULL`, `VOLATILE`, `IMMUTABLE`, `COMMENT =`, `COPY GRANTS` | P2 | **done** — `NOT NULL` and the volatility hints are accepted and ignored (§5.1, §5.5) |
| `AS '<body>'` / `AS $$body$$` | P2 | **done**, body kept as text |
| `DROP FUNCTION name(arg_types…)` / `IF EXISTS` | P3 | **done** |
| `SHOW USER FUNCTIONS [LIKE] [IN SCHEMA\|DATABASE\|ACCOUNT]` | P3 | **done**; `SHOW FUNCTIONS` answers from the same list |
| `DESCRIBE FUNCTION name(arg_types…)` | P3 | **done** |
| `CREATE OR ALTER FUNCTION` | P3 | **done**, treated as `OR REPLACE` for the same signature |
| `ALTER FUNCTION … SET COMMENT\|SECURE` / `RENAME TO` | P3 | not yet |
| `COMMENT ON FUNCTION name(arg_types…) IS '…'` | P3 | not yet |
| `INFORMATION_SCHEMA.FUNCTIONS`, `.PARAMETERS` | P3 | not yet |
| `SELECT f(…)`, `f(…)` in `WHERE`/`ORDER BY`/`HAVING`, nested calls | P4 | not yet — a call is still `Invalid function` |
| named arguments at the call site (`f(x => 1)`) | P4 | not yet |
| `SELECT … FROM TABLE(f(…))`, `FROM f(…)` | P5 | not yet; uncorrelated only, §5.7 |
| `TEMP` / `TEMPORARY FUNCTION` | — | **rejected**: the emulator has no session-scoped function namespace, and a permanent one would be a silent lie |
| `MEMOIZABLE` | — | **rejected**, §5.5 |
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
| DDL and metadata statements | `engine/mod.rs` (`execute_statement`; the view arms at `:1241` are the template) |
| `CREATE`-time body validation | `engine/mod.rs:1446`, beside the view validation |
| Call-site inlining | new `engine/udf_rewrite.rs` |
| Signature parsing for `DROP`/`DESCRIBE`/`ALTER` | `engine/function_parse.rs` |
| `StatementKind` entries | `model/result.rs:63` (`CreateFunction`, `DropFunction`, `ShowFunctions`, `DescribeFunction`) |
| `INFORMATION_SCHEMA` rows | `catalog/information_schema.rs:25` (the `InfoSchemaView` enum) |
| Tests | `crates/snowflake-emulator/tests/udf.rs` (DDL/metadata), module unit tests in each new file |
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
  [docs `udf-sql-limitations`]. They *are* still reported as the declared type
  in metadata.

### 5.2 Arguments

- Up to 500 input arguments for a scalar function [docs
  `udf-sql-scalar-functions`].
- `DEFAULT <literal|expression>` makes an argument optional; optional arguments
  must come after all required ones [docs `udf-stored-procedure-arguments`].
- The call site may pass arguments by position or by name (`f(x => 1)`) [docs
  `udf-calling-sql`]; an omitted optional argument takes its default.

### 5.3 Overloading (decision: argument-type directed)

A function is identified and resolved by **name plus argument types** [docs
`create-function`], so `f(NUMBER)` and `f(NUMBER, VARCHAR)` coexist, and
`DROP`/`DESCRIBE`/`ALTER` name the signature with argument types. Coercion is
allowed at the point of resolution: the docs' own example is
`DESC FUNCTION multiply(number, number)` matching a function declared
`NUMBER(38,0), NUMBER(38,0)` [docs `desc-function`].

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
they always behave as `CALLED ON NULL INPUT` [docs `create-function`]. The
clauses are therefore rejected for a SQL handler rather than accepted and
ignored — accepting them would silently change a call whose argument is NULL
from "returns NULL" to "runs the body".

### 5.5 Volatility and `MEMOIZABLE` (decision: reject)

`VOLATILE` is the default and `IMMUTABLE` is accepted as a hint; neither changes
evaluation, since the body is inlined either way [docs `create-function`].

`MEMOIZABLE` is **rejected** with an explicit message. It is not a hint: the
docs make it a per-query result cache, gated on the `USE_CACHED_RESULT` session
parameter, with a 10 KB per-session limit and rules about what a memoizable
function may reference [docs `udf-sql-scalar-functions`]. Storing the flag and
inlining the body would give the caller a function that is correct but *not*
memoized while claiming to be, so the clause fails loudly instead. If it is
wanted later it is its own feature: a query-scoped cache keyed by the constant
argument tuple.

### 5.6 Scalar inlining (P4)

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

### 5.7 UDTFs (P5)

`RETURNS TABLE (col type, …) AS '<select>'`, called in `FROM` as
`TABLE(f(x))` or `f(x)` [docs `udf-sql-tabular-functions`]. The body is inlined
as a derived table, select list aliased to the declared output columns.

**Correlated arguments are the open problem.** The docs' own examples pass a
join column (`from fashion f join table(favorite_colors(f.year)) fav`) [docs
`udf-sql-tabular-functions`, inferred], and DataFusion cannot plan a correlated
`TableFactor::Function` — the limitation already recorded for `FLATTEN`
(`docs/semi-structured-types.md:564`). `flatten_rewrite` escapes it by turning
the table function into a projection-level `UNNEST` over a nested derived table
(`engine/flatten_rewrite.rs:1`), which does not generalize to an arbitrary
SELECT body. P5 therefore ships **uncorrelated arguments only**, with an error
that names correlation; the general escape is §9 entry 1.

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

**P3 — DDL and metadata.** ◐ `DROP`/`SHOW USER FUNCTIONS`/`SHOW FUNCTIONS`/
`DESCRIBE FUNCTION`/`CREATE OR ALTER` and the `StatementKind` entries are in;
`ALTER FUNCTION`, `COMMENT ON FUNCTION` and `INFORMATION_SCHEMA.FUNCTIONS` +
`PARAMETERS` are not. A review of this phase fixed five things it exposed:
`DROP SCHEMA`/`DROP DATABASE` forget functions, views and semantic views with
their stages (a dropped function used to answer `SHOW`/`DESCRIBE` and was
written back to disk by the next create); dot-prefixed object names are rejected
so a table cannot claim the function store; a trailing comment no longer makes
`CREATE FUNCTION` "a second statement"; the sidecar read-modify-write is
serialized per function name and written through a temporary file with a
rename; and a describe-only request answers with an empty result instead of a
parser error. `SHOW FUNCTIONS` is emulator output — it has to be, because
DataFusion's version reads `information_schema.parameters` and reports the wrong
shape anyway.

**P4 — scalar calls.** `engine/udf_rewrite.rs`: argument-type resolution (§5.3),
defaults, named arguments, inlining, namespace qualification, recursion guard,
declared return type. Exit: the string/number/date functions inside a body work,
and an overloaded name resolves to the documented signature.

**P5 — UDTF.** `RETURNS TABLE` inlining for uncorrelated calls, `TABLE(f(x))`
and `f(x)` in `FROM`, declared output columns. Exit: a UDTF joined against a
table on a constant argument returns the documented rows.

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
| `MEMOIZABLE` | §5.5 |
| `STRICT` / `RETURNS NULL ON NULL INPUT` on a SQL handler | §5.4 |
| `TEMP` / `TEMPORARY FUNCTION` | session-scoped functions have no namespace here; a permanent definition would outlive the session that made it |
| `CREATE PROCEDURE`, `CALL` | stored procedures, a separate feature |

## 8. Deliberate deviations

- **Bodies are late-bound where Snowflake is early-bound.** Snowflake compiles a
  body at `CREATE`; here the body is parsed at `CREATE` and resolved at call
  time, so `CREATE FUNCTION f() RETURNS NUMBER AS 'no_such_column'` is accepted
  and the call fails. This matches the existing view behaviour, which is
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
- **`arguments` and `description` are the emulator's rendering.** `arguments`
  carries the `(x NUMBER(38,0))` signature, and `description` is the function's
  `COMMENT` or the literal `user-defined function` [inferred] — the page names
  the columns but shows no sample output.
- **`SHOW FUNCTIONS` lists user functions only**, with `is_builtin = 'N'`; the
  emulator has no authoritative list of the built-ins it exposes
  [open] — see §9 entry 3.
- **The signature key keeps the declared type in full.** A function declared
  `f(NUMBER(10,2))` is *not* found by `DESCRIBE FUNCTION f(NUMBER)`, even though
  `udf-sql-limitations` says SQL UDFs ignore NUMBER precision/scale and VARCHAR
  length when values are passed. Those are different questions — the page
  constrains values, not the identity of the overload — and it only demonstrates
  the defaulting case (`DESC FUNCTION multiply(number, number)` matching
  `NUMBER(38,0)`). `INT` and `NUMBER` do collapse onto one signature, because
  the emulator renders both as `NUMBER(38,0)`. [open] — if a page turns up that
  says constraints are ignored for identity too, the key should strip them.
- **A leading `.` is reserved for object names.** Function sidecars live in
  `<database>/<schema>/.sfemu_functions/<name>/`, beside the tables, so any
  object name starting with `.` would share that directory — a table named
  `.sfemu_functions` had `DROP TABLE` delete every function definition in the
  schema. `validate_path_identifier` rejects dot-prefixed database, schema,
  table, stage and user names. Snowflake has no such rule; the namespace is the
  emulator's.

## 9. Open questions

1. **Correlated UDTF arguments.** Options: (a) leave unsupported with a named
   error, as `FLATTEN` correlation is handled elsewhere; (b) execute the body
   per distinct argument tuple and join back — the emulator can run its own
   statements, so this is feasible, but it is a separate design with its own
   cost model. Decide when P5 lands.
2. **The `sf_*` namespace.** Internal UDFs are user-callable today
   (`SELECT sf_str_substr('abcdef',1,2)` returns `'ab'`). Either reject a user
   function whose name starts with `sf_`, or let the user definition shadow the
   internal one. [open] — recommend rejecting with a clear message, and
   revisiting whether the internals should be renamed.
3. **`SHOW FUNCTIONS` completeness.** Listing only user functions is a visible
   deviation. A curated list of the built-ins the emulator actually answers is
   possible but is its own maintenance task.

## 10. Tests

Rust only (`crates/snowflake-emulator/tests/udf.rs`), driving `Engine::execute`
as the other suites do. Twenty-two engine-level cases are in place for P1–P3,
including the state-lifecycle ones the review asked for (dropped schema, reserved
dot-name, trailing comment, database-scope default, missing namespace, quoted
name, `INT` ≡ `NUMBER`); the call-site cases land with P4:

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
