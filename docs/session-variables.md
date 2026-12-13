# Session variables and session parameters

Research + implementation notes for Snowflake's session state: the SQL variables
of `sql-reference/session-variables` (with `SET`, `UNSET`, `SHOW VARIABLES`,
`$name`, `IDENTIFIER()`, `TABLE()`, `GETVARIABLE`) and the parameters
`ALTER SESSION SET` accepts (`sql-reference/parameters`).

Evidence markers follow `docs/date-time-functions.md`: **[code]** read from this
repository, **[docs]** read on `docs.snowflake.com` (page given), **[backed]**
verified against a running build, **[open]** not settled by the docs.

Pages read through the `snowflake-docs` skill: `sql-reference/session-variables`,
`sql-reference/sql/set`, `sql-reference/sql/unset`,
`sql-reference/sql/show-variables`, `sql-reference/identifier-literal`,
`sql-reference/functions/getvariable`, `sql-reference/parameters`.

---

## 1. What a variable is here

The three rules the implementation is built around [docs]:

- *"The data type of the variable is derived from the data type of the result
  of the evaluated expression."* (`sql-reference/sql/set`) A variable therefore
  keeps a **typed literal**, not text — `SELECT $v + 1` has to behave like
  `SELECT 40 + 1`, and `SHOW VARIABLES` reports a type.
- *"Variables are globally identified using case-insensitive names"*, while
  `GETVARIABLE`/`SESSION_CONTEXT` *"must pass the uppercase version"* and
  `"... '$'" notation works with either uppercase or lowercase"*
  (`sql-reference/session-variables`, `functions/getvariable`). The map is keyed
  by the upper-cased name; `$name` looks up its name upper-cased and
  `GETVARIABLE` looks its argument up **verbatim**, which is exactly the
  documented NULL for a lowercase argument.
- A name in `SET`/`UNSET` is an identifier, so `SET (min, max) = (40, 70)`
  defines `MIN`/`MAX` (`sql-reference/sql/set`).

| Piece | Location |
|---|---|
| `Variable` (literal + text + wire type + timestamps), `Variables` map | `engine/variables.rs` |
| Storage, dropped with the session | `engine/session.rs` (`Session::variables`) |
| `SET` / `UNSET` evaluation | `engine/mod.rs` (`assign_variables`, `evaluate_variables`) |
| `SHOW VARIABLES` | `engine/mod.rs` (`show_variables`) |
| `$name`, `GETVARIABLE`, `IDENTIFIER()`, `TABLE()` rewrites | `engine/variables.rs` (`rewrite_statement`) |

A `SET` value is assigned by running **one `SELECT`** for the whole statement and
reading the scalar back out of the planned batch. That is what gives the variable
the type the expression produces (a `NUMBER(38,2)` value keeps its scale, a
`DATE` stays a date) without a second, parallel type system. The columns come
from `Engine::result_columns`, so a value's wire type is the same one a client
would see for that expression.

Substitution then has to give the value back as the literal `sqlparser` produces
for it. Numbers, text and booleans are built directly; `DATE`/`TIME`/
`TIMESTAMP_*` become `CAST('<iso text>' AS <type>)` and `VARIANT` becomes
`PARSE_JSON('<json>')`, both *parsed* from that text so the AST node is the one a
hand-written statement would have. A `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` value is an
instant and is written with an explicit `+0000` offset: without it the cast would
read the text in whatever the session timezone happens to be when the variable is
*used*, not when it was set.

`SET v = NULL` stores NULL: `SELECT NULL` plans to a `Null` column, and the
assignment reads the column type rather than the arrow value's text [backed] —
`SELECT $v IS NULL` is true.

## 2. `SET`, `UNSET`, `SHOW VARIABLES`

`SET` has three documented shapes [docs] `sql-reference/sql/set`:

```sql
SET <var> = <expr>
SET ( <var> [ , <var> … ] ) = ( <expr> [ , <expr> … ] )
```

The parenthesised form evaluates **every** right-hand side before the first
assignment — the documented example is `SET (min, max) = (50, 2 * $min)` leaving
`max` at 80 — and a variable/value count mismatch is an error. `SET a = 1, b = 2`
is not the documented spelling: the dialect parses it as one assignment with two
values, and the error points at `SET (a, b) = (1, 2)` rather than inventing a
count rule. `SET SESSION`/`SET LOCAL` are Postgres spellings and are rejected.

Two limits from the same page are enforced [docs]: a name is at most 256
characters, `CURRENT` and `PUBLIC` are reserved, and a string or binary **value**
is limited to 16 KB. A quoted name (`SET "Mixed Case"`) is refused: `$<name>` has
no quoted form, so the variable could be defined but never read.

`SET TIMEZONE = 'UTC'` sets the **parameter**, not a variable: Snowflake's own
parameter examples use that spelling, and the emulator has always accepted it.
Any name that is not an implemented parameter defines a variable.

`UNSET <name> [, <name> …]` has no `sqlparser` grammar (`UNSET` drops a session
variable; Postgres' `RESET`/`SET` are the only shapes the AST has), so it is
recognised from the statement text and becomes an internal "`SET` with no value"
statement — the same shape the pipeline already uses for statements that have to
be recognised before parsing (`RESAMPLE`, `CREATE SEMANTIC VIEW`, `CLAUSES`).

Both text intercepts strip SQL comments first, so a client that prefixes a
comment (`/* app */ SHOW VARIABLES`) or trails one (`UNSET x -- note`) is
recognised; before that they fell through to the parser / DataFusion.

`SHOW VARIABLES [ LIKE '<pattern>' ]` is in `sqlparser` only for MySQL and the
generic dialect, so the filter is read from the text as well and the statement is
built directly. It returns at most 10 000 rows, the cap `SHOW` documents. The
columns are the ones the docs' example prints — `session_id`, `created_on`,
`updated_on`, `name`, `value`, `type`, `comment`, **in that lower-case spelling**:
"the output column names for SHOW commands are in lowercase", which is why the
page's post-processing example is `SELECT "value"` [docs]. Snowflake's own labels
(SHOW, `DESCRIBE`, `COPY INTO`, `LIST`, the `status` row, the DML counts) are
reported verbatim; only a column the *user* names goes through the identifier
rule that upper-cases an unquoted alias. Reporting `VALUE` instead broke every
name-addressed client (a `DictCursor` `row["value"]`, a pandas label,
`description[i].name`) while positional access hid the difference [backed].
with `type` reusing the emulator's existing wire-type vocabulary (`fixed`,
`text`, `boolean`, `date`, `time`, `timestamp_ntz`, …, the same strings
`ResultColumn` reports), and `created_on`/`updated_on` rendered as
`YYYY-MM-DD HH:MM:SS.mmm +HHMM` in the session timezone. The `LIKE` filter is
case-insensitive and supports `%`/`_`, as documented.

## 3. `$name`, `IDENTIFIER()`, `TABLE()`, `GETVARIABLE`

All four are rewrites over the **parsed** statement, before the numeric rewrites
and DataFusion, and **per statement** — `run_piece` rewrites a statement just
before it runs, so a variable set by an earlier statement of the same request
(`SET a = 1; SELECT $a`) is visible to the statements that follow it [code]
[backed]. `COPY INTO … FROM (SELECT …)` is taken apart from the text before that
loop, so its transform subquery is rewritten there instead [code].

- `$name` is a value, so it must not be visible to the text-level rewrites that
  run before parsing. `SET v = '-- x'; SELECT $v` is a value that looks like a
  comment; because the substitution happens after parsing it stays a value
  [backed].
- `$<digits>` is *not* a variable: `SELECT $1` is the first column of the `FROM`
  clause (`sql-reference/sql/select`), and `column_position` rewrites it as
  before [backed]. A `FROM (VALUES …)` row source names its columns implicitly
  `COLUMN1`…`COLUMNn`, so the same reference reads them by position as well, and
  a qualified `v.$2` counts within that row source's own columns — the form the
  page's join example uses, where both sides have a `$2` [docs]
  `sql-reference/constructs/values` [backed]. A quoted `"$1"` is an ordinary
  identifier — a column that is actually called `$1` — and not a position.
- `IDENTIFIER(<string|variable>)` and `TABLE(<string|variable>)` are resolved to
  ordinary names. `IDENTIFIER` arrives as `ObjectNamePart::Function`, which every
  name helper in the engine drops, so it is expanded in the relation positions
  `sqlparser` tags plus the handful it does not (`DROP` names,
  `CREATE DATABASE`/`SCHEMA`/`VIEW`, `COPY INTO`, `USE`). A dot inside the
  argument is a qualifier (`IDENTIFIER('db.schema.table')`), and a double-quoted
  part keeps its case, as documented for `IDENTIFIER('"my_table"')`
  [docs] `sql-reference/identifier-literal`. `TABLE(...)` in a `FROM` arrives as
  a table *function*, not a name, so it has its own small rewrite [backed].
- Every part an `IDENTIFIER()` argument produces is resolved as a **quoted**
  identifier. The statement is re-serialised before it is planned, so an
  unquoted name carrying `--`, `;` or `)` would become syntax: `DELETE FROM
  IDENTIFIER('<table> --') WHERE …` would drop its filter and empty the table,
  and `SELECT … WHERE` would return every row. Quoting makes the text inert, and
  resolution is unchanged because this engine resolves quoted identifiers like
  any other name (including a qualified `IDENTIFIER('db.schema.table')`) [backed].
- `GETVARIABLE('<NAME>')` becomes a text literal (or NULL) — the return type is
  VARCHAR, so a numeric variable comes back as its text [docs]
  `functions/getvariable` [backed].

## 4. Session parameters

`ALTER SESSION SET` / `UNSET` are honoured for the parameters the emulator
actually implements, and **anything else is an error** [backed]:

```
ALTER SESSION SET AUTOCOMMIT = FALSE
  → Unsupported feature: the session parameter AUTOCOMMIT is not implemented
```

Both were silent no-ops before (the parameter was parsed, matched nothing, and
the statement reported success), which is the worst of the two failure modes: a
client believes a setting took effect. Snowflake rejects a name that is not a
parameter; its exact message is not in the docs, so the emulator says what is
true of *it* [open].

The whole list is validated before any option is applied (`parameter_update`
parses a value without touching the session, `apply_update` applies it), so
`ALTER SESSION SET TIMEZONE = 'UTC', AUTOCOMMIT = FALSE` errors **without**
changing the timezone [backed].

Implemented parameters [code]: `TIMEZONE`, `TIMESTAMP_TYPE_MAPPING`,
`ERROR_ON_NONDETERMINISTIC_UPDATE`, `ERROR_ON_NONDETERMINISTIC_MERGE`,
`WEEK_START`, `WEEK_OF_YEAR_POLICY`, `TWO_DIGIT_CENTURY_START`, and the nine
`DATE_*`/`TIME_*`/`TIMESTAMP_*` input and output formats. Applying/resetting one
lives on `Session` (`apply_parameter`, `reset_parameter`) because the login
request needs the same code. `UNSET` puts the documented default back — for an
input format that is `AUTO`, which is a value only an input parameter has and is
validated as one.

### Login parameters

A client's connection parameters arrive in the login body, not as `ALTER SESSION`
statements: the Python connector sends `session_parameters={…}` as
`data.SESSION_PARAMETERS` [backed, captured from a real login]. Those are applied
to the session before the login response is built, and names the emulator does
not implement are ignored — clients send many that only concern the client
(`CLIENT_COMPILER`, `QUERY_TAG`, …), so rejecting them would make the emulator
unusable. An *invalid* value for an implemented parameter fails the login, as it
does in Snowflake.

The login response now echoes the session's live parameters (`TIMEZONE`,
`TIMESTAMP_TYPE_MAPPING`, `WEEK_START`, …) instead of the fixed four-entry list,
so a client caches what the session actually has — the connector renders
`TIMESTAMP_LTZ` with the `TIMEZONE` it reads there [backed].

## 5. Known gaps

| Gap | Why / what happens |
|---|---|
| `SHOW PARAMETERS [IN SESSION]` | Not implemented (DataFusion's `SHOW [VARIABLE]` planning error). The values are visible through the login response and `INFORMATION_SCHEMA`-free `SHOW VARIABLES` only for *variables*. |
| `SHOW VARIABLES` column types are all VARCHAR | The docs state the column *names* but not their types; declaring everything VARCHAR is what the driver can always parse. `session_id`/`created_on` are text, not NUMBER/TIMESTAMP_LTZ. |
| A quoted variable name cannot be used | `SET "Mixed Case" = 5` is refused rather than stored: `$<name>` has no quoted form in this parser, so the variable would be unreachable. A qualified name (`SET <schema>.<name>`) is a schema variable, which is also refused. |
| `SESSION_CONTEXT`, `SET_SESSION_CONTEXT`, `SYS_CONTEXT`, `SET_SYS_CONTEXT`, `SETVARIABLE` | Not implemented. `SETVARIABLE` would need to mutate the session from inside expression evaluation. |
| Schema variables (`SET <schema>.<name> = …`) | Rejected with an explicit "not implemented". |
| `ARRAY`, `OBJECT`, `GEOGRAPHY`, `GEOMETRY` variables | `SET` fails: the emulator can rebuild `VARIANT` (via `PARSE_JSON`) but has no literal form for the others. The error names the type. |
| JDBC connection-string variables (`properties.put("$variable_1", …)`) | Not implemented; only the login body's `SESSION_PARAMETERS` is read. |
| A `NULL` variable's `SHOW VARIABLES` row | `value` is empty and `type` is `null` (the value has no Snowflake type). The docs do not say what Snowflake reports for a NULL variable [open]. |
| The 16 KB limit counts UTF-8 bytes, not characters | The docs say "16KB" without defining the unit; bytes is what a `VARCHAR` limit means here. The error text is the emulator's own [open]. |
| Locking | `SET` evaluates its right-hand side with a `SELECT` that is not covered by the outer statement's lock plan (a `SET` statement locks nothing), so a concurrent `DROP` of a table a `SET` value reads can race. Statements that only read variables are unaffected. |
