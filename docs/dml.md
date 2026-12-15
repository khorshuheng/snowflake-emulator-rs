# INSERT, UPDATE and DELETE fidelity

The DML write paths go through the Delta provider, not through
`catalog::write_batches`, so the rules that a `CREATE TABLE` declares have to be
enforced on the statement itself. This file records what each path guarantees,
which Snowflake statement shapes had to be rewritten, and what is still missing.

Pages: `sql-reference/sql/insert`, `sql-reference/sql/insert-multi-table`,
`sql-reference/sql/update`, `sql-reference/sql/delete`,
`sql-reference/binary-input-output`.

## Value rules

| Rule | Where it is enforced |
|---|---|
| `VARCHAR(n)` raises `100078 (22001)` instead of truncating | `INSERT`, `UPDATE` and `UPDATE … FROM` wrap the value in `sf_str_check_length` (`engine/mod.rs`, `guard_insert_text_lengths` / `guard_update_text_lengths`); the guard stops at the first wildcard in a `SELECT` source, because the columns after it are unknown, so the provider checks the projected columns on the write itself (`TextLengthCheckExec`); CTAS and other writes are caught in `catalog::write_batches` |
| `NOT NULL` | `INSERT` via `NotNullCheckExec`; `UPDATE` via the Delta table's own not-null constraint (the error text is Delta's, not Snowflake's `100072`); `UPDATE … FROM` checks the computed row before the first write |
| `NUMBER(p,s)` precision/scale | a numeric value is rounded by the Arrow cast inside the write path; a **text** value is first read with Snowflake's grammar (`sf_num_to_number`, through `json_rewrite::coerce_write_value`), so `'0e-10'` is 0 and `'1.6'` rounds to 2 into `NUMBER(38,0)` — `coerce_insert_values` for `INSERT … VALUES`/`INSERT … SELECT`, `coerce_update_values` for `UPDATE`/`UPDATE … FROM`, and the merge's own coercion. A text *expression* the pass cannot type (a `CAST(… AS VARCHAR)` in the source) still reaches Arrow's cast |
| `DATE` text is read by `DATE_INPUT_FORMAT`'s AUTO grammar | `json_rewrite::date_text_write` (a literal in a `VALUES` row) and `coerce_write_value` (a typed text source in `INSERT … SELECT`, `UPDATE`, `UPDATE … FROM` and `MERGE`) wrap the value in `TO_DATE`, so `'1-01-01'` is `0001-01-01`; Arrow's string-to-date cast accepts four-digit components only. The date/time rewrite turns the call into `sf_dt_to_date` |
| text → `BINARY` is hex (`BINARY_INPUT_FORMAT` default) | every value written to a `BINARY` column goes through `sf_binary_from_hex`, which decodes text and passes binary through: `insert_rewrite::rewrite_insert_binary` for `INSERT … VALUES`/`INSERT … SELECT`, `rewrite_update_binary` for `UPDATE`/`UPDATE … FROM` |
| `VARCHAR` → `VARIANT`/`OBJECT`/`ARRAY` is parse-or-error and stored canonical | `rewrite_insert_variant` / `rewrite_update_variant` |
| `VARIANT` → a typed column is **converted**, not stored as JSON text | `coerce_insert_values` / `coerce_update_values`, and `convert_values` for a merge; the conversion itself is `json_rewrite::coerce_write_value`. `OBJECT`/`ARRAY` sources are not coercible to a SQL type (and `VARIANT` is not coercible to `BINARY`), so those are refused with `002023 (22000)` instead, and a value the target cannot read is `100071 (22000)` |
| a reference to a projection keeps the type of the expression behind it | `engine/query_types.rs` resolves the columns of every relation the statement reads — catalog table, stage, view, CTE and derived table, through a wildcard and a nested subquery — so the conversion reaches `INSERT … SELECT x FROM (SELECT v:a AS x)` and `MERGE … SET t.c = s.c` over a subquery source |
| omitted columns take their `DEFAULT`; `AUTOINCREMENT`/`IDENTITY` columns take the next sequence value | `apply_insert_defaults` |
| `DEFAULT` may stand in for a single value | `apply_insert_defaults` (see below) |

### A `VALUES` in the source's `FROM`

A `VALUES` used as a row source is a relation of its own: its width and column
types come from its rows (`sql-reference/constructs/values`), so
`INSERT INTO t (a) SELECT v.$1 FROM (VALUES (1, 2), (3, 4)) AS v` inserts the
first column even though the source is wider than the target list. The planner
types every `VALUES` node a statement contains with the INSERT's target schema,
so `insert_rewrite::lower_nested_values` rewrites a nested one whose first row is
another width into the `UNION ALL` of its rows before the statement is planned.
The statement's own value list keeps the target typing it needs, and a nested
`VALUES` whose width already matches is left alone: that node is a single
partition, a set operation is not, and the write's coalesce does not preserve a
multi-partition order.

A value list Snowflake does not accept answers one of two errors, and which one
depends on what disagrees. The rows of one list disagreeing on width is
`002012 (22000)` `Inconsistent number of values in the VALUES clause expecting N
but got M`, with the first row's width as N; it takes precedence over the target
check, so `VALUES (1), (2, 3)` against a two-column target reports `002012`
expecting 1. A consistent list whose width is not the target's —
and a `SELECT` source of the wrong width, nested `VALUES` or not — is
`002020 (21S01)` `Insert value list does not match column list expecting N but got
M`. Both are caught before the statement is planned (`check_insert_value_width`,
`values_to_union`), because the planner's own messages name no numbers
("Inconsistent data length across values list", "Column count doesn't match insert
query!").

### `DEFAULT` as a value

The INSERT page allows `DEFAULT` in a value position: "Inserts the default value
for the corresponding column". `sqlparser` has no such expression, so the keyword
arrives as an unquoted identifier; `apply_insert_defaults` recognises it in a
`VALUES` row and in an `INSERT … SELECT` projection (the multi-table rewrite
produces the latter) and substitutes the declared default, a sequence value, or
`NULL`. A sequence consumes one value per `DEFAULT` row, so an explicit value in
the same statement leaves no gap.

`AUTOINCREMENT`/`IDENTITY` columns have their own sequence starting at the
declared `START`, independent of explicit values already in the column. An
`ORDER` sequence consumes contiguous values; a `NOORDER` sequence — the
Snowflake default, for named sequences and identity columns alike — hands values
out from three rotating cache blocks of 100 values, matching live's interleaved
block allocation: consecutive statements can jump from `1` to `101` while the
earlier block's values remain available on a later turn, and the next block base
is what `SHOW SEQUENCES` reports. The state is shared and mirrored into the
table directory (`catalog::reserve_sequence` for identity columns), so
concurrent statements draw distinct values, a restart continues from the
persisted state, and deletes or truncates do not reset it; dropping or replacing
the table clears it. A value is 64-bit, so a block whose last value would leave
that range fails the statement — `querying-sequences`: "an error results and the
query fails" — rather than wrapping or re-issuing `START`. The boundary value
itself is still handed out: only the value after it is unrepresentable. A
`COPY INTO` row rejected under `ON_ERROR='CONTINUE'` or skipped with
`ON_ERROR='SKIP_FILE'` consumes no identity or `DEFAULT seq.NEXTVAL` value, and
`COPY INTO … FROM (SELECT …)` applies the same row rejection to a row-local
transform over one stage; joins, grouping, ordering and limits keep a row error
at statement level.

Not supported: `DEFAULT` for an `IDENTITY` column in an `INSERT … SELECT`
projection (there is no row position to derive the value from), and
`UPDATE … SET c = DEFAULT` (Snowflake's UPDATE page does not document it).

## Rewritten statements

### `INSERT OVERWRITE … DELETING WHERE`

The clause does not exist in the AST. `engine/dml_rewrite.rs` parses it with the
`Parser` token API and produces the pair that has the documented semantics:

```text
INSERT OVERWRITE INTO t [AS a] [USING (q) AS d] DELETING WHERE (p) [(cols)] <source>
  ⇒ DELETE FROM t WHERE (p')          -- rows matching p are removed
    INSERT INTO t [(cols)] <source'>  -- every source row is inserted
```

Deletion and insertion are independent, so a source that returns no rows still
removes the matching rows, and the predicate never applies to the new rows. The
`USING` relation is inlined as a derived table wherever a query references it as a
row source, so subqueries in the predicate and the insertion query can both read
it without a temporary object: the page's `t.id IN (SELECT id FROM delta)` form.
It is *not* an implicit row source in the predicate itself — `t.id = delta.id` is
refused, as it is on `sql-reference/sql/insert` ("The relation isn't an implicit
row source in the deletion predicate"). A `USING` query that references its own
alias is refused (Snowflake refuses it too, and inlining it would expand the query
into itself), and the inlining has a budget as a backstop. The target alias is
replaced by the table name because DataFusion cannot resolve an alias in a
`DELETE`.

**Ordering.** The two halves are separate Delta commits, so the rewrite runs the
insertion *first*, with the rows to delete pinned by value (every matched row's
visible columns plus its hidden `TIMESTAMP_TZ` offsets, in chunks). A rejected
insertion — a value rule, a cast, an unknown column — then changes nothing,
instead of leaving the deletion committed. The deletion that follows applies the
pinned rows; the target's version is captured before either half, so a writer
failure part-way through is undone by restoring it.

### Multi-table `INSERT`

`INSERT [OVERWRITE] {ALL|FIRST} [WHEN … THEN] INTO … [ELSE …] <source>` is
parsed with the token API (the AST fields for it are never populated) and
expanded into one `INSERT … SELECT` per `INTO` clause, all reading the same
source as a derived table. The guards are translated into `WHERE` clauses:
`INSERT ALL` runs every matching `WHEN`, `INSERT FIRST` adds
`AND NOT (earlier conditions)`, and `ELSE` runs when no `WHEN` matched.

Source column references work because the source projections are given
Snowflake's default aliases before the derived table is built, which also makes
`$n` (the positional alias) resolvable. `OVERWRITE` truncates every distinct
target first.

The statement reports one total row count, and only the rows actually inserted:
the `TRUNCATE` statements `OVERWRITE` emits are not part of the total. The page
does not document the shape Snowflake returns for a multi-table insert, so the
single `number of rows inserted` column is kept.

**Validated, then undone on failure.** A multi-table insert commits one target at
a time, so every clause's values are evaluated (with `AUTOINCREMENT` reservation
disabled) before the first clause writes, and the Delta version of every target
is captured first. A value a rule rejects therefore changes nothing, and a failure
that only appears at write time — a wildcard source's length, a writer error — is
undone by restoring each target to the captured version, including the
`TRUNCATE`s an `OVERWRITE` committed. The restore is itself a commit, so the
history keeps both the attempt and its reversal. A restore that fails is
reported with the statement's error, and `AUTOINCREMENT` values consumed by the
undone clause stay consumed, which Snowflake documents as allowed.

An `INTO` clause with no value list projects the source columns explicitly rather
than with `*`, so the per-value rules still see every column; a wildcard source
is caught by the write-time length check (see the value rules table).

The source is **evaluated once per `INTO` clause**, not once for the statement
the way Snowflake's snapshot works. A source that reads one of the targets is
therefore refused: an earlier clause's rows would be visible to a later clause,
and under `OVERWRITE` the source would read the rows the truncation already
removed. (A statement-scoped materialization of the source would lift this, but
it has to carry the hidden `TIMESTAMP_TZ` offsets a later clause needs.)

For the same reason a multi-table insert into a `TIMESTAMP_TZ` column needs a
source that exposes the column's offset — select it with `*`. An explicit column
list drops the hidden offset, so the shape is refused with a message saying so.

## `UPDATE` with a subquery

The `UPDATE` page allows an expression whose value comes from a subquery, and the
subquery may read the row being updated:

```sql
UPDATE customers c SET total = (SELECT SUM(o.amount) FROM orders o WHERE o.cid = c.id)
```

The Delta update builder evaluates each assignment over the target row alone, so
a correlated subquery there fails with `No field named "sum(o.amount)"`. The
statement takes the row-at-a-time path instead — the same one `UPDATE … FROM`
uses, with the target as the only joined relation — when either holds:

* an assignment holds a correlated subquery, or
* the predicate holds any subquery at all.

The second is not an optimisation choice: the planner turns a predicate holding a
subquery into a join above the provider, which leaves the write with an empty
filter, so the update rewrote **every** row. One Delta commit per matched row is
the documented cost of the path, and it is what keeps
`WHERE EXISTS (SELECT … WHERE o.cid = c.id)` matching the rows it names.

`CHECK` constraints are Delta table constraints, so they are enforced on either
path, and a `NULL` an expression produced for a `NOT NULL` column fails the
statement before the first write.

## `UPDATE … FROM`

DataFusion rejects the statement outright, and the Delta `update` builder
evaluates each assignment as an expression over the target row alone: a join or
a correlated subquery is not available to it. `engine/update_from.rs` therefore
computes the join as a query

```sql
SELECT <identity columns>, <assignment expressions>
FROM <target> [AS alias], <FROM clause>
WHERE <predicate>
```

and then applies **one Delta update for the whole statement**: the filter selects
every matched row and each assignment is a `CASE` that picks that row's value, so
the statement is a single Delta commit. That keeps:

* the documented multi-joined behaviour — a row that matches several source rows
  is updated with one of them;
* `number of multi-joined rows updated` (target rows with more than one match);
* `ERROR_ON_NONDETERMINISTIC_UPDATE = TRUE`, which reports `Duplicate DML row
  [ … ]` instead of updating;
* columns the statement does not assign, including a `TIMESTAMP_TZ` value's own
  offset, because only assigned columns are written.

The identity of a target row is every visible column **plus its hidden
`TIMESTAMP_TZ` offsets**, so two rows that share an instant but display a
different offset are distinct. The offsets are read under `dml_ident_*` names
because the result layer strips anything that looks hidden. Two rows that are
identical in *every* stored column still cannot be told apart in the join, so the
number of source rows per target row is the joined matches divided by how many
times that identity occurs in the table — a duplicated row is therefore counted
once per copy in `number of multi-joined rows updated`, as Snowflake does.

The value rules above apply here too: `rewrite_update_tz`,
`coerce_update_values`, `rewrite_update_binary`,
`rewrite_update_variant` and `guard_update_text_lengths` run on the assignments
before the join is built. An
assignment that produces a `TIMESTAMP_TZ` instant takes its offset from the row
the instant came from (`<relation>.<tz column>` or a target tz column); an
expression whose offset cannot be determined is refused instead of reusing the
old one.

Every value is cast to its column's storage type, and every `NOT NULL`
assignment is checked, **before the first write**, so a statement that would be
rejected leaves the table untouched. The residual window is a writer/IO failure
between the per-row commits: outside a transaction there is nothing to roll back
to, and inside one the rows are in a staged copy the failure leaves behind (see
`transactions.md`).

The single commit also means the statement is atomic: a value that fails its
cast or a `NOT NULL` column is rejected before anything is written, and a writer
failure rolls the whole update back.

Not supported: repeating the target table in `FROM` *without* an alias (the two
references become indistinguishable in the generated query, so the statement is
refused; `FROM target AS alias` works), and a `JOIN` inside the target clause.

## `DELETE` predicates and `USING`

DataFusion calls the table provider with the filters it could push into the
scan, and a predicate it cannot push leaves the provider with **no filter at
all** — which deletes every row. Two shapes do that:

* a subquery predicate, planned as a join (`x IN (SELECT …)`, `EXISTS (…)`);
* a predicate the simplifier folds to a boolean constant (`WHERE 1 = 0`,
  `WHERE id > 5 AND FALSE`, and an empty `IN` list, which folds to `FALSE`).

`engine/dml_rewrite.rs` therefore decides what a `DELETE` means before it runs,
by evaluating the predicate itself:

* matching no row becomes "delete nothing";
* matching every row becomes a predicate-free `DELETE FROM t`;
* a selective predicate without a subquery is executed as written — a case in
  which the planner provably keeps a filter;
* a selective predicate *with* a subquery is reduced to identity predicates over
  the rows it matched (every visible column plus the hidden `TIMESTAMP_TZ`
  offsets), so `EXISTS`, `IN` and scalar-subquery predicates never reach the
  planner's join rewrite. The rows are matched by value and read
  `IDENTITY_CHUNK` at a time, so the matched set is never held in memory: each
  chunk removes its own rows and the next query returns the following ones. The
  target's version is captured first, so a chunk that fails is undone;
* `DELETE FROM t USING <table or query>[, …] WHERE …` is the joined form: the
  matched target rows are found through the join and deleted the same way. A
  `USING` relation that repeats the target's name needs an alias, because the
  identity columns are qualified with the target reference. Without a `WHERE`
  every target row is removed (the documented default), whatever the `USING`
  query returns;
* `DELETE FROM t JOIN s ON …` is accepted as an extension: the join condition is
  the matching predicate. Snowflake has no such shape (`USING` is its form), so
  the join decides which rows go rather than the `WHERE` default;
* an aliased target (`DELETE FROM t AS x …`) is rewritten to the table's own name,
  because DataFusion resolves no alias in a delete predicate.

## Statements in one request

`statement_texts` splits a request on top-level semicolons (respecting literals,
quoted identifiers, dollar quotes and comments) and each piece is either
expanded by a rewrite or parsed normally. A conditional overwrite or a
multi-table insert therefore works anywhere in a request, and the statements
around it are not dropped. `MULTI_STATEMENT_COUNT` is checked against the
statement count the client sent, not against the number a rewrite produced.

## Names the parser reads as syntax

`identifier`, `trim`, `top` and `interval` are none of them reserved words
(`sql-reference/reserved-keywords`), and a live account takes each of them as a
column, a table name, an alias and an `UPDATE` target. `sqlparser`'s Snowflake
dialect decides from the word instead of from the shape around it: a name part
spelled `IDENTIFIER` becomes the `IDENTIFIER(…)` name syntax and demands its
parenthesis, a `TRIM` that is not a call is refused in an expression, `TOP`
leading a projection is read as the row limit, and `SELECT interval FROM t`
parses as an interval literal whose argument is the `FROM`.

`engine::sql_text::normalize_statement_sql` therefore quotes each of those words
before the statement is parsed, unless the shape that makes it syntax follows:
`IDENTIFIER(` with a name argument inside, `TRIM(`, `TOP <n>` or `TOP (<n>)`, and
`INTERVAL` before a literal, a signed literal or a unit. The name does not
change: the engine reports a quoted identifier as written and folds an unquoted
one to upper case, so `"TRIM"` is the column `trim` under the name `TRIM` it
already had. Every name position is covered — `CREATE TABLE identifier (i INT)`,
`INSERT INTO t (identifier)`, `UPDATE t SET trim = 1`, `WHERE interval > 0`,
`MAX(trim)`, an alias, and a common table expression.

Three consequences worth knowing:

- A stage path is not SQL, so the word is left as written after `@` and `/`:
  `COPY INTO @stage/identifier` still names that directory.
- A write resolves the column the way the table stores it, so the fold that
  lower-cases quoted identifiers (`model::ident::lowercase_quoted_identifiers`)
  covers `INSERT`'s column list, an assignment target, a table alias and a
  `WITH` name, so a quoted alias and its reference fold to the same key.
- `SET identifier = 1` keeps its variable: a quoted name that is already upper
  case is accepted, since `$identifier` reaches it.

## Still missing

A restore-based undo is not a transaction: between a failed commit and the
restore, a concurrent writer to the same table could see (or extend) the partial
state, and its own commit would be undone with the table. A single-process
emulator makes that window small, but it is not zero.

Inside an explicit transaction the same undo runs against the session's staged
copy (`transactions.md`), so the window is that session's alone.
