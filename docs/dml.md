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
| `VARCHAR(n)` raises `100078 (22001)` instead of truncating | `INSERT`, `UPDATE` and `UPDATE … FROM` wrap the value in `sf_str_check_length` (`engine/mod.rs`, `guard_insert_text_lengths` / `guard_update_text_lengths`); CTAS and other writes are caught in `catalog::write_batches` |
| `NOT NULL` | `INSERT` via `NotNullCheckExec`; `UPDATE` via the Delta table's own not-null constraint (the error text is Delta's, not Snowflake's `100072`); `UPDATE … FROM` checks the computed row before the first write |
| `NUMBER(p,s)` precision/scale | Arrow casts inside the write path |
| text → `BINARY` is hex (`BINARY_INPUT_FORMAT` default) | `insert_rewrite::rewrite_insert_binary` for `INSERT … VALUES` and `INSERT … SELECT`, `rewrite_update_binary` for `UPDATE`/`UPDATE … FROM`. A *string literal* (or a text bind) is decoded; a `VARCHAR` **column** copied into a `BINARY` column is not, on either path — the implicit `VARCHAR → BINARY` cast the writer performs does not decode yet |
| `VARCHAR` → `VARIANT`/`OBJECT`/`ARRAY` is parse-or-error and stored canonical | `rewrite_insert_variant` / `rewrite_update_variant` |
| omitted columns take their `DEFAULT`; `AUTOINCREMENT`/`IDENTITY` columns take the next sequence value | `apply_insert_defaults` |
| `DEFAULT` may stand in for a single value | `apply_insert_defaults` (see below) |

### `DEFAULT` as a value

The INSERT page allows `DEFAULT` in a value position: "Inserts the default value
for the corresponding column". `sqlparser` has no such expression, so the keyword
arrives as an unquoted identifier; `apply_insert_defaults` recognises it in a
`VALUES` row and in an `INSERT … SELECT` projection (the multi-table rewrite
produces the latter) and substitutes the declared default, a sequence value, or
`NULL`. A sequence consumes one value per `DEFAULT` row, so an explicit value in
the same statement leaves no gap.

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
`USING` relation is inlined as a derived table at every reference to its alias,
so the predicate and the source can both see it without a temporary object. A
`USING` query that references its own alias is refused (Snowflake refuses it too,
and inlining it would expand the query into itself), and the inlining has a
budget as a backstop. The target alias is replaced by the table name because
DataFusion cannot resolve an alias in a `DELETE`.

**Not atomic.** Snowflake commits the deletion and the insertion together; the
emulator runs two statements, so a failing insertion leaves the deletion
committed. The emulator has no statement-level transaction to borrow.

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

**Not atomic**, for the same reason as conditional overwrite: each `INTO` clause
is its own statement.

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

and then applies **one Delta update per distinct matched row**, filtered on the
target row's own values. That keeps:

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
identical in *every* stored column cannot be told apart and count as one
multi-joined row.

The value rules above apply here too: `rewrite_update_tz`,
`rewrite_update_binary`, `rewrite_update_variant` and
`guard_update_text_lengths` run on the assignments before the join is built. An
assignment that produces a `TIMESTAMP_TZ` instant takes its offset from the row
the instant came from (`<relation>.<tz column>` or a target tz column); an
expression whose offset cannot be determined is refused instead of reusing the
old one.

Every value is cast to its column's storage type, and every `NOT NULL`
assignment is checked, **before the first write**, so a statement that would be
rejected leaves the table untouched. The residual window is a writer/IO failure
between the per-row commits, which the emulator has no transaction to roll back.

Cost: one commit per updated row, so a statement that updates *n* rows makes *n*
Delta commits. The alternative — rewriting the whole table — would make
`CHANGES` report every row and lose the hidden `TIMESTAMP_TZ` offsets.

Not supported: repeating the target table in `FROM` *without* an alias (the two
references become indistinguishable in the generated query, so the statement is
refused; `FROM target AS alias` works), and a `JOIN` inside the target clause.

## `DELETE` predicates

DataFusion calls the table provider with the filters it could push into the
scan, and a predicate it cannot push leaves the provider with **no filter at
all** — which deletes every row. Two shapes do that:

* a subquery predicate, planned as a join (`x IN (SELECT …)`, `EXISTS (…)`);
* a predicate the simplifier folds to a boolean constant (`WHERE 1 = 0`,
  `WHERE id > 5 AND FALSE`, and an empty `IN` list, which folds to `FALSE`).

`engine/dml_rewrite.rs` therefore decides what a `DELETE` means before it runs:

1. `x IN (SELECT …)` is folded into a literal list (bounded by
   `MAX_FOLDED_VALUES`; a larger set is refused). Anything that still contains a
   subquery is refused with an `Unsupported` error.
2. The predicate is evaluated: matching no row becomes "delete nothing",
   matching every row becomes a predicate-free `DELETE FROM t`, and only the
   selective case is executed with its predicate — a case in which the planner
   provably keeps a filter.

## Statements in one request

`statement_texts` splits a request on top-level semicolons (respecting literals,
quoted identifiers, dollar quotes and comments) and each piece is either
expanded by a rewrite or parsed normally. A conditional overwrite or a
multi-table insert therefore works anywhere in a request, and the statements
around it are not dropped. `MULTI_STATEMENT_COUNT` is checked against the
statement count the client sent, not against the number a rewrite produced.

## Still missing

`DELETE … WHERE EXISTS (…)` and scalar-subquery predicates: only
`IN (SELECT …)` can be folded into a pushable predicate today, so the others are
refused rather than applied. Fold them the same way, or give the table provider
a delete path that accepts a join, and this restriction goes away.
