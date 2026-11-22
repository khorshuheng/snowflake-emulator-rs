# Transactions

What Snowflake promises, what this emulator does today, and what it will have to
do. The "measured" column is a live account, because several rules that matter
are not in the documentation.

## Status: the surface is implemented, the semantics are not

A transaction is recorded as accepted and reported back truthfully; it does not
defer, hide, or undo anything. Concretely:

| | Behaviour |
|---|---|
| `BEGIN` / `COMMIT` / `ROLLBACK` | Accepted, answered with Snowflake's `status` row (`status`, TEXT, `Statement executed successfully.`) |
| `BEGIN … NAME <name>` | Accepted; the name is validated (identifier or double-quoted, upper-cased when unquoted) and then dropped |
| `CURRENT_TRANSACTION()` / `LAST_TRANSACTION()` | Registered, typed TEXT, always `NULL` — which is also what a live session outside a transaction reports |
| `SHOW TRANSACTIONS` | The live column set (`id, user, session, name, started_on, state, scope`) with no rows |
| `DESCRIBE TRANSACTION <id>` | `001003 (42000) SQL compilation error: Invalid transaction <id>`, as a live account answers for an id it does not know |
| `AUTOCOMMIT` | Stored per session, applied from the login body and `ALTER SESSION`, reported in the login response; **not enforced** |
| `TRANSACTION_ABORT_ON_ERROR` | Accepted, ignored |

**Every statement still commits on its own.** A `ROLLBACK` after an `INSERT`,
an `UPDATE`, a `TRUNCATE`, or a `MERGE` keeps that statement's changes, a
`COMMIT` is a formality, and an uncommitted row is visible to other sessions.
Turning `AUTOCOMMIT` off logs a warning and changes nothing else. Code that
depends on rollback — an exception handler, a test fixture, `with connection:`
— will silently keep partial work. Do not use the emulator to validate
transaction behaviour yet.

## Rules to implement

`D` = documented in `sql-reference/transactions`, `sql/begin`, `sql/commit`,
`sql/rollback`, `sql-reference/parameters#AUTOCOMMIT`;
`M` = measured on a live account, because the documentation is silent.

| # | Rule | Source |
|---|---|---|
| 1 | A transaction is atomic and belongs to one session; transactions never nest | D |
| 2 | `BEGIN` while open is ignored (same id); `COMMIT`/`ROLLBACK` with none open is a no-op; both answer with a `status` row | D (rows: M) |
| 3 | `BEGIN [WORK\|TRANSACTION] [NAME <name>]`, synonym `START TRANSACTION`; the default name is a UUID; an unquoted name is upper-cased, a double-quoted one is kept, a string literal is a syntax error | D (normalisation: M) |
| 4 | `CURRENT_TRANSACTION()` / `LAST_TRANSACTION()` are TEXT; `NULL` when there is nothing to name; the id is epoch-millis × 10⁷ | D + M |
| 5 | `AUTOCOMMIT` defaults to TRUE, is per session, and travels in the login body as `SESSION_PARAMETERS` | D + M |
| 6 | With AUTOCOMMIT off, an implicit transaction starts on the first **DML**, not on a query, and a new one starts after each COMMIT/ROLLBACK | M |
| 7 | `ALTER SESSION SET AUTOCOMMIT` commits an open transaction, even when the value is unchanged | D + M |
| 8 | A DDL statement commits an open transaction — but a **no-op** DDL (`CREATE … IF NOT EXISTS` on an existing object) does not, and leaves the transaction open | D (`most DDL`) + M |
| 9 | Which DDL commits is per statement: `CREATE/DROP/ALTER TABLE`, `CREATE/DROP VIEW`, `CREATE TEMPORARY TABLE`, `DROP STAGE`, `DROP SCHEMA` do; `CREATE STAGE`, `ALTER STAGE`, `CREATE FILE FORMAT`, `CREATE SCHEMA` do not | M |
| 10 | `USE …`, `SET`, `ALTER SESSION SET <other>`, `SHOW`, `DESCRIBE`, `LIST`, `EXPLAIN` do not commit | M |
| 11 | A failed statement undoes only its own changes; the transaction stays open and can still be committed | D + M |
| 12 | `TRANSACTION_ABORT_ON_ERROR = TRUE`: a failed statement aborts the transaction, and every statement then fails `000624 (57014)` until COMMIT/ROLLBACK | D + M |
| 13 | `SYSTEM$ABORT_TRANSACTION(<id>)` answers `Aborted transaction id: <id>`; the transaction then behaves as in 12; a finished transaction is untouched | D + M |
| 14 | READ COMMITTED: a statement never sees another session's uncommitted rows and does see its own transaction's earlier statements | D + M |
| 15 | End of session rolls back an open transaction | D |
| 16 | `SHOW TRANSACTIONS` and `DESCRIBE TRANSACTION` report the same columns plus `ended_on` | D + M |
| 17 | `TRUNCATE` is DML: a rollback restores the rows | D (DML list) + M |
| 18 | `SHOW LOCKS`, `LOCK_TIMEOUT`: writers block each other; a deadlock victim's statement is rolled back and the transaction stays active | D |

Stored procedures (and therefore scoped/autonomous transactions) are out of
scope: the emulator has no `CALL`.

## Roadmap

1. **Wire surface** — done: status rows, `NAME`, the two context functions,
   `SHOW`/`DESCRIBE TRANSACTION`, `AUTOCOMMIT` reporting.
2. **Staging** — a transaction writes to a session-private copy of each table it
   touches (hardlink copy of the Delta directory), reads through that copy, and
   publishes it on COMMIT by swapping directories; ROLLBACK deletes it. This is
   what makes 1, 2, 11, 14, 15 and 17 real. `CatalogStore::prepare_clone` is the
   existing precedent for copy-then-rename.
3. **Autocommit and flush** — rules 5–10, including the per-statement commit
   table and the no-op DDL exception.
4. **Abort and locking** — rules 12, 13, 18: a session registry for
   `SHOW`/`DESCRIBE`/`SYSTEM$ABORT_TRANSACTION`, and a per-table write owner so
   two transactions cannot both publish.
5. **Edges** — temporary tables, `AT`/`BEFORE`/`CHANGES` inside a transaction,
   statistics sidecars after a swap, stale copies after a crash.

## Known divergences to declare when the staging lands

- All writers will serialize per table; Snowflake does not block `INSERT`/`COPY`
  behind `UPDATE`/`DELETE`/`MERGE` locks.
- A transaction that touches several tables commits them one at a time, so a
  failure between two publications is not atomic. This is the same window
  `dml.md` describes for restore-based undo.
- `AT`/`BEFORE`/`CHANGES` inside a transaction will resolve against the
  committed table, not the staged copy.
- The commit is a directory rename, so a crash between the two renames leaves a
  `*.trash` directory to recover on start, and the swap is not portable to
  systems where a directory cannot be renamed over another.
- `VACUUM` concurrent with a transaction that hardlinked the vacuumed files is
  unsafe; Snowflake's `VACUUM` is not transactional either.
