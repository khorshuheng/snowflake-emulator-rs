# Transactions

What Snowflake promises, what this emulator does today, and what it will have to
do. The "measured" column is a live account, because several rules that matter
are not in the documentation.

## Status: transactions are enforced, the account-wide surface is not

A transaction defers, hides, and undoes its writes — whether it was opened with
`BEGIN` or implicitly by the first DML statement when `AUTOCOMMIT` is off.
The first write to a table inside a transaction copies that table's Delta
directory (hardlinking the files that are immutable once written) into a
directory only the owning session resolves to; reads and later writes in that
session go through the copy; `ROLLBACK` (and the end of the session) deletes it.
`COMMIT` publishes each copy: by swapping it with the table's directory, or — for
a table the transaction only appended rows to, which may have moved on under it —
by adding those rows as one new version after the table's current one.

| | Behaviour |
|---|---|
| `BEGIN` / `COMMIT` / `ROLLBACK` | Real for an explicit transaction; answered with Snowflake's `status` row (`status`, TEXT) |
| `BEGIN … NAME <name>` | Accepted and reported by `SHOW`/`DESCRIBE TRANSACTION`; the name is an identifier or a double-quoted identifier, upper-cased when unquoted, and a string literal is a syntax error |
| `INSERT`/`UPDATE`/`DELETE`/`MERGE`/`TRUNCATE` in a transaction | Staged: the session reads its own writes, no other session sees them, `ROLLBACK` restores the table exactly |
| DDL in a transaction | Commits the transaction first, for the statement kinds a live account commits (see rule 8/9) |
| `CURRENT_TRANSACTION()` / `LAST_TRANSACTION()` | The real ids, TEXT, `NULL` when there is nothing to name |
| `SHOW TRANSACTIONS` | The live column set (`id, user, session, name, started_on, state, scope`), listing every session of the calling user — a live account does the same |
| `DESCRIBE TRANSACTION <id>` | `running`, `committed`, `rolled back`, or `aborted` with `ended_on`, for any transaction the emulator still remembers (the last 256); an id it does not know gets `001003 (42000) Invalid transaction <id>` |
| `SYSTEM$ABORT_TRANSACTION(<id>)` | Marks the transaction aborted from any session of the same user: answers `Aborted transaction id: <id>`, or `Could not abort txn: <id>` when there was nothing to abort. The owning session then ignores statements (`000624`) until it rolls back or its `COMMIT` answers `000670` |
| A failed statement in a transaction | Only that statement is undone; the transaction stays open and can still be committed |
| End of session | Rolls back, leaving no staged copy behind |
| `AT`/`BEFORE` inside a transaction | Read the staged copy; its history ends at the transaction's last statement |
| `AUTOCOMMIT = FALSE` | The first DML statement opens a transaction, which stays open until a `COMMIT`/`ROLLBACK`, the end of the session, or a DDL statement commits it. A query does not open one, and a *failed* first DML leaves one open |
| `ALTER SESSION SET AUTOCOMMIT` | Commits the open transaction first, whatever the value, including the one already in effect |
| `TRANSACTION_ABORT_ON_ERROR = TRUE` | An error inside a transaction aborts it: its writes are discarded, and every statement then fails `000624 (57014)` until it is closed. `ROLLBACK` closes it; `COMMIT` answers `000670 (57014) ... was already aborted` and closes it |
| Concurrent writers to one table | A statement that rewrites rows waits: it claims the table until its transaction commits or rolls back — or, outside a transaction, until the statement ends. A DDL statement that rewrites a table (`ALTER`, `DROP`, `CREATE OR REPLACE`) takes the claim too, so it waits rather than making the transaction's commit fail. An `INSERT` inside a transaction claims nothing: it writes into the session's staged copy, so two insert-only transactions run at the same time and both commit, the second one's rows landing on top of the version the first published. A temporary table's claim is keyed by the session's temporary namespace, so it never meets a permanent table of the same name. A statement abandoned while it waits takes its place in the wait-for graph with it. The background compaction pass is the writer that does not wait: it skips a claimed table and leaves it for the next pass |
| An insert-only commit against a table that moved | The transaction's data files move into the table directory and their `add` actions become one new version after the table's current one. A table the transaction rewrote rows in keeps the strict rule instead: it must still be at the staged version, or the commit fails rather than drop another session's write |
| `SHOW LOCKS` | The live column set (`resource, type, transaction, transaction_started_on, status, acquired_on, query_id`), listing the claims of transactions and the transactions waiting for them. An insert-only transaction holds nothing, so it is not listed. A statement outside a transaction holds its claim under an id that is not a transaction, so it is not listed — its wait shows from the holder's side |
| `SHOW PARAMETERS [LIKE …]` | The parameters this emulator honours, with a live account's columns (`key, value, default, level, description, type`); `level` is empty until the session value differs from the default, then `SESSION` |
| Two transactions claiming tables in opposite orders | The request that would close the cycle fails with a deadlock error; its statement is rolled back and its transaction stays open, which is Snowflake's victim rule. The wording of that error is the one thing here not measured |
| `LOCK_TIMEOUT` | Seconds a statement waits for each lock attempt — a claim or a statement-scoped schema lock — default 43200; `0` means do not wait at all, and a value with no representable deadline waits without one (the parameter is documented as "0 to any integer, no limit") |

What that means in practice: `conn.rollback()`, an exception handler that rolls
back, a test fixture wrapped in `BEGIN … ROLLBACK`, `connect(autocommit=False)`
followed by a `commit()`/`rollback()`, aborting another session's transaction
with `SYSTEM$ABORT_TRANSACTION`, two insert-only transactions writing the same
table at the same time, and two transactions rewriting the same table one after
the other all behave as they do on a live account.

## The rules

`D` = documented in `sql-reference/transactions`, `sql/begin`, `sql/commit`,
`sql/rollback`, `sql-reference/parameters#AUTOCOMMIT`;
`M` = measured on a live account, because the documentation is silent.

| # | Rule | Source |
|---|---|---|
| 1 | A transaction is atomic and belongs to one session; transactions never nest | D |
| 2 | `BEGIN` while open is ignored (same id); `COMMIT`/`ROLLBACK` with none open is a no-op; both answer with a `status` row | D (rows: M) |
| 3 | `BEGIN [WORK\|TRANSACTION] [NAME <name>]`, synonym `START TRANSACTION`; the default name is a UUID; an unquoted name is upper-cased, a double-quoted one is kept, a string literal is a syntax error | D (normalisation: M) |
| 4 | `CURRENT_TRANSACTION()` / `LAST_TRANSACTION()` are TEXT; `NULL` when there is nothing to name; the id is epoch-millis × 10⁶ | D + M |
| 5 | `AUTOCOMMIT` defaults to TRUE, is per session, and travels in the login body as `SESSION_PARAMETERS` | D + M |
| 6 | With AUTOCOMMIT off, an implicit transaction starts on the first **DML**, not on a query, and a new one starts after each COMMIT/ROLLBACK | M |
| 7 | `ALTER SESSION SET AUTOCOMMIT` commits an open transaction, even when the value is unchanged | D + M |
| 8 | A DDL statement commits an open transaction — but a **no-op** DDL (`CREATE … IF NOT EXISTS` on an existing object) does not, and leaves the transaction open | D (`most DDL`) + M |
| 9 | Which DDL commits is per statement: `CREATE/DROP/ALTER TABLE`, `CREATE/DROP VIEW`, `CREATE/DROP SEQUENCE`, `CREATE TEMPORARY TABLE`, `DROP STAGE`, `DROP SCHEMA` do; `CREATE STAGE`, `ALTER STAGE`, `CREATE FILE FORMAT`, `CREATE SCHEMA` do not | M (sequences: D) |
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
2. **Staging** — done: a session-private copy per table, published by swapping
   directories on `COMMIT`, deleted on `ROLLBACK` and at the end of the session.
3. **Implicit transactions** — done: `AUTOCOMMIT = FALSE`, the implicit `BEGIN`
   on the first DML (a failed one included), the implicit commit when
   `AUTOCOMMIT` is set, and `TRANSACTION_ABORT_ON_ERROR` with its `000624`/`000670`
   lockout.
4. **Abort and locking** — done: `TRANSACTION_ABORT_ON_ERROR` and
   `SYSTEM$ABORT_TRANSACTION` are enforced, `SHOW`/`DESCRIBE TRANSACTION` read a
   registry shared by every session, a per-table claim makes a second writer wait
   instead of failing one commit, and `SHOW LOCKS` reports the holders and the
   waiters.
5. **Edges** — done: temporary tables inside a transaction are tested, and a crash
   between the two renames is recovered on the next start. If a `VACUUM` statement
   is ever added it must skip files a staged copy has hardlinked (the emulator has
   no such statement today).

## Known divergences

- `TRANSACTION_ABORT_ON_ERROR` aborts on any error, including one raised while
  compiling the statement and one raised by a rewritten statement's undo; a live
  account does the same for a compile error, but the undo path has no live
  counterpart to compare against.
- `ALTER SESSION UNSET AUTOCOMMIT` is treated as a value change and commits too.
  Only `SET` is documented; `UNSET` was inferred.
- A commit that touches several tables publishes them one at a time. Each publish
  is undone if a later one fails. A crash *between* a table's two renames leaves
  the table missing with its data in `<table>.sfemu-old-…`; the next start moves
  it back (and deletes a parked copy whose table is present), so the window
  costs a `SHOW TABLES`-visible absence, not data. A crash in the middle of
  publishing an insert-only table is one link short of the whole: the data files
  that moved are unreferenced and the version that would name them is missing, so
  the table stays readable and the rows of that table are lost, leaving a
  `.sfemu-append-…` scratch file the next pass does not clean up.
- An insert-only transaction holds nothing, so a `DROP`/`CREATE OR REPLACE` of
  its table does not wait for it: the commit then refuses rather than publishing
  into a table it did not stage. A live account blocks the DDL instead.
- The transaction's own versions collapse when its commit lands on a newer
  version of the table: the rows are published as one version after the table's
  current one, so `AT`/`BEFORE` after the commit does not show the intermediate
  versions the transaction went through.
- A transaction that inserts into a table and then rewrites rows in it keeps the
  strict rule for that table from the rewriting statement on. An append-only
  commit that lands between the staged copy and that statement makes the whole
  transaction's `COMMIT` fail, where a live account would let both succeed.
- Which DDL commits the open transaction is measured except for `CREATE
  DATABASE`, which the test account has no privilege to run: it is treated like
  `CREATE SCHEMA` (no commit), and that cell is inferred rather than verified.
  `CREATE`/`DROP SEQUENCE` follow the same documented DDL-commit rule without a
  separate live measurement. Both measured no-ops — `DROP … IF EXISTS` of a
  missing table and `ADD COLUMN IF NOT EXISTS` of an existing column — do commit,
  as the implementation had it.
- `SET AUTOCOMMIT = <value>` reaches the same parameter as `ALTER SESSION SET
  AUTOCOMMIT` here (a live account's `SET` would create a variable instead), so it
  commits an open transaction exactly as `ALTER SESSION` does. `SHOW PARAMETERS`
  still reports it, because this emulator has no session variables of its own.
- `DESCRIBE TRANSACTION` answers for any remembered id, whichever user started
  the transaction: there is no privilege model to restrict it with.
- A table lock held or waited for by a statement outside a transaction is not
  listed by `SHOW LOCKS`, because such a statement is not a transaction here —
  Snowflake runs every statement in one. The pair is still visible from the
  transaction's side.
- The deadlock error's text and code are unverified — a live account cannot be
  made to deadlock on demand, so only the behaviour (the later request fails, the
  transaction stays open) follows the documented victim rule.
- `AT`/`BEFORE`/`CHANGES` inside a transaction resolve against the staged copy,
  so they can reach the versions before the transaction but not a version another
  session committed after the copy was taken.
- The registry keeps the last 256 transactions for `DESCRIBE TRANSACTION`; a live
  account keeps them for hours. `SYSTEM$ABORT_TRANSACTION` can only reach a
  transaction in this process, and aborting one whose session is mid-statement is
  not attempted (the owning session notices at its next statement instead).
- Publishing replaces the table's directory, so the swap needs a filesystem where
  a directory can be renamed and where hardlinks are available (a filesystem
  without hardlinks falls back to copying the data files).
- If a `VACUUM` statement is added, it must skip the files a staged copy has
  hardlinked: deleting them would break the copy. No `VACUUM` statement exists
  today.
- The statistics sidecar and `.sf_history` travel with the copy, so `SHOW TABLES`
  inside a transaction reports the committed row count, not the staged one.
