//! The transaction surface and what a transaction does to the data.
//!
//! The emulator stages a transaction's writes in a session-private copy of each
//! table it touches: readers of the real table never see them, `ROLLBACK`
//! deletes the copy, `COMMIT` publishes it. These cases pin the user-visible
//! consequences of that — read-your-writes, isolation from a second session,
//! undo of every DML shape — plus the transaction surface a client reads (the
//! `status` row, the two context functions, `SHOW`/`DESCRIBE TRANSACTION`).
//!
//! The rules themselves, and which of them come from the documentation rather
//! than a live account, are in `docs/transactions.md`.

use std::time::Duration;

use crate::common::{Harness, column_names, exec_on, rows, try_exec_on};
use snowflake_emulator::model::result::QueryResult;

/// Snowflake answers every TCL statement with one `status` row.
fn assert_status_row(result: &QueryResult, statement: &str) {
    assert_eq!(
        column_names(result),
        vec!["status".to_string()],
        "{statement}"
    );
    assert_eq!(
        result.columns[0].wire_type, "text",
        "{statement}: the status column is TEXT"
    );
    assert_eq!(
        rows(result),
        vec![vec!["Statement executed successfully.".to_string()]],
        "{statement}"
    );
}

/// The rows of the one-column table these cases write to, in order.
async fn values(harness: &mut Harness) -> Vec<String> {
    rows(&harness.exec("SELECT i FROM t ORDER BY i").await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

/// A one-column table, empty.
async fn table(harness: &mut Harness) {
    harness.exec("CREATE OR REPLACE TABLE t (i INT)").await;
}

// ---------------------------------------------------------------------------
// The surface
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tcl_statements_report_a_status_row() {
    let mut harness = Harness::new().await;
    for statement in [
        "BEGIN",
        "BEGIN WORK",
        "BEGIN TRANSACTION",
        "START TRANSACTION",
        "COMMIT",
        "ROLLBACK",
        "BEGIN NAME a_name",
        "BEGIN WORK NAME a_name",
        "START TRANSACTION NAME a_name",
    ] {
        let result = harness.exec(statement).await;
        assert_status_row(&result, statement);
    }
}

#[tokio::test]
async fn a_transaction_name_is_an_identifier_not_a_string() {
    let mut harness = Harness::new().await;
    for statement in [
        "BEGIN NAME \"Qux Quux\"",
        "BEGIN NAME \"with \"\"quotes\"\"\"",
    ] {
        assert_status_row(&harness.exec(statement).await, statement);
    }

    let error = harness
        .try_exec("BEGIN NAME 'bar baz'")
        .await
        .expect_err("a string literal is not a transaction name");
    assert_eq!(error.code(), "001003");
    assert_eq!(
        error.to_string(),
        "SQL compilation error:\nsyntax error line 1 at position 11 unexpected ''bar baz''."
    );

    let error = harness
        .try_exec("BEGIN NAME")
        .await
        .expect_err("a name clause needs a name");
    assert_eq!(error.code(), "001003");
}

#[tokio::test]
async fn a_named_begin_still_runs_the_statement() {
    // The name clause is removed before parsing; what is left must still be a
    // statement, with the terminator of a multi-statement request intact.
    let mut harness = Harness::new().await;
    harness.exec("BEGIN NAME one; COMMIT").await;
    harness.exec("START TRANSACTION NAME two; ROLLBACK;").await;
}

#[tokio::test]
async fn the_context_functions_report_the_transaction() {
    let mut harness = Harness::new().await;
    // No transaction yet: both are NULL, as a live session reports.
    let result = harness
        .exec("SELECT CURRENT_TRANSACTION(), LAST_TRANSACTION()")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["CURRENT_TRANSACTION()", "LAST_TRANSACTION()"]
    );
    for column in &result.columns {
        assert_eq!(column.wire_type, "text");
    }
    use datafusion::arrow::array::Array as _;
    assert!(result.batches[0].column(0).is_null(0));
    assert!(result.batches[0].column(1).is_null(0));

    harness.exec("BEGIN").await;
    let current = harness.exec("SELECT CURRENT_TRANSACTION()").await.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("a text id")
        .value(0)
        .to_string();
    // Snowflake ids are epoch milliseconds scaled by 10^6 — 19 digits, signed
    // 64-bit. The low digits carry a counter so two transactions that start in
    // the same millisecond do not collide.
    assert_eq!(current.len(), 19, "{current}");
    assert!(current.parse::<i64>().is_ok(), "{current}");

    harness.exec("COMMIT").await;
    let result = harness
        .exec("SELECT CURRENT_TRANSACTION(), LAST_TRANSACTION()")
        .await;
    assert!(
        result.batches[0].column(0).is_null(0),
        "no open transaction"
    );
    assert_eq!(
        result.batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("a text id")
            .value(0),
        current,
        "the last transaction is the one just committed"
    );
}

#[tokio::test]
async fn describe_transaction_of_an_unknown_id_is_invalid() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec("DESCRIBE TRANSACTION 123")
        .await
        .expect_err("no transaction has that id");
    assert_eq!(error.code(), "001003");
    assert_eq!(error.sql_state(), "42000");
    assert_eq!(
        error.to_string(),
        "SQL compilation error:\nInvalid transaction 123"
    );

    // A non-numeric argument is a syntax error, not a transaction id.
    let error = harness
        .try_exec("DESCRIBE TRANSACTION abc")
        .await
        .expect_err("an id is numeric");
    assert_eq!(error.code(), "001003");
}

#[tokio::test]
async fn show_and_describe_report_the_open_transaction() {
    let mut harness = Harness::new().await;

    // With none open, the columns are still sent and there are no rows.
    let result = harness.exec("SHOW TRANSACTIONS").await;
    assert_eq!(
        column_names(&result),
        vec![
            "id",
            "user",
            "session",
            "name",
            "started_on",
            "state",
            "scope"
        ]
    );
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.wire_type.as_str())
            .collect::<Vec<_>>(),
        vec![
            "fixed",
            "text",
            "fixed",
            "text",
            "timestamp_ltz",
            "text",
            "fixed"
        ]
    );
    assert!(result.batches.is_empty(), "no transaction is open");

    harness.exec("BEGIN NAME shown").await;
    let result = harness.exec("SHOW TRANSACTIONS").await;
    let row = rows(&result);
    assert_eq!(row.len(), 1);
    assert_eq!(row[0][3], "SHOWN", "the name is upper-cased");
    assert_eq!(row[0][5], "running");
    let id = row[0][0].clone();

    let result = harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await;
    assert_eq!(
        column_names(&result),
        vec![
            "id",
            "user",
            "session",
            "name",
            "started_on",
            "state",
            "ended_on"
        ]
    );
    let row = rows(&result);
    assert_eq!(row[0][5], "running");
    assert_eq!(row[0][6], "", "a running transaction has not ended");

    harness.exec("COMMIT").await;
    let result = harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await;
    let row = rows(&result);
    assert_eq!(row[0][5], "committed");
    assert_ne!(row[0][6], "", "a committed transaction reports ended_on");

    // The transaction is over, so `SHOW` goes back to reporting nothing.
    assert!(harness.exec("SHOW TRANSACTIONS").await.batches.is_empty());
}

#[tokio::test]
async fn a_second_begin_is_ignored() {
    let mut harness = Harness::new().await;
    harness.exec("BEGIN NAME first").await;
    let first = harness.exec("SELECT CURRENT_TRANSACTION()").await;
    harness.exec("BEGIN NAME second").await;
    let second = harness.exec("SELECT CURRENT_TRANSACTION()").await;
    assert_eq!(
        rows(&first),
        rows(&second),
        "the open transaction continues"
    );
    // The name of the open transaction does not change either.
    assert_eq!(
        rows(&harness.exec("SHOW TRANSACTIONS").await)[0][3],
        "FIRST"
    );
    harness.exec("ROLLBACK").await;
}

// ---------------------------------------------------------------------------
// What a transaction does to the data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rollback_discards_every_dml_shape() {
    // Each case leaves `t` with 1 and 2, changes it, and rolls back.
    let cases: &[(&str, &str)] = &[
        ("INSERT INTO t VALUES (3)", "an insert"),
        ("UPDATE t SET i = 10 WHERE i = 1", "an update"),
        ("DELETE FROM t WHERE i = 1", "a delete"),
        ("TRUNCATE TABLE t", "a truncate"),
        (
            "MERGE INTO t USING (SELECT 2 AS i) s ON t.i = s.i \
             WHEN MATCHED THEN UPDATE SET i = 20",
            "a merge",
        ),
        (
            "INSERT OVERWRITE INTO t VALUES (7)",
            "a conditional overwrite",
        ),
    ];
    let mut harness = Harness::new().await;
    for (statement, what) in cases {
        table(&mut harness).await;
        harness.exec("INSERT INTO t VALUES (1), (2)").await;

        harness.exec("BEGIN").await;
        harness.exec(statement).await;
        harness.exec("ROLLBACK").await;

        assert_eq!(
            values(&mut harness).await,
            vec!["1".to_string(), "2".to_string()],
            "{what} was not rolled back"
        );
    }
}

#[tokio::test]
async fn commit_publishes_the_writes() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1), (2)").await;
    harness.exec("DELETE FROM t WHERE i = 1").await;
    harness.exec("COMMIT").await;
    assert_eq!(values(&mut harness).await, vec!["2".to_string()]);
}

#[tokio::test]
async fn a_transaction_reads_its_own_writes() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    assert_eq!(values(&mut harness).await, vec!["1".to_string()]);
    harness.exec("DELETE FROM t").await;
    assert!(values(&mut harness).await.is_empty());
    harness.exec("ROLLBACK").await;
}

#[tokio::test]
async fn another_session_sees_nothing_until_the_commit() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut other = harness.second_session();

    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    let seen = exec_on(&engine, &mut other, "SELECT COUNT(*) FROM t").await;
    assert_eq!(rows(&seen), vec![vec!["0".to_string()]], "uncommitted");

    harness.exec("COMMIT").await;
    let seen = exec_on(&engine, &mut other, "SELECT COUNT(*) FROM t").await;
    assert_eq!(rows(&seen), vec![vec!["1".to_string()]], "committed");
}

#[tokio::test]
async fn a_failed_statement_keeps_the_transaction_and_its_earlier_writes() {
    // Snowflake rolls back only the failed statement; the transaction stays open
    // and its earlier statements can still be committed.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    let error = harness
        .try_exec("INSERT INTO t VALUES ('not an integer')")
        .await
        .expect_err("the value is not an integer");
    assert!(error.to_string().contains("not an integer"), "{error}");
    harness.exec("INSERT INTO t VALUES (2)").await;
    harness.exec("COMMIT").await;
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string()]
    );
}

#[tokio::test]
async fn ddl_commits_the_open_transaction() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("CREATE TABLE side (s INT)").await;
    harness.exec("ROLLBACK").await;
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string()],
        "the insert was committed by the DDL"
    );
    harness.exec("DROP TABLE side").await;
}

#[tokio::test]
async fn a_no_op_ddl_does_not_commit() {
    // `CREATE TABLE IF NOT EXISTS` on a table that is already there does
    // nothing, so it leaves the transaction open (measured on a live account).
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("CREATE TABLE IF NOT EXISTS t (i INT)").await;
    assert!(
        harness.exec("SHOW TRANSACTIONS").await.batches.len() == 1,
        "the transaction is still open"
    );
    harness.exec("ROLLBACK").await;
    assert!(values(&mut harness).await.is_empty());
}

#[tokio::test]
async fn creating_a_schema_does_not_commit() {
    // Measured: `CREATE SCHEMA` is metadata that does not touch a transaction,
    // while `DROP SCHEMA` does commit. The documentation only says "most DDL".
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("CREATE SCHEMA emulator_db.side_schema").await;
    harness.exec("ROLLBACK").await;
    assert!(values(&mut harness).await.is_empty());
    harness.exec("DROP SCHEMA emulator_db.side_schema").await;
}

#[tokio::test]
async fn the_end_of_a_session_rolls_back() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut ending = harness.second_session();
    exec_on(&engine, &mut ending, "BEGIN").await;
    exec_on(&engine, &mut ending, "INSERT INTO t VALUES (1)").await;
    drop(ending);
    assert!(
        values(&mut harness).await.is_empty(),
        "a session that ends without a commit leaves nothing behind"
    );
}

#[tokio::test]
async fn autocommit_is_a_session_parameter() {
    let mut harness = Harness::new().await;
    assert!(harness.session().autocommit, "AUTOCOMMIT defaults to TRUE");

    assert_status_row(
        &harness.exec("ALTER SESSION SET AUTOCOMMIT = FALSE").await,
        "ALTER SESSION SET AUTOCOMMIT = FALSE",
    );
    assert!(!harness.session().autocommit);

    harness.exec("ALTER SESSION SET AUTOCOMMIT = TRUE").await;
    assert!(harness.session().autocommit);

    harness.exec("ALTER SESSION SET AUTOCOMMIT = FALSE").await;
    harness.exec("ALTER SESSION UNSET AUTOCOMMIT").await;
    assert!(harness.session().autocommit, "UNSET restores the default");

    let error = harness
        .try_exec("ALTER SESSION SET AUTOCOMMIT = 'maybe'")
        .await
        .expect_err("AUTOCOMMIT is a boolean");
    assert!(error.to_string().contains("maybe"), "{error}");
}

#[tokio::test]
async fn a_commit_keeps_the_history_of_the_table() {
    // The staged copy carries the table's versions, and publishing it by
    // replacing the directory keeps them: Time Travel still reads the state
    // before the transaction, and the transaction's writes are one more version.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let before_transaction = harness.exec("INSERT INTO t VALUES (1)").await;

    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (2)").await;
    harness.exec("COMMIT").await;

    let historical = harness
        .exec(&format!(
            "SELECT i FROM t AT(STATEMENT => '{}')",
            before_transaction.handle
        ))
        .await;
    assert_eq!(rows(&historical), vec![vec!["1".to_string()]]);
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string()]
    );
}

#[tokio::test]
async fn staged_copies_do_not_outlive_their_transaction() {
    // A committed copy is swapped into the table's place, a rolled-back one is
    // deleted; neither may leave a second copy of the table's data behind.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (1)").await;

    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (2)").await;
    harness.exec("COMMIT").await;

    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (3)").await;
    harness.exec("ROLLBACK").await;

    let root = harness.catalog().root().to_path_buf();
    let leftovers = walk(&root);
    assert!(
        !leftovers
            .iter()
            .any(|path| path.to_string_lossy().contains(".sfemu-old-")),
        "a replaced directory was left behind: {leftovers:?}"
    );
    assert!(
        !leftovers.iter().any(|path| {
            path.to_string_lossy().contains(".sfemu_txn")
                && path.to_string_lossy().ends_with(".parquet")
        }),
        "a staged copy of table data was left behind: {leftovers:?}"
    );
}

/// Every path under `root`, for the storage checks.
fn walk(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut paths = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            paths.push(entry.path());
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                pending.push(entry.path());
            }
        }
    }
    paths
}

// ---------------------------------------------------------------------------
// `AUTOCOMMIT = FALSE` and `TRANSACTION_ABORT_ON_ERROR`
// ---------------------------------------------------------------------------

/// The session's `CURRENT_TRANSACTION()` as a string, `None` when none is open.
async fn current_transaction(harness: &mut Harness) -> Option<String> {
    transaction_function(harness, "CURRENT_TRANSACTION()").await
}

async fn last_transaction(harness: &mut Harness) -> Option<String> {
    transaction_function(harness, "LAST_TRANSACTION()").await
}

async fn transaction_function(harness: &mut Harness, function: &str) -> Option<String> {
    use datafusion::arrow::array::{Array, StringArray};

    let result = harness.exec(&format!("SELECT {function}")).await;
    let values = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("the transaction id is TEXT");
    (!values.is_null(0)).then(|| values.value(0).to_string())
}

async fn autocommit_off(harness: &mut Harness) {
    harness.exec("ALTER SESSION SET AUTOCOMMIT = FALSE").await;
}

#[tokio::test]
async fn autocommit_off_opens_a_transaction_on_the_first_dml() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;

    // Disabling the parameter does not open one, and neither does a query.
    assert_eq!(
        current_transaction(&mut harness).await,
        None,
        "after disabling"
    );
    harness.exec("SELECT 1").await;
    assert_eq!(
        current_transaction(&mut harness).await,
        None,
        "after a query"
    );

    harness.exec("INSERT INTO t VALUES (1)").await;
    let first = current_transaction(&mut harness)
        .await
        .expect("the first DML opens one");

    harness.exec("COMMIT").await;
    assert_eq!(current_transaction(&mut harness).await, None);
    assert_eq!(
        last_transaction(&mut harness).await.as_deref(),
        Some(&*first)
    );

    harness.exec("INSERT INTO t VALUES (2)").await;
    let second = current_transaction(&mut harness)
        .await
        .expect("the next DML opens a new one");
    assert_ne!(first, second, "a new transaction, not the closed one");
    harness.exec("ROLLBACK").await;
}

#[tokio::test]
async fn autocommit_off_keeps_rows_until_a_commit() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut other = harness.second_session();
    autocommit_off(&mut harness).await;

    harness.exec("INSERT INTO t VALUES (1)").await;
    let seen = exec_on(&engine, &mut other, "SELECT COUNT(*) FROM t").await;
    assert_eq!(rows(&seen), vec![vec!["0".to_string()]], "uncommitted");

    harness.exec("COMMIT").await;
    let seen = exec_on(&engine, &mut other, "SELECT COUNT(*) FROM t").await;
    assert_eq!(rows(&seen), vec![vec!["1".to_string()]], "committed");
}

#[tokio::test]
async fn autocommit_off_discards_on_rollback() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("ROLLBACK").await;
    assert!(values(&mut harness).await.is_empty());
}

#[tokio::test]
async fn autocommit_off_rolls_back_at_the_end_of_the_session() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut ending = harness.second_session();
    exec_on(&engine, &mut ending, "ALTER SESSION SET AUTOCOMMIT = FALSE").await;
    exec_on(&engine, &mut ending, "INSERT INTO t VALUES (1)").await;
    drop(ending);
    assert!(
        values(&mut harness).await.is_empty(),
        "an implicit transaction is rolled back when the session ends"
    );
}

#[tokio::test]
async fn a_failed_first_dml_leaves_the_transaction_open() {
    // Measured: the implicit `BEGIN` happens before the statement runs, so a
    // failed first DML still leaves a transaction to roll back.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;
    harness
        .try_exec("INSERT INTO t VALUES ('not an integer')")
        .await
        .expect_err("the value is not an integer");
    assert!(
        current_transaction(&mut harness).await.is_some(),
        "the transaction is open"
    );
    assert!(values(&mut harness).await.is_empty(), "nothing was written");
    harness.exec("ROLLBACK").await;
}

#[tokio::test]
async fn a_ddl_commits_an_implicit_transaction() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("CREATE TABLE side (s INT)").await;
    harness.exec("ROLLBACK").await;
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string()],
        "the DDL committed the implicit transaction"
    );
    harness.exec("DROP TABLE side").await;
}

#[tokio::test]
async fn setting_autocommit_commits_the_open_transaction() {
    // Documented: setting the parameter commits an open transaction, even when
    // the value is the one already in effect.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;

    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("ALTER SESSION SET AUTOCOMMIT = FALSE").await;
    assert_eq!(current_transaction(&mut harness).await, None);
    assert_eq!(values(&mut harness).await, vec!["1".to_string()]);

    harness.exec("INSERT INTO t VALUES (2)").await;
    harness.exec("ALTER SESSION SET AUTOCOMMIT = TRUE").await;
    assert_eq!(current_transaction(&mut harness).await, None);
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string()]
    );
}

#[tokio::test]
async fn abort_on_error_discards_the_transaction_and_locks_the_session() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness
        .exec("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE")
        .await;
    harness.exec("BEGIN NAME doomed").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    let id = current_transaction(&mut harness)
        .await
        .expect("the transaction is open");
    harness
        .try_exec("INSERT INTO t VALUES ('not an integer')")
        .await
        .expect_err("the value is not an integer");

    // Every statement is ignored until the transaction is closed — including the
    // one that would report its id.
    for statement in ["SELECT 1", "SHOW TRANSACTIONS", "BEGIN"] {
        let error = harness
            .try_exec(statement)
            .await
            .expect_err("an aborted transaction ignores statements");
        assert_eq!(error.code(), "000624", "{statement}");
        assert_eq!(error.sql_state(), "57014", "{statement}");
    }

    harness.exec("ROLLBACK").await;
    assert!(values(&mut harness).await.is_empty(), "nothing was kept");
    assert_eq!(last_transaction(&mut harness).await.as_deref(), Some(&*id));

    // The aborted transaction is reported as such, with the time it aborted.
    let described = harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await;
    let report = rows(&described);
    assert_eq!(report[0][3], "DOOMED");
    assert_eq!(report[0][5], "aborted");
    assert_ne!(report[0][6], "", "an aborted transaction has ended");
}

#[tokio::test]
async fn abort_on_error_refuses_the_commit_and_closes_the_transaction() {
    // Measured: `COMMIT` answers `000670` and ends the transaction, so the next
    // statement runs again; nothing is published.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness
        .exec("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE")
        .await;
    harness.exec("BEGIN NAME doomed").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness
        .try_exec("INSERT INTO t VALUES ('not an integer')")
        .await
        .expect_err("the value is not an integer");

    let error = harness
        .try_exec("COMMIT")
        .await
        .expect_err("an aborted transaction cannot commit");
    assert_eq!(error.code(), "000670");
    assert_eq!(error.sql_state(), "57014");
    assert!(error.to_string().contains("DOOMED"), "{error}");
    assert!(error.to_string().contains("already aborted"), "{error}");

    assert_eq!(
        current_transaction(&mut harness).await,
        None,
        "it is closed"
    );
    harness.exec("SELECT 1").await;
    assert!(
        values(&mut harness).await.is_empty(),
        "nothing was committed"
    );
}

#[tokio::test]
async fn abort_on_error_applies_to_a_compile_error() {
    // Measured: a statement that fails to compile aborts the transaction too.
    let mut harness = Harness::new().await;
    harness
        .exec("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE")
        .await;
    harness.exec("BEGIN").await;
    harness
        .try_exec("SELECT * FROM no_such_table")
        .await
        .expect_err("the table does not exist");
    let error = harness
        .try_exec("SELECT 1")
        .await
        .expect_err("the transaction was aborted");
    assert_eq!(error.code(), "000624");
    harness.exec("ROLLBACK").await;
}

#[tokio::test]
async fn abort_on_error_is_a_session_parameter() {
    let mut harness = Harness::new().await;
    assert!(
        !harness.session().transaction_abort_on_error,
        "default FALSE"
    );

    harness
        .exec("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE")
        .await;
    assert!(harness.session().transaction_abort_on_error);

    harness
        .exec("ALTER SESSION UNSET TRANSACTION_ABORT_ON_ERROR")
        .await;
    assert!(
        !harness.session().transaction_abort_on_error,
        "UNSET restores the default"
    );

    let error = harness
        .try_exec("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = 'maybe'")
        .await
        .expect_err("the parameter is a boolean");
    assert!(error.to_string().contains("maybe"), "{error}");
}

#[tokio::test]
async fn a_copy_from_a_query_is_staged_like_any_other_write() {
    // `COPY INTO … FROM (SELECT …)` is handled from the statement text, before
    // the parser, so it has to take the staging path itself.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    autocommit_off(&mut harness).await;

    harness.exec("COPY INTO t FROM (SELECT 1)").await;
    assert!(
        current_transaction(&mut harness).await.is_some(),
        "the copy opened a transaction"
    );
    harness.exec("ROLLBACK").await;
    assert!(values(&mut harness).await.is_empty(), "the copy was staged");
}

// ---------------------------------------------------------------------------
// The shared registry: another session's view, and SYSTEM$ABORT_TRANSACTION
// ---------------------------------------------------------------------------

/// Start a transaction in `session` and return its id.
async fn begin_on(
    engine: &snowflake_emulator::engine::Engine,
    session: &mut snowflake_emulator::engine::session::Session,
    name: &str,
) -> String {
    exec_on(engine, session, &format!("BEGIN NAME {name}")).await;
    exec_on(engine, session, "SELECT CURRENT_TRANSACTION()")
        .await
        .batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("the transaction id is TEXT")
        .value(0)
        .to_string()
}

#[tokio::test]
async fn another_session_sees_the_transaction_in_show_and_describe() {
    // A live account lists every session of the calling user, and describes any
    // transaction it still remembers.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut other = harness.second_session();
    let id = begin_on(&engine, &mut other, "visible").await;

    let listed = rows(&harness.exec("SHOW TRANSACTIONS").await);
    let row = listed
        .iter()
        .find(|row| row[0] == id)
        .unwrap_or_else(|| panic!("{id} is not in {listed:?}"));
    assert_eq!(row[3], "VISIBLE");
    assert_eq!(row[5], "running");

    let described = rows(&harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await);
    assert_eq!(described[0][0], id);
    assert_eq!(described[0][5], "running");

    exec_on(&engine, &mut other, "COMMIT").await;
    // Still describable, no longer listed.
    let described = rows(&harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await);
    assert_eq!(described[0][5], "committed");
    assert!(
        !rows(&harness.exec("SHOW TRANSACTIONS").await)
            .iter()
            .any(|row| row[0] == id),
        "a committed transaction is not listed"
    );
}

#[tokio::test]
async fn another_session_can_abort_the_transaction() {
    // `SYSTEM$ABORT_TRANSACTION` answers with the id it aborted; the owning
    // session then ignores every statement until it closes the transaction.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut victim = harness.second_session();
    let id = begin_on(&engine, &mut victim, "victim").await;
    exec_on(&engine, &mut victim, "INSERT INTO t VALUES (1)").await;

    let aborted = harness
        .exec(&format!("SELECT SYSTEM$ABORT_TRANSACTION({id})"))
        .await;
    assert_eq!(
        rows(&aborted),
        vec![vec![format!("Aborted transaction id: {id}")]]
    );

    // The aborted transaction is reported as such, with the time it aborted.
    let described = rows(&harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await);
    assert_eq!(described[0][5], "aborted");
    assert_ne!(described[0][6], "");

    // Its next statement is ignored and the commit is refused; nothing it wrote
    // is published.
    let error = try_exec_on(&engine, &mut victim, "SELECT 1")
        .await
        .expect_err("an aborted transaction ignores statements");
    assert_eq!(error.code(), "000624");
    let error = try_exec_on(&engine, &mut victim, "COMMIT")
        .await
        .expect_err("an aborted transaction cannot commit");
    assert_eq!(error.code(), "000670");
    assert!(values(&mut harness).await.is_empty());

    // Aborting it again, or an id that never existed, reports that there was
    // nothing to abort rather than failing.
    for (statement, expected) in [
        (
            format!("SELECT SYSTEM$ABORT_TRANSACTION({id})"),
            format!("Could not abort txn: {id}"),
        ),
        (
            "SELECT SYSTEM$ABORT_TRANSACTION(123)".to_string(),
            "Could not abort txn: 123".to_string(),
        ),
    ] {
        let result = harness.exec(&statement).await;
        assert_eq!(rows(&result), vec![vec![expected]], "{statement}");
    }
}

#[tokio::test]
async fn a_session_that_ends_closes_its_transaction_in_the_registry() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut ending = harness.second_session();
    let id = begin_on(&engine, &mut ending, "ending").await;
    exec_on(&engine, &mut ending, "INSERT INTO t VALUES (1)").await;
    drop(ending);

    let described = rows(&harness.exec(&format!("DESCRIBE TRANSACTION {id}")).await);
    assert_eq!(described[0][5], "rolled back");
    assert!(
        !rows(&harness.exec("SHOW TRANSACTIONS").await)
            .iter()
            .any(|row| row[0] == id),
        "an ended transaction is not listed"
    );
}

// ---------------------------------------------------------------------------
// Two transactions on one table
// ---------------------------------------------------------------------------

#[tokio::test]
async fn insert_only_transactions_on_one_table_both_commit() {
    // An `INSERT` cannot conflict with another session's `INSERT`: each adds rows
    // and rewrites none, so neither transaction waits, and the second commit puts
    // its rows on top of the version the first published.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut first = harness.second_session();
    let mut second = harness.second_session();

    exec_on(&engine, &mut first, "BEGIN").await;
    exec_on(&engine, &mut first, "INSERT INTO t VALUES (1)").await;
    exec_on(&engine, &mut second, "BEGIN").await;
    tokio::time::timeout(
        Duration::from_secs(10),
        exec_on(&engine, &mut second, "INSERT INTO t VALUES (2)"),
    )
    .await
    .expect("an insert does not wait for another transaction's insert");

    exec_on(&engine, &mut first, "COMMIT").await;
    exec_on(&engine, &mut second, "COMMIT").await;

    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string()]
    );
    // The merged log is one delta-rs keeps writing to, and the row count a
    // metadata query reports is recomputed rather than read from the stale
    // sidecar of the version the copy was staged from.
    harness.exec("INSERT INTO t VALUES (4)").await;
    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string(), "4".to_string()]
    );
}

#[tokio::test]
async fn an_autocommit_insert_lands_under_a_transaction_that_only_appends() {
    // The transaction's rows are staged, so a statement outside it writes into
    // the table at any time; the commit puts the staged rows on top of the
    // version that statement left behind.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut staged = harness.second_session();

    exec_on(&engine, &mut staged, "BEGIN").await;
    exec_on(&engine, &mut staged, "INSERT INTO t VALUES (1)").await;
    tokio::time::timeout(
        Duration::from_secs(10),
        harness.exec("INSERT INTO t VALUES (2)"),
    )
    .await
    .expect("an autocommit insert does not wait for staged appends");
    exec_on(&engine, &mut staged, "INSERT INTO t VALUES (3)").await;
    exec_on(&engine, &mut staged, "COMMIT").await;

    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string(), "3".to_string()]
    );
}

#[tokio::test]
async fn two_transactions_rewriting_one_table_serialize() {
    // A statement that rewrites rows cannot be merged into a version another
    // session committed, so it claims the table: the second transaction waits at
    // its first such statement instead of staging from the same version and
    // losing its commit — Snowflake's write lock, and the reason the second
    // `COMMIT` here succeeds.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut first = harness.second_session();
    let mut second = harness.second_session();

    exec_on(&engine, &mut first, "BEGIN").await;
    exec_on(&engine, &mut first, "UPDATE t SET i = 1").await;
    exec_on(&engine, &mut second, "BEGIN").await;

    let mut blocked = Box::pin(exec_on(&engine, &mut second, "UPDATE t SET i = 2"));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut blocked)
            .await
            .is_err(),
        "the second transaction waits for the first"
    );

    exec_on(&engine, &mut first, "COMMIT").await;
    tokio::time::timeout(Duration::from_secs(10), blocked)
        .await
        .expect("the second transaction proceeds once the first ends");
    exec_on(&engine, &mut second, "COMMIT").await;

    assert_eq!(values(&mut harness).await, vec!["2".to_string()]);
}

#[tokio::test]
async fn a_transaction_that_rewrites_rows_keeps_a_later_insert_out() {
    // The table was staged by an `INSERT` alone, which claims nothing. The first
    // statement that rewrites rows claims it from then on, because a copy a
    // transaction rewrote cannot be merged into a newer version of the table.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut rewriting = harness.second_session();
    let mut inserting = harness.second_session();

    exec_on(&engine, &mut rewriting, "BEGIN").await;
    exec_on(&engine, &mut rewriting, "INSERT INTO t VALUES (1)").await;
    exec_on(&engine, &mut rewriting, "UPDATE t SET i = 10 WHERE i = 0").await;

    let mut blocked = Box::pin(exec_on(&engine, &mut inserting, "INSERT INTO t VALUES (2)"));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut blocked)
            .await
            .is_err(),
        "the insert waits once the transaction rewrites rows"
    );

    exec_on(&engine, &mut rewriting, "COMMIT").await;
    tokio::time::timeout(Duration::from_secs(10), blocked)
        .await
        .expect("the insert proceeds once the transaction ends");

    assert_eq!(
        values(&mut harness).await,
        vec!["1".to_string(), "2".to_string(), "10".to_string()]
    );
}

#[tokio::test]
async fn a_commit_into_a_replaced_table_is_refused() {
    // An insert-only transaction claims nothing, so a `CREATE OR REPLACE` of its
    // table does not wait for it. The commit must not publish rows into a table
    // it did not stage: the replacement has its own log and columns.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut staged = harness.second_session();

    exec_on(&engine, &mut staged, "BEGIN").await;
    exec_on(&engine, &mut staged, "INSERT INTO t VALUES (1)").await;
    harness.exec("CREATE OR REPLACE TABLE t (i INT)").await;

    let error = try_exec_on(&engine, &mut staged, "COMMIT")
        .await
        .expect_err("the table it staged is gone");
    assert!(
        error
            .to_string()
            .contains("is not the table this transaction staged"),
        "{error}"
    );
    assert!(
        values(&mut harness).await.is_empty(),
        "the replacement took none of the transaction's rows"
    );
}

#[tokio::test]
async fn a_statement_outside_a_transaction_waits_for_the_claim() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut holder = harness.second_session();
    let mut writer = harness.second_session();

    exec_on(&engine, &mut holder, "BEGIN").await;
    exec_on(&engine, &mut holder, "UPDATE t SET i = 1").await;

    let mut blocked = Box::pin(exec_on(&engine, &mut writer, "UPDATE t SET i = 2"));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut blocked)
            .await
            .is_err(),
        "an autocommit statement waits for the transaction's claim"
    );

    exec_on(&engine, &mut holder, "COMMIT").await;
    tokio::time::timeout(Duration::from_secs(10), blocked)
        .await
        .expect("the statement proceeds once the transaction ends");
    assert_eq!(values(&mut harness).await, vec!["2".to_string()]);
}

#[tokio::test]
async fn two_transactions_claiming_in_opposite_orders_do_not_hang() {
    // A holds `one` and wants `two`; B holds `two` and wants `one`. The second
    // request closes a cycle in the wait-for graph, so it fails instead of
    // waiting for ever; the other statement then proceeds once B rolls back.
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE one (i INT)").await;
    harness.exec("CREATE OR REPLACE TABLE two (i INT)").await;
    harness.exec("INSERT INTO one VALUES (0)").await;
    harness.exec("INSERT INTO two VALUES (0)").await;
    let engine = harness.engine();
    let mut first = harness.second_session();
    let mut second = harness.second_session();

    exec_on(&engine, &mut first, "BEGIN").await;
    exec_on(&engine, &mut first, "UPDATE one SET i = 1").await;
    exec_on(&engine, &mut second, "BEGIN").await;
    exec_on(&engine, &mut second, "UPDATE two SET i = 2").await;

    let mut first_wants_two = Box::pin(exec_on(&engine, &mut first, "UPDATE two SET i = 1"));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut first_wants_two)
            .await
            .is_err(),
        "the first transaction is waiting for `two`"
    );

    let error = try_exec_on(&engine, &mut second, "UPDATE one SET i = 2")
        .await
        .expect_err("the request would deadlock");
    assert!(error.to_string().contains("Deadlock"), "{error}");

    // The victim's statement failed, not its transaction: rolling it back frees
    // the table the other one is waiting for.
    exec_on(&engine, &mut second, "ROLLBACK").await;
    tokio::time::timeout(Duration::from_secs(10), first_wants_two)
        .await
        .expect("the waiting statement proceeds");
    exec_on(&engine, &mut first, "ROLLBACK").await;
}

#[tokio::test]
async fn lock_timeout_zero_refuses_to_wait() {
    // `LOCK_TIMEOUT = 0` is documented as "the statement must acquire the lock
    // immediately or abort".
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut holder = harness.second_session();
    let mut other = harness.second_session();

    exec_on(&engine, &mut holder, "BEGIN").await;
    exec_on(&engine, &mut holder, "UPDATE t SET i = 1").await;
    exec_on(&engine, &mut other, "ALTER SESSION SET LOCK_TIMEOUT = 0").await;

    let started = std::time::Instant::now();
    let error = try_exec_on(&engine, &mut other, "UPDATE t SET i = 2")
        .await
        .expect_err("it does not wait");
    assert!(error.to_string().contains("Lock timeout"), "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "it failed at once"
    );

    exec_on(&engine, &mut holder, "ROLLBACK").await;
}

/// How many staged copies of table data are still on disk.
fn staged_copies(harness: &Harness) -> usize {
    walk(harness.catalog().root())
        .iter()
        .filter(|path| {
            path.to_string_lossy().contains(".sfemu_txn")
                && path.to_string_lossy().ends_with(".parquet")
        })
        .count()
}

#[tokio::test]
async fn a_refused_commit_releases_the_claims_and_the_copies() {
    // A `COMMIT` that answers `000670` closes the transaction, so nothing is
    // left to roll back: the claim it held and the copies it staged have to go
    // with it, or the table stays unwritable for the rest of the session — for
    // this session too, whose later statements claim it under a new owner.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut victim = harness.second_session();
    let mut other = harness.second_session();

    let id = begin_on(&engine, &mut victim, "victim").await;
    exec_on(&engine, &mut victim, "UPDATE t SET i = 1").await;
    harness
        .exec(&format!("SELECT SYSTEM$ABORT_TRANSACTION({id})"))
        .await;
    let error = try_exec_on(&engine, &mut victim, "COMMIT")
        .await
        .expect_err("an aborted transaction cannot commit");
    assert_eq!(error.code(), "000670");

    tokio::time::timeout(
        Duration::from_secs(10),
        exec_on(&engine, &mut victim, "INSERT INTO t VALUES (2)"),
    )
    .await
    .expect("the session that had the transaction can write again");
    tokio::time::timeout(
        Duration::from_secs(10),
        exec_on(&engine, &mut other, "UPDATE t SET i = 3 WHERE i = 2"),
    )
    .await
    .expect("another session can write");

    assert_eq!(
        values(&mut harness).await,
        vec!["0".to_string(), "3".to_string()],
        "the aborted transaction's update is gone"
    );
    assert_eq!(staged_copies(&harness), 0, "no staged copy was left behind");
}

#[tokio::test]
async fn an_abandoned_wait_does_not_poison_the_lock_graph() {
    // A statement that is abandoned while it waits must take its place in the
    // wait-for graph with it: a stale edge makes the next, unrelated request look
    // like a deadlock. Both timeouts are one-sided — a correct implementation
    // never completes the second statement while the first holds its table — so
    // they cannot fail on a slow machine.
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE one (i INT)").await;
    harness.exec("CREATE OR REPLACE TABLE two (i INT)").await;
    harness.exec("INSERT INTO one VALUES (0)").await;
    harness.exec("INSERT INTO two VALUES (0)").await;
    let engine = harness.engine();
    let mut first = harness.second_session();
    let mut second = harness.second_session();

    exec_on(&engine, &mut first, "BEGIN").await;
    exec_on(&engine, &mut first, "UPDATE one SET i = 1").await;
    exec_on(&engine, &mut second, "BEGIN").await;
    exec_on(&engine, &mut second, "UPDATE two SET i = 2").await;

    let mut abandoned = Box::pin(exec_on(&engine, &mut first, "UPDATE two SET i = 1"));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut abandoned)
            .await
            .is_err(),
        "the statement waits for `two`"
    );
    drop(abandoned);

    let outcome = tokio::time::timeout(
        Duration::from_millis(300),
        try_exec_on(&engine, &mut second, "UPDATE one SET i = 2"),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the second statement still waits for `one`, rather than reporting a deadlock: {:?}",
        outcome.map(|result| result.map(|_| ()).map_err(|error| error.to_string()))
    );

    exec_on(&engine, &mut first, "ROLLBACK").await;
    exec_on(&engine, &mut second, "ROLLBACK").await;
}

#[tokio::test]
async fn a_temporary_table_does_not_block_the_permanent_one() {
    // A temporary table belongs to one session, so its claim must not meet a
    // permanent table of the same name, in this session or any other.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut temporary = harness.second_session();
    let mut other = harness.second_session();

    exec_on(&engine, &mut temporary, "CREATE TEMPORARY TABLE t (i INT)").await;
    exec_on(&engine, &mut temporary, "INSERT INTO t VALUES (0)").await;
    exec_on(&engine, &mut temporary, "BEGIN").await;
    exec_on(&engine, &mut temporary, "UPDATE t SET i = 1").await;

    tokio::time::timeout(
        Duration::from_secs(10),
        exec_on(&engine, &mut other, "UPDATE t SET i = 2"),
    )
    .await
    .expect("the permanent table is a different object");
    exec_on(&engine, &mut temporary, "ROLLBACK").await;

    assert_eq!(values(&mut harness).await, vec!["2".to_string()]);
}

#[tokio::test]
async fn a_temporary_table_can_be_written_in_a_transaction() {
    let harness = Harness::new().await;
    let engine = harness.engine();
    let mut session = harness.second_session();
    exec_on(&engine, &mut session, "CREATE TEMPORARY TABLE tt (i INT)").await;
    exec_on(&engine, &mut session, "INSERT INTO tt VALUES (1)").await;

    exec_on(&engine, &mut session, "BEGIN").await;
    exec_on(&engine, &mut session, "INSERT INTO tt VALUES (2)").await;
    exec_on(&engine, &mut session, "ROLLBACK").await;
    assert_eq!(
        rows(&exec_on(&engine, &mut session, "SELECT i FROM tt ORDER BY i").await),
        vec![vec!["1".to_string()]]
    );

    exec_on(&engine, &mut session, "BEGIN").await;
    exec_on(&engine, &mut session, "INSERT INTO tt VALUES (3)").await;
    exec_on(&engine, &mut session, "COMMIT").await;
    assert_eq!(
        rows(&exec_on(&engine, &mut session, "SELECT i FROM tt ORDER BY i").await),
        vec![vec!["1".to_string()], vec!["3".to_string()]]
    );
}

#[tokio::test]
async fn a_lock_timeout_that_cannot_be_represented_does_not_panic() {
    // `LOCK_TIMEOUT` is documented as "0 to any integer (no limit)"; a value
    // whose deadline does not fit an instant means "no deadline".
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    let engine = harness.engine();
    let mut holder = harness.second_session();
    let mut other = harness.second_session();

    exec_on(&engine, &mut holder, "BEGIN").await;
    exec_on(&engine, &mut holder, "UPDATE t SET i = 1").await;
    exec_on(
        &engine,
        &mut other,
        "ALTER SESSION SET LOCK_TIMEOUT = 18446744073709551615",
    )
    .await;

    let waited = tokio::time::timeout(
        Duration::from_millis(300),
        try_exec_on(&engine, &mut other, "UPDATE t SET i = 2"),
    )
    .await;
    assert!(waited.is_err(), "it waits instead of panicking");

    exec_on(&engine, &mut holder, "ROLLBACK").await;
}

#[tokio::test]
async fn an_interrupted_commit_is_recovered_on_start() {
    // `publish` parks the table as `<table>.sfemu-old-…` and then moves the staged
    // copy into place. A crash between the two leaves the table missing; the next
    // start has to put it back, and remove a parked copy whose table is present.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (1)").await;

    let root = harness.catalog().root().to_path_buf();
    let schema = root.join("emulator_db").join("public");
    let parked = schema.join("t.sfemu-old-0123456789abcdef0123456789abcdef");
    std::fs::rename(schema.join("t"), &parked).unwrap();

    harness.exec("CREATE TABLE other (i INT)").await;
    let stale = schema.join("other.sfemu-old-fedcba9876543210fedcba9876543210");
    std::fs::create_dir_all(&stale).unwrap();
    std::fs::write(stale.join("marker"), b"x").unwrap();

    let mut restarted = harness.restart().await;
    assert_eq!(
        values(&mut restarted).await,
        vec!["1".to_string()],
        "the parked table is back"
    );
    assert!(!parked.exists(), "the parked directory was moved back");
    assert!(!stale.exists(), "a stale copy was removed");
}

#[tokio::test]
async fn show_locks_reports_the_holder_and_the_waiter() {
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut holder = harness.second_session();
    let mut waiter = harness.second_session();

    let empty = harness.exec("SHOW LOCKS").await;
    assert_eq!(
        column_names(&empty),
        vec![
            "resource",
            "type",
            "transaction",
            "transaction_started_on",
            "status",
            "acquired_on",
            "query_id"
        ]
    );
    assert!(empty.batches.is_empty(), "nothing is locked");

    exec_on(&engine, &mut holder, "BEGIN").await;
    exec_on(&engine, &mut holder, "UPDATE t SET i = 1").await;
    exec_on(&engine, &mut waiter, "BEGIN").await;
    // Leaves the statement suspended in `hold`, so the wait is registered.
    let mut blocked = Box::pin(exec_on(&engine, &mut waiter, "UPDATE t SET i = 2"));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut blocked)
            .await
            .is_err(),
        "the second statement waits"
    );

    let locks = rows(&harness.exec("SHOW LOCKS").await);
    let statuses: Vec<(String, String)> = locks
        .iter()
        .map(|row| (row[0].clone(), row[4].clone()))
        .collect();
    assert_eq!(
        statuses,
        vec![
            ("EMULATOR_DB.PUBLIC.T".to_string(), "HOLDING".to_string()),
            ("EMULATOR_DB.PUBLIC.T".to_string(), "WAITING".to_string()),
        ],
        "one holder and one waiter on the same table"
    );
    assert!(locks.iter().all(|row| row[1] == "PARTITIONS"));
    // The waiter has not acquired anything yet.
    assert_eq!(locks[1][5], "");

    drop(blocked);
    exec_on(&engine, &mut holder, "ROLLBACK").await;
    exec_on(&engine, &mut waiter, "ROLLBACK").await;
    assert!(harness.exec("SHOW LOCKS").await.batches.is_empty());
}

#[tokio::test]
async fn a_ddl_statement_waits_for_a_transaction() {
    // A schema rewrite takes the table's claim, so it waits for a transaction
    // that has the table staged instead of making that transaction's commit fail.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("INSERT INTO t VALUES (0)").await;
    let engine = harness.engine();
    let mut holder = harness.second_session();
    let mut altering = harness.second_session();

    exec_on(&engine, &mut holder, "BEGIN").await;
    exec_on(&engine, &mut holder, "UPDATE t SET i = 1").await;

    let mut blocked = Box::pin(exec_on(
        &engine,
        &mut altering,
        "ALTER TABLE t ADD COLUMN j INT",
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut blocked)
            .await
            .is_err(),
        "the DDL waits for the transaction"
    );

    exec_on(&engine, &mut holder, "COMMIT").await;
    tokio::time::timeout(Duration::from_secs(10), blocked)
        .await
        .expect("the DDL proceeds once the transaction ends");

    harness.exec("INSERT INTO t (i, j) VALUES (2, 3)").await;
    assert_eq!(
        rows(&harness.exec("SELECT i, j FROM t ORDER BY i").await),
        vec![
            vec!["1".to_string(), "".to_string()],
            vec!["2".to_string(), "3".to_string()]
        ]
    );
}

#[tokio::test]
async fn a_no_op_ddl_commits_the_open_transaction() {
    // Measured: a `DROP … IF EXISTS` of a missing table and an
    // `ADD COLUMN IF NOT EXISTS` of an existing column both commit, even though
    // they change nothing. Only `CREATE … IF NOT EXISTS` does not.
    let mut harness = Harness::new().await;
    for statement in [
        "DROP TABLE IF EXISTS missing_table",
        "ALTER TABLE t ADD COLUMN IF NOT EXISTS i INT",
    ] {
        table(&mut harness).await;
        harness.exec("BEGIN").await;
        harness.exec("INSERT INTO t VALUES (1)").await;
        harness.exec(statement).await;
        harness.exec("ROLLBACK").await;
        assert_eq!(
            values(&mut harness).await,
            vec!["1".to_string()],
            "{statement} committed the transaction"
        );
    }
}

#[tokio::test]
async fn set_autocommit_commits_like_alter_session_does() {
    // `SET AUTOCOMMIT` reaches the same parameter here, so it must not become the
    // one spelling that keeps uncommitted work.
    let mut harness = Harness::new().await;
    table(&mut harness).await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    harness.exec("SET AUTOCOMMIT = FALSE").await;
    assert_eq!(current_transaction(&mut harness).await, None);
    assert_eq!(values(&mut harness).await, vec!["1".to_string()]);
    harness.exec("ALTER SESSION SET AUTOCOMMIT = TRUE").await;
}

#[tokio::test]
async fn show_parameters_reports_the_transaction_parameters() {
    let mut harness = Harness::new().await;

    let all = harness.exec("SHOW PARAMETERS").await;
    assert_eq!(
        column_names(&all),
        vec!["key", "value", "default", "level", "description", "type"]
    );
    let keys: Vec<String> = rows(&all).into_iter().map(|row| row[0].clone()).collect();
    for key in [
        "AUTOCOMMIT",
        "LOCK_TIMEOUT",
        "TRANSACTION_ABORT_ON_ERROR",
        "TIMEZONE",
    ] {
        assert!(keys.contains(&key.to_string()), "{key} is missing");
    }

    // The documented defaults, and no level while nothing is overridden.
    let autocommit = rows(&harness.exec("SHOW PARAMETERS LIKE 'AUTOCOMMIT'").await);
    assert_eq!(autocommit.len(), 1);
    assert_eq!(autocommit[0][1], "true", "value");
    assert_eq!(autocommit[0][2], "true", "default");
    assert_eq!(autocommit[0][3], "", "level");
    assert_eq!(autocommit[0][5], "BOOLEAN", "type");

    // A session value that differs from the default is reported as such.
    harness.exec("ALTER SESSION SET AUTOCOMMIT = FALSE").await;
    harness.exec("ALTER SESSION SET LOCK_TIMEOUT = 60").await;
    let autocommit = rows(&harness.exec("SHOW PARAMETERS LIKE 'AUTOCOMMIT'").await);
    assert_eq!(autocommit[0][1], "false");
    assert_eq!(autocommit[0][3], "SESSION");
    let lock = rows(&harness.exec("SHOW PARAMETERS LIKE 'LOCK_TIMEOUT'").await);
    assert_eq!(lock[0][1], "60");
    assert_eq!(lock[0][2], "43200");
    assert_eq!(lock[0][5], "NUMBER");

    // Wildcards, and a pattern that matches nothing.
    let matching = rows(&harness.exec("SHOW PARAMETERS LIKE '%TRANSACTION%'").await);
    assert!(
        matching
            .iter()
            .any(|row| row[0] == "TRANSACTION_ABORT_ON_ERROR")
    );
    assert!(
        harness
            .exec("SHOW PARAMETERS LIKE 'NO_SUCH_%'")
            .await
            .batches
            .is_empty()
    );
}
