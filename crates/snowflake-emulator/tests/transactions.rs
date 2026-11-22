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

mod common;

use common::{Harness, column_names, exec_on, rows};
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
    // Snowflake ids are epoch milliseconds scaled by 10^6, so 19 digits with a
    // date-shaped prefix.
    assert_eq!(current.len(), 19, "{current}");
    assert!(current.ends_with("000000"), "{current}");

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
