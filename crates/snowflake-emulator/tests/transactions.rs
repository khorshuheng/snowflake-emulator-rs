//! The transaction surface: what `BEGIN`/`COMMIT`/`ROLLBACK`, the transaction
//! context functions, and the `AUTOCOMMIT` parameter look like on the wire.
//!
//! No statement here asserts that a transaction *does* anything: this emulator
//! records transactions but does not yet defer or roll back writes, and a test
//! that claimed otherwise would be asserting the bug. What is checked is the
//! surface a client reads — the `status` row, the `SHOW` schema, the two context
//! functions, and the parameter value reported back at login — each of which a
//! live account answers and this one used to answer with a parser error or a
//! hard-coded `TRUE`.
//!
//! The rules themselves are in `docs/transactions.md`.

mod common;

use common::{Harness, column_names, rows};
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
    // A double-quoted identifier keeps its case; a string literal is not an
    // identifier, and Snowflake reports it where the parser expected the name.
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
async fn show_transactions_reports_its_columns_with_no_rows() {
    let mut harness = Harness::new().await;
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
}

#[tokio::test]
async fn both_transaction_context_functions_are_text_and_null() {
    let mut harness = Harness::new().await;
    let result = harness
        .exec("SELECT CURRENT_TRANSACTION(), LAST_TRANSACTION()")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["CURRENT_TRANSACTION()", "LAST_TRANSACTION()"]
    );
    for (index, column) in result.columns.iter().enumerate() {
        assert_eq!(column.wire_type, "text", "column {index} is TEXT");
    }
    // No transaction is tracked, so both report NULL — which is also what a
    // live session outside a transaction reports.
    let batch = &result.batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert!(batch.column(0).is_null(0));
    assert!(batch.column(1).is_null(0));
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
