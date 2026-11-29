//! Exact object-name resolution.
//!
//! A reference carries the stored spelling of the object it names: an unquoted
//! identifier is upper-cased, a quoted one is exact, and a statement that spells
//! an existing object another way is refused instead of silently resolved
//! (`sql-reference/identifiers-syntax`). The messages and codes below were
//! measured on a live account — `SELECT * FROM "USER$solemnpriest".INFORMATION_SCHEMA."Tables"`
//! answers `002003 (42S02) Object '"USER$solemnpriest".INFORMATION_SCHEMA."Tables"'
//! does not exist or not authorized.` and a wrong database spelling answers
//! `002003 (02000) Database '"Snowflake"' does not exist or not authorized.`

use crate::common::{Harness, column_names, rows, try_exec_on};
use snowflake_emulator::error::EmulatorError;

/// The error a statement is expected to produce, with its Snowflake code and
/// sqlstate.
async fn refusal(harness: &mut Harness, sql: &str) -> (String, &'static str, &'static str) {
    let error = harness.try_exec(sql).await.expect_err(sql);
    (error.to_string(), error.code(), error.sql_state())
}

#[tokio::test]
async fn a_quoted_table_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"MiXeD\" VALUES (1)").await;

    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );

    // The unquoted spellings fold to upper case, which is a different name.
    for sql in ["SELECT * FROM MIXED", "SELECT * FROM mixed"] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        let written = if sql.contains("MIXED") {
            "MIXED"
        } else {
            "mixed"
        };
        assert_eq!(
            message,
            format!("Object '{written}' does not exist or not authorized."),
            "{sql}"
        );
        assert_eq!((code, state), ("002003", "42S02"), "{sql}");
    }
}

/// An unquoted name is stored upper-cased, so the quoted lower-case spelling is
/// a different name — the case that makes the rule symmetric.
#[tokio::test]
async fn an_unquoted_table_name_is_stored_upper_cased() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE plain_tbl (i INTEGER)").await;

    for sql in ["SELECT * FROM plain_tbl", "SELECT * FROM PLAIN_TBL"] {
        assert_eq!(
            column_names(&harness.exec(sql).await),
            vec!["I".to_string()],
            "{sql}"
        );
    }
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM \"plain_tbl\"").await.0,
        "Object '\"plain_tbl\"' does not exist or not authorized."
    );
}

#[tokio::test]
async fn a_quoted_view_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE VIEW \"MiXeDView\" AS SELECT 1 AS i")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeDView\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM mixedview").await.0,
        "Object 'mixedview' does not exist or not authorized."
    );
    // A view is dropped by its stored name like a table is.
    assert_eq!(
        refusal(&mut harness, "DROP VIEW MIXEDVIEW").await.0,
        "Object 'MIXEDVIEW' does not exist or not authorized."
    );
}

/// Every statement that names a table resolves it the same way.
#[tokio::test]
async fn every_statement_shape_refuses_a_wrong_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("CREATE TABLE other (i INTEGER)").await;
    let statements = [
        "SELECT * FROM MIXED",
        "INSERT INTO MIXED VALUES (1)",
        "UPDATE MIXED SET i = 1",
        "DELETE FROM MIXED",
        "MERGE INTO MIXED USING other ON MIXED.i = other.i \
         WHEN MATCHED THEN DELETE",
        "TRUNCATE TABLE MIXED",
        "ALTER TABLE MIXED ADD COLUMN j INTEGER",
        "DROP TABLE MIXED",
        "CREATE VIEW v AS SELECT * FROM MIXED",
        // A derived table and a join reach the same lookup.
        "SELECT * FROM (SELECT * FROM MIXED)",
        "SELECT * FROM other JOIN MIXED ON other.i = MIXED.i",
        "WITH t AS (SELECT 1 AS i) SELECT * FROM t JOIN MIXED ON t.i = MIXED.i",
    ];
    for sql in statements {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert!(
            message.starts_with("Object 'MIXED' does not exist"),
            "{sql}: {message}"
        );
        assert_eq!((code, state), ("002003", "42S02"), "{sql}");
    }
    // Nothing was dropped, updated or truncated by a refused statement.
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        Vec::<Vec<String>>::new()
    );
}

/// A `WITH` name is not an object reference, even when a table of that name
/// exists under another spelling.
#[tokio::test]
async fn a_cte_name_is_not_an_object_reference() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"Cte\" (i INTEGER)").await;
    assert_eq!(
        rows(
            &harness
                .exec("WITH \"Cte\" AS (SELECT 1 AS i) SELECT * FROM \"Cte\"")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        column_names(
            &harness
                .exec("WITH cte AS (SELECT 2 AS i) SELECT * FROM cte")
                .await
        ),
        vec!["I".to_string()]
    );
}

#[tokio::test]
async fn a_quoted_schema_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA \"MiXeDSchema\"").await;
    harness
        .exec("CREATE TABLE \"MiXeDSchema\".t (i INTEGER)")
        .await;

    let (message, code, state) = refusal(&mut harness, "SELECT * FROM MIXEDSCHEMA.t").await;
    assert_eq!(
        message, "Schema 'MIXEDSCHEMA' does not exist or not authorized.",
        "the namespace kind is named, not the object"
    );
    assert_eq!((code, state), ("002003", "02000"));

    // `USE` reports the payload-free `002043` live gives for a name that does
    // not resolve, whether the object is there under another spelling or not.
    let (message, code, state) = refusal(&mut harness, "USE SCHEMA MIXEDSCHEMA").await;
    assert_eq!(
        message,
        "Object does not exist, or operation cannot be performed."
    );
    assert_eq!((code, state), ("002043", "02000"));
    harness.exec("USE SCHEMA \"MiXeDSchema\"").await;
}

#[tokio::test]
async fn a_quoted_database_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE \"MiXeDDb\"").await;
    harness
        .exec("CREATE TABLE \"MiXeDDb\".public.t (i INTEGER)")
        .await;

    let (message, code, state) = refusal(&mut harness, "SELECT * FROM MIXEDDB.public.t").await;
    assert_eq!(
        message,
        "Database 'MIXEDDB' does not exist or not authorized."
    );
    assert_eq!((code, state), ("002003", "02000"));
    assert_eq!(
        refusal(&mut harness, "USE DATABASE \"MiXedDb\"").await.0,
        "Object does not exist, or operation cannot be performed."
    );
    // The stored spelling still resolves.
    harness.exec("USE DATABASE \"MiXeDDb\"").await;
    harness.exec("USE SCHEMA \"MiXeDDb\".public").await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM t").await),
        vec!["I".to_string()]
    );
}

/// The traversal guard runs before the spelling rule: a name that is not a legal
/// path component is rejected as such, not reported as a missing database.
#[tokio::test]
async fn a_traversal_name_is_still_an_invalid_identifier() {
    let mut harness = Harness::new().await;
    let error = harness.try_exec("DROP DATABASE \"../../victim\"").await;
    assert!(
        matches!(error, Err(EmulatorError::InvalidIdentifier(_))),
        "{error:?}"
    );
}

/// The rule applies to every session of one catalog, and to a table the second
/// session reaches by its stored name only.
#[tokio::test]
async fn a_second_session_resolves_the_stored_spelling() {
    let harness = Harness::new().await;
    let engine = harness.engine();
    let mut session = harness.second_session();
    let stored = "CREATE TABLE \"MiXeD\" (i INTEGER)";
    let wrong = "SELECT * FROM mixed";
    crate::common::exec_on(&engine, &mut session, "USE SCHEMA emulator_db.public").await;
    crate::common::exec_on(&engine, &mut session, stored).await;
    let error = try_exec_on(&engine, &mut session, wrong).await;
    assert!(
        matches!(&error, Err(EmulatorError::ObjectNotFound(name)) if name == "mixed"),
        "{error:?}"
    );
}
