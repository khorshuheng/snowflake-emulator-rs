//! `CREATE`/`DROP`/`SHOW`/`DESCRIBE FUNCTION` for SQL handlers
//! (<https://docs.snowflake.com/en/sql-reference/sql/create-function>).
//!
//! This file starts at the DDL and metadata surface: a definition is parsed,
//! stored, listed, described and dropped. Calling a function is the next step
//! (`docs/user-defined-functions.md` §6 P4), so no case here executes one.
//!
//! Rejections are asserted on the message, because the point of the scanner is
//! that a Java handler or an external function says what is missing instead of
//! failing as `expected an object type after CREATE`.

mod common;

use common::{Harness, column_names, rows};
use snowflake_emulator::error::EmulatorError;

/// Run `sql` and return the error message, failing when it succeeds.
async fn error(harness: &mut Harness, sql: &str) -> String {
    match harness.try_exec(sql).await {
        Ok(result) => panic!("expected an error, got {result:?} for: {sql}"),
        Err(error) => error.to_string(),
    }
}

/// The `property`/`value` pairs of `DESCRIBE FUNCTION`.
async fn describe(harness: &mut Harness, sql: &str) -> Vec<(String, String)> {
    let result = harness.exec(sql).await;
    assert_eq!(column_names(&result), vec!["PROPERTY", "VALUE"], "{sql}");
    rows(&result)
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone()))
        .collect()
}

#[tokio::test]
async fn creates_describes_and_drops_a_scalar_function() {
    let mut harness = Harness::new().await;
    let created = harness
        .exec("CREATE FUNCTION addone(x NUMBER) RETURNS NUMBER AS 'x + 1'")
        .await;
    assert_eq!(
        rows(&created),
        vec![vec!["Function ADDONE successfully created."]]
    );

    // The page's own `DESC FUNCTION multiply(number, number)` example relies on
    // `NUMBER` and `NUMBER(38,0)` being the same signature.
    let properties = describe(&mut harness, "DESCRIBE FUNCTION addone(NUMBER)").await;
    assert_eq!(
        properties,
        vec![
            ("signature".to_string(), "(x NUMBER(38,0))".to_string()),
            ("returns".to_string(), "NUMBER(38,0)".to_string()),
            ("language".to_string(), "SQL".to_string()),
            ("body".to_string(), "x + 1".to_string()),
        ]
    );

    let dropped = harness.exec("DROP FUNCTION addone(NUMBER)").await;
    assert_eq!(
        dropped.message, "Statement executed successfully.",
        "DROP FUNCTION reports a bare success"
    );
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
    assert!(
        error(&mut harness, "DESCRIBE FUNCTION addone(NUMBER)")
            .await
            .contains("does not exist or not authorized")
    );
}

#[tokio::test]
async fn a_replaced_function_reports_its_new_body() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS 'x'")
        .await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS 'x'",
    )
    .await;
    assert!(
        message.contains("already exists"),
        "a duplicate signature is refused: {message}"
    );

    harness
        .exec("CREATE OR REPLACE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS 'upper(x)'")
        .await;
    let properties = describe(&mut harness, "DESCRIBE FUNCTION f(VARCHAR)").await;
    assert_eq!(properties[3].1, "upper(x)");
}

#[tokio::test]
async fn if_not_exists_keeps_the_existing_definition() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION f() RETURNS NUMBER AS '1'")
        .await;
    let message = harness
        .exec("CREATE FUNCTION IF NOT EXISTS f() RETURNS NUMBER AS '2'")
        .await;
    assert_eq!(
        rows(&message),
        vec![vec!["Function F() already exists, statement succeeded."]]
    );
    let properties = describe(&mut harness, "DESCRIBE FUNCTION f()").await;
    assert_eq!(properties[3].1, "1");
}

#[tokio::test]
async fn overloads_are_identified_by_argument_types() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION f(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    harness
        .exec("CREATE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS 'x'")
        .await;
    harness
        .exec("CREATE FUNCTION f(x NUMBER, y NUMBER) RETURNS NUMBER AS '2'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed.len(), 3, "{listed:?}");

    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION f(VARCHAR)").await[3].1,
        "x"
    );
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION f(NUMBER, NUMBER)").await[3].1,
        "2"
    );

    harness.exec("DROP FUNCTION f(NUMBER)").await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION f(NUMBER, NUMBER)").await[3].1,
        "2"
    );
}

#[tokio::test]
async fn a_function_survives_a_restart() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION kept(x NUMBER) RETURNS NUMBER AS 'x * 2'")
        .await;
    let mut harness = harness.restart().await;
    let properties = describe(&mut harness, "DESCRIBE FUNCTION kept(NUMBER)").await;
    assert_eq!(properties[3].1, "x * 2");
}

#[tokio::test]
async fn show_lists_the_documented_columns_and_filters_by_like() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE SECURE FUNCTION alpha() RETURNS NUMBER COMMENT = 'first' AS '1'")
        .await;
    harness
        .exec("CREATE FUNCTION beta(x NUMBER) RETURNS TABLE (a NUMBER) AS 'SELECT x'")
        .await;

    let result = harness.exec("SHOW USER FUNCTIONS").await;
    assert_eq!(
        column_names(&result),
        vec![
            "CREATED_ON",
            "NAME",
            "SCHEMA_NAME",
            "IS_BUILTIN",
            "IS_AGGREGATE",
            "IS_ANSI",
            "MIN_NUM_ARGUMENTS",
            "MAX_NUM_ARGUMENTS",
            "ARGUMENTS",
            "DESCRIPTION",
            "CATALOG_NAME",
            "IS_TABLE_FUNCTION",
            "VALID_FOR_CLUSTERING",
            "IS_SECURE",
            "SECRETS",
            "EXTERNAL_ACCESS_INTEGRATIONS",
            "IS_EXTERNAL_FUNCTION",
            "LANGUAGE",
            "IS_MEMOIZABLE",
            "IS_DATA_METRIC",
        ]
    );
    let listed = rows(&result);
    assert_eq!(listed.len(), 2, "{listed:?}");

    // `ALPHA`: secure, no arguments, scalar.
    assert_eq!(listed[0][1], "ALPHA");
    assert_eq!(listed[0][6], "0", "min_num_arguments");
    assert_eq!(listed[0][8], "()", "arguments");
    assert_eq!(listed[0][9], "first", "description");
    assert_eq!(listed[0][13], "Y", "is_secure");
    assert_eq!(listed[0][17], "SQL", "language");
    // `BETA`: a UDTF.
    assert_eq!(listed[1][1], "BETA");
    assert_eq!(listed[1][11], "Y", "is_table_function");

    // `SHOW FUNCTIONS` answers from the same list (built-ins are not modelled).
    assert_eq!(rows(&harness.exec("SHOW FUNCTIONS").await).len(), 2);

    let filtered = rows(&harness.exec("SHOW USER FUNCTIONS LIKE 'alp%'").await);
    assert_eq!(filtered.len(), 1, "{filtered:?}");
    assert_eq!(filtered[0][1], "ALPHA");
}

#[tokio::test]
async fn drop_if_exists_is_quiet_and_drop_without_it_is_not() {
    let mut harness = Harness::new().await;
    harness
        .exec("DROP FUNCTION IF EXISTS missing(NUMBER)")
        .await;
    let message = error(&mut harness, "DROP FUNCTION missing(NUMBER)").await;
    assert!(
        message.contains("'MISSING(NUMBER(38,0))' does not exist or not authorized"),
        "{message}"
    );
}

#[tokio::test]
async fn a_dollar_quoted_body_keeps_its_text() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE FUNCTION quoted(x VARCHAR) RETURNS VARCHAR AS $$\n\
             CASE WHEN x = 'a' THEN 'AS' ELSE x END\n$$",
        )
        .await;
    let properties = describe(&mut harness, "DESCRIBE FUNCTION quoted(VARCHAR)").await;
    assert_eq!(
        properties[3].1, "\nCASE WHEN x = 'a' THEN 'AS' ELSE x END\n",
        "the body is stored verbatim, without its `$$` delimiters"
    );
}

#[tokio::test]
async fn the_variants_outside_the_sql_handler_are_rejected_by_name() {
    let mut harness = Harness::new().await;
    for (sql, expected) in [
        (
            "CREATE FUNCTION j(x NUMBER) RETURNS NUMBER LANGUAGE JAVA HANDLER = 'F.f' AS 'x'",
            "Java UDFs are not supported",
        ),
        (
            "CREATE FUNCTION s(x NUMBER) RETURNS NUMBER LANGUAGE SCALA AS 'x'",
            "Scala UDFs are not supported",
        ),
        (
            "CREATE FUNCTION p(x NUMBER) RETURNS NUMBER LANGUAGE PYTHON AS 'x'",
            "Python UDFs are not supported",
        ),
        (
            "CREATE FUNCTION a(x NUMBER) RETURNS NUMBER LANGUAGE JAVASCRIPT AS 'x'",
            "JavaScript UDFs are not supported",
        ),
        (
            "CREATE AGGREGATE FUNCTION agg(x NUMBER) RETURNS NUMBER AS 'x'",
            "aggregate functions are not supported",
        ),
        (
            "CREATE EXTERNAL FUNCTION ext(x NUMBER) RETURNS NUMBER AS 'https://example.com'",
            "external functions are not supported",
        ),
        (
            "CREATE TEMP FUNCTION tmp() RETURNS NUMBER AS '1'",
            "temporary functions are not supported",
        ),
        (
            "CREATE FUNCTION strict() RETURNS NUMBER STRICT AS '1'",
            "not supported for a SQL UDF",
        ),
        (
            "CREATE FUNCTION memo() RETURNS NUMBER MEMOIZABLE AS '1'",
            "MEMOIZABLE is not supported",
        ),
    ] {
        let message = error(&mut harness, sql).await;
        assert!(
            message.contains(expected),
            "{sql}\n  expected '{expected}' in '{message}'"
        );
    }
    // A rejected statement leaves nothing behind.
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
}

#[tokio::test]
async fn malformed_definitions_are_sql_errors() {
    let mut harness = Harness::new().await;
    let cases = [
        "CREATE FUNCTION () RETURNS NUMBER AS '1'",
        "CREATE FUNCTION f(x) RETURNS NUMBER AS 'x'",
        "CREATE FUNCTION f() RETURNS NUMBER AS 1 + 1",
        "CREATE FUNCTION f() RETURNS NUMBER AS '1'; SELECT 1",
        "CREATE FUNCTION f() RETURNS AS '1'",
        "CREATE FUNCTION f() RETURNS TABLE () AS 'SELECT 1'",
        "CREATE FUNCTION f() RETURNS NUMBER CALLED AS '1'",
    ];
    for sql in cases {
        let message = error(&mut harness, sql).await;
        assert!(
            !message.contains("not supported"),
            "{sql} should be a syntax error, not an unsupported feature: {message}"
        );
    }
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
}

#[tokio::test]
async fn an_unknown_data_type_is_reported_as_an_unsupported_type() {
    let mut harness = Harness::new().await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION f(x BANANA) RETURNS NUMBER AS 'x'",
    )
    .await;
    assert!(
        message.contains("BANANA is not supported"),
        "the same rejection CREATE TABLE reports: {message}"
    );
}

#[tokio::test]
async fn a_function_needs_its_schema_to_exist() {
    let mut harness = Harness::new().await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION no_such_schema.f() RETURNS NUMBER AS '1'",
    )
    .await;
    assert!(
        message.contains("does not exist or not authorized"),
        "{message}"
    );
}

#[tokio::test]
async fn a_function_is_reachable_through_its_qualified_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION emulator_db.public.qualified() RETURNS NUMBER AS '7'")
        .await;
    let properties = describe(
        &mut harness,
        "DESCRIBE FUNCTION emulator_db.public.qualified()",
    )
    .await;
    assert_eq!(properties[3].1, "7");
    // And it is listed in its own schema, not the caller's alone.
    let listed = rows(
        &harness
            .exec("SHOW USER FUNCTIONS IN SCHEMA emulator_db.public")
            .await,
    );
    assert_eq!(listed.len(), 1);
}

#[tokio::test]
async fn the_error_for_a_missing_function_names_the_signature() {
    let mut harness = Harness::new().await;
    let message = error(&mut harness, "DESCRIBE FUNCTION nope(VARCHAR, NUMBER)").await;
    assert!(
        message.contains("NOPE(VARCHAR(16777216), NUMBER(38,0))"),
        "the signature is reported with canonical types: {message}"
    );
    assert!(matches!(
        harness.try_exec("DESCRIBE FUNCTION nope()").await,
        Err(EmulatorError::ObjectNotFound(_))
    ));
}
