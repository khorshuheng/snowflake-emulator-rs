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
            ("signature".to_string(), "(X NUMBER)".to_string()),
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
            "IS_AI_FUNCTION",
        ]
    );
    let listed = rows(&result);
    assert_eq!(listed.len(), 2, "{listed:?}");

    // `ALPHA`: secure, no arguments, scalar.
    assert_eq!(listed[0][1], "ALPHA");
    assert_eq!(listed[0][6], "0", "min_num_arguments");
    assert_eq!(listed[0][8], "ALPHA() RETURN NUMBER", "arguments");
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

#[tokio::test]
async fn a_dropped_schema_takes_its_functions_with_it() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA doomed").await;
    harness
        .exec("CREATE FUNCTION doomed.old(x NUMBER) RETURNS NUMBER AS 'old body'")
        .await;
    harness.exec("DROP SCHEMA doomed").await;
    // The definition must be gone from the catalog, not only from disk: a stale
    // entry used to answer SHOW/DESCRIBE and was written back by the next create.
    harness.exec("CREATE SCHEMA doomed").await;
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS IN SCHEMA doomed").await).is_empty());
    assert!(
        error(&mut harness, "DESCRIBE FUNCTION doomed.old(NUMBER)")
            .await
            .contains("does not exist")
    );
    harness
        .exec("CREATE FUNCTION doomed.fresh(x NUMBER) RETURNS NUMBER AS 'new body'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS IN SCHEMA doomed").await);
    assert_eq!(
        listed.len(),
        1,
        "the dropped overload must not come back: {listed:?}"
    );

    // And nothing of the dropped overload is left in storage either.
    let mut harness = harness.restart().await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS IN SCHEMA doomed").await);
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0][1], "FRESH");
}

#[tokio::test]
async fn a_table_cannot_claim_the_function_store() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION kept(x NUMBER) RETURNS NUMBER AS 'x'")
        .await;
    // `.sfemu_functions` is where the definitions live; a table of that name
    // shared the directory and its DROP deleted every function sidecar.
    let message = error(&mut harness, "CREATE TABLE \".sfemu_functions\" (a INT)").await;
    assert!(
        message.contains("cannot be used as a path component"),
        "{message}"
    );
    let mut harness = harness.restart().await;
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION kept(NUMBER)").await[3].1,
        "x"
    );
}

#[tokio::test]
async fn a_trailing_comment_does_not_end_the_statement() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION commented() RETURNS NUMBER AS '1'  -- note")
        .await;
    harness
        .exec("CREATE FUNCTION commented2() RETURNS NUMBER AS '1' /* note */ ;")
        .await;
    assert_eq!(rows(&harness.exec("SHOW USER FUNCTIONS").await).len(), 2);
    assert!(
        error(
            &mut harness,
            "CREATE FUNCTION f() RETURNS NUMBER AS '1'; SELECT 1"
        )
        .await
        .contains("only statement")
    );
}

#[tokio::test]
async fn show_defaults_to_the_current_schema() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA elsewhere").await;
    harness
        .exec("CREATE FUNCTION elsewhere.visible() RETURNS NUMBER AS '1'")
        .await;
    // A live account lists only the current schema by default, although
    // `show-user-functions` says a database in use makes the default the
    // database; the page and the service disagree, and the service wins here.
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
    assert_eq!(
        rows(
            &harness
                .exec("SHOW USER FUNCTIONS IN SCHEMA elsewhere")
                .await
        )
        .len(),
        1
    );
    assert_eq!(
        rows(
            &harness
                .exec("SHOW USER FUNCTIONS IN DATABASE emulator_db")
                .await
        )
        .len(),
        1,
        "IN DATABASE still covers the whole database"
    );
}

#[tokio::test]
async fn a_named_namespace_must_exist() {
    let mut harness = Harness::new().await;
    for (sql, expected) in [
        ("SHOW USER FUNCTIONS IN DATABASE no_such_db", "NO_SUCH_DB"),
        (
            "SHOW USER FUNCTIONS IN SCHEMA no_such_schema",
            "NO_SUCH_SCHEMA",
        ),
        (
            "SHOW USER FUNCTIONS IN SCHEMA no_such_db.public",
            "NO_SUCH_DB",
        ),
    ] {
        let message = error(&mut harness, sql).await;
        assert!(
            message.contains(expected),
            "{sql}: expected the missing namespace in '{message}'"
        );
    }
    // The session's own namespace is not "named", so it must not be validated
    // into an error.
    harness.exec("SHOW USER FUNCTIONS").await;
}

#[tokio::test]
async fn quoted_function_names_keep_their_case() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION \"MixedCase\"(x NUMBER) RETURNS NUMBER AS 'x'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][1], "MixedCase", "the display name keeps its case");
    // Both spellings resolve, because the storage key is lower-cased.
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION \"MixedCase\"(NUMBER)").await[3].1,
        "x"
    );
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION mixedcase(NUMBER)").await[3].1,
        "x"
    );
}

#[tokio::test]
async fn type_constraints_are_not_part_of_the_signature() {
    let mut harness = Harness::new().await;
    // Verified on a live account: `f(NUMBER(20,4))` after `f(NUMBER(10,2))` is
    // `Object 'F' already exists`, and `DESC FUNCTION f(NUMBER)` finds it.
    harness
        .exec("CREATE FUNCTION sig(x NUMBER(10,2)) RETURNS NUMBER AS '1'")
        .await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION sig(y NUMBER(20,4)) RETURNS NUMBER AS '2'",
    )
    .await;
    assert_eq!(message, "Object 'SIG' already exists.");
    let properties = describe(&mut harness, "DESCRIBE FUNCTION sig(NUMBER)").await;
    assert_eq!(properties[0].1, "(X NUMBER)", "signature drops the scale");
    assert_eq!(
        properties[1].1, "NUMBER(38,0)",
        "returns keeps the declaration"
    );

    // Same for a VARCHAR length.
    harness
        .exec("CREATE FUNCTION vsig(x VARCHAR(10)) RETURNS VARCHAR AS 'x'")
        .await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION vsig(y VARCHAR(20)) RETURNS VARCHAR AS 'y'",
    )
    .await;
    assert_eq!(message, "Object 'VSIG' already exists.");
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION vsig(VARCHAR)").await[0].1,
        "(X VARCHAR)"
    );
}

#[tokio::test]
async fn strict_is_accepted_and_ignored_like_the_service_does() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION strict(x NUMBER) RETURNS NUMBER STRICT AS 'coalesce(x, 42)'")
        .await;
    let properties = describe(&mut harness, "DESCRIBE FUNCTION strict(NUMBER)").await;
    assert_eq!(properties[3].1, "coalesce(x, 42)");
}

#[tokio::test]
async fn show_arguments_mark_the_optional_ones() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION with_default(x NUMBER, y NUMBER DEFAULT 7) RETURNS NUMBER AS 'x'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    // A live account: `WITH_DEFAULT(NUMBER, DEFAULT NUMBER) RETURN NUMBER`, and
    // min/max are both the declared count, not the required/optional range.
    assert_eq!(
        listed[0][8],
        "WITH_DEFAULT(NUMBER, DEFAULT NUMBER) RETURN NUMBER"
    );
    assert_eq!(listed[0][6], "2", "min_num_arguments");
    assert_eq!(listed[0][7], "2", "max_num_arguments");
}

#[tokio::test]
async fn int_and_number_are_one_signature() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION same(x INT) RETURNS NUMBER AS '1'")
        .await;
    // INT renders as NUMBER(38,0), so this is the same signature.
    let message = error(
        &mut harness,
        "CREATE FUNCTION same(x NUMBER) RETURNS NUMBER AS '2'",
    )
    .await;
    assert!(message.contains("already exists"), "{message}");
    assert_eq!(rows(&harness.exec("SHOW USER FUNCTIONS").await).len(), 1);
}

#[tokio::test]
async fn describe_reports_a_table_return() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE FUNCTION tf(x NUMBER) RETURNS TABLE (seq NUMBER, value VARCHAR) AS 'SELECT 1'",
        )
        .await;
    let properties = describe(&mut harness, "DESCRIBE FUNCTION tf(NUMBER)").await;
    assert_eq!(properties[1].1, "TABLE (SEQ NUMBER, VALUE VARCHAR)");
}

#[tokio::test]
async fn memoizable_is_accepted_and_reported() {
    let mut harness = Harness::new().await;
    // A live account accepts the clause and reports `is_memoizable = 'Y'`; the
    // emulator runs the body on every call, so only the cache is missing.
    harness
        .exec("CREATE FUNCTION memo(x NUMBER) RETURNS NUMBER MEMOIZABLE AS '1'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][18], "Y", "is_memoizable");
    harness
        .exec("CREATE FUNCTION plain(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS LIKE 'PLAIN'").await);
    assert_eq!(listed[0][18], "N", "is_memoizable");
}

#[tokio::test]
async fn temporary_functions_belong_to_the_session() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMP FUNCTION tmp(x NUMBER) RETURNS NUMBER AS 'x'")
        .await;
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION tmp(NUMBER)").await[3].1,
        "x"
    );
    assert_eq!(rows(&harness.exec("SHOW USER FUNCTIONS").await).len(), 1);
    // Nothing was written to the catalog's storage.
    let catalog_files = harness
        .catalog()
        .function_definitions("emulator_db", "public")
        .await;
    assert!(catalog_files.is_empty(), "a TEMP function is not stored");

    // A new session (a restart) is a new namespace: the function is gone.
    let mut harness = harness.restart().await;
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
    assert!(
        error(&mut harness, "DESCRIBE FUNCTION tmp(NUMBER)")
            .await
            .contains("does not exist")
    );
}

#[tokio::test]
async fn a_temporary_function_shadows_a_permanent_one() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION pick(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    harness
        .exec("CREATE TEMP FUNCTION pick(x NUMBER) RETURNS NUMBER AS '2'")
        .await;
    // The session sees one function, the temporary one.
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION pick(NUMBER)").await[3].1,
        "2"
    );
    // Dropping it removes the temporary definition, and the permanent one is
    // back without a restart.
    harness.exec("DROP FUNCTION pick(NUMBER)").await;
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION pick(NUMBER)").await[3].1,
        "1"
    );
    assert_eq!(rows(&harness.exec("SHOW USER FUNCTIONS").await).len(), 1);
}

#[tokio::test]
async fn a_dropped_schema_takes_its_temporary_functions_too() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA t").await;
    harness
        .exec("CREATE TEMP FUNCTION t.tmp2() RETURNS NUMBER AS '1'")
        .await;
    assert_eq!(
        rows(&harness.exec("SHOW USER FUNCTIONS IN SCHEMA t").await).len(),
        1
    );
    harness.exec("DROP SCHEMA t").await;
    harness.exec("CREATE SCHEMA t").await;
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS IN SCHEMA t").await).is_empty());
}
