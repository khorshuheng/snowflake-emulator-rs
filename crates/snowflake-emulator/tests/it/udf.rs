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

use crate::common::{Harness, column_names, rows};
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
    assert_eq!(column_names(&result), vec!["property", "value"], "{sql}");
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
            "created_on",
            "name",
            "schema_name",
            "is_builtin",
            "is_aggregate",
            "is_ansi",
            "min_num_arguments",
            "max_num_arguments",
            "arguments",
            "description",
            "catalog_name",
            "is_table_function",
            "valid_for_clustering",
            "is_secure",
            "secrets",
            "external_access_integrations",
            "is_external_function",
            "language",
            "is_memoizable",
            "is_data_metric",
            "is_ai_function",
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
    // entry answers SHOW/DESCRIBE and is written back by the next create.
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

#[tokio::test]
async fn a_scalar_function_runs_where_a_expression_can() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION addone(x NUMBER) RETURNS NUMBER AS 'x + 1'")
        .await;
    // Projection, WHERE, ORDER BY and a nested call: the body is inlined, so it
    // works wherever DataFusion plans an expression.
    harness.exec("CREATE TABLE t (a NUMBER)").await;
    harness.exec("INSERT INTO t VALUES (1), (2), (10)").await;
    let result = harness
        .exec("SELECT addone(a) AS b FROM t ORDER BY b")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["2".to_string()],
            vec!["3".to_string()],
            vec!["11".to_string()]
        ]
    );
    let filtered = harness
        .exec("SELECT a FROM t WHERE addone(a) > 2 ORDER BY a")
        .await;
    assert_eq!(
        rows(&filtered),
        vec![vec!["2".to_string()], vec!["10".to_string()]]
    );
    let nested = harness.exec("SELECT addone(addone(1)) AS b").await;
    assert_eq!(rows(&nested), vec![vec!["3".to_string()]]);
}

#[tokio::test]
async fn the_body_can_call_a_rewritten_builtin() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION padded(x VARCHAR) RETURNS VARCHAR AS 'LPAD(x, 5, ''0'')'")
        .await;
    let result = harness.exec("SELECT padded('ab') AS value").await;
    assert_eq!(rows(&result), vec![vec!["000ab".to_string()]]);
}

#[tokio::test]
async fn a_query_body_becomes_a_scalar_subquery() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE numbers (a NUMBER)").await;
    harness
        .exec("INSERT INTO numbers VALUES (1), (2), (3)")
        .await;
    harness
        .exec("CREATE FUNCTION total() RETURNS NUMBER AS 'SELECT sum(a) FROM numbers'")
        .await;
    let result = harness.exec("SELECT total() AS t").await;
    assert_eq!(rows(&result), vec![vec!["6".to_string()]]);
}

#[tokio::test]
async fn a_body_table_resolves_in_the_functions_schema() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA helper").await;
    harness.exec("CREATE TABLE helper.numbers (a NUMBER)").await;
    harness.exec("INSERT INTO helper.numbers VALUES (7)").await;
    harness
        .exec("CREATE FUNCTION helper.seven() RETURNS NUMBER AS 'SELECT a FROM helper.numbers'")
        .await;
    let result = harness.exec("SELECT helper.seven() AS a").await;
    assert_eq!(rows(&result), vec![vec!["7".to_string()]]);
}

#[tokio::test]
async fn arguments_come_by_position_name_or_default() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE FUNCTION mix(x NUMBER, y VARCHAR, z NUMBER DEFAULT 10) \
             RETURNS VARCHAR AS 'y || '':'' || to_varchar(x + z)'",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT mix(1, 'a') AS v").await),
        vec![vec!["a:11".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT mix(1, 'a', 2) AS v").await),
        vec![vec!["a:3".to_string()]]
    );
    // Named arguments, in any order.
    assert_eq!(
        rows(
            &harness
                .exec("SELECT mix(z => 2, x => 1, y => 'b') AS v")
                .await
        ),
        vec![vec!["b:3".to_string()]]
    );
}

#[tokio::test]
async fn overloading_picks_by_argument_type() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION kind(x NUMBER) RETURNS VARCHAR AS '''number'''")
        .await;
    harness
        .exec("CREATE FUNCTION kind(x VARCHAR) RETURNS VARCHAR AS '''text'''")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT kind(1) AS k").await),
        vec![vec!["number".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT kind('a') AS k").await),
        vec![vec!["text".to_string()]]
    );
}

#[tokio::test]
async fn a_call_with_the_wrong_arity_says_so() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION two(x NUMBER, y NUMBER) RETURNS NUMBER AS 'x + y'")
        .await;
    let message = error(&mut harness, "SELECT two(1)").await;
    assert!(message.contains("Invalid number of arguments"), "{message}");
}

#[tokio::test]
async fn a_recursive_function_is_reported_not_looped() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION recurse(x NUMBER) RETURNS NUMBER AS 'recurse(x)'")
        .await;
    let message = error(&mut harness, "SELECT recurse(1)").await;
    assert!(message.contains("recursion is not supported"), "{message}");
}

#[tokio::test]
async fn current_schema_inside_a_body_is_the_functions_schema() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA helper").await;
    harness
        .exec("CREATE FUNCTION helper.where_am_i() RETURNS VARCHAR AS 'CURRENT_SCHEMA()'")
        .await;
    // The caller is in PUBLIC; the body sees the schema that holds the function.
    let result = harness.exec("SELECT helper.where_am_i() AS s").await;
    assert_eq!(rows(&result), vec![vec!["HELPER".to_string()]]);
}

#[tokio::test]
async fn a_call_inside_a_view_is_expanded() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION doubled(x NUMBER) RETURNS NUMBER AS 'x * 2'")
        .await;
    harness.exec("CREATE TABLE base (a NUMBER)").await;
    harness.exec("INSERT INTO base VALUES (21)").await;
    harness
        .exec("CREATE VIEW via_function AS SELECT doubled(a) AS b FROM base")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT b FROM via_function").await),
        vec![vec!["42".to_string()]]
    );
}

#[tokio::test]
async fn a_temporary_function_shadows_at_the_call_site() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION pick(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT pick(1)").await),
        vec![vec!["1".to_string()]]
    );
    harness
        .exec("CREATE TEMP FUNCTION pick(x NUMBER) RETURNS NUMBER AS '2'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT pick(1)").await),
        vec![vec!["2".to_string()]]
    );
}

#[tokio::test]
async fn a_table_function_runs_in_a_from_clause() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE years (y NUMBER)").await;
    harness.exec("INSERT INTO years VALUES (2024)").await;
    harness
        .exec(
            "CREATE FUNCTION months(x NUMBER) RETURNS TABLE (seq NUMBER, label VARCHAR) \
             AS 'SELECT 1, ''jan'' UNION ALL SELECT 2, ''feb'''",
        )
        .await;
    // `TABLE(f(...))`.
    assert_eq!(
        rows(
            &harness
                .exec("SELECT * FROM TABLE(months(1)) ORDER BY seq")
                .await
        ),
        vec![
            vec!["1".to_string(), "jan".to_string()],
            vec!["2".to_string(), "feb".to_string()]
        ]
    );
    // `f(...)` without TABLE, with an alias and a joined table: the argument is a
    // constant, so the derived table is evaluated once.
    let joined = harness
        .exec("SELECT y.y, m.label FROM years y JOIN months(1) m ON m.seq = 1")
        .await;
    assert_eq!(
        rows(&joined),
        vec![vec!["2024".to_string(), "jan".to_string()]]
    );
    // The declared columns are the names the body's projection takes.
    let result = harness
        .exec("SELECT seq FROM TABLE(months(1)) WHERE label = 'feb'")
        .await;
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
}

#[tokio::test]
async fn a_correlated_table_function_argument_is_a_lateral() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE years (y NUMBER)").await;
    harness.exec("INSERT INTO years VALUES (2024)").await;
    harness
        .exec("CREATE FUNCTION per_year(x NUMBER) RETURNS TABLE (a NUMBER) AS 'SELECT x'")
        .await;
    // An argument that reads the outer row makes the expanded body a lateral inline
    // view, which the lateral rewrite evaluates per outer row. `JOIN TABLE(f(t.col))`
    // and `, LATERAL f(t.col)` are the two spellings live accepts.
    for sql in [
        "SELECT * FROM years y JOIN TABLE(per_year(y.y)) m",
        "SELECT * FROM years y, LATERAL per_year(y.y) m",
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(rows(&result), vec![vec!["2024", "2024"]], "{sql}");
    }
}

#[tokio::test]
async fn a_table_function_body_must_match_its_declared_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION wrong(x NUMBER) RETURNS TABLE (a NUMBER) AS 'SELECT 1, 2'")
        .await;
    let message = error(&mut harness, "SELECT * FROM TABLE(wrong(1))").await;
    assert!(
        message.contains("returns 1 columns but its body selects 2"),
        "{message}"
    );
}

#[tokio::test]
async fn calls_work_in_insert_update_and_delete() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION addone(x NUMBER) RETURNS NUMBER AS 'x + 1'")
        .await;
    harness.exec("CREATE TABLE t (a NUMBER)").await;
    harness
        .exec("INSERT INTO t VALUES (addone(1)), (addone(2))")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT a FROM t ORDER BY a").await),
        vec![vec!["2".to_string()], vec!["3".to_string()]]
    );
    harness.exec("INSERT INTO t SELECT addone(10)").await;
    harness.exec("UPDATE t SET a = addone(a)").await;
    assert_eq!(
        rows(&harness.exec("SELECT a FROM t ORDER BY a").await),
        vec![
            vec!["3".to_string()],
            vec!["4".to_string()],
            vec!["12".to_string()]
        ]
    );
    // A call in a DELETE predicate: the delete is planned from that predicate,
    // so the call has to be inlined before the plan chooses its shape.
    let deleted = harness.exec("DELETE FROM t WHERE addone(a) > 4").await;
    // 4 -> 5 and 12 -> 13 exceed 4; 3 -> 4 does not.
    assert_eq!(rows(&deleted), vec![vec!["2".to_string()]]);
    assert_eq!(
        rows(&harness.exec("SELECT a FROM t ORDER BY a").await),
        vec![vec!["3".to_string()]]
    );
}

#[tokio::test]
async fn an_argument_shadows_a_column_of_the_same_name() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE shadow (a NUMBER)").await;
    harness.exec("INSERT INTO shadow VALUES (100)").await;
    harness
        .exec("CREATE FUNCTION twice(a NUMBER) RETURNS NUMBER AS 'a * 2'")
        .await;
    // `a` in the body is the argument, not the column.
    let result = harness
        .exec("SELECT twice(a) AS v, twice(1) AS w FROM shadow")
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["200".to_string(), "2".to_string()]]
    );
}

#[tokio::test]
async fn a_body_that_reads_a_view_is_expanded_too() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE base (a NUMBER)").await;
    harness.exec("INSERT INTO base VALUES (5)").await;
    harness
        .exec("CREATE VIEW doubled AS SELECT a * 2 AS b FROM base")
        .await;
    // The body names a view; the view pass runs after the function pass and
    // expands it, which is why expansion happens on both sides of it.
    harness
        .exec("CREATE FUNCTION from_view() RETURNS NUMBER AS 'SELECT b FROM doubled'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT from_view() AS v").await),
        vec![vec!["10".to_string()]]
    );
}

#[tokio::test]
async fn a_call_in_a_merge_source_is_expanded() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION addone(x NUMBER) RETURNS NUMBER AS 'x + 1'")
        .await;
    harness.exec("CREATE TABLE target (id NUMBER)").await;
    harness.exec("CREATE TABLE source (id NUMBER)").await;
    harness.exec("INSERT INTO source VALUES (1), (2)").await;
    let merge = harness
        .try_exec(
            "MERGE INTO target t USING (SELECT addone(id) AS id FROM source) s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
        )
        .await;
    match merge {
        Ok(_) => assert_eq!(
            rows(&harness.exec("SELECT id FROM target ORDER BY id").await),
            vec![vec!["2".to_string()], vec!["3".to_string()]]
        ),
        Err(error) => panic!("MERGE with a user-defined call failed: {error}"),
    }
}

#[tokio::test]
async fn alter_and_comment_on_change_one_overload() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION f(x NUMBER, y VARCHAR) RETURNS NUMBER AS '1'")
        .await;
    // `COMMENT ON FUNCTION … IS …` (sqlparser cannot parse it, the scanner can).
    harness
        .exec("COMMENT ON FUNCTION f(NUMBER, VARCHAR) IS 'from comment on'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][9], "from comment on", "description");

    harness
        .exec("ALTER FUNCTION f(NUMBER, VARCHAR) SET COMMENT = 'from alter'")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][9], "from alter");

    harness
        .exec("ALTER FUNCTION f(NUMBER, VARCHAR) SET SECURE")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][13], "Y", "is_secure");

    // `RENAME TO` moves the overload, keeping its signature and comment.
    harness
        .exec("ALTER FUNCTION f(NUMBER, VARCHAR) RENAME TO g")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0][1], "G");
    assert_eq!(listed[0][9], "from alter");
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION g(NUMBER, VARCHAR)").await[3].1,
        "1"
    );
    assert!(
        error(&mut harness, "DESCRIBE FUNCTION f(NUMBER, VARCHAR)")
            .await
            .contains("does not exist")
    );

    // The properties are on disk: they survive a restart.
    let mut harness = harness.restart().await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][1], "G");
    assert_eq!(listed[0][13], "Y");
}

#[tokio::test]
async fn altering_a_missing_overload_says_so() {
    let mut harness = Harness::new().await;
    let message = error(&mut harness, "ALTER FUNCTION nope(NUMBER) SET SECURE").await;
    assert!(message.contains("does not exist"), "{message}");
    let message = error(&mut harness, "COMMENT ON FUNCTION nope() IS 'x'").await;
    assert!(message.contains("does not exist"), "{message}");
}

#[tokio::test]
async fn information_schema_functions_reports_a_function() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE SECURE FUNCTION info(x NUMBER(10,2), y VARCHAR) RETURNS NUMBER(10,2) \
             COMMENT = 'note' AS 'x'",
        )
        .await;
    let result = harness
        .exec(
            "SELECT FUNCTION_CATALOG, FUNCTION_SCHEMA, FUNCTION_NAME, ARGUMENT_SIGNATURE, \
                    DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, FUNCTION_LANGUAGE, \
                    VOLATILITY, IS_NULL_CALL, IS_SECURE, IS_MEMOIZABLE, IS_EXTERNAL, \
                    IS_AGGREGATE, COMMENT, FUNCTION_DEFINITION \
             FROM INFORMATION_SCHEMA.FUNCTIONS",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec![
            "EMULATOR_DB".to_string(),
            "PUBLIC".to_string(),
            "INFO".to_string(),
            "(X NUMBER, Y VARCHAR)".to_string(),
            "NUMBER(10,2)".to_string(),
            "10".to_string(),
            "2".to_string(),
            "SQL".to_string(),
            "VOLATILE".to_string(),
            "YES".to_string(),
            "YES".to_string(),
            "NO".to_string(),
            "NO".to_string(),
            "NO".to_string(),
            "note".to_string(),
            "x".to_string(),
        ]]
    );
    // `RETURNS NULL ON NULL INPUT` is recorded where it shows: IS_NULL_CALL.
    harness
        .exec("CREATE FUNCTION strict_info(x NUMBER) RETURNS NUMBER STRICT AS 'x'")
        .await;
    let rows_ = rows(
        &harness
            .exec("SELECT IS_NULL_CALL FROM INFORMATION_SCHEMA.FUNCTIONS WHERE FUNCTION_NAME = 'STRICT_INFO'")
            .await,
    );
    assert_eq!(rows_, vec![vec!["NO".to_string()]]);
}

#[tokio::test]
async fn information_schema_functions_lists_a_temporary_function_for_its_session() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMP FUNCTION temp_info() RETURNS NUMBER AS '1'")
        .await;
    assert_eq!(
        rows(
            &harness
                .exec("SELECT FUNCTION_NAME FROM INFORMATION_SCHEMA.FUNCTIONS")
                .await
        ),
        vec![vec!["TEMP_INFO".to_string()]]
    );
    // A restart is a new session, and the row goes with it.
    let mut harness = harness.restart().await;
    assert!(
        rows(
            &harness
                .exec("SELECT FUNCTION_NAME FROM INFORMATION_SCHEMA.FUNCTIONS")
                .await
        )
        .is_empty()
    );
}

#[tokio::test]
async fn an_expression_body_may_read_a_view() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE base (a NUMBER)").await;
    harness.exec("INSERT INTO base VALUES (5)").await;
    harness
        .exec("CREATE VIEW one_row AS SELECT a FROM base WHERE a = 5")
        .await;
    // The view sits in a *scalar subquery* inside the expression, which the view
    // pass does not walk; the function pass rewrites it before wrapping (§9.0).
    harness
        .exec("CREATE FUNCTION from_view_plus() RETURNS NUMBER AS '(SELECT a FROM one_row) + 1'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT from_view_plus() AS v").await),
        vec![vec!["6".to_string()]]
    );
}

#[tokio::test]
async fn a_body_whose_type_family_differs_from_the_declaration_is_refused() {
    let mut harness = Harness::new().await;
    // A live account: "Declared return type 'VARCHAR(134217728)' is incompatible
    // with actual return type 'NUMBER(1,0)'", code 090207, at CREATE.
    for (sql, declared, actual) in [
        (
            "CREATE FUNCTION bad(x NUMBER) RETURNS VARCHAR AS '1'",
            "VARCHAR",
            "NUMBER",
        ),
        (
            "CREATE FUNCTION bad(x NUMBER) RETURNS NUMBER AS '''1'''",
            "NUMBER",
            "VARCHAR",
        ),
        (
            "CREATE FUNCTION bad(x NUMBER) RETURNS BOOLEAN AS '1'",
            "BOOLEAN",
            "NUMBER",
        ),
        (
            "CREATE FUNCTION bad(x NUMBER) RETURNS VARCHAR AS 'x'",
            "VARCHAR",
            "NUMBER",
        ),
    ] {
        let message = error(&mut harness, sql).await;
        assert!(
            message.contains("incompatible with actual return type"),
            "{sql}\n  {message}"
        );
        assert!(
            message.contains(declared),
            "{sql}: expected the declared type in '{message}'"
        );
        assert!(
            message.contains(actual),
            "{sql}: expected the body's type in '{message}'"
        );
    }
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());

    // The compatible cases still create: same family, explicit casts, and a
    // semi-structured declaration (the emulator stores those as text, so it
    // cannot tell them apart from a VARCHAR body).
    for sql in [
        "CREATE FUNCTION ok1(x NUMBER) RETURNS NUMBER AS 'x'",
        "CREATE FUNCTION ok2(x NUMBER) RETURNS NUMBER(10,2) AS 'x + 0.5'",
        "CREATE FUNCTION ok3(x NUMBER) RETURNS VARCHAR AS '''abc'''",
        "CREATE FUNCTION ok4(x NUMBER) RETURNS NUMBER AS 'to_number(''1'')'",
        "CREATE FUNCTION ok5(x NUMBER) RETURNS VARCHAR AS 'to_varchar(x)'",
        "CREATE FUNCTION ok6(x NUMBER) RETURNS VARIANT AS 'to_variant(x)'",
    ] {
        harness.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("{sql} should create:\n  {error}");
        });
    }
}

#[tokio::test]
async fn a_body_the_planner_cannot_resolve_skips_the_return_type_check() {
    let mut harness = Harness::new().await;
    // The view does not exist yet, so the check cannot plan the body; the
    // definition is accepted and the call reports what is missing (the
    // late-binding deviation, §8).
    harness
        .exec("CREATE FUNCTION later() RETURNS VARCHAR AS 'SELECT b FROM later_view'")
        .await;
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).len() == 1);
    harness.exec("CREATE TABLE base (a NUMBER)").await;
    harness.exec("INSERT INTO base VALUES (1)").await;
    harness
        .exec("CREATE VIEW later_view AS SELECT a AS b FROM base")
        .await;
    // Nothing re-checks the declaration at call time — no cast is applied, as
    // §5.7 records — so the call returns the body's value even though the
    // declared type differs. Snowflake would have refused the CREATE.
    assert_eq!(
        rows(&harness.exec("SELECT later() AS v").await),
        vec![vec!["1".to_string()]]
    );
}

#[tokio::test]
async fn an_ignored_alter_property_does_not_set_secure() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION props(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    for sql in [
        "ALTER FUNCTION props(NUMBER) SET LOG_LEVEL = 'DEBUG'",
        "ALTER FUNCTION props(NUMBER) SET MAX_BATCH_ROWS = 100",
    ] {
        harness.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("{sql} should be accepted:\n  {error}");
        });
    }
    // A live account accepts both and leaves `is_secure` at N.
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed[0][13], "N", "is_secure");
    let info = rows(
        &harness
            .exec("SELECT IS_SECURE FROM INFORMATION_SCHEMA.FUNCTIONS")
            .await,
    );
    assert_eq!(info, vec![vec!["NO".to_string()]]);
    // The overload still has to exist.
    assert!(
        error(
            &mut harness,
            "ALTER FUNCTION nope(NUMBER) SET LOG_LEVEL = 'DEBUG'"
        )
        .await
        .contains("does not exist")
    );
}

#[tokio::test]
async fn a_quoted_identifier_in_a_body_is_a_column_not_an_argument() {
    let mut harness = Harness::new().await;
    harness.exec(r#"CREATE TABLE quoted ("x" NUMBER)"#).await;
    harness.exec("INSERT INTO quoted VALUES (7)").await;
    harness
        .exec(r#"CREATE FUNCTION quoted_body(x NUMBER) RETURNS NUMBER AS 'SELECT "x" FROM quoted'"#)
        .await;
    // Verified against a live account: the quoted identifier is the column.
    assert_eq!(
        rows(&harness.exec("SELECT quoted_body(99) AS v").await),
        vec![vec!["7".to_string()]]
    );
    // And the unquoted form still shadows the column with the argument.
    harness
        .exec("CREATE FUNCTION bare_body(x NUMBER) RETURNS NUMBER AS 'SELECT x FROM quoted'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT bare_body(99) AS v").await),
        vec![vec!["99".to_string()]]
    );
}

#[tokio::test]
async fn a_null_body_is_not_a_type_mismatch() {
    let mut harness = Harness::new().await;
    // A live account accepts both: `NULL` is typed by the declaration.
    harness
        .exec("CREATE FUNCTION null_scalar() RETURNS NUMBER AS 'NULL'")
        .await;
    harness
        .exec("CREATE FUNCTION null_table() RETURNS TABLE (a NUMBER) AS 'SELECT NULL'")
        .await;
    assert!(rows(&harness.exec("SELECT null_scalar() AS v").await)[0][0].is_empty());
    assert_eq!(
        rows(
            &harness
                .exec("SELECT count(*) FROM TABLE(null_table())")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
}

#[tokio::test]
async fn a_required_argument_may_not_follow_an_optional_one() {
    let mut harness = Harness::new().await;
    let message = error(
        &mut harness,
        "CREATE FUNCTION ordered(a NUMBER DEFAULT 1, b NUMBER) RETURNS NUMBER AS 'a + b'",
    )
    .await;
    assert!(
        message.contains("required argument B cannot follow optional argument A"),
        "{message}"
    );
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS").await).is_empty());
    // The valid order still creates, and the default is applied.
    harness
        .exec("CREATE FUNCTION ordered(a NUMBER, b NUMBER DEFAULT 1) RETURNS NUMBER AS 'a + b'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT ordered(2) AS v").await),
        vec![vec!["3".to_string()]]
    );
}

#[tokio::test]
async fn an_alter_moves_last_altered_past_created() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION stamped(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    let before = rows(
        &harness
            .exec("SELECT LAST_ALTERED = CREATED FROM INFORMATION_SCHEMA.FUNCTIONS")
            .await,
    );
    assert_eq!(before, vec![vec!["true".to_string()]]);
    harness
        .exec("ALTER FUNCTION stamped(NUMBER) SET COMMENT = 'after'")
        .await;
    let after = rows(
        &harness
            .exec("SELECT LAST_ALTERED > CREATED FROM INFORMATION_SCHEMA.FUNCTIONS")
            .await,
    );
    assert_eq!(after, vec![vec!["true".to_string()]]);
}

#[tokio::test]
async fn a_rename_into_a_name_with_other_overloads_keeps_both() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FUNCTION from_a(x NUMBER) RETURNS NUMBER AS '1'")
        .await;
    harness
        .exec("CREATE FUNCTION to_b(x VARCHAR) RETURNS VARCHAR AS 'x'")
        .await;
    harness
        .exec("ALTER FUNCTION from_a(NUMBER) RENAME TO to_b")
        .await;
    let listed = rows(&harness.exec("SHOW USER FUNCTIONS").await);
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION to_b(NUMBER)").await[3].1,
        "1"
    );
    assert_eq!(
        describe(&mut harness, "DESCRIBE FUNCTION to_b(VARCHAR)").await[3].1,
        "x"
    );
    assert!(rows(&harness.exec("SHOW USER FUNCTIONS LIKE 'FROM_A'").await).is_empty());
}
