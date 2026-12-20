//! Stored procedures (subset): DDL, metadata, and CALL with single-statement
//! SQL bodies. Snowflake Scripting blocks, RETURNS TABLE, OUT parameters, and
//! ALTER/COMMENT are rejected by name.

use crate::common::{Harness, column_names, rows};

async fn error(harness: &mut Harness, sql: &str) -> String {
    match harness.try_exec(sql).await {
        Ok(result) => panic!("expected an error, got {result:?} for: {sql}"),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn creates_describes_calls_and_drops_a_procedure() {
    let mut harness = Harness::new().await;
    let created = harness
        .exec("CREATE PROCEDURE p_ret() RETURNS VARCHAR LANGUAGE SQL AS 'SELECT ''hi'''")
        .await;
    assert_eq!(rows(&created), vec![vec!["Procedure P_RET successfully created."]]);

    let described = harness.exec("DESCRIBE PROCEDURE p_ret()").await;
    assert_eq!(column_names(&described), vec!["property", "value"]);
    let props: Vec<(String, String)> = rows(&described)
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone()))
        .collect();
    assert!(props.iter().any(|(k, v)| k == "signature" && v == "()"));
    assert!(props.iter().any(|(k, v)| k == "returns" && v == "VARCHAR"));
    assert!(props.iter().any(|(k, v)| k == "language" && v == "SQL"));

    let called = harness.exec("CALL p_ret()").await;
    assert_eq!(rows(&called), vec![vec!["hi"]]);

    let dropped = harness.exec("DROP PROCEDURE p_ret()").await;
    assert_eq!(rows(&dropped), vec![vec!["P_RET successfully dropped."]]);
    assert!(
        error(&mut harness, "DESCRIBE PROCEDURE p_ret()")
            .await
            .contains("does not exist or not authorized")
    );
}

#[tokio::test]
async fn call_with_arguments_substitutes_values() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_add(a NUMBER, b NUMBER) RETURNS NUMBER LANGUAGE SQL AS 'SELECT a + b'")
        .await;
    assert_eq!(rows(&harness.exec("CALL p_add(1, 2)").await), vec![vec!["3"]]);
    assert_eq!(rows(&harness.exec("CALL p_add(10, 20)").await), vec![vec!["30"]]);
}

#[tokio::test]
async fn call_with_default_arguments() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE PROCEDURE p_default(a NUMBER, b NUMBER DEFAULT 42) RETURNS NUMBER \
             LANGUAGE SQL AS 'SELECT a + b'",
        )
        .await;
    assert_eq!(rows(&harness.exec("CALL p_default(1, 2)").await), vec![vec!["3"]]);
    assert_eq!(rows(&harness.exec("CALL p_default(1)").await), vec![vec!["43"]]);
}

#[tokio::test]
async fn or_replace_and_if_not_exists() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_v() RETURNS NUMBER AS 'SELECT 1'")
        .await;
    // Second CREATE without OR REPLACE fails.
    assert!(error(&mut harness, "CREATE PROCEDURE p_v() RETURNS NUMBER AS 'SELECT 1'")
        .await
        .contains("already exists"));
    // IF NOT EXISTS succeeds silently.
    harness
        .exec("CREATE PROCEDURE IF NOT EXISTS p_v() RETURNS NUMBER AS 'SELECT 1'")
        .await;
    // OR REPLACE swaps the body.
    harness
        .exec("CREATE OR REPLACE PROCEDURE p_v() RETURNS NUMBER AS 'SELECT 2'")
        .await;
    assert_eq!(rows(&harness.exec("CALL p_v()").await), vec![vec!["2"]]);
}

#[tokio::test]
async fn show_procedures_lists_them() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_show_a() RETURNS NUMBER AS 'SELECT 1'")
        .await;
    harness
        .exec("CREATE PROCEDURE p_show_b(x NUMBER) RETURNS NUMBER AS 'SELECT x'")
        .await;
    let result = harness.exec("SHOW PROCEDURES").await;
    let names: Vec<String> = rows(&result).into_iter().map(|row| row[1].clone()).collect();
    assert!(names.contains(&"P_SHOW_A".to_string()));
    assert!(names.contains(&"P_SHOW_B".to_string()));
}

#[tokio::test]
async fn rejects_snowflake_scripting_blocks() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_script() RETURNS NUMBER AS $$ BEGIN RETURN 1; END $$",
    )
    .await;
    assert!(
        err.contains("Snowflake Scripting"),
        "expected scripting rejection, got: {err}"
    );
}

#[tokio::test]
async fn rejects_returns_table() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_tbl() RETURNS TABLE (a NUMBER) AS 'SELECT 1 AS a'",
    )
    .await;
    assert!(
        err.contains("RETURNS TABLE"),
        "expected RETURNS TABLE rejection at CREATE, got: {err}"
    );
}

#[tokio::test]
async fn rejects_non_sql_languages() {
    let mut harness = Harness::new().await;
    for (lang, expected) in [
        ("JAVA", "Java"),
        ("PYTHON", "Python"),
        ("JAVASCRIPT", "JavaScript"),
    ] {
        let err = error(
            &mut harness,
            &format!("CREATE PROCEDURE p_lang() RETURNS NUMBER LANGUAGE {lang} AS 'SELECT 1'"),
        )
        .await;
        assert!(
            err.contains(expected),
            "expected '{expected}' in error for {lang}, got: {err}"
        );
    }
}

#[tokio::test]
async fn unknown_procedure_errors() {
    let mut harness = Harness::new().await;
    let err = error(&mut harness, "CALL p_nonexistent()").await;
    assert!(
        err.contains("Unknown function") || err.contains("does not exist"),
        "got: {err}"
    );
}

#[tokio::test]
async fn drop_if_exists_and_missing_procedure() {
    let mut harness = Harness::new().await;
    // DROP IF EXISTS on a missing procedure succeeds.
    harness
        .exec("DROP PROCEDURE IF EXISTS p_missing()")
        .await;
    // DROP without IF EXISTS on a missing procedure fails.
    assert!(
        error(&mut harness, "DROP PROCEDURE p_missing()")
            .await
            .contains("does not exist")
    );
}

#[tokio::test]
async fn temporary_procedures_are_session_scoped() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMP PROCEDURE p_temp() RETURNS NUMBER AS 'SELECT 99'")
        .await;
    assert_eq!(rows(&harness.exec("CALL p_temp()").await), vec![vec!["99"]]);
    // TEMP PROCEDURE shows in SHOW PROCEDURES.
    let result = harness.exec("SHOW PROCEDURES").await;
    let names: Vec<String> = rows(&result).into_iter().map(|row| row[1].clone()).collect();
    assert!(names.contains(&"P_TEMP".to_string()));
}

#[tokio::test]
async fn qualified_name_procedure() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE mydb").await;
    harness.exec("CREATE SCHEMA mydb.myschema").await;
    harness
        .exec("CREATE PROCEDURE mydb.myschema.p_qual() RETURNS NUMBER AS 'SELECT 7'")
        .await;
    assert_eq!(
        rows(&harness.exec("CALL mydb.myschema.p_qual()").await),
        vec![vec!["7"]]
    );
}

#[tokio::test]
async fn rejects_call_body_at_create() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_self() RETURNS NUMBER AS 'CALL p_self()'",
    )
    .await;
    assert!(
        err.contains("CALL") || err.contains("nested"),
        "expected CALL body rejection, got: {err}"
    );
}

#[tokio::test]
async fn named_arguments_bind_by_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_named(a NUMBER, b NUMBER) RETURNS NUMBER AS 'SELECT a * 10 + b'")
        .await;
    // Named args bind by name, not position.
    assert_eq!(
        rows(&harness.exec("CALL p_named(b => 2, a => 1)").await),
        vec![vec!["12"]]
    );
}

#[tokio::test]
async fn rejects_extra_arguments() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_one(a NUMBER) RETURNS NUMBER AS 'SELECT a'")
        .await;
    let err = error(&mut harness, "CALL p_one(1, 2)").await;
    assert!(
        err.contains("too many") || err.contains("argument"),
        "expected extra-argument rejection, got: {err}"
    );
}

#[tokio::test]
async fn rejects_mixed_positional_and_named() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_mix(a NUMBER, b NUMBER) RETURNS NUMBER AS 'SELECT a + b'")
        .await;
    let err = error(&mut harness, "CALL p_mix(1, b => 2)").await;
    assert!(
        err.contains("mix") || err.contains("positional"),
        "expected mixing rejection, got: {err}"
    );
}

#[tokio::test]
async fn rejects_duplicate_parameter_names() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_dup(a NUMBER, a NUMBER) RETURNS NUMBER AS 'SELECT a'",
    )
    .await;
    assert!(
        err.contains("duplicate"),
        "expected duplicate-param rejection, got: {err}"
    );
}

#[tokio::test]
async fn body_executes_in_procedure_namespace() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE ns_db").await;
    harness.exec("CREATE SCHEMA ns_db.ns_schema").await;
    harness
        .exec("CREATE TABLE ns_db.ns_schema.ns_table (x NUMBER)")
        .await;
    harness
        .exec("INSERT INTO ns_db.ns_schema.ns_table VALUES (42)")
        .await;
    // Procedure in ns_db.ns_schema references ns_table unqualified.
    harness
        .exec(
            "CREATE PROCEDURE ns_db.ns_schema.p_ns() RETURNS NUMBER AS 'SELECT x FROM ns_table'",
        )
        .await;
    // Called from the default namespace, the body should still resolve
    // ns_table in the procedure's schema.
    assert_eq!(
        rows(&harness.exec("CALL ns_db.ns_schema.p_ns()").await),
        vec![vec!["42"]]
    );
}

#[tokio::test]
async fn overload_resolution_by_argument_count() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE PROCEDURE p_ov(a NUMBER) RETURNS NUMBER AS 'SELECT 1'")
        .await;
    harness
        .exec("CREATE PROCEDURE p_ov(a NUMBER, b NUMBER) RETURNS NUMBER AS 'SELECT 2'")
        .await;
    assert_eq!(rows(&harness.exec("CALL p_ov(1)").await), vec![vec!["1"]]);
    assert_eq!(rows(&harness.exec("CALL p_ov(1, 2)").await), vec![vec!["2"]]);
}

#[tokio::test]
async fn rejects_transaction_control_in_body() {
    let mut harness = Harness::new().await;
    for body in ["ROLLBACK", "COMMIT", "BEGIN"] {
        let err = error(
            &mut harness,
            &format!("CREATE PROCEDURE p_txn() RETURNS VARCHAR AS '{body}'"),
        )
        .await;
        assert!(
            err.contains("transaction") || err.contains("not supported"),
            "expected transaction rejection for '{body}', got: {err}"
        );
    }
}

#[tokio::test]
async fn rejects_ddl_in_body() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_ddl() RETURNS VARCHAR AS 'CREATE TABLE t (a NUMBER)'",
    )
    .await;
    assert!(
        err.contains("DDL") || err.contains("not supported"),
        "expected DDL rejection, got: {err}"
    );
}

#[tokio::test]
async fn rejects_scripting_block_with_leading_comment() {
    let mut harness = Harness::new().await;
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_comment() RETURNS NUMBER AS '-- smuggled\nBEGIN RETURN 1; END'",
    )
    .await;
    assert!(
        err.contains("Scripting") || err.contains("BEGIN"),
        "expected scripting rejection with comment bypass, got: {err}"
    );
}

#[tokio::test]
async fn validates_return_type_at_create() {
    let mut harness = Harness::new().await;
    // DECLARE VARCHAR but body returns NUMBER — should be rejected at CREATE.
    let err = error(
        &mut harness,
        "CREATE PROCEDURE p_bad_ret() RETURNS VARCHAR AS 'SELECT 1'",
    )
    .await;
    assert!(
        err.contains("return type") || err.contains("incompatible") || err.contains("090207") || err.contains("092225"),
        "expected return type mismatch, got: {err}"
    );
}
