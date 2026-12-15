//! Client bind placeholders through the query rewriters.

use crate::common::{Harness, rows};

fn text(value: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "type": "TEXT", "value": value })
}

fn fixed(value: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "type": "FIXED", "value": value })
}

/// A rewrite that expands one expression into several copies must not turn a
/// positional bind into two client bindings.
#[tokio::test]
async fn a_duplicated_expression_reuses_one_positional_bind() {
    let mut harness = Harness::new().await;
    let cases = [
        (
            "SELECT COALESCE(?, 'x')",
            serde_json::json!({ "1": text(serde_json::Value::Null) }),
            "x",
        ),
        (
            "SELECT COALESCE(?, 'x')",
            serde_json::json!({ "1": text("a".into()) }),
            "a",
        ),
        (
            "SELECT NVL(?, 'x')",
            serde_json::json!({ "1": text(serde_json::Value::Null) }),
            "x",
        ),
        (
            "SELECT IFNULL(?, 'x')",
            serde_json::json!({ "1": text("b".into()) }),
            "b",
        ),
        (
            "SELECT COALESCE(?, ?, ?)",
            serde_json::json!({
                "1": text(serde_json::Value::Null),
                "2": text(serde_json::Value::Null),
                "3": text("z".into()),
            }),
            "z",
        ),
        (
            "SELECT ZEROIFNULL(?)",
            serde_json::json!({ "1": fixed(serde_json::Value::Null) }),
            "0",
        ),
        (
            "SELECT NULLIFZERO(?)",
            serde_json::json!({ "1": fixed("0".into()) }),
            "",
        ),
        (
            "SELECT NULLIFZERO(?)",
            serde_json::json!({ "1": fixed("5".into()) }),
            "5",
        ),
    ];
    for (sql, bindings, expected) in cases {
        let result = harness
            .try_exec_bound(sql, &bindings)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            rows(&result),
            vec![vec![expected.to_string()]],
            "{sql} with {bindings}"
        );
    }
}

/// The binding still names the right argument when the expression is expanded
/// into a timestamp-with-time-zone conversion.
#[tokio::test]
async fn a_timestamp_tz_cast_reuses_one_positional_bind() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": text("2024-01-01 10:00:00 +0100".into()) });
    let result = harness
        .try_exec_bound(
            "SELECT TO_VARCHAR(CAST(? AS TIMESTAMP_TZ), 'YYYY-MM-DD HH24:MI:SS TZHTZM')",
            &bindings,
        )
        .await
        .expect("the cast rewrite must not need a second binding");
    assert_eq!(
        rows(&result),
        vec![vec!["2024-01-01 10:00:00 +0100".to_string()]]
    );
}

/// A two-argument `CONVERT_TIMEZONE` duplicates its timestamp argument in the
/// rewrite; the single client bind must still supply both copies.
#[tokio::test]
async fn convert_timezone_reuses_one_positional_bind() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": text("2024-01-01 00:00:00".into()) });
    let result = harness
        .try_exec_bound(
            "SELECT TO_VARCHAR(CONVERT_TIMEZONE('UTC', ?), 'YYYY-MM-DD HH24:MI:SS')",
            &bindings,
        )
        .await
        .expect("CONVERT_TIMEZONE must reuse its one bind");
    assert_eq!(rows(&result).len(), 1);
    assert_eq!(rows(&result)[0][0].len(), "2024-01-01 00:00:00".len());
}

/// `CREATE TABLE … AS SELECT` parses the query a second time from text; a
/// duplicated expression must keep its bind identity there too.
#[tokio::test]
async fn a_ctas_expression_reuses_one_positional_bind() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": text(serde_json::Value::Null) });
    harness
        .try_exec_bound(
            "CREATE OR REPLACE TABLE ctas_bind AS SELECT COALESCE(?, 'x') AS c",
            &bindings,
        )
        .await
        .expect("CTAS with a bind");
    assert_eq!(
        rows(&harness.exec("SELECT c FROM ctas_bind").await),
        vec![vec!["x".to_string()]]
    );
}

/// Named `:name` placeholders reuse by name and keep working through a rewrite
/// that duplicates the expression.
#[tokio::test]
async fn a_named_bind_still_works_through_an_expression_rewrite() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "who": text("a".into()) });
    let result = harness
        .try_exec_bound("SELECT COALESCE(:who, 'x')", &bindings)
        .await
        .expect("named bind through COALESCE");
    assert_eq!(rows(&result), vec![vec!["a".to_string()]]);
}

/// The internal placeholder name must not leak into an unaliased projection's
/// Snowflake column name.
#[tokio::test]
async fn a_bound_projection_keeps_its_source_name() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": fixed("42".into()) });
    let result = harness
        .try_exec_bound("SELECT ?", &bindings)
        .await
        .expect("a plain bind");
    assert_eq!(crate::common::column_names(&result), vec!["?"]);
    assert_eq!(rows(&result), vec![vec!["42".to_string()]]);
}

/// Dollar-quoted string data is never a bind placeholder, whether the literal
/// was written that way or re-encoded that way by `str_lex::render`.
#[tokio::test]
async fn dollar_quoted_literals_are_not_bind_placeholders() {
    let mut harness = Harness::new().await;
    let cases = [
        ("SELECT $$a?b$$", "a?b"),
        ("SELECT $$:x$$", ":x"),
        ("SELECT 'a?''''b'", "a?''b"),
        ("SELECT ':x''''y'", ":x''y"),
        ("SELECT $tag$a?b$tag$", "a?b"),
    ];
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            rows(&result),
            vec![vec![expected.to_string()]],
            "{sql} must keep its literal text"
        );
    }
}

/// A real placeholder beside a dollar-quoted literal still binds.
#[tokio::test]
async fn a_bind_beside_a_dollar_quoted_literal_still_works() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": fixed("42".into()) });
    let result = harness
        .try_exec_bound("SELECT $$a?b$$, ?", &bindings)
        .await
        .expect("literal plus bind");
    assert_eq!(
        rows(&result),
        vec![vec!["a?b".to_string(), "42".to_string()]]
    );
}
