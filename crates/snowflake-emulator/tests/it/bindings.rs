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

/// A typed TIMESTAMP_TZ bind carries epoch nanoseconds and an encoded offset;
/// the insert path and a direct expression must both keep the instant and the
/// offset.
#[tokio::test]
async fn a_typed_timestamp_tz_bind_keeps_its_instant_and_offset() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_typed (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    for (id, encoded, expected) in [
        (1, "1500", "2024-01-01 01:00:00 +0100"),
        (2, "960", "2023-12-31 16:00:00 -0800"),
    ] {
        let bindings = serde_json::json!({
            "1": {"type": "FIXED", "value": id.to_string()},
            "2": {"type": "TIMESTAMP_TZ", "value": format!("1704067200000000000 {encoded}")}
        });
        harness
            .try_exec_bound("INSERT INTO tz_typed VALUES (?, ?)", &bindings)
            .await
            .expect("typed TIMESTAMP_TZ insert");
        let result = harness
            .exec(&format!(
                "SELECT TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM') FROM tz_typed WHERE id = {id}"
            ))
            .await;
        assert_eq!(rows(&result), vec![vec![expected.to_string()]]);
    }

    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_TZ", "value": "1704067200000000000 1500"},
        "2": {"type": "TIMESTAMP_TZ", "value": "1704067200000000000 1500"}
    });
    let result = harness
        .try_exec_bound(
            "SELECT TYPEOF(?), TO_VARCHAR(?, 'YYYY-MM-DD HH24:MI:SS TZHTZM')",
            &bindings,
        )
        .await
        .expect("typed TIMESTAMP_TZ expression");
    assert_eq!(
        rows(&result),
        vec![vec![
            "TIMESTAMP_TZ".to_string(),
            "2024-01-01 01:00:00 +0100".to_string()
        ]]
    );
}

/// An UPDATE on a table with a TIMESTAMP_TZ column rewrites the assignment, but
/// bindings left in the predicate must still reach the planner at their original
/// positions.
#[tokio::test]
async fn update_on_a_tz_table_keeps_predicate_bindings() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_update (id INTEGER, n INTEGER, ts TIMESTAMP_TZ)")
        .await;
    harness
        .exec("INSERT INTO tz_update VALUES (1, 10, '2024-01-01 10:00:00 +0100')")
        .await;

    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "20"},
        "2": {"type": "FIXED", "value": "1"}
    });
    harness
        .try_exec_bound("UPDATE tz_update SET n = ? WHERE id = ?", &bindings)
        .await
        .expect("non-TZ column update on a TZ table");
    assert_eq!(
        rows(&harness.exec("SELECT n FROM tz_update WHERE id = 1").await),
        vec![vec!["20".to_string()]]
    );

    let bindings = serde_json::json!({ "1": {"type": "FIXED", "value": "1"} });
    harness
        .try_exec_bound(
            "UPDATE tz_update SET ts = '2024-01-02 10:00:00 +0200' WHERE id = ?",
            &bindings,
        )
        .await
        .expect("literal TZ assignment keeps the predicate bind");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM') FROM tz_update WHERE id = 1")
                .await
        ),
        vec![vec!["2024-01-02 10:00:00 +0200".to_string()]]
    );
}

/// A placeholder inside a larger assignment or value expression is left for the
/// query planner; the bindings it still needs must not be dropped.
#[tokio::test]
async fn a_tz_insert_keeps_a_binding_inside_an_expression() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_expr (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    let bindings = serde_json::json!({ "1": {"type": "FIXED", "value": "1"} });
    harness
        .try_exec_bound(
            "INSERT INTO tz_expr VALUES (? + 1, '2024-01-01 10:00:00 +0100')",
            &bindings,
        )
        .await
        .expect("nested bind in a TZ insert");
    let bindings = serde_json::json!({ "1": {"type": "FIXED", "value": "-3"} });
    harness
        .try_exec_bound(
            "INSERT INTO tz_expr VALUES (ABS(?), '2024-01-02 10:00:00 +0100')",
            &bindings,
        )
        .await
        .expect("function-wrapped bind in a TZ insert");
    assert_eq!(
        rows(&harness.exec("SELECT id FROM tz_expr ORDER BY id").await),
        vec![vec!["2".to_string()], vec!["3".to_string()]]
    );
}

/// A DATE bind beside a TIMESTAMP_TZ column is converted from its wire epoch
/// milliseconds to a date the write path recognises.
#[tokio::test]
async fn a_tz_insert_converts_a_date_bind() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE mixed_tz (id INTEGER, ts TIMESTAMP_TZ, d DATE)")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "1"},
        "2": {"type": "TIMESTAMP_TZ", "value": "1704067200000000000 1500"},
        "3": {"type": "DATE", "value": "1704153600000"}
    });
    harness
        .try_exec_bound("INSERT INTO mixed_tz VALUES (?, ?, ?)", &bindings)
        .await
        .expect("DATE plus TIMESTAMP_TZ binds");
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM'), TO_VARCHAR(d, 'YYYY-MM-DD') \
                     FROM mixed_tz WHERE id = 1"
                )
                .await
        ),
        vec![vec![
            "2024-01-01 01:00:00 +0100".to_string(),
            "2024-01-02".to_string()
        ]]
    );
}

/// Batch bindings into a table with a TIMESTAMP_TZ column execute one row at a
/// time instead of the TZ rewrite rejecting the batch cursor.
#[tokio::test]
async fn a_tz_batch_insert_executes_each_row() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_batch (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": ["10", "11"]},
        "2": {"type": "TEXT", "value": [
            "2024-01-01 10:00:00 +0100",
            "2024-01-02 10:00:00 +0200"
        ]}
    });
    harness
        .try_exec_bound("INSERT INTO tz_batch VALUES (?, ?)", &bindings)
        .await
        .expect("batch insert into a TZ table");
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT id, TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM') \
                     FROM tz_batch ORDER BY id"
                )
                .await
        ),
        vec![
            vec!["10".to_string(), "2024-01-01 10:00:00 +0100".to_string()],
            vec!["11".to_string(), "2024-01-02 10:00:00 +0200".to_string()]
        ]
    );
}
