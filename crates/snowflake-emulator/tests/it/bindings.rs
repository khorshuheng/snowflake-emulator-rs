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

/// A FIXED bind with a fractional value is a numeric scalar, not text: it must
/// carry fixed-point metadata and participate in arithmetic.
#[tokio::test]
async fn decimal_fixed_binds_keep_their_numeric_type() {
    let mut harness = Harness::new().await;
    let cases = [
        ("123.45", "123.45", 2),
        ("1.2300", "1.23", 2),
        ("-0.005", "-0.005", 3),
        ("1.23e2", "123", 0),
    ];
    for (input, expected, scale) in cases {
        let bindings = serde_json::json!({
            "1": {"type": "FIXED", "value": input}
        });
        let result = harness
            .try_exec_bound("SELECT ?", &bindings)
            .await
            .unwrap_or_else(|error| panic!("{input}: {error}"));
        assert_eq!(
            result.columns[0].wire_type, "fixed",
            "{input} must report fixed metadata"
        );
        assert_eq!(result.columns[0].scale, scale, "{input} scale");
        assert_eq!(rows(&result), vec![vec![expected.to_string()]], "{input}");
    }

    let bindings = serde_json::json!({ "1": {"type": "FIXED", "value": "123.45"} });
    let result = harness
        .try_exec_bound("SELECT ? + 1", &bindings)
        .await
        .expect("decimal arithmetic");
    assert_eq!(rows(&result), vec![vec!["124.45".to_string()]]);
}

/// DECFLOAT is a deliberate exclusion in this emulator; a DECFLOAT bind must
/// say so instead of silently becoming text or a float approximation.
#[tokio::test]
async fn decfloat_binds_are_rejected_explicitly() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({
        "1": {"type": "DECFLOAT", "value": "1.23"}
    });
    let error = harness
        .try_exec_bound("SELECT ?", &bindings)
        .await
        .expect_err("DECFLOAT binds are unsupported");
    assert!(
        error.to_string().contains("DECFLOAT is not supported"),
        "unexpected error: {error}"
    );
}

/// Decimal binds keep their scale through INSERT, UPDATE and MERGE's inlined
/// expressions as well as through a direct SELECT.
#[tokio::test]
async fn decimal_binds_work_in_dml() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE dec_t (id INTEGER, n NUMBER(10,2))")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "1"},
        "2": {"type": "FIXED", "value": "12.34"}
    });
    harness
        .try_exec_bound("INSERT INTO dec_t VALUES (?, ?)", &bindings)
        .await
        .expect("decimal insert");
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "56.78"},
        "2": {"type": "FIXED", "value": "1"}
    });
    harness
        .try_exec_bound("UPDATE dec_t SET n = ? WHERE id = ?", &bindings)
        .await
        .expect("decimal update");
    assert_eq!(
        rows(&harness.exec("SELECT n FROM dec_t WHERE id = 1").await),
        vec![vec!["56.78".to_string()]]
    );

    harness
        .exec("CREATE OR REPLACE TABLE dec_src (id INTEGER)")
        .await;
    harness.exec("INSERT INTO dec_src VALUES (1), (2)").await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "9.99"},
        "2": {"type": "FIXED", "value": "8.88"}
    });
    harness
        .try_exec_bound(
            "MERGE INTO dec_t USING dec_src ON dec_t.id = dec_src.id \
             WHEN MATCHED THEN UPDATE SET dec_t.n = ? \
             WHEN NOT MATCHED THEN INSERT (id, n) VALUES (dec_src.id, ?)",
            &bindings,
        )
        .await
        .expect("decimal merge");
    assert_eq!(
        rows(&harness.exec("SELECT id, n FROM dec_t ORDER BY id").await),
        vec![
            vec!["1".to_string(), "9.99".to_string()],
            vec!["2".to_string(), "8.88".to_string()]
        ]
    );
}

/// An INSERT whose placeholder is wrapped by a rewrite (binary decoding, time
/// conversion) still needs numeric placeholders for DataFusion's INSERT type
/// inference.
#[tokio::test]
async fn wrapped_insert_value_placeholders_still_plan() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE bind_types (id INTEGER, t TIME(6), b BINARY(8))")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "1"},
        "2": {"type": "TEXT", "value": "11:22:33.654321"},
        "3": {"type": "TEXT", "value": "0A0B"}
    });
    harness
        .try_exec_bound("INSERT INTO bind_types VALUES (?, ?, ?)", &bindings)
        .await
        .expect("wrapped insert placeholders");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT id, t, TO_VARCHAR(b) FROM bind_types")
                .await
        ),
        vec![vec![
            "1".to_string(),
            "11:22:33.654321".to_string(),
            "0A0B".to_string()
        ]]
    );
}

/// Timestamp columns store microseconds at every declared precision
/// (`model::types::STORAGE_TIME_UNIT`); a typed bind must narrow the way a
/// literal does, including pre-epoch values rounding toward the floor.
#[tokio::test]
async fn typed_timestamp_binds_match_the_microsecond_storage_unit() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ntz_bind (ts TIMESTAMP_NTZ(9))")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_NTZ", "value": "1704067200000000123"}
    });
    harness
        .try_exec_bound("INSERT INTO ntz_bind VALUES (?)", &bindings)
        .await
        .expect("typed timestamp insert");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM ntz_bind")
                .await
        ),
        vec![vec!["2024-01-01 00:00:00.000000000".to_string()]]
    );

    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_NTZ", "value": "-1"}
    });
    let result = harness
        .try_exec_bound(
            "SELECT TO_VARCHAR(?, 'YYYY-MM-DD HH24:MI:SS.FF6')",
            &bindings,
        )
        .await
        .expect("pre-epoch typed timestamp");
    assert_eq!(
        rows(&result),
        vec![vec!["1969-12-31 23:59:59.999999".to_string()]]
    );
}

/// A typed bind payload whose value cannot be read as that type is Snowflake's
/// `100037 (22018)` error, not a silent fallback to text or false.
#[tokio::test]
async fn invalid_typed_bind_values_are_rejected() {
    let mut harness = Harness::new().await;
    let cases = [
        ("FIXED", "abc"),
        ("FIXED", ""),
        ("REAL", "abc"),
        ("BOOLEAN", "maybe"),
        ("DATE", "2024-01-01"),
        ("TIME", "25:00:00"),
        ("TIME", "-1"),
        ("TIMESTAMP_NTZ", "abc"),
        ("TIMESTAMP_LTZ", "1704067200000000000 1500"),
        ("TIMESTAMP_TZ", "1704067200000000000"),
        ("TIMESTAMP_TZ", "1704067200000000000 nope"),
        ("BINARY", "0A0"),
    ];
    for (type_name, value) in cases {
        let bindings = serde_json::json!({
            "1": {"type": type_name, "value": value}
        });
        let error = harness
            .try_exec_bound("SELECT ?", &bindings)
            .await
            .err()
            .unwrap_or_else(|| panic!("{type_name} {value} must be rejected"));
        assert_eq!(error.code(), "100037", "{type_name} {value}: {error}");
        assert_eq!(error.sql_state(), "22018", "{type_name} {value}: {error}");
        assert!(
            error
                .to_string()
                .starts_with(&format!("{type_name} value '{value}'")),
            "{type_name} {value}: {error}"
        );
    }
}

/// The inline rewrite paths validate typed payloads by the same rules as the
/// scalar path.
#[tokio::test]
async fn invalid_typed_binds_are_rejected_in_the_tz_inline_path() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_invalid (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "1"},
        "2": {"type": "TIMESTAMP_TZ", "value": "not a timestamp"}
    });
    let error = harness
        .try_exec_bound("INSERT INTO tz_invalid VALUES (?, ?)", &bindings)
        .await
        .expect_err("an invalid TIMESTAMP_TZ bind is rejected before planning");
    assert_eq!(error.code(), "100037", "{error}");
    assert_eq!(error.sql_state(), "22018", "{error}");
}

/// TEXT is the documented way to send a date/time string; it goes through the
/// target conversion instead of the typed-payload rejection.
#[tokio::test]
async fn a_text_bind_to_a_date_still_converts() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({
        "1": {"type": "TEXT", "value": "2024-01-02"}
    });
    let result = harness
        .try_exec_bound(
            "SELECT TO_VARCHAR(CAST(? AS DATE), 'YYYY-MM-DD')",
            &bindings,
        )
        .await
        .expect("TEXT bind to DATE");
    assert_eq!(rows(&result), vec![vec!["2024-01-02".to_string()]]);
}

/// `numberOfBinds` counts the client's original placeholders: a rewrite that
/// duplicates an expression does not increase it, numeric `:1` reuse counts
/// once, and a repeated named bind counts once.
#[tokio::test]
async fn number_of_binds_counts_original_placeholders() {
    let mut harness = Harness::new().await;
    let bindings = serde_json::json!({ "1": text(serde_json::Value::Null) });
    let result = harness
        .try_exec_bound("SELECT COALESCE(?, 'x')", &bindings)
        .await
        .expect("duplicated expression");
    assert_eq!(result.number_of_binds, 1);

    let bindings = serde_json::json!({ "1": fixed("7".into()) });
    let result = harness
        .try_exec_bound("SELECT :1, :1", &bindings)
        .await
        .expect("numeric placeholder reuse");
    assert_eq!(result.number_of_binds, 1);

    let bindings = serde_json::json!({ "a": text("x".into()) });
    let result = harness
        .try_exec_bound("SELECT :a, :a", &bindings)
        .await
        .expect("named placeholder reuse");
    assert_eq!(result.number_of_binds, 1);

    let bindings = serde_json::json!({ "1": fixed("1".into()), "2": fixed("2".into()) });
    let result = harness
        .try_exec_bound("SELECT ?, ?", &bindings)
        .await
        .expect("two placeholders");
    assert_eq!(result.number_of_binds, 2);
}

/// The describe/prepare path reports the same count and array-bind capability.
#[tokio::test]
async fn describe_reports_binds_and_array_bind_support() {
    let harness = Harness::new().await;
    let engine = harness.engine();
    let mut session = harness.second_session();
    for (sql, binds, supported) in [
        ("INSERT INTO t VALUES (?, ?)", 2, true),
        ("INSERT INTO t VALUES (?, ?), (?, ?)", 4, false),
        ("INSERT INTO t SELECT ?, ?", 2, false),
    ] {
        let result = engine
            .execute(
                &mut session,
                snowflake_emulator::engine::ExecuteRequest {
                    sql,
                    bindings: None,
                    describe_only: true,
                    multi_statement_count: None,
                    timezone: None,
                },
            )
            .await
            .unwrap_or_else(|error| panic!("describe {sql}: {error}"));
        assert_eq!(result.number_of_binds, binds, "{sql}");
        assert_eq!(result.array_bind_supported, supported, "{sql}");
    }
}

/// Array binds outside the documented single-row INSERT VALUES shape are
/// rejected instead of being ignored or executed row by row.
#[tokio::test]
async fn batch_binds_outside_insert_values_are_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE batch_scope (id INTEGER, n INTEGER)")
        .await;
    let batch = serde_json::json!({
        "1": {"type": "FIXED", "value": ["1", "2"]},
        "2": {"type": "FIXED", "value": ["10", "20"]}
    });
    for sql in [
        "SELECT ?, ?",
        "UPDATE batch_scope SET n = ? WHERE id = ?",
        "INSERT INTO batch_scope VALUES (?, ?), (?, ?)",
        "INSERT INTO batch_scope SELECT ?, ?",
    ] {
        let error = harness
            .try_exec_bound(sql, &batch)
            .await
            .expect_err("array bind outside INSERT VALUES must be rejected");
        assert!(
            error.to_string().contains("array bind parameters"),
            "{sql}: {error}"
        );
    }

    let result = harness
        .try_exec_bound("INSERT INTO batch_scope VALUES (?, ?)", &batch)
        .await
        .expect("the documented array-bind shape still works");
    assert!(result.array_bind_supported);
    assert_eq!(
        rows(
            &harness
                .exec("SELECT id, n FROM batch_scope ORDER BY id")
                .await
        ),
        vec![
            vec!["1".to_string(), "10".to_string()],
            vec!["2".to_string(), "20".to_string()]
        ]
    );
}

/// SYSTEM$TYPEOF sees the applied bind value instead of an untyped placeholder.
#[tokio::test]
async fn system_typeof_resolves_applied_bind_values() {
    let mut harness = Harness::new().await;
    for (type_name, value, expected) in [
        ("FIXED", "42", "NUMBER(2,0)[SB1]"),
        ("FIXED", "123.45", "NUMBER(5,2)[SB2]"),
        ("TEXT", "abc", "VARCHAR(3)[LOB]"),
        ("DATE", "1704153600000", "DATE[SB4]"),
    ] {
        let bindings = serde_json::json!({
            "1": {"type": type_name, "value": value}
        });
        let result = harness
            .try_exec_bound("SELECT SYSTEM$TYPEOF(?)", &bindings)
            .await
            .unwrap_or_else(|error| panic!("{type_name} {value}: {error}"));
        assert_eq!(
            rows(&result),
            vec![vec![expected.to_string()]],
            "{type_name} {value}"
        );
    }
    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_NTZ", "value": "1704067200000000000"}
    });
    let result = harness
        .try_exec_bound("SELECT SYSTEM$TYPEOF(?)", &bindings)
        .await
        .expect("timestamp typeof");
    let text = &rows(&result)[0][0];
    assert!(
        text.starts_with("TIMESTAMP_NTZ("),
        "timestamp bind type: {text}"
    );
}

/// Positional bindings are consumed in textual order even when a nested
/// placeholder is left for the query planner before a direct TZ placeholder.
#[tokio::test]
async fn tz_insert_and_update_keep_textual_bind_order() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_order (id INTEGER, n INTEGER, ts TIMESTAMP_TZ)")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "10"},
        "2": {"type": "FIXED", "value": "5"},
        "3": {"type": "TEXT", "value": "2024-01-01 10:00:00 +0100"}
    });
    harness
        .try_exec_bound("INSERT INTO tz_order VALUES (? + 1, ? + 0, ?)", &bindings)
        .await
        .expect("nested bind before the TZ bind");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT id, n, TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM') FROM tz_order")
                .await
        ),
        vec![vec![
            "11".to_string(),
            "5".to_string(),
            "2024-01-01 10:00:00 +0100".to_string()
        ]]
    );

    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "20"},
        "2": {"type": "TEXT", "value": "2024-01-02 10:00:00 +0200"},
        "3": {"type": "FIXED", "value": "11"}
    });
    harness
        .try_exec_bound(
            "UPDATE tz_order SET n = ? + 1, ts = ? WHERE id = ?",
            &bindings,
        )
        .await
        .expect("nested bind before TZ assignment");
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT n, TO_VARCHAR(ts, 'YYYY-MM-DD HH24:MI:SS TZHTZM') \
                     FROM tz_order WHERE id = 11"
                )
                .await
        ),
        vec![vec![
            "21".to_string(),
            "2024-01-02 10:00:00 +0200".to_string()
        ]]
    );

    let bindings = serde_json::json!({
        "ts": {"type": "TEXT", "value": "2024-01-03 10:00:00 +0300"}
    });
    harness
        .try_exec_bound("INSERT INTO tz_order VALUES (12, 0, :ts)", &bindings)
        .await
        .expect("named TZ bind in a TZ insert");
}

/// A NULL bind payload is SQL NULL for a TIMESTAMP_TZ target, just like a NULL
/// literal.
#[tokio::test]
async fn null_binds_into_tz_columns_are_sql_null() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_null (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    for (id, type_name) in [(1, "TEXT"), (2, "TIMESTAMP_TZ"), (3, "TIMESTAMP_NTZ")] {
        let bindings = serde_json::json!({
            "1": {"type": "FIXED", "value": id.to_string()},
            "2": {"type": type_name, "value": null}
        });
        harness
            .try_exec_bound("INSERT INTO tz_null VALUES (?, ?)", &bindings)
            .await
            .unwrap_or_else(|error| panic!("{type_name} null bind: {error}"));
    }
    harness
        .exec("INSERT INTO tz_null VALUES (4, '2024-01-01 10:00:00 +0100')")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_TZ", "value": null}
    });
    harness
        .try_exec_bound("UPDATE tz_null SET ts = ? WHERE id = 4", &bindings)
        .await
        .expect("null TZ bind in UPDATE");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT COUNT(*) FROM tz_null WHERE ts IS NULL")
                .await
        ),
        vec![vec!["4".to_string()]]
    );
}

/// Named `:name` placeholders directly in an INSERT VALUES row are mapped to the
/// numeric insert parameters DataFusion expects, including reuse of one name.
#[tokio::test]
async fn named_binds_work_in_insert_values() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE named_insert (a INTEGER, b VARCHAR, c INTEGER)")
        .await;
    let bindings = serde_json::json!({
        "a": {"type": "FIXED", "value": "1"},
        "b": {"type": "TEXT", "value": "x"},
        "c": {"type": "FIXED", "value": "7"}
    });
    harness
        .try_exec_bound("INSERT INTO named_insert VALUES (:a, :b, :c)", &bindings)
        .await
        .expect("named INSERT VALUES bind");
    assert_eq!(
        rows(&harness.exec("SELECT a, b, c FROM named_insert").await),
        vec![vec!["1".to_string(), "x".to_string(), "7".to_string()]]
    );

    let bindings = serde_json::json!({
        "x": {"type": "FIXED", "value": "5"}
    });
    harness
        .exec("CREATE OR REPLACE TABLE named_reuse (a INTEGER, b INTEGER)")
        .await;
    harness
        .try_exec_bound("INSERT INTO named_reuse VALUES (:x, :x)", &bindings)
        .await
        .expect("reused named bind");
    assert_eq!(
        rows(&harness.exec("SELECT a, b FROM named_reuse").await),
        vec![vec!["5".to_string(), "5".to_string()]]
    );
}

/// An empty array binding still validates the INSERT target and reports the
/// statement's bind count instead of silently answering success.
#[tokio::test]
async fn empty_batch_insert_validates_its_target() {
    let mut harness = Harness::new().await;
    let empty = serde_json::json!({
        "1": {"type": "FIXED", "value": []},
        "2": {"type": "TEXT", "value": []}
    });
    let error = harness
        .try_exec_bound("INSERT INTO no_such_batch_table VALUES (?, ?)", &empty)
        .await
        .expect_err("an empty batch must still resolve its target");
    let message = error.to_string().to_ascii_uppercase();
    assert!(
        message.contains("NO_SUCH_BATCH_TABLE")
            || message.contains("NOT EXIST")
            || message.contains("NOT FOUND"),
        "unexpected error: {error}"
    );

    harness
        .exec("CREATE OR REPLACE TABLE empty_batch_target (a INTEGER, b VARCHAR)")
        .await;
    let result = harness
        .try_exec_bound("INSERT INTO empty_batch_target VALUES (?, ?)", &empty)
        .await
        .expect("empty batch into a valid target");
    assert_eq!(rows(&result), vec![vec!["0".to_string()]]);
    assert_eq!(result.number_of_binds, 2);
    assert!(result.array_bind_supported);
    assert_eq!(
        rows(
            &harness
                .exec("SELECT COUNT(*) FROM empty_batch_target")
                .await
        ),
        vec![vec!["0".to_string()]]
    );
}

/// A typed TIMESTAMP_LTZ bind is a UTC instant rendered in the session zone and
/// must keep the timestamp_ltz wire type, matching a cast literal.
#[tokio::test]
async fn timestamp_ltz_binds_keep_their_wire_type_and_zone_rendering() {
    let mut harness = Harness::new().await;
    harness
        .exec("ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "TIMESTAMP_LTZ", "value": "1704067200000000000"}
    });
    let bound = harness
        .try_exec_bound("SELECT ?", &bindings)
        .await
        .expect("TIMESTAMP_LTZ bind");
    let literal = harness
        .exec("SELECT CAST('2024-01-01 00:00:00.000000 +00:00' AS TIMESTAMP_LTZ)")
        .await;
    assert_eq!(bound.columns[0].wire_type, "timestamp_ltz");
    assert_eq!(rows(&bound), rows(&literal));

    let bound_text = harness
        .try_exec_bound(
            "SELECT TO_VARCHAR(?, 'YYYY-MM-DD HH24:MI:SS TZHTZM')",
            &bindings,
        )
        .await
        .expect("LTZ bind formatting");
    let literal_text = harness
        .exec(
            "SELECT TO_VARCHAR(CAST('2024-01-01 00:00:00.000000 +00:00' AS TIMESTAMP_LTZ), \
             'YYYY-MM-DD HH24:MI:SS TZHTZM')",
        )
        .await;
    assert_eq!(rows(&bound_text), rows(&literal_text));
}

/// A FIXED bind with an extreme exponent is rejected from its bounds before any
/// exponent zeros are materialised.
#[tokio::test]
async fn extreme_decimal_exponents_are_rejected_without_allocation() {
    let mut harness = Harness::new().await;
    for value in ["1e1000000000", "0e999999999", "1e-1000000000"] {
        let bindings = serde_json::json!({
            "1": {"type": "FIXED", "value": value}
        });
        let error = harness
            .try_exec_bound("SELECT ?", &bindings)
            .await
            .err()
            .unwrap_or_else(|| panic!("{value} must be rejected"));
        assert_eq!(error.code(), "100037", "{value}: {error}");
    }
}

/// Non-finite REAL binds in a TZ-table inline path become typed float casts,
/// matching the equivalent float literal.
#[tokio::test]
async fn non_finite_real_binds_work_in_tz_table_inserts() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_special (id INTEGER, ts TIMESTAMP_TZ, f DOUBLE)")
        .await;
    for (id, value) in [(1, "NaN"), (2, "Infinity"), (3, "-Infinity")] {
        let bindings = serde_json::json!({
            "1": {"type": "FIXED", "value": id.to_string()},
            "2": {"type": "REAL", "value": value}
        });
        harness
            .try_exec_bound(
                "INSERT INTO tz_special VALUES (?, '2024-01-01 10:00:00 +0100', ?)",
                &bindings,
            )
            .await
            .unwrap_or_else(|error| panic!("{value} bind: {error}"));
    }
    harness
        .exec(
            "INSERT INTO tz_special VALUES \
             (4, '2024-01-01 10:00:00 +0100', 'NaN'::DOUBLE), \
             (5, '2024-01-01 10:00:00 +0100', 'Infinity'::DOUBLE), \
             (6, '2024-01-01 10:00:00 +0100', '-Infinity'::DOUBLE)",
        )
        .await;
    let values = rows(
        &harness
            .exec("SELECT TO_VARCHAR(f) FROM tz_special ORDER BY id")
            .await,
    );
    assert_eq!(values[0], values[3]);
    assert_eq!(values[1], values[4]);
    assert_eq!(values[2], values[5]);
}

/// A typed TIMESTAMP_TZ bind whose encoded offset is not a real timezone offset
/// is a bind-value error, not a later temporal parse failure.
#[tokio::test]
async fn out_of_range_timestamp_tz_offsets_are_bind_errors() {
    let mut harness = Harness::new().await;
    for value in ["1704067200000000000 999999", "1704067200000000000 -999999"] {
        let bindings = serde_json::json!({
            "1": {"type": "TIMESTAMP_TZ", "value": value}
        });
        let error = harness
            .try_exec_bound("SELECT ?", &bindings)
            .await
            .err()
            .unwrap_or_else(|| panic!("{value} must be rejected"));
        assert_eq!(error.code(), "100037", "{value}: {error}");
        assert_eq!(error.sql_state(), "22018", "{value}: {error}");
        assert!(
            error
                .to_string()
                .starts_with(&format!("TIMESTAMP_TZ value '{value}'")),
            "{value}: {error}"
        );
    }
}
