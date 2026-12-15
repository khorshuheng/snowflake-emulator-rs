//! Multi-statement scenarios (DDL, DML, semi-structured) driven through the engine.
//!
//! Ported from `tests/connector/` where each of these paid a login plus one round
//! trip per statement. The wire-level halves of those tests (cursor.description
//! types, driver error mapping, rowcount) stay in Python.

use crate::common::{Harness, column_names, rows};

/// Compare one result cell, numerically for numbers.
fn same_cell(actual: &str, expected: &str) -> bool {
    if actual == expected {
        return true;
    }
    match (decimal_parts(actual), decimal_parts(expected)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// `(sign, integer digits, fraction without trailing zeros)` for a plain decimal.
fn decimal_parts(text: &str) -> Option<(bool, String, String)> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (integer, fraction) = match digits.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (digits, ""),
    };
    if integer.is_empty() || !integer.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if !fraction.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let integer = integer.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    Some((
        negative && !(integer.is_empty() && fraction.is_empty()),
        if integer.is_empty() {
            "0".to_string()
        } else {
            integer.to_string()
        },
        fraction.to_string(),
    ))
}

/// Replay one scenario: statements, and the rows each expected `fetchall` sees.
async fn replay(harness: &mut Harness, name: &str, steps: &[(&str, &[&[&str]])]) {
    for (sql, expected) in steps {
        let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("{name}: statement failed: {sql}\n  {error}");
        });
        if expected.is_empty() {
            continue;
        }
        let actual = rows(&result);
        assert_eq!(
            actual.len(),
            expected.len(),
            "{name}: {sql}\n  got {actual:?}\n  expected {expected:?}"
        );
        for (row, expected_row) in actual.iter().zip(expected.iter()) {
            assert_eq!(
                row.len(),
                expected_row.len(),
                "{name}: {sql}\n  got {actual:?}\n  expected {expected:?}"
            );
            for (cell, expected_cell) in row.iter().zip(expected_row.iter()) {
                assert!(
                    same_cell(cell, expected_cell),
                    "{name}: {sql}\n  got {actual:?}\n  expected {expected:?}"
                );
            }
        }
    }
}

/// `test_use_database_updates_session` from `test_core_compat.py`.
const USE_DATABASE_UPDATES_SESSION_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE DATABASE IF NOT EXISTS ALT_DB", &[]),
    ("USE DATABASE ALT_DB", &[]),
    ("CREATE TABLE t3 (a INT)", &[]),
    ("INSERT INTO t3 VALUES (5)", &[]),
    ("SELECT * FROM t3", &[&["5"]]),
];

#[tokio::test]
async fn use_database_updates_session() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_use_database_updates_session",
        USE_DATABASE_UPDATES_SESSION_STEPS,
    )
    .await;
}

/// `test_information_schema_row_count_tracks_dml` from `test_core_compat.py`.
const INFORMATION_SCHEMA_ROW_COUNT_TRACKS_DML_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE info_rc (a INT)", &[]),
    ("INSERT INTO info_rc VALUES (1), (2)", &[]),
    (
        "SELECT ROW_COUNT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'INFO_RC'",
        &[&["2"]],
    ),
    ("UPDATE info_rc SET a = a + 1", &[]),
    (
        "SELECT ROW_COUNT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'INFO_RC'",
        &[&["2"]],
    ),
    ("DELETE FROM info_rc", &[]),
    (
        "SELECT ROW_COUNT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'INFO_RC'",
        &[&["0"]],
    ),
];

#[tokio::test]
async fn information_schema_row_count_tracks_dml() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_information_schema_row_count_tracks_dml",
        INFORMATION_SCHEMA_ROW_COUNT_TRACKS_DML_STEPS,
    )
    .await;
}

/// `test_information_schema_reports_declared_types` from `test_semistructured.py`.
const INFORMATION_SCHEMA_REPORTS_DECLARED_TYPES_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE semi_schema (v VARIANT, o OBJECT, a ARRAY)",
        &[],
    ),
    (
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'SEMI_SCHEMA' ORDER BY ordinal_position",
        &[&["V", "VARIANT"], &["O", "OBJECT"], &["A", "ARRAY"]],
    ),
];

#[tokio::test]
async fn information_schema_reports_declared_types() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_information_schema_reports_declared_types",
        INFORMATION_SCHEMA_REPORTS_DECLARED_TYPES_STEPS,
    )
    .await;
}

/// `test_null_and_json_null_are_distinct` from `test_semistructured.py`.
const NULL_AND_JSON_NULL_ARE_DISTINCT_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE semi_null (id INT, v VARIANT)", &[]),
    ("INSERT INTO semi_null VALUES (1, NULL), (2, 'null')", &[]),
    (
        "SELECT id, v, v IS NULL, IS_NULL_VALUE(v) FROM semi_null ORDER BY id",
        &[&["1", "", "true", ""], &["2", "null", "false", "true"]],
    ),
];

#[tokio::test]
async fn null_and_json_null_are_distinct() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_null_and_json_null_are_distinct",
        NULL_AND_JSON_NULL_ARE_DISTINCT_STEPS,
    )
    .await;
}

/// `test_traversal_forms` from `test_semistructured.py`.
const TRAVERSAL_FORMS_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE semi_trav (v VARIANT)", &[]),
    (
        "INSERT INTO semi_trav VALUES ('{\n            \"salesperson\": {\"name\": \"Alice\"},\n            \"customer\": [{\"name\": \"Bob\", \"zip\": \"94987\"}],\n            \"company name\": {\"#perSquareInch\": 12}\n        }')",
        &[],
    ),
    (
        "SELECT v:salesperson.name AS a, v:'salesperson'.name AS b, v['salesperson']['name'] AS c, v[\"salesperson\"][\"name\"] AS d, v:customer[0].name AS e, v:\"company name\":\"#perSquareInch\" AS f FROM semi_trav",
        &[&[
            "\"Alice\"",
            "\"Alice\"",
            "\"Alice\"",
            "\"Alice\"",
            "\"Bob\"",
            "12",
        ]],
    ),
    ("SELECT v:Salesperson FROM semi_trav", &[&[""]]),
    (
        "SELECT v:missing, v:customer[9] FROM semi_trav",
        &[&["", ""]],
    ),
    (
        "SELECT GET_PATH(v, 'customer[0].zip') FROM semi_trav",
        &[&["\"94987\""]],
    ),
];

#[tokio::test]
async fn traversal_forms() {
    let mut harness = Harness::new().await;
    replay(&mut harness, "test_traversal_forms", TRAVERSAL_FORMS_STEPS).await;
}

/// `test_constructors_and_accessors` from `test_semistructured.py`.
const CONSTRUCTORS_AND_ACCESSORS_STEPS: &[(&str, &[&[&str]])] = &[
    (
        // OBJECT_CONSTRUCT_KEEP_NULL keeps a SQL-NULL value as a JSON null
        // [docs: `functions/object_construct_keep_null#usage-notes`]; the plain
        // constructor drops the pair.
        "SELECT OBJECT_CONSTRUCT('b', 1, 'a', 2), OBJECT_CONSTRUCT_KEEP_NULL('a', NULL, 'b', 1), ARRAY_CONSTRUCT(1, 'two'), OBJECT_KEYS(OBJECT_CONSTRUCT('b', 1, 'a', 2)), ARRAY_SIZE(ARRAY_CONSTRUCT(1, 2, 3))",
        &[&[
            "{\n  \"a\": 2,\n  \"b\": 1\n}",
            "{\n  \"a\": null,\n  \"b\": 1\n}",
            "[\n  1,\n  \"two\"\n]",
            "[\n  \"a\",\n  \"b\"\n]",
            "3",
        ]],
    ),
    // `1e2` is `100` once the notation is resolved, which is the value Snowflake
    // holds; a live account still reports it as `DOUBLE` because it keeps the
    // binary-double representation, which a text-only store cannot (see
    // docs/semi-structured-types.md "Remaining deviations").
    (
        "SELECT TYPEOF(PARSE_JSON('{\"a\":1}')), TYPEOF(PARSE_JSON('123.45')), TYPEOF(PARSE_JSON('1e2')), TYPEOF(PARSE_JSON('-7')), TYPEOF(PARSE_JSON('null'))",
        &[&["OBJECT", "DECIMAL", "INTEGER", "INTEGER", "NULL_VALUE"]],
    ),
    (
        "SELECT STRIP_NULL_VALUE(PARSE_JSON('null')), IS_OBJECT(PARSE_JSON('{}'))",
        &[&["", "true"]],
    ),
];

#[tokio::test]
async fn constructors_and_accessors() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_constructors_and_accessors",
        CONSTRUCTORS_AND_ACCESSORS_STEPS,
    )
    .await;
}

/// `test_left_lateral_flatten_and_predicates` from `test_semistructured.py`.
const LEFT_LATERAL_FLATTEN_AND_PREDICATES_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE flat_lateral (id INT, v VARIANT)",
        &[],
    ),
    (
        "INSERT INTO flat_lateral VALUES (1, '{\"name\": {\"first\": \"John\"}, \"tags\": [\"a\", \"b\"]}'), (2, '{\"name\": {\"first\": \"Jane\"}, \"tags\": []}')",
        &[],
    ),
    (
        "SELECT id, f.value::VARCHAR AS first FROM flat_lateral, LATERAL FLATTEN(INPUT => v, PATH => 'name') f ORDER BY id",
        &[&["1", "John"], &["2", "Jane"]],
    ),
    (
        "SELECT id, f.value FROM flat_lateral, LATERAL FLATTEN(INPUT => v, PATH => 'tags') f WHERE f.value = 'b'",
        &[&["1", "\"b\""]],
    ),
    (
        "SELECT id, COUNT(*) FROM flat_lateral, LATERAL FLATTEN(INPUT => v, PATH => 'tags', OUTER => TRUE) f GROUP BY id ORDER BY id",
        &[&["1", "2"], &["2", "1"]],
    ),
];

#[tokio::test]
async fn left_lateral_flatten_and_predicates() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_left_lateral_flatten_and_predicates",
        LEFT_LATERAL_FLATTEN_AND_PREDICATES_STEPS,
    )
    .await;
}

/// `test_flatten_chained_levels` from `test_semistructured.py`.
const FLATTEN_CHAINED_LEVELS_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE flat_chain (id INT, v VARIANT)",
        &[],
    ),
    (
        "INSERT INTO flat_chain VALUES (1, '{\"contact\": [{\"business\": [{\"type\": \"phone\", \"content\": \"555-1234\"}, {\"type\": \"email\", \"content\": \"j@example.com\"}]}]}')",
        &[],
    ),
    (
        "SELECT id, f1.value:type AS kind, f1.value:content::VARCHAR AS detail FROM flat_chain c, LATERAL FLATTEN(INPUT => c.v, PATH => 'contact') f, LATERAL FLATTEN(INPUT => f.value:business) f1 ORDER BY kind",
        &[
            &["1", "\"email\"", "j@example.com"],
            &["1", "\"phone\"", "555-1234"],
        ],
    ),
];

#[tokio::test]
async fn flatten_chained_levels() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_flatten_chained_levels",
        FLATTEN_CHAINED_LEVELS_STEPS,
    )
    .await;
}

/// `test_comparisons_are_json_aware` from `test_semistructured.py`.
const COMPARISONS_ARE_JSON_AWARE_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE cmp_t (v VARIANT, s VARCHAR)", &[]),
    (
        "INSERT INTO cmp_t VALUES ('{\"a\": \"x\", \"n\": 1}', 'x')",
        &[],
    ),
    (
        "SELECT v:a = s AS by_column, v:a = CAST('x' AS VARCHAR) AS by_cast, v:a = 'x' AS by_literal, v:a IN ('x', 'y') AS in_list, v:a NOT IN ('y') AS not_in, v:a LIKE 'x%' AS like_pattern, v:n = 1 AS number_eq, v:n = '1' AS number_vs_text, v:a <> s AS ne FROM cmp_t",
        &[&[
            "true", "true", "true", "true", "true", "true", "true", "false", "false",
        ]],
    ),
];

#[tokio::test]
async fn comparisons_are_json_aware() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_comparisons_are_json_aware",
        COMPARISONS_ARE_JSON_AWARE_STEPS,
    )
    .await;
}

/// `test_json_null_is_a_value_not_sql_null` from `test_semistructured.py`.
const JSON_NULL_IS_A_VALUE_NOT_SQL_NULL_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE json_null_t (v VARIANT)", &[]),
    (
        "INSERT INTO json_null_t VALUES ('{\"a\": null, \"b\": 1}')",
        &[],
    ),
    (
        "SELECT v:a IS NULL, TYPEOF(v:a), v:a::VARCHAR, v:missing IS NULL FROM json_null_t",
        &[&["false", "NULL_VALUE", "", "true"]],
    ),
    (
        "SELECT PARSE_JSON('null')::VARCHAR, PARSE_JSON('null') IS NULL",
        &[&["", "false"]],
    ),
];

#[tokio::test]
async fn json_null_is_a_value_not_sql_null() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_json_null_is_a_value_not_sql_null",
        JSON_NULL_IS_A_VALUE_NOT_SQL_NULL_STEPS,
    )
    .await;
}

/// `test_dynamic_and_double_quoted_bracket_keys` from `test_semistructured.py`.
const DYNAMIC_AND_DOUBLE_QUOTED_BRACKET_KEYS_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE dyn_keys (v VARIANT)", &[]),
    (
        "INSERT INTO dyn_keys VALUES ('{\"a b\": 1, \"x\": [10, 20]}')",
        &[],
    ),
    (
        "SELECT v[\"a b\"] AS dq, v['a b'] AS sq, v[\"x\"][1] AS ix FROM dyn_keys",
        &[&["1", "1", "20"]],
    ),
];

#[tokio::test]
async fn dynamic_and_double_quoted_bracket_keys() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_dynamic_and_double_quoted_bracket_keys",
        DYNAMIC_AND_DOUBLE_QUOTED_BRACKET_KEYS_STEPS,
    )
    .await;
}

/// `test_flatten_inside_insert_select_and_subquery` from `test_semistructured.py`.
const FLATTEN_INSIDE_INSERT_SELECT_AND_SUBQUERY_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE flat_src (id INT, v VARIANT)", &[]),
    (
        "INSERT INTO flat_src VALUES (1, '{\"a\": 1, \"b\": 2}')",
        &[],
    ),
    (
        "CREATE OR REPLACE TABLE flat_dst (k VARCHAR, val VARIANT)",
        &[],
    ),
    (
        "INSERT INTO flat_dst SELECT f.key, f.value FROM flat_src, LATERAL FLATTEN(INPUT => v) f",
        &[],
    ),
    (
        "SELECT * FROM flat_dst ORDER BY k",
        &[&["a", "1"], &["b", "2"]],
    ),
    (
        "SELECT x.k FROM (SELECT f.key AS k FROM flat_src, LATERAL FLATTEN(INPUT => v) f) x ORDER BY x.k",
        &[&["a"], &["b"]],
    ),
];

#[tokio::test]
async fn flatten_inside_insert_select_and_subquery() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_flatten_inside_insert_select_and_subquery",
        FLATTEN_INSIDE_INSERT_SELECT_AND_SUBQUERY_STEPS,
    )
    .await;
}

/// `test_get_rejects_negative_index` from `test_semistructured.py`.
const GET_REJECTS_NEGATIVE_INDEX_STEPS: &[(&str, &[&[&str]])] = &[(
    "SELECT GET(PARSE_JSON('[10, 20]'), -1), GET(PARSE_JSON('[10, 20]'), 1)",
    &[&["", "20"]],
)];

#[tokio::test]
async fn get_rejects_negative_index() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_get_rejects_negative_index",
        GET_REJECTS_NEGATIVE_INDEX_STEPS,
    )
    .await;
}

/// `test_column_defaults_are_applied` from `test_create_table.py`.
const COLUMN_DEFAULTS_ARE_APPLIED_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE default_t (id INT, qty INT DEFAULT 5, tag VARCHAR DEFAULT 'none')",
        &[],
    ),
    ("INSERT INTO default_t (id) VALUES (1)", &[]),
    ("INSERT INTO default_t (id, tag) VALUES (2, 'x')", &[]),
    (
        "SELECT * FROM default_t ORDER BY id",
        &[&["1", "5", "none"], &["2", "5", "x"]],
    ),
];

#[tokio::test]
async fn column_defaults_are_applied() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_column_defaults_are_applied",
        COLUMN_DEFAULTS_ARE_APPLIED_STEPS,
    )
    .await;
}

/// `test_create_table_clone_copies_rows` from `test_create_table.py`.
const CREATE_TABLE_CLONE_COPIES_ROWS_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE clone_src (a INT, b VARCHAR)", &[]),
    ("INSERT INTO clone_src VALUES (1, 'x'), (2, 'y')", &[]),
    ("CREATE OR REPLACE TABLE clone_dst CLONE clone_src", &[]),
    (
        "SELECT * FROM clone_dst ORDER BY a",
        &[&["1", "x"], &["2", "y"]],
    ),
    ("INSERT INTO clone_dst VALUES (3, 'z')", &[]),
    ("SELECT count(*) FROM clone_src", &[&["2"]]),
];

#[tokio::test]
async fn create_table_clone_copies_rows() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_create_table_clone_copies_rows",
        CREATE_TABLE_CLONE_COPIES_ROWS_STEPS,
    )
    .await;
}

/// A CTAS column takes its name from the select list, and live wants one: an
/// unaliased expression is `002022 (42601)` "Missing column specification", so
/// an expression column carries an alias.
const CTAS_EXPRESSION_COLUMN_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE named_t AS SELECT 1 AS one", &[]),
    ("SELECT * FROM named_t", &[&["1"]]),
];

#[tokio::test]
async fn ctas_expression_column() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "ctas_expression_column",
        CTAS_EXPRESSION_COLUMN_STEPS,
    )
    .await;
}

/// `test_ctas_timestamp_tz` from `test_create_table.py`.
const CTAS_TIMESTAMP_TZ_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE tz_ctas AS SELECT CAST('2024-01-01 00:00:00 +02:00' AS TIMESTAMP_TZ) AS ts",
        &[],
    ),
    (
        "SELECT TO_VARCHAR(ts) FROM tz_ctas",
        &[&["2024-01-01 00:00:00.000 +0200"]],
    ),
];

#[tokio::test]
async fn ctas_timestamp_tz() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_ctas_timestamp_tz",
        CTAS_TIMESTAMP_TZ_STEPS,
    )
    .await;
}

/// `test_ctas_respects_if_not_exists` from `test_create_table.py`.
const CTAS_RESPECTS_IF_NOT_EXISTS_STEPS: &[(&str, &[&[&str]])] = &[
    ("CREATE OR REPLACE TABLE ine_t AS SELECT 1 AS x", &[]),
    ("CREATE TABLE IF NOT EXISTS ine_t AS SELECT 2 AS x", &[]),
    ("SELECT * FROM ine_t", &[&["1"]]),
];

#[tokio::test]
async fn ctas_respects_if_not_exists() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_ctas_respects_if_not_exists",
        CTAS_RESPECTS_IF_NOT_EXISTS_STEPS,
    )
    .await;
}

/// `test_create_table_status_message` from `test_create_table.py`.
const CREATE_TABLE_STATUS_MESSAGE_STEPS: &[(&str, &[&[&str]])] = &[(
    "CREATE OR REPLACE TABLE status_t (a INT)",
    &[&["Table STATUS_T successfully created."]],
)];

#[tokio::test]
async fn create_table_status_message() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_create_table_status_message",
        CREATE_TABLE_STATUS_MESSAGE_STEPS,
    )
    .await;
}

/// `test_autoincrement_generates_values` from `test_create_table.py`.
const AUTOINCREMENT_GENERATES_VALUES_STEPS: &[(&str, &[&[&str]])] = &[
    (
        "CREATE OR REPLACE TABLE seq_t (id INT AUTOINCREMENT START 100 INCREMENT 5 ORDER, v INT)",
        &[],
    ),
    ("INSERT INTO seq_t (v) VALUES (1), (2)", &[]),
    ("INSERT INTO seq_t (v) SELECT v FROM seq_t", &[]),
    (
        "SELECT id FROM seq_t ORDER BY id",
        &[&["100"], &["105"], &["110"], &["115"]],
    ),
    ("DELETE FROM seq_t", &[]),
    ("INSERT INTO seq_t (v) VALUES (9)", &[]),
    ("SELECT id FROM seq_t", &[&["120"]]),
];

#[tokio::test]
async fn autoincrement_generates_values() {
    let mut harness = Harness::new().await;
    replay(
        &mut harness,
        "test_autoincrement_generates_values",
        AUTOINCREMENT_GENERATES_VALUES_STEPS,
    )
    .await;
}

#[tokio::test]
async fn table_statistics_follow_writes() {
    // `SHOW TABLES` and `INFORMATION_SCHEMA.TABLES` report row counts from a
    // sidecar that the write path refreshes: parsing every table's Delta
    // transaction log on each metadata query is what that sidecar avoids.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE stats_t (a INTEGER)")
        .await;

    async fn show_rows(harness: &mut Harness) -> String {
        let result = harness.exec("SHOW TABLES").await;
        rows(&result)
            .into_iter()
            .find(|row| row[1] == "STATS_T")
            .map(|row| row[7].clone())
            .unwrap_or_default()
    }
    assert_eq!(show_rows(&mut harness).await, "0");

    harness.exec("INSERT INTO stats_t VALUES (1), (2)").await;
    assert_eq!(show_rows(&mut harness).await, "2");

    harness.exec("DELETE FROM stats_t WHERE a = 1").await;
    assert_eq!(show_rows(&mut harness).await, "1");

    // The sidecar must not outlive a truncated or dropped table.
    harness.exec("TRUNCATE TABLE stats_t").await;
    assert_eq!(show_rows(&mut harness).await, "0");
    harness.exec("DROP TABLE stats_t").await;
    let result = harness.exec("SHOW TABLES").await;
    assert!(
        !rows(&result).iter().any(|row| row[1] == "STATS_T"),
        "a dropped table keeps no statistics"
    );
}

#[tokio::test]
async fn sequence_nextval_shapes() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE SEQUENCE s START = 1 INCREMENT = 2 ORDER")
        .await;

    // Each occurrence is a separate call, so two columns get two values.
    assert_eq!(
        rows(&harness.exec("SELECT s.NEXTVAL a, s.NEXTVAL b").await),
        [["1", "3"]]
    );
    assert_eq!(rows(&harness.exec("SELECT s.NEXTVAL AS n").await), [["5"]]);

    // One value per row of a set-based query, not one per statement.
    harness.exec("CREATE TABLE three_rows (x INT)").await;
    harness
        .exec("INSERT INTO three_rows VALUES (1), (2), (3)")
        .await;
    let mut many: Vec<String> = rows(&harness.exec("SELECT s.NEXTVAL AS n FROM three_rows").await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    many.sort_by_key(|value| value.parse::<i64>().unwrap());
    assert_eq!(many, ["7", "9", "11"]);

    // INSERT VALUES, INSERT SELECT and a column DEFAULT all reach the rewrite.
    harness.exec("CREATE TABLE ins (id NUMBER)").await;
    harness.exec("INSERT INTO ins VALUES (s.NEXTVAL)").await;
    assert_eq!(
        rows(&harness.exec("SELECT id FROM ins ORDER BY id").await),
        [["13"]]
    );
    harness
        .exec("INSERT INTO ins SELECT s.NEXTVAL FROM three_rows")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT id FROM ins ORDER BY id").await),
        [["13"], ["15"], ["17"], ["19"]]
    );

    harness
        .exec("CREATE TABLE dflt (id NUMBER DEFAULT s.NEXTVAL, sku VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO dflt (sku) VALUES ('a'), ('b')")
        .await;
    harness.exec("INSERT INTO dflt VALUES (DEFAULT, 'c')").await;
    let mut ids: Vec<String> = rows(&harness.exec("SELECT id FROM dflt ORDER BY sku").await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    ids.sort_by_key(|value| value.parse::<i64>().unwrap());
    assert_eq!(ids.len(), 3);
    assert_eq!(ids, ["21", "23", "25"]);

    // A table column named NEXTVAL is still an ordinary column.
    harness
        .exec("CREATE TABLE column_named_nextval (nextval NUMBER)")
        .await;
    harness
        .exec("INSERT INTO column_named_nextval VALUES (42)")
        .await;
    assert_eq!(
        rows(
            &harness
                .exec("SELECT column_named_nextval.nextval FROM column_named_nextval")
                .await
        ),
        [["42"]]
    );

    // A view body is expanded before the second rewrite pass, so a sequence
    // reference inside the view still produces a value per row.
    harness
        .exec("CREATE VIEW seq_view AS SELECT s.NEXTVAL AS n")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT n FROM seq_view").await),
        [["27"]]
    );

    // `TABLE(GETNEXTVAL(seq))` exposes `COLUMN1`/`NEXTVAL`, and joined with a
    // relation it generates one distinct value per joined row.
    harness
        .exec("CREATE SEQUENCE get_next ORDER START 1 INCREMENT 1")
        .await;
    let single = harness
        .exec("SELECT * FROM TABLE(GETNEXTVAL(get_next))")
        .await;
    assert_eq!(
        column_names(&single)
            .into_iter()
            .map(|name| name.to_uppercase())
            .collect::<Vec<_>>(),
        ["COLUMN1", "NEXTVAL"]
    );
    assert_eq!(rows(&single), [["", "1"]]);
    assert_eq!(
        rows(
            &harness
                .exec("SELECT s.NEXTVAL FROM TABLE(GETNEXTVAL(get_next)) s")
                .await
        ),
        [["2"]]
    );
    harness.exec("CREATE TABLE get_rows (x INT)").await;
    harness
        .exec("INSERT INTO get_rows VALUES (1), (2), (3)")
        .await;
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT x, s.NEXTVAL AS n FROM get_rows, \
                     TABLE(GETNEXTVAL(get_next)) s ORDER BY x"
                )
                .await
        ),
        [["1", "3"], ["2", "4"], ["3", "5"]]
    );
    assert_eq!(
        rows(
            &harness
                .exec("SELECT * FROM get_rows, TABLE(GETNEXTVAL(get_next)) s ORDER BY x")
                .await
        ),
        [["1", "", "6"], ["2", "", "7"], ["3", "", "8"]]
    );
}
