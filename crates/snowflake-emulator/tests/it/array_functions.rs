//! End-to-end array-function tests driving the engine (no HTTP layer).
//!
//! The unit tests in `engine::array_udf` cover the per-row semantics; these
//! cover the parts only visible after planning: literal rewriting, the
//! `to_variant` wrapping of SQL-typed element arguments, the aggregate
//! functions, `WITHIN GROUP (ORDER BY …)`, wire types, and `FLATTEN` over an
//! aggregate.

use crate::common::{Harness, rows as harness_rows};

/// The array tests need the shared harness plus wire types and error text, so
/// they wrap it rather than duplicating the engine setup.
struct ArrayHarness(Harness);

impl ArrayHarness {
    async fn new() -> Self {
        Self(Harness::new().await)
    }

    /// Rows of a query, flattened to one string per cell.
    async fn rows(&mut self, sql: &str) -> Vec<Vec<String>> {
        harness_rows(&self.0.exec(sql).await)
    }

    /// Single-column, single-row result.
    async fn value(&mut self, sql: &str) -> String {
        let rows = self.rows(sql).await;
        assert_eq!(rows.len(), 1, "{sql} should return one row");
        assert_eq!(rows[0].len(), 1, "{sql} should return one column");
        rows[0][0].clone()
    }

    /// The wire type Snowflake reports for a single-column query.
    async fn wire_type(&mut self, sql: &str) -> String {
        self.wire_types(sql).await.remove(0)
    }

    async fn wire_types(&mut self, sql: &str) -> Vec<String> {
        self.try_run(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"))
            .0
            .into_iter()
            .map(|(_, wire)| wire)
            .collect()
    }

    /// Column (name, wire type) pairs plus the rows, without panicking.
    async fn try_run(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<(String, String)>, Vec<Vec<String>>), String> {
        let result = self
            .0
            .try_exec(sql)
            .await
            .map_err(|error| error.to_string())?;
        let columns = result
            .columns
            .iter()
            .map(|column| (column.name.clone(), column.wire_type.clone()))
            .collect();
        Ok((columns, harness_rows(&result)))
    }

    async fn error(&mut self, sql: &str) -> String {
        self.0
            .try_exec(sql)
            .await
            .expect_err("statement should fail")
            .to_string()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_functions_match_the_documented_shapes() {
    let mut h = ArrayHarness::new().await;
    let cases: &[(&str, &str)] = &[
        ("SELECT ARRAY_CONSTRUCT()", "[]"),
        ("SELECT ARRAY_CONSTRUCT('1', 1)", "[\n  \"1\",\n  1\n]"),
        (
            "SELECT ARRAY_CONSTRUCT_COMPACT(NULL, 'hello', 3)",
            "[\n  \"hello\",\n  3\n]",
        ),
        (
            "SELECT ARRAY_CONSTRUCT_STRUCTURED(1, '1')",
            "[\n  1,\n  \"1\"\n]",
        ),
        ("SELECT ARRAY_SIZE(ARRAY_CONSTRUCT(1,2,3))", "3"),
        (
            "SELECT ARRAY_APPEND(ARRAY_CONSTRUCT(1,2), 3)",
            "[\n  1,\n  2,\n  3\n]",
        ),
        (
            "SELECT ARRAY_PREPEND(ARRAY_CONSTRUCT(1,2), 0)",
            "[\n  0,\n  1,\n  2\n]",
        ),
        ("SELECT ARRAY_CAT([1], [2,3])", "[\n  1,\n  2,\n  3\n]"),
        ("SELECT ARRAY_COMPACT([10, NULL, 30])", "[\n  10,\n  30\n]"),
        (
            "SELECT ARRAY_DISTINCT(['A','A','B',NULL,NULL])",
            "[\n  \"A\",\n  \"B\",\n  null\n]",
        ),
        ("SELECT ARRAY_UNIQUE([1,1,2])", "[\n  1,\n  2\n]"),
        (
            "SELECT ARRAY_UNIQUE(['A','A','B',NULL,NULL])",
            "[\n  \"A\",\n  \"B\",\n  null\n]",
        ),
        ("SELECT ARRAY_UNIQUE([])", "[]"),
        (
            "SELECT ARRAY_UNIQUE(['表','表','a'])",
            "[\n  \"表\",\n  \"a\"\n]",
        ),
        ("SELECT ARRAY_FLATTEN([[1,2],[3]])", "[\n  1,\n  2,\n  3\n]"),
        ("SELECT ARRAY_FLATTEN([], 2)", "[]"),
        (
            "SELECT ARRAY_FLATTEN([[1],[2],[3]], 2)",
            "[\n  1,\n  2,\n  3\n]",
        ),
        ("SELECT ARRAY_FLATTEN([[1],[2]], 1)", "[\n  1,\n  2\n]"),
        (
            "SELECT ARRAY_FLATTEN([[[1,2]],[[3]]], 2)",
            "[\n  1,\n  2,\n  3\n]",
        ),
        ("SELECT ARRAY_FLATTEN([[[1]]], 1)", "[\n  [\n    1\n  ]\n]"),
        (
            "SELECT ARRAY_FLATTEN([[1,2],[3]], 10)",
            "[\n  1,\n  2,\n  3\n]",
        ),
        ("SELECT ARRAY_FLATTEN([1,2,3], 2)", "[\n  1,\n  2,\n  3\n]"),
        ("SELECT ARRAY_EXCEPT([1,1,1], [1])", "[\n  1,\n  1\n]"),
        ("SELECT ARRAY_INTERSECTION([1,1,2], [1])", "[\n  1\n]"),
        ("SELECT ARRAY_FLATTEN([[1,2],[3]])", "[\n  1,\n  2,\n  3\n]"),
        (
            "SELECT ARRAY_GENERATE_RANGE(0, 16, 5)",
            "[\n  0,\n  5,\n  10,\n  15\n]",
        ),
        (
            "SELECT ARRAY_GENERATE_RANGE(0, -16, -5)",
            "[\n  0,\n  -5,\n  -10,\n  -15\n]",
        ),
        (
            "SELECT ARRAY_INSERT([0,1,2,3], 2, 'hello')",
            "[\n  0,\n  1,\n  \"hello\",\n  2,\n  3\n]",
        ),
        (
            "SELECT ARRAY_INSERT([0,1,2,3], -1, 'hello')",
            "[\n  0,\n  1,\n  2,\n  \"hello\",\n  3\n]",
        ),
        ("SELECT ARRAY_MAX([20,0,NULL,10])", "20"),
        ("SELECT ARRAY_MIN([20,0,NULL,10])", "0"),
        ("SELECT ARRAY_POSITION(9, [1,9])", "1"),
        ("SELECT ARRAY_REMOVE([1,5,'5'], 5)", "[\n  1,\n  \"5\"\n]"),
        ("SELECT ARRAY_REMOVE_AT([2,5,7], -1)", "[\n  2,\n  5\n]"),
        (
            "SELECT ARRAY_REPEAT('x', 3)",
            "[\n  \"x\",\n  \"x\",\n  \"x\"\n]",
        ),
        ("SELECT ARRAY_REVERSE([1,2,3])", "[\n  3,\n  2,\n  1\n]"),
        (
            "SELECT ARRAY_SLICE([0,1,2,3,4,5,6], 1, 3)",
            "[\n  1,\n  2\n]",
        ),
        (
            "SELECT ARRAY_SLICE([0,1,2,3,4,5,6], -2, 7)",
            "[\n  5,\n  6\n]",
        ),
        ("SELECT ARRAY_SORT([3,1,2])", "[\n  1,\n  2,\n  3\n]"),
        ("SELECT ARRAY_SORT([3,1,2], FALSE)", "[\n  3,\n  2,\n  1\n]"),
        (
            "SELECT ARRAY_SORT([3,NULL,1], TRUE, TRUE)",
            "[\n  null,\n  1,\n  3\n]",
        ),
        (
            "SELECT ARRAYS_TO_OBJECT(['a','b'], [1,2])",
            "{\n  \"a\": 1,\n  \"b\": 2\n}",
        ),
        (
            "SELECT ARRAYS_ZIP([1,2,3], ['one'])",
            "[\n  {\n    \"$1\": 1,\n    \"$2\": \"one\"\n  },\n  {\n    \"$1\": 2,\n    \"$2\": null\n  },\n  {\n    \"$1\": 3,\n    \"$2\": null\n  }\n]",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(&h.value(sql).await, expected, "{sql}");
    }

    for (sql, expected) in [
        ("SELECT ARRAY_CONTAINS('a', ARRAY_CONSTRUCT('a'))", "true"),
        ("SELECT ARRAY_CONTAINS(5, [5.00])", "true"),
        ("SELECT ARRAY_CONTAINS('5', ['\"5\"'])", "false"),
        ("SELECT ARRAYS_OVERLAP([1,2], [2,3])", "true"),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wire_types_follow_the_snowflake_shape() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        ("SELECT ARRAY_CONSTRUCT(1)", "array"),
        ("SELECT ARRAY_UNIQUE([1,1])", "array"),
        ("SELECT ARRAY_FLATTEN([[1],[2]], 2)", "array"),
        ("SELECT ARRAY_SORT([3,1])", "array"),
        ("SELECT ARRAYS_TO_OBJECT(['a'], [1])", "object"),
        ("SELECT ARRAY_MAX([1])", "variant"),
        ("SELECT ARRAY_SIZE([1,2])", "fixed"),
        ("SELECT ARRAY_POSITION(1, [1])", "fixed"),
        ("SELECT ARRAY_CONTAINS(1, [1])", "boolean"),
        ("SELECT ARRAYS_OVERLAP([1], [1])", "boolean"),
        ("SELECT ARRAY_AGG(x) FROM (SELECT 1 x)", "array"),
        (
            "SELECT ARRAY_SUM(a) FROM (SELECT ARRAY_CONSTRUCT(1.5) a)",
            "array",
        ),
    ] {
        assert_eq!(h.wire_type(sql).await, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn null_and_non_array_inputs_yield_null() {
    let mut h = ArrayHarness::new().await;
    for sql in [
        "SELECT ARRAY_SIZE(NULL)",
        "SELECT ARRAY_SIZE('not an array')",
        "SELECT ARRAY_APPEND(NULL, 1)",
        "SELECT ARRAY_CAT([1], NULL)",
        "SELECT ARRAY_DISTINCT(NULL)",
        "SELECT ARRAY_UNIQUE(NULL)",
        "SELECT ARRAY_UNIQUE('not an array')",
        "SELECT ARRAY_SLICE(NULL, 0, 1)",
        "SELECT ARRAY_SORT(NULL)",
        "SELECT ARRAY_REMOVE_AT([1,2], NULL)",
        "SELECT ARRAY_REPEAT('x', NULL)",
        "SELECT ARRAYS_OVERLAP([1], NULL)",
        "SELECT ARRAYS_ZIP([1], NULL)",
        "SELECT ARRAY_FLATTEN([[1], NULL])",
        "SELECT ARRAY_FLATTEN(NULL, 2)",
        "SELECT ARRAY_FLATTEN([[1], NULL], 2)",
        "SELECT ARRAY_MIN(NULL)",
    ] {
        let (_, rows) = h.try_run(sql).await.expect(sql);
        assert_eq!(rows, vec![vec![String::new()]], "{sql} should be NULL");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn array_literals_become_semi_structured_text() {
    let mut h = ArrayHarness::new().await;
    assert_eq!(h.value("SELECT [1,2,3]").await, "[\n  1,\n  2,\n  3\n]");
    assert_eq!(h.value("SELECT [1,2]::ARRAY").await, "[\n  1,\n  2\n]");
    assert_eq!(h.value("SELECT '[1,2]'::ARRAY").await, "[\n  1,\n  2\n]");
    assert_eq!(h.value("SELECT ARRAY_SIZE([1,2,3])").await, "3");
    // Nested literals keep their shape.
    assert_eq!(
        h.value("SELECT [[1],[2]]").await,
        "[\n  [\n    1\n  ],\n  [\n    2\n  ]\n]"
    );
    assert!(
        h.error("SELECT '{\"a\":1}'::ARRAY")
            .await
            .contains("cannot be inserted into a column of type ARRAY")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn variant_elements_keep_their_json_type() {
    let mut h = ArrayHarness::new().await;
    // `PARSE_JSON('null')` is a JSON null, not the string "null".
    assert_eq!(
        h.value("SELECT ARRAY_CONSTRUCT(PARSE_JSON('null'))").await,
        "[\n  null\n]"
    );
    assert_eq!(
        h.value("SELECT ARRAY_APPEND(ARRAY_CONSTRUCT(1), PARSE_JSON('null'))")
            .await,
        "[\n  1,\n  null\n]"
    );
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(PARSE_JSON('null'), ARRAY_CONSTRUCT(PARSE_JSON('null')))")
            .await,
        "true"
    );
    // A JSON string stays a string even when it looks like a number.
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(PARSE_JSON('\"5\"'), ARRAY_CONSTRUCT(5))")
            .await,
        "false"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn variant_columns_flow_into_array_functions() {
    let mut h = ArrayHarness::new().await;
    h.rows("CREATE TABLE events (v VARIANT)").await;
    h.rows("INSERT INTO events VALUES ('{\"tags\":[\"a\",\"b\"],\"id\":7,\"nothing\":null}')")
        .await;
    assert_eq!(h.value("SELECT ARRAY_SIZE(v:tags) FROM events").await, "2");
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(v:id, v:tags) FROM events")
            .await,
        "false"
    );
    assert_eq!(
        h.value("SELECT ARRAY_POSITION('b', v:tags) FROM events")
            .await,
        "1"
    );
    assert_eq!(
        h.value("SELECT ARRAY_APPEND(v:tags, 'c') FROM events")
            .await,
        "[\n  \"a\",\n  \"b\",\n  \"c\"\n]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregates_follow_the_documented_order_and_null_rules() {
    let mut h = ArrayHarness::new().await;
    let source = "(SELECT 1 x UNION ALL SELECT 3 UNION ALL SELECT 2)";
    assert_eq!(
        h.value(&format!(
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) FROM {source}"
        ))
        .await,
        "[\n  1,\n  2,\n  3\n]"
    );
    assert_eq!(
        h.value(&format!(
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x DESC) FROM {source}"
        ))
        .await,
        "[\n  3,\n  2,\n  1\n]"
    );
    assert_eq!(
        h.value(&format!("SELECT ARRAY_AGG(x ORDER BY x) FROM {source}"))
            .await,
        "[\n  1,\n  2,\n  3\n]"
    );
    assert_eq!(
        h.value("SELECT ARRAY_AGG(x) FROM (SELECT 1 x WHERE 1 = 0)")
            .await,
        "[]"
    );
    // NULL values are omitted.
    assert_eq!(
        h.value("SELECT ARRAY_AGG(x) FROM (SELECT 1 x UNION ALL SELECT NULL)")
            .await,
        "[\n  1\n]"
    );
    assert_eq!(
        h.value(
            // Without WITHIN GROUP the order of the elements is unspecified, so
            // every multi-element assertion here pins one.
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY x) FROM (SELECT 1 x UNION ALL SELECT 1 UNION ALL SELECT 2)"
        )
        .await,
        "[\n  1,\n  2\n]"
    );
    assert_eq!(
        h.value(
            "SELECT ARRAY_SORT(ARRAY_UNIQUE_AGG(x)) FROM (SELECT 1 x UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT NULL)"
        )
        .await,
        "[\n  1,\n  2\n]"
    );
    // Multiset semantics: the largest number of copies in one input array wins.
    assert_eq!(
        h.value(
            "SELECT ARRAY_SORT(ARRAY_UNION_AGG(x)) FROM (SELECT ARRAY_CONSTRUCT(1,2) x UNION ALL SELECT ARRAY_CONSTRUCT(2,3))"
        )
        .await,
        "[\n  1,\n  2,\n  3\n]"
    );
    assert_eq!(
        h.value(
            "SELECT ARRAY_SUM(a) FROM (SELECT ARRAY_CONSTRUCT(1.0,2.0) a UNION ALL SELECT ARRAY_CONSTRUCT(3.0,4.0))"
        )
        .await,
        // Numbers render canonically (`1.0` is `1`).
        "[\n  4,\n  6\n]"
    );
    // GROUP BY, and the window form Snowflake documents.
    let grouped = h
        .rows(
            "SELECT g, ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) FROM (SELECT 1 g, 'a' x UNION ALL SELECT 1, 'b' UNION ALL SELECT 2, 'c') GROUP BY g ORDER BY g",
        )
        .await;
    assert_eq!(
        grouped,
        vec![
            vec!["1".to_string(), "[\n  \"a\",\n  \"b\"\n]".to_string()],
            vec!["2".to_string(), "[\n  \"c\"\n]".to_string()],
        ]
    );
    let window = h
        .rows("SELECT ARRAY_SORT(ARRAY_UNIQUE_AGG(x) OVER (PARTITION BY g)) FROM (SELECT 1 g, 1 x UNION ALL SELECT 1, 2)")
        .await;
    assert_eq!(
        window,
        vec![
            vec!["[\n  1,\n  2\n]".to_string()],
            vec!["[\n  1,\n  2\n]".to_string()]
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn flatten_reads_aggregate_and_function_results() {
    let mut h = ArrayHarness::new().await;
    // The generated derived table must carry an alias, or the qualifier is
    // rejected as "Invalid qualifier __sf_base".
    let rows = h
        .rows(
            "SELECT f.value FROM (SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) a FROM (SELECT 1 x UNION ALL SELECT 2)), LATERAL FLATTEN(INPUT => a) f",
        )
        .await;
    assert_eq!(rows, vec![vec!["1".to_string()], vec!["2".to_string()]]);
    let rows = h
        .rows("SELECT f.value FROM TABLE(FLATTEN(INPUT => ARRAY_CONSTRUCT('a','b'))) f")
        .await;
    assert_eq!(
        rows,
        vec![vec!["\"a\"".to_string()], vec!["\"b\"".to_string()]]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn documented_argument_errors_are_reported() {
    let mut h = ArrayHarness::new().await;
    assert!(
        h.error("SELECT ARRAY_FLATTEN([1,2])")
            .await
            .contains("requires an ARRAY of ARRAYs")
    );
    for (sql, expected) in [
        ("SELECT ARRAY_FLATTEN([[1]], 0)", "between 1 and 10"),
        ("SELECT ARRAY_FLATTEN([[1]], 11)", "between 1 and 10"),
        (
            "SELECT ARRAY_FLATTEN([[1]], 1 + 0)",
            "constant between 1 and 10",
        ),
        (
            "SELECT ARRAY_FLATTEN([[1]], n) FROM (SELECT 1 n)",
            "constant between 1 and 10",
        ),
        (
            "SELECT ARRAY_FLATTEN([[1]], 2, 3)",
            "takes an array, and optionally a constant depth",
        ),
    ] {
        let error = h.error(sql).await;
        assert!(error.contains(expected), "{sql}\n  got {error}");
    }
    assert!(
        h.error("SELECT ARRAY_GENERATE_RANGE(0, 5, 0)")
            .await
            .contains("step cannot be 0")
    );
    assert!(
        h.error("SELECT ARRAYS_TO_OBJECT(['a'], [1,2])")
            .await
            .contains("unequal lengths")
    );
    assert!(
        h.error("SELECT ARRAYS_TO_OBJECT([1], [2])")
            .await
            .contains("does not have string type")
    );
    assert!(
        h.error(
            "SELECT ARRAY_SUM(a) FROM (SELECT ARRAY_CONSTRUCT(1) a UNION ALL SELECT ARRAY_CONSTRUCT(1,2))"
        )
        .await
        .contains("mismatched lengths")
    );
    assert!(
        h.error("SELECT ARRAY_SIZE()")
            .await
            .to_ascii_lowercase()
            .contains("array_size")
    );
    // `BITMAP_TO_ARRAY` reads a value produced by `BITMAP_CONSTRUCT_AGG`, so a
    // plain string is not a bitmap.
    assert!(
        h.error("SELECT BITMAP_TO_ARRAY('x')")
            .await
            .contains("must be a BINARY value")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_select_keeps_array_values_and_types() {
    let mut h = ArrayHarness::new().await;
    h.rows("CREATE TABLE dst (a ARRAY, b BOOLEAN)").await;
    h.rows("INSERT INTO dst SELECT ARRAY_SORT([3,1]), ARRAY_CONTAINS('a', ['a'])")
        .await;
    let (columns, rows) = h.try_run("SELECT a, b FROM dst").await.unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|(_, wire)| wire.clone())
            .collect::<Vec<_>>(),
        vec!["array".to_string(), "boolean".to_string()]
    );
    assert_eq!(
        rows,
        vec![vec!["[\n  1,\n  3\n]".to_string(), "true".to_string()]]
    );
}

/// A semi-structured value written to a typed column is converted, not stored
/// as its JSON text.
///
/// Probed on a live account: `INSERT … SELECT` of `PARSE_JSON(…):a` stores the
/// unquoted string, the number, the date, and a JSON null as SQL NULL, while an
/// `OBJECT`/`ARRAY` value is refused. The coercion is the `::` cast's, which
/// `sql-reference/data-type-conversion` lists as coercible for VARIANT and
/// `sql-reference/sql/insert` applies to an inserted value.
#[tokio::test(flavor = "multi_thread")]
async fn semi_structured_values_convert_to_the_column_type() {
    let mut h = ArrayHarness::new().await;
    h.0.exec(
        "CREATE TABLE converted (s VARCHAR, n NUMBER(10,2), i INTEGER, f DOUBLE, \
         b BOOLEAN, d DATE, t TIME, ts TIMESTAMP_NTZ)",
    )
    .await;
    h.0.exec(
        "INSERT INTO converted SELECT \
           PARSE_JSON('{\"a\":\"Bob\"}'):a, PARSE_JSON('{\"a\":\"42\"}'):a, \
           PARSE_JSON('{\"a\":7}'):a, PARSE_JSON('{\"a\":1.5}'):a, \
           PARSE_JSON('{\"a\":\"true\"}'):a, PARSE_JSON('{\"a\":\"2024-01-02\"}'):a, \
           PARSE_JSON('{\"a\":\"03:04:05\"}'):a, \
           PARSE_JSON('{\"a\":\"2024-01-02 03:04:05\"}'):a",
    )
    .await;
    assert_eq!(
        h.rows("SELECT s, LENGTH(s), n, i, f, b, d, t, ts FROM converted")
            .await,
        vec![[
            "Bob".to_string(),
            "3".to_string(),
            "42.00".to_string(),
            "7".to_string(),
            "1.5".to_string(),
            "true".to_string(),
            "2024-01-02".to_string(),
            "03:04:05".to_string(),
            "2024-01-02T03:04:05".to_string(),
        ]]
    );

    // A document keeps its JSON text, a variant string loses its quotes, and a
    // JSON null becomes SQL NULL — what `TO_VARCHAR` gives a VARIANT.
    h.0.exec("CREATE TABLE texts (c VARCHAR)").await;
    for value in ["\"q\"", "{\"x\":1}", "[1,2]", "null"] {
        h.0.exec(&format!(
            "INSERT INTO texts SELECT PARSE_JSON('{{\"a\":{value}}}'):a"
        ))
        .await;
    }
    // A table read has no inherent order.
    let mut texts = h.rows("SELECT c, c IS NULL FROM texts").await;
    texts.sort();
    assert_eq!(
        texts,
        vec![
            vec!["".to_string(), "true".to_string()],
            vec!["[1,2]".to_string(), "false".to_string()],
            vec!["q".to_string(), "false".to_string()],
            vec!["{\"x\":1}".to_string(), "false".to_string()],
        ]
    );

    // A declared length still fails the write rather than truncating.
    h.0.exec("CREATE TABLE sized (c VARCHAR(10))").await;
    let error =
        h.0.try_exec("INSERT INTO sized SELECT PARSE_JSON('{\"a\":\"xxxxxxxxxxxxx\"}'):a")
            .await
            .expect_err("the value is longer than the column");
    assert_eq!(error.code(), "100078", "{error}");

    // `v:a` is VARIANT whatever it holds, so a whole VARIANT column read into a
    // text column keeps the document text.
    h.0.exec("CREATE TABLE src (v VARIANT)").await;
    h.0.exec("INSERT INTO src SELECT PARSE_JSON('{\"a\":\"Alice\"}')")
        .await;
    h.0.exec("CREATE TABLE dst (c VARCHAR)").await;
    h.0.exec("INSERT INTO dst SELECT v FROM src").await;
    assert_eq!(h.rows("SELECT c FROM dst").await[0][0], "{\"a\":\"Alice\"}");
}

/// A semi-structured value the target type cannot read is `100071 (22000)`, not
/// SQL NULL. Live answers `Failed to cast variant value "abc" to FIXED` for the
/// cast and for the same value written to a column; `FIXED`, `REAL`, `BOOLEAN`,
/// `DATE`, `TIME` and `TIMESTAMP_NTZ` are its own spellings of the target.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_variant_is_a_cast_error() {
    let mut h = ArrayHarness::new().await;
    for (target, value, message) in [
        ("NUMBER", "abc", "to FIXED"),
        ("INTEGER", "abc", "to FIXED"),
        ("DOUBLE", "abc", "to REAL"),
        ("BOOLEAN", "maybe", "to BOOLEAN"),
        ("DATE", "not-a-date", "to DATE"),
        ("TIME", "nope", "to TIME"),
        ("TIMESTAMP_NTZ", "nope", "to TIMESTAMP_NTZ"),
    ] {
        h.0.exec(&format!("CREATE OR REPLACE TABLE e (c {target})"))
            .await;
        let sql = format!(r#"INSERT INTO e SELECT PARSE_JSON('{{"a":"{value}"}}'):a"#);
        let error = h.0.try_exec(&sql).await.expect_err(&sql);
        assert_eq!(error.code(), "100071", "{sql}: {error}");
        assert_eq!(error.sql_state(), "22000", "{sql}: {error}");
        assert!(
            error.to_string().contains(&format!(
                r#"Failed to cast variant value "{value}" {message}"#
            )),
            "{sql}: {error}"
        );
        assert!(
            h.rows("SELECT COUNT(*) FROM e").await[0][0] == "0",
            "a refused value must not be stored: {sql}"
        );
    }

    // The `::` cast is the same conversion.
    let error =
        h.0.try_exec(r#"SELECT PARSE_JSON('{"a":{"x":1}}'):a::NUMBER"#)
            .await
            .expect_err("a container has no numeric value");
    assert_eq!(error.code(), "100071", "{error}");
    assert!(
        error
            .to_string()
            .contains(r#"Failed to cast variant value {"x":1} to FIXED"#),
        "{error}"
    );
    // ... and a JSON null is still NULL, not an error.
    assert_eq!(
        h.value(r#"SELECT PARSE_JSON('{"a":null}'):a::NUMBER"#)
            .await,
        ""
    );
    // A boolean variant converts to 1/0, and a JSON integer reads as an epoch.
    assert_eq!(
        h.rows(r#"SELECT PARSE_JSON('{"a":true}'):a::NUMBER, PARSE_JSON('{"a":false}'):a::DOUBLE"#)
            .await,
        vec![vec!["1".to_string(), "0.0".to_string()]]
    );
    assert_eq!(
        h.value(r#"SELECT PARSE_JSON('{"a":1}'):a::TIMESTAMP_NTZ"#)
            .await,
        "1970-01-01T00:00:01"
    );
    // A variant string reads as text, trimmed.
    assert_eq!(
        h.value(r#"SELECT PARSE_JSON('{"a":" 42 "}'):a::NUMBER"#)
            .await,
        "42"
    );
}

/// A reference to a *projection* keeps the type of the expression behind it, so
/// the conversion reaches a derived table, a CTE, a view and a wildcard over
/// them. Live converts each of these the same way.
#[tokio::test(flavor = "multi_thread")]
async fn semi_structured_writes_convert_through_relations() {
    let mut h = ArrayHarness::new().await;

    // A derived table, aliased and bare.
    assert_eq!(
        h.value(r#"SELECT x::VARCHAR FROM (SELECT PARSE_JSON('{"a":"Bob"}'):a AS x)"#)
            .await,
        "Bob"
    );
    h.0.exec("CREATE TABLE derived (c VARCHAR)").await;
    h.0.exec(r#"INSERT INTO derived SELECT x FROM (SELECT PARSE_JSON('{"a":"Derived"}'):a AS x)"#)
        .await;
    assert_eq!(h.rows("SELECT c FROM derived").await[0][0], "Derived");

    // A CTE, with and without a renamed column list.
    h.0.exec("CREATE TABLE from_cte (c VARCHAR)").await;
    h.0.exec(
        r#"INSERT INTO from_cte WITH s (y) AS (SELECT PARSE_JSON('{"a":"Cte"}'):a) SELECT y FROM s"#,
    )
    .await;
    assert_eq!(h.rows("SELECT c FROM from_cte").await[0][0], "Cte");

    // A wildcard re-exposes what the relation below it holds.
    h.0.exec("CREATE TABLE wild (c VARCHAR)").await;
    h.0.exec(
        r#"INSERT INTO wild SELECT x FROM (SELECT * FROM (SELECT PARSE_JSON('{"a":"Nested"}'):a AS x))"#,
    )
    .await;
    assert_eq!(h.rows("SELECT c FROM wild").await[0][0], "Nested");

    // A view's output column.
    h.0.exec("CREATE TABLE view_base (v VARIANT)").await;
    h.0.exec(r#"INSERT INTO view_base SELECT PARSE_JSON('{"a":"View"}')"#)
        .await;
    h.0.exec("CREATE VIEW view_out AS SELECT v:a AS c FROM view_base")
        .await;
    h.0.exec("CREATE TABLE from_view (c VARCHAR)").await;
    h.0.exec("INSERT INTO from_view SELECT c FROM view_out")
        .await;
    assert_eq!(h.rows("SELECT c FROM from_view").await[0][0], "View");

    // A row-generating function's column: `FLATTEN`'s `VALUE` is VARIANT, in both
    // spellings (`TABLE(FLATTEN(…))` and `LATERAL FLATTEN(…)`).
    h.0.exec("CREATE TABLE from_flatten (c VARCHAR, n NUMBER)")
        .await;
    h.0.exec(
        r#"INSERT INTO from_flatten SELECT f.value, f.value FROM TABLE(FLATTEN(INPUT => PARSE_JSON('[1,2]'))) f"#,
    )
    .await;
    assert_eq!(
        h.rows("SELECT c, n FROM from_flatten ORDER BY n").await,
        vec![
            vec!["1".to_string(), "1".to_string()],
            vec!["2".to_string(), "2".to_string()],
        ]
    );
    h.0.exec("CREATE TABLE flatten_src (v VARIANT)").await;
    h.0.exec(r#"INSERT INTO flatten_src SELECT PARSE_JSON('{"a":"lat"}')"#)
        .await;
    h.0.exec("CREATE TABLE from_lateral (c VARCHAR)").await;
    h.0.exec(
        "INSERT INTO from_lateral SELECT f.value FROM flatten_src s, \
         LATERAL FLATTEN(input => s.v) f",
    )
    .await;
    assert_eq!(h.rows("SELECT c FROM from_lateral").await[0][0], "lat");

    // A qualifier decides on its own: a sibling relation's same-named column
    // keeps its own type.
    h.0.exec("CREATE TABLE qualified (num NUMBER, txt VARCHAR)")
        .await;
    h.0.exec(
        r#"INSERT INTO qualified SELECT b.x, a.x FROM (SELECT PARSE_JSON('{"a":"Bob"}'):a AS x) a
             JOIN (SELECT 42 AS x) b ON TRUE"#,
    )
    .await;
    assert_eq!(
        h.rows("SELECT num, txt FROM qualified").await,
        vec![vec!["42".to_string(), "Bob".to_string()]]
    );

    // An offset-bearing timestamp written from a derived column keeps the offset
    // the text carries, and the session's when it carries none.
    h.0.exec("ALTER SESSION SET TIMEZONE = 'America/New_York'")
        .await;
    h.0.exec("CREATE TABLE zoned (id INTEGER, t TIMESTAMP_TZ)")
        .await;
    h.0.exec(
        r#"INSERT INTO zoned SELECT 1, t FROM (SELECT PARSE_JSON('{"a":"2024-01-02 03:04:05"}'):a AS t)"#,
    )
    .await;
    h.0.exec(
        r#"INSERT INTO zoned SELECT 2, t FROM (SELECT PARSE_JSON('{"a":"2024-01-02 03:04:05 +02:00"}'):a AS t)"#,
    )
    .await;
    assert_eq!(
        h.rows("SELECT TO_VARCHAR(t) FROM zoned ORDER BY id").await,
        vec![
            vec!["2024-01-02 03:04:05.000 -0500".to_string()],
            vec!["2024-01-02 03:04:05.000 +0200".to_string()],
        ]
    );
}

/// `TIMESTAMP_TZ` keeps the offset the value was written with (`+02:00` stays,
/// and a value without one takes the session's), while `TIMESTAMP_LTZ` stores the
/// instant. Both match what the same text does through a literal.
#[tokio::test(flavor = "multi_thread")]
async fn offset_timestamps_keep_their_offset() {
    let mut h = ArrayHarness::new().await;
    h.0.exec("ALTER SESSION SET TIMEZONE = 'America/New_York'")
        .await;
    h.0.exec("CREATE TABLE zones (id INTEGER, t TIMESTAMP_TZ, l TIMESTAMP_LTZ, ts TIMESTAMP_NTZ)")
        .await;
    h.0.exec(
        r#"INSERT INTO zones SELECT 1, PARSE_JSON('{"a":"2024-01-02 03:04:05"}'):a,
             PARSE_JSON('{"a":"2024-01-02 03:04:05"}'):a,
             PARSE_JSON('{"a":"2024-01-02 03:04:05"}'):a"#,
    )
    .await;
    h.0.exec(
        r#"INSERT INTO zones SELECT 2, PARSE_JSON('{"a":"2024-01-02 03:04:05 +02:00"}'):a,
             PARSE_JSON('{"a":"2024-01-02 03:04:05 +02:00"}'):a,
             PARSE_JSON('{"a":"2024-01-02 03:04:05 +02:00"}'):a"#,
    )
    .await;
    // The literal path, as the reference: the conversion must agree with it.
    h.0.exec(
        "INSERT INTO zones VALUES (3, '2024-01-02 03:04:05', '2024-01-02 03:04:05',
                                  '2024-01-02 03:04:05')",
    )
    .await;
    h.0.exec(
        "INSERT INTO zones VALUES (4, '2024-01-02 03:04:05 +02:00', '2024-01-02 03:04:05 +02:00',
                                  '2024-01-02 03:04:05 +02:00')",
    )
    .await;
    let rows = h
        .rows("SELECT id, TO_VARCHAR(t), TO_VARCHAR(l) FROM zones ORDER BY id")
        .await;
    assert_eq!(rows[0][1], "2024-01-02 03:04:05.000 -0500", "{rows:?}");
    assert_eq!(rows[0][1], rows[2][1], "the session zone: {rows:?}");
    assert_eq!(rows[1][1], "2024-01-02 03:04:05.000 +0200", "{rows:?}");
    assert_eq!(rows[1][1], rows[3][1], "the written offset: {rows:?}");
    // `TIMESTAMP_LTZ` is the instant: the same moment in the session zone.
    assert_eq!(rows[0][2], "2024-01-02 08:04:05.000", "{rows:?}");
    assert_eq!(rows[1][2], rows[3][2], "{rows:?}");

    // An `UPDATE` takes the same path.
    h.0.exec(
        r#"UPDATE zones SET t = PARSE_JSON('{"a":"2024-01-02 05:06:07 +03:00"}'):a WHERE id = 3"#,
    )
    .await;
    assert_eq!(
        h.rows("SELECT TO_VARCHAR(t) FROM zones WHERE id = 3").await,
        vec![vec!["2024-01-02 05:06:07.000 +0300".to_string()]]
    );
}

/// `OBJECT` and `ARRAY` do not convert to a SQL type, and `VARIANT` does not
/// convert to `BINARY`: live answers `002023 (22000)` for both rather than
/// storing the document text.
#[tokio::test(flavor = "multi_thread")]
async fn a_semi_structured_value_without_a_coercion_is_refused() {
    let mut h = ArrayHarness::new().await;
    h.0.exec("CREATE TABLE t (c VARCHAR)").await;
    h.0.exec("CREATE TABLE b (c BINARY)").await;
    for (sql, expected) in [
        (
            "INSERT INTO t SELECT OBJECT_CONSTRUCT('k', 1)",
            "expecting VARCHAR(16777216) but got OBJECT for column C",
        ),
        (
            "INSERT INTO t SELECT ARRAY_CONSTRUCT(1, 2)",
            "expecting VARCHAR(16777216) but got ARRAY for column C",
        ),
        (
            "INSERT INTO b SELECT PARSE_JSON('{\"a\":\"00ff\"}'):a",
            "expecting BINARY(8388608) but got VARIANT for column C",
        ),
    ] {
        let error = h.0.try_exec(sql).await.expect_err(sql);
        assert_eq!(error.code(), "002023", "{sql}: {error}");
        assert!(error.to_string().contains(expected), "{sql}: {error}");
    }
    // A text value still decodes as hex on its way into `BINARY`.
    h.0.exec("INSERT INTO b SELECT '00ff'").await;
    assert_eq!(h.rows("SELECT c FROM b").await.len(), 1);
}

/// The conversion applies to every write path, not only `INSERT … SELECT`.
#[tokio::test(flavor = "multi_thread")]
async fn update_and_merge_convert_semi_structured_values() {
    let mut h = ArrayHarness::new().await;
    h.0.exec("CREATE TABLE t (k INTEGER, c VARCHAR)").await;
    h.0.exec("INSERT INTO t VALUES (1, 'old'), (2, 'old')")
        .await;

    h.0.exec("UPDATE t SET c = PARSE_JSON('{\"a\":\"upd\"}'):a WHERE k = 1")
        .await;
    assert_eq!(h.rows("SELECT c FROM t WHERE k = 1").await[0][0], "upd");

    // `UPDATE … FROM` reads its values back out of a generated query, so it
    // takes the same pass.
    h.0.exec("CREATE TABLE other (k INTEGER, v VARIANT)").await;
    h.0.exec("INSERT INTO other SELECT 2, PARSE_JSON('{\"a\":\"from\"}')")
        .await;
    h.0.exec("UPDATE t SET c = o.v:a FROM other o WHERE t.k = o.k")
        .await;
    assert_eq!(h.rows("SELECT c FROM t WHERE k = 2").await[0][0], "from");

    h.0.exec("CREATE TABLE m (k INTEGER, c VARCHAR)").await;
    h.0.exec("INSERT INTO m VALUES (1, 'old')").await;
    h.0.exec(
        "MERGE INTO m USING (SELECT 1 AS k, 'pad' AS pad) s ON m.k = s.k \
         WHEN MATCHED THEN UPDATE SET m.c = PARSE_JSON('{\"a\":\"merged\"}'):a",
    )
    .await;
    h.0.exec(
        "MERGE INTO m USING (SELECT 2 AS k, 'pad' AS pad) s ON m.k = s.k \
         WHEN NOT MATCHED THEN INSERT (k, c) VALUES (s.k, PARSE_JSON('{\"a\":\"ins\"}'):a)",
    )
    .await;
    assert_eq!(
        h.rows("SELECT c FROM m ORDER BY k").await,
        vec![vec!["merged".to_string()], vec!["ins".to_string()]]
    );
}

/// Regression tests for inputs no driver would construct: each one must answer
/// rather than panic, abort the process, or report an error for valid SQL.
#[tokio::test(flavor = "multi_thread")]
async fn oversized_element_counts_are_rejected_not_allocated() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        (
            "SELECT ARRAY_INSERT([], 9223372036854775807, 9)",
            "ARRAY_INSERT would pad to",
        ),
        (
            "SELECT ARRAY_REPEAT('x', 9223372036854775807)",
            "ARRAY_REPEAT would produce",
        ),
        (
            "SELECT ARRAY_GENERATE_RANGE(9223372036854775807, -9223372036854775808, -1)",
            "caps array results",
        ),
    ] {
        let error = h.error(sql).await;
        assert!(error.contains(expected), "{sql} -> {error}");
    }
    // The same range near the top of the i64 range is valid and must not wrap.
    assert_eq!(
        h.value("SELECT ARRAY_GENERATE_RANGE(0, 9223372036854775807, 4611686018427387904)")
            .await,
        "[\n  0,\n  4611686018427387904\n]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn array_sum_ignores_null_array_rows_across_partitions() {
    let mut h = ArrayHarness::new().await;
    // Each UNION ALL branch is its own partition, so this merges a partial state
    // that saw only a NULL array with one that saw a real array.
    assert_eq!(
        h.value("SELECT ARRAY_SUM(a) FROM (SELECT ARRAY_CONSTRUCT(1.0) a UNION ALL SELECT NULL)")
            .await,
        // `1.0` renders as `1`, its canonical spelling.
        "[\n  1\n]"
    );
    assert_eq!(
        h.value("SELECT ARRAY_SUM(a) FROM (SELECT ARRAY_CONSTRUCT(1.0,2.0) a UNION ALL SELECT NULL UNION ALL SELECT ARRAY_CONSTRUCT(3.0,4.0))")
            .await,
        // Numbers render canonically (`1.0` is `1`).
        "[\n  4,\n  6\n]"
    );
    // A group with no array value at all stays NULL.
    assert_eq!(
        h.value("SELECT ARRAY_SUM(a) FROM (SELECT CAST(NULL AS ARRAY) a)")
            .await,
        ""
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn arrays_zip_requires_an_argument() {
    let mut h = ArrayHarness::new().await;
    assert!(
        h.error("SELECT ARRAYS_ZIP()")
            .await
            .to_ascii_lowercase()
            .contains("arrays_zip")
    );
}

/// `CAST(x AS VARIANT)` / `x::VARIANT` is the `::` spelling of `TO_VARIANT`
/// (wrap, never parse), and `VARIANT`/`JSON` are not Arrow types DataFusion can
/// plan, so this only works if the rewriter handles it.
#[tokio::test(flavor = "multi_thread")]
async fn variant_casts_wrap_values_and_keep_their_type() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        ("SELECT 'abc'::VARIANT", "\"abc\""),
        ("SELECT CAST('abc' AS VARIANT)", "\"abc\""),
        ("SELECT 54::VARIANT", "54"),
        // The difference from PARSE_JSON: text stays text.
        ("SELECT '[1,2]'::VARIANT", "\"[1,2]\""),
        ("SELECT PARSE_JSON('[1,2]')", "[\n  1,\n  2\n]"),
        ("SELECT '[1,2]'::VARIANT = PARSE_JSON('[1,2]')", "false"),
        ("SELECT CAST(NULL AS VARIANT)", ""),
        // JSON is an alias for the same target.
        ("SELECT '{\"a\":1}'::JSON", r#""{\"a\":1}""#),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }
    assert_eq!(h.wire_type("SELECT 'abc'::VARIANT").await, "variant");
    // Round trip: a variant value casts to itself, keeping its type.
    assert_eq!(
        h.rows("SELECT TYPEOF(TO_VARIANT(54)::VARIANT), TO_VARIANT(54)::VARIANT")
            .await,
        vec![vec!["INTEGER".to_string(), "54".to_string()]]
    );
    // Chaining off the cast works, because the rewrite leaves a variant expression.
    assert_eq!(
        h.value("SELECT (PARSE_JSON('{\"a\":1}')::VARIANT):a").await,
        "1"
    );
    // The documented ARRAY_CONTAINS idiom for a string element.
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS('role_a'::VARIANT, ARRAY_CONSTRUCT('role_a'))")
            .await,
        "true"
    );
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS('role_a'::VARIANT, ARRAY_CONSTRUCT('role_b'))")
            .await,
        "false"
    );
    // Against a variant column: the cast is an identity, not a re-wrap.
    h.rows("CREATE TABLE roles (v VARIANT)").await;
    h.rows("INSERT INTO roles VALUES ('{\"role\":\"role_a\",\"n\":7}')")
        .await;
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(v:role::VARIANT, ARRAY_CONSTRUCT('role_a')) FROM roles")
            .await,
        "true"
    );
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(v:n::VARIANT, ARRAY_CONSTRUCT(7)) FROM roles")
            .await,
        "true"
    );
    assert_eq!(
        h.value("SELECT ARRAY_CONTAINS(v:n::VARIANT, ARRAY_CONSTRUCT('7')) FROM roles")
            .await,
        "false"
    );
}

/// Object constructors read their *value* arguments the same way array elements
/// are read: a SQL value is wrapped (so `'[1]'` stays a string), a variant
/// expression keeps the value it holds (so `v:n` stays a number).
#[tokio::test(flavor = "multi_thread")]
async fn object_values_keep_their_sql_type() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        // A VARCHAR that looks like a document stays a string.
        (
            "SELECT OBJECT_CONSTRUCT('k', '[1]')",
            "{\n  \"k\": \"[1]\"\n}",
        ),
        (
            // ... and one that looks like a number stays a string.
            "SELECT OBJECT_CONSTRUCT('k', '1')",
            "{\n  \"k\": \"1\"\n}",
        ),
        ("SELECT OBJECT_CONSTRUCT('k', 1)", "{\n  \"k\": 1\n}"),
        // A variant expression contributes its value, not its text.
        (
            "SELECT OBJECT_CONSTRUCT('k', PARSE_JSON('[1]'))",
            "{\n  \"k\": [\n    1\n  ]\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT('s', v:s, 'n', v:n, 'a', v:a) FROM (SELECT PARSE_JSON('{\"s\":\"x\",\"n\":7,\"a\":[1]}') v)",
            "{\n  \"a\": [\n    1\n  ],\n  \"n\": 7,\n  \"s\": \"x\"\n}",
        ),
        // JSON null from a variant stays JSON null.
        (
            "SELECT OBJECT_CONSTRUCT('n', v:nil) FROM (SELECT PARSE_JSON('{\"nil\":null}') v)",
            "{\n  \"n\": null\n}",
        ),
        // SQL NULL: the pair is dropped, unless the KEEP_NULL variant is used.
        (
            "SELECT OBJECT_CONSTRUCT('a', NULL, 'b', 1)",
            "{\n  \"b\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT_KEEP_NULL('a', NULL, 'b', 1)",
            "{\n  \"a\": null,\n  \"b\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT_KEEP_NULL('key_1', 'one', NULL, 'two')",
            "{\n  \"key_1\": \"one\"\n}",
        ),
        // NULL keys are dropped by both.
        ("SELECT OBJECT_CONSTRUCT_KEEP_NULL(NULL, 'two')", "{}"),
        // OBJECT_INSERT's value argument follows the same rule.
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'b', '[2]')",
            "{\n  \"a\": 1,\n  \"b\": \"[2]\"\n}",
        ),
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'b', PARSE_JSON('[2]'))",
            "{\n  \"a\": 1,\n  \"b\": [\n    2\n  ]\n}",
        ),
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'b', 2)",
            "{\n  \"a\": 1,\n  \"b\": 2\n}",
        ),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }
}

/// `CREATE TABLE AS SELECT` re-enters the planner from text, so it must run the
/// same rewrite chain: otherwise array literals degrade to
/// Arrow list text and `v:name` did not plan at all.
#[tokio::test(flavor = "multi_thread")]
async fn ctas_applies_the_same_rewrites_as_select() {
    let mut h = ArrayHarness::new().await;
    h.rows(
        "CREATE TABLE ctas_src AS SELECT PARSE_JSON('{\"name\":\"bob\",\"tags\":[\"a\",\"b\"]}') AS v",
    )
    .await;
    h.rows(
        "CREATE TABLE ctas_out AS SELECT [1,2] AS arr, ARRAY_CONTAINS('a', ['a']) AS has, 'abc'::VARIANT AS var, ARRAY_SIZE(v:tags) AS n, v:name AS name FROM ctas_src",
    )
    .await;
    let (columns, rows) = h
        .try_run("SELECT arr, has, var, n, name FROM ctas_out")
        .await
        .unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|(_, wire)| wire.clone())
            .collect::<Vec<_>>(),
        vec![
            "array".to_string(),
            "boolean".to_string(),
            "variant".to_string(),
            "fixed".to_string(),
            "variant".to_string(),
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            "[\n  1,\n  2\n]".to_string(),
            "true".to_string(),
            "\"abc\"".to_string(),
            "2".to_string(),
            "\"bob\"".to_string(),
        ]]
    );

    // FLATTEN is a row-source rewrite, so it has to run on this path too.
    h.rows("CREATE TABLE ctas_flat AS SELECT key, value FROM TABLE(FLATTEN(INPUT => ARRAY_CONSTRUCT('a','b')))")
        .await;
    assert_eq!(
        h.rows("SELECT value FROM ctas_flat ORDER BY value").await,
        vec![vec!["\"a\"".to_string()], vec!["\"b\"".to_string()]]
    );

    // Aggregates introduced on this branch work through the same path.
    h.rows(
        "CREATE TABLE ctas_agg AS SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) AS a FROM (SELECT 1 x UNION ALL SELECT 2)",
    )
    .await;
    assert_eq!(h.value("SELECT a FROM ctas_agg").await, "[\n  1,\n  2\n]");
}

/// Snowflake rejects `ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY y)`: the
/// ordering must name the aggregated argument. Accepting it would deduplicate by
/// value while ordering by another column.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_within_group_on_another_column_is_rejected() {
    let mut h = ArrayHarness::new().await;
    let error = h
        .error("SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY g) FROM (SELECT 1 x, 2 g)")
        .await;
    assert!(
        error.contains("[g] is not a valid order by expression"),
        "{error}"
    );
    // The documented form, and ordering without DISTINCT, still work.
    assert_eq!(
        h.value(
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY x) FROM (SELECT 1 x UNION ALL SELECT 1 UNION ALL SELECT 2)"
        )
        .await,
        "[\n  1,\n  2\n]"
    );
    assert_eq!(
        h.value("SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY g DESC) FROM (SELECT 'a' x, 1 g UNION ALL SELECT 'b', 2)")
            .await,
        "[\n  \"b\",\n  \"a\"\n]"
    );
}

/// Object keys are read as values, not as raw cell text: a variant string key
/// must not keep its JSON quotes, and a NULL key still drops the pair.
#[tokio::test(flavor = "multi_thread")]
async fn object_keys_are_read_as_values() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        ("SELECT OBJECT_CONSTRUCT('k', 1)", "{\n  \"k\": 1\n}"),
        // `OBJECT_CONSTRUCT` takes VARCHAR keys only; a variant key is a compile
        // error (live `002270`), so a cast is the documented way to use one.
        (
            "SELECT OBJECT_CONSTRUCT(v:k::VARCHAR, 1) FROM (SELECT PARSE_JSON('{\"k\":7}') v)",
            "{\n  \"7\": 1\n}",
        ),
        // A text column is a fine key.
        (
            "SELECT OBJECT_CONSTRUCT(column1, 1) FROM (VALUES ('a'))",
            "{\n  \"a\": 1\n}",
        ),
        // `OBJECT_INSERT` *does* coerce its key, unlike the constructor.
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), v:k, 2) FROM (SELECT PARSE_JSON('{\"k\":\"b\"}') v)",
            "{\n  \"a\": 1,\n  \"b\": 2\n}",
        ),
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 1, 2)",
            "{\n  \"1\": 2,\n  \"a\": 1\n}",
        ),
        (
            "SELECT OBJECT_KEYS(OBJECT_CONSTRUCT('k', 1))",
            "[\n  \"k\"\n]",
        ),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }

    // Live: `Function OBJECT_CONSTRUCT does not support NUMBER(1,0) argument
    // type for keys`, and the same for a VARIANT key.
    for sql in [
        "SELECT OBJECT_CONSTRUCT(1, 'x')",
        "SELECT OBJECT_CONSTRUCT(v:k, 1) FROM (SELECT PARSE_JSON('{\"k\":\"role\"}') v)",
        "SELECT OBJECT_CONSTRUCT(v:nil, 1) FROM (SELECT PARSE_JSON('{\"nil\":null}') v)",
        "SELECT OBJECT_CONSTRUCT(v:n, 1) FROM (SELECT PARSE_JSON('{\"n\":7}') v)",
    ] {
        let error =
            h.0.try_exec(sql)
                .await
                .expect_err(&format!("{sql} should be rejected"))
                .to_string();
        assert!(
            error.contains("does not support") && error.contains("argument type for keys"),
            "{sql}: unexpected error {error}"
        );
    }
}

/// A VARCHAR key that happens to spell JSON is still a key. Keys are wrapped by
/// the rewrite like values, so `'null'` arrives as the JSON string `"null"`
/// rather than as a JSON null (which would drop the pair).
#[tokio::test(flavor = "multi_thread")]
async fn object_keys_that_look_like_json_stay_keys() {
    let mut h = ArrayHarness::new().await;
    for (sql, expected) in [
        ("SELECT OBJECT_CONSTRUCT('null', 1)", "{\n  \"null\": 1\n}"),
        ("SELECT OBJECT_CONSTRUCT('true', 1)", "{\n  \"true\": 1\n}"),
        ("SELECT OBJECT_CONSTRUCT('5', 1)", "{\n  \"5\": 1\n}"),
        // The value side keeps the same spelling as a string.
        (
            "SELECT OBJECT_CONSTRUCT('k', 'null')",
            "{\n  \"k\": \"null\"\n}",
        ),
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'null', 2)",
            "{\n  \"a\": 1,\n  \"null\": 2\n}",
        ),
        (
            "SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'true', 2)",
            "{\n  \"a\": 1,\n  \"true\": 2\n}",
        ),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }
}

/// `OBJECT_CONSTRUCT(*)` takes the row source's own columns as key/value pairs:
/// the key is the column's Snowflake-visible spelling, the value is the column,
/// and `ILIKE` / `EXCLUDE` filter the keys the way `SELECT *` filters columns.
#[tokio::test(flavor = "multi_thread")]
async fn object_construct_wildcard_uses_the_source_columns() {
    let mut h = ArrayHarness::new().await;
    h.rows("CREATE TABLE oc_base (a INT, b INT)").await;
    h.rows("INSERT INTO oc_base VALUES (1, 2)").await;
    h.rows("CREATE TABLE oc_quoted (\"MixedCase\" INT, b INT)")
        .await;
    h.rows("INSERT INTO oc_quoted VALUES (1, 2)").await;
    h.rows("CREATE VIEW oc_mixed AS SELECT 1 AS \"MixedCase\", 2 AS b")
        .await;
    h.rows("CREATE VIEW oc_star AS SELECT OBJECT_CONSTRUCT(*) AS o FROM oc_base")
        .await;
    for (sql, expected) in [
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS a, 2 AS b)",
            "{\n  \"A\": 1,\n  \"B\": 2\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS \"MixedCase\")",
            "{\n  \"MixedCase\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM oc_base",
            "{\n  \"A\": 1,\n  \"B\": 2\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(* EXCLUDE (b)) FROM (SELECT 1 AS a, 2 AS b)",
            "{\n  \"A\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(* EXCLUDE b) FROM (SELECT 1 AS a, 2 AS b)",
            "{\n  \"A\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(* ILIKE 'a%') FROM (SELECT 1 AS a, 2 AS b)",
            "{\n  \"A\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(t.*) FROM (SELECT 1 AS a, 2 AS b) t",
            "{\n  \"A\": 1,\n  \"B\": 2\n}",
        ),
        // The derived table's own projection, not every column of its base table.
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT a FROM oc_base) q",
            "{\n  \"A\": 1\n}",
        ),
        // SQL NULL drops the pair; KEEP_NULL keeps it as JSON null. A JSON null
        // from a variant is a value, not SQL NULL.
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT NULL AS a, 2 AS b)",
            "{\n  \"B\": 2\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) FROM (SELECT NULL AS a, 2 AS b)",
            "{\n  \"A\": null,\n  \"B\": 2\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT PARSE_JSON('null') AS a)",
            "{\n  \"A\": null\n}",
        ),
        // A quoted column keeps its spelling in the key, in a table and a view.
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM oc_quoted",
            "{\n  \"B\": 2,\n  \"MixedCase\": 1\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM oc_mixed",
            "{\n  \"B\": 2,\n  \"MixedCase\": 1\n}",
        ),
        // A CTE's declared column list renames the keys.
        (
            "WITH c AS (SELECT 1 AS a, 2 AS b) SELECT OBJECT_CONSTRUCT(*) FROM c",
            "{\n  \"A\": 1,\n  \"B\": 2\n}",
        ),
        (
            "WITH c (x, y) AS (SELECT 1, 2) SELECT OBJECT_CONSTRUCT(*) FROM c",
            "{\n  \"X\": 1,\n  \"Y\": 2\n}",
        ),
        // Multiple sources, and a qualified wildcard over one of them.
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS a) x, (SELECT 2 AS b) y",
            "{\n  \"A\": 1,\n  \"B\": 2\n}",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(x.*) FROM (SELECT 1 AS a) x, (SELECT 2 AS b) y",
            "{\n  \"A\": 1\n}",
        ),
        // The wildcard is expanded when the view itself is written or read.
        ("SELECT o FROM oc_star", "{\n  \"A\": 1,\n  \"B\": 2\n}"),
        // Unicode column name and ILIKE pattern.
        (
            "SELECT OBJECT_CONSTRUCT(* ILIKE '表%') FROM (SELECT 1 AS \"表\")",
            "{\n  \"表\": 1\n}",
        ),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }
    assert_eq!(
        h.wire_type("SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS a)")
            .await,
        "object"
    );

    for (sql, needle) in [
        (
            "SELECT OBJECT_CONSTRUCT(* EXCLUDE (nosuchcol)) FROM (SELECT 1 AS a)",
            "nosuchcol",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(* ILIKE 'zz%') FROM (SELECT 1 AS a)",
            "SELECT with no columns",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*) FROM TABLE(GENERATOR(ROWCOUNT => 3))",
            "cannot enumerate",
        ),
        ("SELECT OBJECT_CONSTRUCT(*)", "cannot enumerate"),
        (
            "SELECT OBJECT_CONSTRUCT(nope.*) FROM (SELECT 1 AS a) t",
            "nope",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(*, 'a', 1) FROM (SELECT 1 AS a)",
            "takes no other arguments",
        ),
        (
            "SELECT OBJECT_CONSTRUCT(* REPLACE (9 AS a)) FROM (SELECT 1 AS a)",
            "supports only ILIKE and EXCLUDE",
        ),
    ] {
        let error = h.error(sql).await;
        assert!(error.contains(needle), "{sql}: unexpected error {error}");
    }
}

/// `ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY t.x)` names the aggregated
/// argument, so it must not be rejected just because one side is qualified.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_within_group_accepts_a_qualified_argument() {
    let mut h = ArrayHarness::new().await;
    h.rows("CREATE TABLE qg (x NUMBER)").await;
    h.rows("INSERT INTO qg VALUES (1), (1), (2)").await;
    for sql in [
        "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY qg.x) FROM qg",
        "SELECT ARRAY_AGG(DISTINCT qg.x) WITHIN GROUP (ORDER BY x) FROM qg",
        "SELECT ARRAY_AGG(DISTINCT qg.x) WITHIN GROUP (ORDER BY qg.x) FROM qg",
    ] {
        assert_eq!(h.value(sql).await, "[\n  1,\n  2\n]", "{sql}");
    }
}

/// A `TIMESTAMP_TZ` column followed by another column must keep that column
/// through CTAS: the hidden offset goes directly after its own column, or the
/// storage schema maps positionally, so the next column's slot received the
/// offset minutes.
#[tokio::test(flavor = "multi_thread")]
async fn ctas_keeps_columns_after_a_timestamp_tz() {
    let mut h = ArrayHarness::new().await;
    h.rows("CREATE TABLE tz_src (v VARIANT, ts TIMESTAMP_TZ, n NUMBER)")
        .await;
    h.rows("INSERT INTO tz_src VALUES ('{\"tags\":[\"a\"]}', '2024-01-02 03:04:05 +02:00', 7)")
        .await;

    // TIMESTAMP_TZ first, then two other columns.
    h.rows("CREATE TABLE tz_a AS SELECT ts, n, v FROM tz_src")
        .await;
    let (columns, rows) = h.try_run("SELECT ts, n, v FROM tz_a").await.unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|(_, wire)| wire.clone())
            .collect::<Vec<_>>(),
        vec![
            "timestamp_tz".to_string(),
            "fixed".to_string(),
            "variant".to_string()
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            "2024-01-02T01:04:05Z".to_string(),
            "7".to_string(),
            "{\n  \"tags\": [\n    \"a\"\n  ]\n}".to_string(),
        ]]
    );
    // The original offset still round-trips through the created table.
    assert_eq!(
        h.value("SELECT TO_VARCHAR(ts) FROM tz_a").await,
        "2024-01-02 03:04:05.000 +0200"
    );

    // Two TIMESTAMP_TZ columns, each followed by another column.
    h.rows("CREATE TABLE tz_b AS SELECT ts AS t1, n AS mid, ts AS t2, v AS tail FROM tz_src")
        .await;
    let (_, rows) = h
        .try_run("SELECT t1, mid, t2, tail FROM tz_b")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], "7");
    assert_eq!(rows[0][3], "{\n  \"tags\": [\n    \"a\"\n  ]\n}");
    assert_eq!(
        h.value("SELECT TO_VARCHAR(t2) FROM tz_b").await,
        "2024-01-02 03:04:05.000 +0200"
    );

    // A TIMESTAMP_TZ as the last column keeps working.
    h.rows("CREATE TABLE tz_c AS SELECT n, ts FROM tz_src")
        .await;
    assert_eq!(
        h.rows("SELECT n, TO_VARCHAR(ts) FROM tz_c").await,
        vec![vec![
            "7".to_string(),
            "2024-01-02 03:04:05.000 +0200".to_string()
        ]]
    );
}

/// The VARIANT semantics a live Snowflake account pins, in both directions:
/// rejecting what live rejects, and ordering as live orders rather than by text.
#[tokio::test(flavor = "multi_thread")]
async fn variant_semantics_follow_a_live_account() {
    let mut h = ArrayHarness::new().await;

    // A repeated key is an error, not a last-wins overwrite.
    let error =
        h.0.try_exec("SELECT OBJECT_CONSTRUCT('a', 1, 'a', 2)")
            .await
            .expect_err("duplicate key");
    assert_eq!(error.code(), "100103");
    assert!(error.to_string().contains("Duplicate field key 'a'"));

    // `||` concatenates the *text* form, and JSON null makes it NULL.
    assert_eq!(h.value("SELECT PARSE_JSON('\"a\"') || 'b'").await, "ab");
    assert_eq!(h.value("SELECT PARSE_JSON('1.5') || 'b'").await, "1.5b");
    assert_eq!(h.value("SELECT PARSE_JSON('true') || 'b'").await, "trueb");
    assert_eq!(h.value("SELECT PARSE_JSON('null') || 'b'").await, "");
    assert_eq!(
        h.value("SELECT PARSE_JSON('{\"k\":1}') || 'b'").await,
        "{\"k\":1}b"
    );

    // Arithmetic reads the value as a number.
    // A FLOAT operand, so the value renders as a float (live: `2.0`).
    assert_eq!(h.value("SELECT PARSE_JSON('1') + 1").await, "2.0");
    assert_eq!(h.wire_type("SELECT PARSE_JSON('1') + 1").await, "real");

    // A semi-structured value is not a predicate; a bare NULL still is.
    for (sql, expected) in [
        ("SELECT 1 WHERE PARSE_JSON('true')", "VARIANT"),
        ("SELECT 1 WHERE ARRAY_CONSTRUCT(1)", "ARRAY"),
        ("SELECT 1 WHERE OBJECT_CONSTRUCT('a', 1)", "OBJECT"),
    ] {
        let error = h.0.try_exec(sql).await.expect_err(sql);
        assert_eq!(error.code(), "002034", "{sql}");
        assert!(
            error
                .to_string()
                .contains(&format!("Invalid data type [{expected}]")),
            "{sql}: {error}"
        );
    }
    assert_eq!(h.rows("SELECT 1 WHERE NULL").await.len(), 0);

    // A constructor in a VALUES clause is `002014`; in an `INSERT … SELECT` it
    // is fine.
    h.0.exec("CREATE TABLE values_target (v VARIANT, s VARCHAR)")
        .await;
    for sql in [
        "INSERT INTO values_target VALUES (PARSE_JSON('1'))",
        "INSERT INTO values_target VALUES (TO_VARIANT(1))",
        "INSERT INTO values_target VALUES (OBJECT_CONSTRUCT('a', 1))",
        "INSERT INTO values_target VALUES ('1', PARSE_JSON('\"a\"'))",
    ] {
        let error = h.0.try_exec(sql).await.expect_err(sql);
        assert_eq!(error.code(), "002014", "{sql}");
        assert!(
            error.to_string().contains("in VALUES clause"),
            "{sql}: {error}"
        );
    }
    h.0.exec("INSERT INTO values_target (v) SELECT PARSE_JSON('1')")
        .await;
    h.0.exec("INSERT INTO values_target VALUES ('{\"a\":1}', 'x')")
        .await;

    // Ordering is by type rank, then numerically inside a rank; equality and
    // `DISTINCT` compare values, so `1` and `1.0` are the same value.
    h.0.exec("CREATE TABLE ordered (v VARIANT)").await;
    for value in [
        "null",
        "true",
        "2",
        "\"a\"",
        "[\n  1\n]",
        "{\n  \"k\": 1\n}",
    ] {
        h.0.exec(&format!("INSERT INTO ordered SELECT PARSE_JSON('{value}')"))
            .await;
    }
    assert_eq!(
        h.rows("SELECT TYPEOF(v) FROM ordered ORDER BY v")
            .await
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        [
            "BOOLEAN",
            "INTEGER",
            "VARCHAR",
            "OBJECT",
            "ARRAY",
            "NULL_VALUE"
        ]
    );
    assert_eq!(
        h.rows("SELECT TO_VARCHAR(v) FROM ordered WHERE TYPEOF(v) = 'INTEGER'")
            .await[0][0],
        "2"
    );

    assert_eq!(
        h.value("SELECT PARSE_JSON('1') = PARSE_JSON('1.0')").await,
        "true"
    );
    assert_eq!(
        h.value(
            "SELECT COUNT(*) FROM (SELECT DISTINCT v FROM (SELECT PARSE_JSON('1') v \
             UNION ALL SELECT PARSE_JSON('1.0') UNION ALL SELECT PARSE_JSON('\"1\"')))"
        )
        .await,
        "2"
    );
}

/// The VARIANT ordering and text-conversion behaviour a live account pins, which
/// the first cut of the sort key got wrong below 1 and in windows.
#[tokio::test(flavor = "multi_thread")]
async fn variant_order_and_text_match_a_live_account() {
    let mut h = ArrayHarness::new().await;
    h.0.exec("CREATE TABLE ordered_numbers (v VARIANT)").await;
    for value in ["0.15", "15", "1.5", "0.5", "-3", "0.0015"] {
        h.0.exec(&format!(
            "INSERT INTO ordered_numbers SELECT PARSE_JSON('{value}')"
        ))
        .await;
    }

    // Numeric order inside the NUMBER rank, with sub-1 values in their place:
    // the exponent in the sort key is the digit count left of the point.
    assert_eq!(
        h.rows("SELECT TO_VARCHAR(v) FROM ordered_numbers ORDER BY v")
            .await
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        ["-3", "0.0015", "0.15", "0.5", "1.5", "15"]
    );
    assert_eq!(
        h.rows("SELECT TO_VARCHAR(v) FROM ordered_numbers ORDER BY v DESC")
            .await
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        ["15", "1.5", "0.5", "0.15", "0.0015", "-3"]
    );
    // Comparisons use the same key.
    for (sql, expected) in [
        ("SELECT PARSE_JSON('0.15') < PARSE_JSON('15')", "true"),
        ("SELECT PARSE_JSON('0.5') < PARSE_JSON('5')", "true"),
        ("SELECT PARSE_JSON('0.15') < PARSE_JSON('0.0015')", "false"),
        ("SELECT PARSE_JSON('-0.5') < PARSE_JSON('-0.15')", "true"),
    ] {
        assert_eq!(h.value(sql).await, expected, "{sql}");
    }

    // A window's and `WITHIN GROUP`'s ordering take the same key (DataFusion
    // refuses a range frame over `Binary`, which is why the key is hex text).
    assert_eq!(
        h.rows("SELECT ROW_NUMBER() OVER (ORDER BY v) FROM ordered_numbers ORDER BY v")
            .await
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        ["1", "2", "3", "4", "5", "6"]
    );
    assert_eq!(
        h.value("SELECT TO_VARCHAR(ARRAY_AGG(v) WITHIN GROUP (ORDER BY v)) FROM ordered_numbers")
            .await,
        "[\"-3\",\"0.0015\",\"0.15\",\"0.5\",\"1.5\",\"15\"]"
    );

    // `TO_VARCHAR`/`TO_CHAR` of a VARIANT is the value's text, not the stored
    // JSON: a JSON string loses its quotes and a JSON null is SQL NULL.
    h.0.exec("CREATE TABLE variant_text (v VARIANT)").await;
    h.0.exec(
        "INSERT INTO variant_text SELECT PARSE_JSON(column1) \
         FROM (VALUES ('\"a\"'), ('null'), ('0.15'), ('{\"k\":1}'))",
    )
    .await;
    for sql in [
        "SELECT TO_VARCHAR(v) FROM variant_text",
        "SELECT TO_CHAR(v) FROM variant_text",
        "SELECT v::VARCHAR FROM variant_text",
    ] {
        assert_eq!(
            h.rows(sql).await,
            vec![
                vec!["a".to_string()],
                vec![String::new()],
                vec!["0.15".to_string()],
                vec!["{\"k\":1}".to_string()],
            ],
            "{sql}"
        );
    }
}

/// `FILTER`, `TRANSFORM` and `REDUCE`: the lambda body is compiled once per argument
/// shape and evaluated per element, and the element type is inferred from the JSON
/// values, so a numeric literal array needs no cast while a `VARIANT` array keeps the
/// documented VARIANT semantics.
#[tokio::test]
async fn higher_order_functions_evaluate_per_element() {
    let mut harness = ArrayHarness::new().await;

    for (sql, expected) in [
        ("SELECT TRANSFORM([1, 2, 3], x -> x * 2)", "[2,4,6]"),
        ("SELECT FILTER([1, 2, 3], x -> x > 1)", "[2,3]"),
        ("SELECT TRANSFORM([1.5, 2.5], x -> x + 1)", "[2.5,3.5]"),
        (
            "SELECT TRANSFORM(['a', 'b'], x -> UPPER(x))",
            "[\"A\",\"B\"]",
        ),
        ("SELECT FILTER(['a', 'bb'], x -> LENGTH(x) > 1)", "[\"bb\"]"),
        ("SELECT REDUCE([1, 2, 3], 0, (a, x) -> a + x)", "6"),
        // Empty arrays: `[]` for the element-wise functions, `init` for the fold.
        // A NULL array is a recorded defect (see bug `lambda NULL array`), not an
        // assertion here.
        ("SELECT TRANSFORM([], x -> x)", "[]"),
        ("SELECT REDUCE([], 5, (a, x) -> a + x)", "5"),
        // A NULL predicate drops the element; a NULL accumulator is the whole result.
        (
            "SELECT FILTER([1, 2, 3], x -> CASE WHEN x = 2 THEN NULL ELSE TRUE END)",
            "[1,3]",
        ),
        // A body that returns NULL makes the whole result SQL NULL (rendered empty).
        (
            "SELECT REDUCE([1, 2, 3], 0, (a, x) -> CASE WHEN x = 2 THEN NULL ELSE a + x END)",
            "",
        ),
        // The result is an array: it chains into the array family.
        ("SELECT ARRAY_SIZE(TRANSFORM([1, 2], x -> x))", "2"),
    ] {
        assert_eq!(harness.value(sql).await, expected, "{sql}");
    }

    // The documented argument shapes are enforced rather than guessed.
    for (sql, message) in [
        ("SELECT TRANSFORM([1, 2], (a, b) -> a)", "takes"),
        ("SELECT REDUCE([1, 2], 0, x -> x)", "takes"),
        (
            "SELECT FILTER([1, 2], x -> TRANSFORM([1], y -> y))",
            "nested lambda",
        ),
        ("SELECT FILTER([1, 2], x -> x)", "must be BOOLEAN"),
    ] {
        let error = harness
            .0
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"))
            .to_string();
        assert!(error.contains(message), "{sql}: {error}");
    }
}

/// The typed-VARIANT predicates and casts read the tag `to_variant` derives
/// from the SQL type: an untagged JSON string is a VARCHAR, and a SQL NULL
/// answers NULL for every `IS_*` and `AS_*` call.
#[tokio::test(flavor = "multi_thread")]
async fn typed_variant_predicates_and_casts() {
    let mut h = ArrayHarness::new().await;
    let cases: &[(&str, &str)] = &[
        // IS_DATE / IS_DATE_VALUE only match the DATE tag, never a plain string.
        ("SELECT IS_DATE(TO_VARIANT(TO_DATE('2020-01-01')))", "true"),
        (
            "SELECT IS_DATE_VALUE(TO_VARIANT(TO_DATE('2020-01-01')))",
            "true",
        ),
        ("SELECT IS_DATE(TO_VARIANT('2020-01-01'))", "false"),
        ("SELECT IS_DATE(PARSE_JSON('\"2020-01-01\"'))", "false"),
        ("SELECT IS_DATE(NULL)", ""),
        // TIME and the three timestamp tags.
        ("SELECT IS_TIME(TO_VARIANT(TO_TIME('12:34:56')))", "true"),
        (
            "SELECT IS_TIME(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "false",
        ),
        (
            "SELECT IS_TIMESTAMP_NTZ(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "true",
        ),
        (
            "SELECT IS_TIMESTAMP_NTZ(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00')))",
            "false",
        ),
        // LTZ and TZ share one stored tag, so both predicates answer alike.
        (
            "SELECT IS_TIMESTAMP_LTZ(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56'))) \
                    AND IS_TIMESTAMP_TZ(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56')))",
            "true",
        ),
        (
            "SELECT IS_TIMESTAMP_LTZ(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00'))) \
                    AND IS_TIMESTAMP_TZ(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00')))",
            "true",
        ),
        // BINARY, and the existing untyped aliases still answer.
        ("SELECT IS_BINARY(TO_VARIANT(TO_BINARY('F0A5')))", "true"),
        ("SELECT IS_BINARY(TO_VARIANT('F0A5'))", "false"),
        (
            "SELECT IS_CHAR(TO_VARIANT('x')) AND NOT IS_VARCHAR(TO_VARIANT(1))",
            "true",
        ),
        (
            "SELECT IS_VARCHAR(TO_VARIANT(TO_DATE('2024-10-10'))) \
                    OR IS_CHAR(TO_VARIANT(TO_TIME('12:34:56')))",
            "false",
        ),
        ("SELECT IS_REAL(PARSE_JSON('1.5'))", "true"),
        // AS_* is strict: same tag only, mismatch/NULL yields NULL.
        (
            "SELECT AS_DATE(TO_VARIANT(TO_DATE('2024-10-10')))",
            "2024-10-10",
        ),
        ("SELECT AS_DATE(TO_VARIANT('2024-10-10'))", ""),
        (
            "SELECT AS_DATE(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "",
        ),
        ("SELECT AS_DATE(PARSE_JSON('{\"a\":1}'))", ""),
        ("SELECT AS_DATE(NULL)", ""),
        (
            "SELECT AS_TIME(TO_VARIANT(TO_TIME('12:34:56')))",
            "12:34:56",
        ),
        ("SELECT AS_TIME(TO_VARIANT(TO_DATE('2024-10-10')))", ""),
        (
            "SELECT AS_TIMESTAMP_NTZ(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "2024-10-10T12:34:56",
        ),
        (
            "SELECT AS_TIMESTAMP_LTZ(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56')))",
            "2024-10-10T19:34:56Z",
        ),
        (
            "SELECT AS_TIMESTAMP_TZ(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00')))",
            "2024-10-10T12:34:56Z",
        ),
        (
            "SELECT AS_TIMESTAMP_NTZ(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56')))",
            "",
        ),
        (
            "SELECT HEX_ENCODE(AS_BINARY(TO_VARIANT(TO_BINARY('F0A5'))))",
            "F0A5",
        ),
        ("SELECT AS_BINARY(TO_VARIANT('F0A5'))", ""),
        // AS_CHAR is AS_VARCHAR.
        ("SELECT AS_CHAR(TO_VARIANT('x'))", "x"),
        ("SELECT AS_CHAR(TO_VARIANT(1))", ""),
        // TYPEOF agrees with the predicates; LTZ/TZ report the collapsed type.
        ("SELECT TYPEOF(TO_VARIANT(TO_DATE('2024-10-10')))", "DATE"),
        ("SELECT TYPEOF(TO_VARIANT(TO_TIME('12:34:56')))", "TIME"),
        (
            "SELECT TYPEOF(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "TIMESTAMP_NTZ",
        ),
        (
            "SELECT TYPEOF(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56')))",
            "TIMESTAMP_TZ",
        ),
        (
            "SELECT TYPEOF(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00')))",
            "TIMESTAMP_TZ",
        ),
        ("SELECT TYPEOF(TO_VARIANT(TO_BINARY('F0A5')))", "BINARY"),
        // A tagged value survives nesting and display drops the tag.
        (
            "SELECT OBJECT_CONSTRUCT('d', TO_VARIANT(TO_DATE('2024-02-24')))",
            "{\n  \"d\": \"2024-02-24\"\n}",
        ),
        (
            "SELECT IS_DATE(OBJECT_CONSTRUCT('d', TO_VARIANT(TO_DATE('2024-02-24'))):d)",
            "true",
        ),
        (
            "SELECT TO_JSON(TO_VARIANT(TO_DATE('2024-10-10')))",
            "\"2024-10-10\"",
        ),
        (
            "SELECT TO_VARCHAR(TO_VARIANT(TO_DATE('2024-10-10')))",
            "2024-10-10",
        ),
        // A user string that spells the internal marker is escaped, not typed.
        (
            "SELECT TYPEOF(TO_VARIANT(CHR(1) || 'sf-variant:DATE' || CHR(2) || '2020-01-01'))",
            "VARCHAR",
        ),
        (
            "SELECT IS_DATE(TO_VARIANT(CHR(1) || 'sf-variant:DATE' || CHR(2) || '2020-01-01'))",
            "false",
        ),
        (
            "SELECT TO_VARCHAR(TO_VARIANT(CHR(1) || 'sf-variant:DATE' || CHR(2) || '2020-01-01'))",
            "\u{1}sf-variant:DATE\u{2}2020-01-01",
        ),
        (
            r#"SELECT TYPEOF(PARSE_JSON('"\\u0001sf-variant:DATE\\u00022020-01-01"'))"#,
            "VARCHAR",
        ),
        (
            r#"SELECT TO_VARCHAR(PARSE_JSON('"\\u0001sf-variant:DATE\\u00022020-01-01"'))"#,
            "\u{1}sf-variant:DATE\u{2}2020-01-01",
        ),
        // Display uses the same default formats as the typed SQL values.
        (
            "SELECT TO_VARCHAR(TO_VARIANT(TO_TIME('20:57:01.123456789')))",
            "20:57:01",
        ),
        (
            "SELECT AS_TIME(TO_VARIANT(TO_TIME('20:57:01.123456789'))) = \
                    TO_TIME('20:57:01.123456789')",
            "true",
        ),
        (
            "SELECT TO_VARCHAR(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "2024-10-10 12:34:56.000",
        ),
        (
            "SELECT TO_VARCHAR(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56.456789')))",
            "2024-10-10 12:34:56.456",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(&h.value(sql).await, expected, "{sql}");
    }
    for (sql, expected) in [
        ("SELECT AS_DATE(TO_VARIANT(TO_DATE('2024-10-10')))", "date"),
        ("SELECT AS_TIME(TO_VARIANT(TO_TIME('12:34:56')))", "time"),
        (
            "SELECT AS_TIMESTAMP_NTZ(TO_VARIANT(TO_TIMESTAMP_NTZ('2024-10-10 12:34:56')))",
            "timestamp_ntz",
        ),
        (
            "SELECT AS_TIMESTAMP_LTZ(TO_VARIANT(TO_TIMESTAMP_LTZ('2024-10-10 12:34:56')))",
            "timestamp_ltz",
        ),
        (
            "SELECT AS_TIMESTAMP_TZ(TO_VARIANT(TO_TIMESTAMP_TZ('2024-10-10 12:34:56 +00:00')))",
            "timestamp_tz",
        ),
        ("SELECT AS_BINARY(TO_VARIANT(TO_BINARY('F0A5')))", "binary"),
        (
            "SELECT IS_DATE(TO_VARIANT(TO_DATE('2024-10-10')))",
            "boolean",
        ),
    ] {
        assert_eq!(h.wire_type(sql).await, expected, "{sql}");
    }

    h.rows("CREATE TABLE typed_variants (id INTEGER, v VARIANT)")
        .await;
    h.rows(
        "INSERT INTO typed_variants \
         SELECT 1, TO_VARIANT(TO_DATE('2024-02-24'))",
    )
    .await;
    assert_eq!(
        h.rows("SELECT IS_DATE(v), AS_DATE(v), TYPEOF(v), v FROM typed_variants")
            .await,
        vec![vec![
            "true".to_string(),
            "2024-02-24".to_string(),
            "DATE".to_string(),
            "\"2024-02-24\"".to_string(),
        ]]
    );

    // Copying a typed VARIANT keeps its tag; writing raw user JSON that spells
    // the marker escapes it instead.
    h.rows("CREATE TABLE typed_variants_copy (id INTEGER, v VARIANT)")
        .await;
    h.rows("INSERT INTO typed_variants_copy SELECT id, v FROM typed_variants")
        .await;
    assert_eq!(
        h.rows("SELECT IS_DATE(v), TYPEOF(v) FROM typed_variants_copy")
            .await,
        vec![vec!["true".to_string(), "DATE".to_string()]]
    );
    h.rows("CREATE TABLE raw_marker (v VARIANT)").await;
    h.rows(r#"INSERT INTO raw_marker (v) VALUES ('"\\u0001sf-variant:DATE\\u00022020-01-01"')"#)
        .await;
    assert_eq!(
        h.rows("SELECT TYPEOF(v), IS_DATE(v), TO_VARCHAR(v) FROM raw_marker")
            .await,
        vec![vec![
            "VARCHAR".to_string(),
            "false".to_string(),
            "\u{1}sf-variant:DATE\u{2}2020-01-01".to_string(),
        ]]
    );
}
