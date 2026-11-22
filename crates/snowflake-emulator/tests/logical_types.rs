//! Snowflake's BOOLEAN type and its functions, exercised through the engine.
//!
//! The expectations come from the pages named per test:
//! `sql-reference/data-types-logical` (the BOOLEAN type, its conversions, and
//! the `||` rule), `sql-reference/ternary-logic` (the truth tables),
//! `sql-reference/data-type-conversion` (the castable/coercible matrix),
//! `functions/to_boolean`, `try_to_boolean`, `booland`, `boolor`, `boolxor`,
//! `boolnot`, `booland_agg`, `boolor_agg`, `boolxor_agg`, `is_boolean`,
//! `as_boolean` and `system_typeof`.
//!
//! `BOOL*_AGG` is covered in `tests/aggregates.rs`; this file covers what was
//! missing: the scalar functions, the two accept lists, and the conversions.
//!
//! Deviations from the pages are collected in `docs/logical-types.md`.

mod common;

use common::{Harness, rows};

/// Assert every `(sql, expected)` case, where `expected` is one row of values.
async fn check(harness: &mut Harness, cases: &[(&str, &[&str])]) {
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        let values = rows(&result);
        assert_eq!(values.len(), 1, "{sql} returned {} rows", values.len());
        assert_eq!(
            values[0],
            expected
                .iter()
                .map(|value| value.to_string())
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

/// Assert every `(sql, expected rows)` case, where each row lists its values.
async fn check_rows(harness: &mut Harness, cases: &[(&str, &[&[&str]])]) {
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        let expected = expected
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(rows(&result), expected, "{sql}");
    }
}

/// Assert every `(sql, snowflake code, message fragment)` case raises.
async fn check_errors(harness: &mut Harness, cases: &[(&str, &str, &str)]) {
    for (sql, code, fragment) in cases {
        let error = match harness.try_exec(sql).await {
            Ok(result) => panic!("{sql} was accepted, returned {:?}", rows(&result)),
            Err(error) => error,
        };
        assert_eq!(error.code(), *code, "{sql}: {error}");
        let message = error.to_string();
        assert!(
            message.contains(fragment),
            "{sql}\n  got      {message}\n  expected a message containing {fragment}"
        );
    }
}

#[tokio::test]
async fn bool_functions_follow_their_truth_tables() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `functions/booland`, "Compute Boolean AND results for integers and
            // NULL values" — the page's own five cases.
            (
                "SELECT BOOLAND(1, -2), BOOLAND(0, 0), BOOLAND(0, NULL), \
                 BOOLAND(NULL, 3), BOOLAND(NULL, NULL)",
                &["true", "false", "false", "", ""],
            ),
            // `functions/boolor` — the page's six cases.
            (
                "SELECT BOOLOR(1, 2), BOOLOR(0, 2), BOOLOR(3, NULL), BOOLOR(0, 0), \
                 BOOLOR(NULL, 0), BOOLOR(NULL, NULL)",
                &["true", "true", "true", "false", "", ""],
            ),
            // `functions/boolxor` — the page's five cases.
            (
                "SELECT BOOLXOR(2, 0), BOOLXOR(1, -1), BOOLXOR(0, 0), \
                 BOOLXOR(NULL, 3), BOOLXOR(NULL, 0)",
                &["true", "false", "false", "", ""],
            ),
            // `functions/boolnot`.
            (
                "SELECT BOOLNOT(0), BOOLNOT(10), BOOLNOT(NULL)",
                &["true", "false", ""],
            ),
            // A column instead of a literal takes the same path.
            (
                "SELECT BOOLAND(TRUE, TRUE), BOOLOR(FALSE, TRUE), BOOLXOR(TRUE, TRUE)",
                &["true", "true", "false"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn bool_functions_round_fractions_before_testing_them() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `functions/booland`, "Compute Boolean AND results for
            // floating-point numbers": 0.3 and -0.4 round to zero.
            ("SELECT BOOLAND(2, 0.3)", &["false"]),
            ("SELECT BOOLAND(-0.4, 5)", &["false"]),
            ("SELECT BOOLOR(0.4, 0.3)", &["false"]),
            ("SELECT BOOLOR(-0.4, 0.3)", &["false"]),
            ("SELECT BOOLNOT(0.3)", &["true"]),
            ("SELECT BOOLNOT(-0.4)", &["true"]),
            // `functions/boolxor`: rounding *changes* the answer here, which is
            // why the page's workaround uses CEIL/FLOOR.
            ("SELECT BOOLXOR(2, 0.3)", &["true"]),
            ("SELECT BOOLXOR(0, 0.3)", &["false"]),
            ("SELECT BOOLXOR(2, CEIL(0.3))", &["false"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn the_logical_operators_do_not_round() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // The workarounds printed on the `BOOL*` pages: the operator form
            // sees 0.3 as non-zero, so it is TRUE.
            ("SELECT 2 AND 0.3", &["true"]),
            ("SELECT 0.4 OR 0.3", &["true"]),
            ("SELECT NOT -0.4", &["false"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn ternary_logic_matches_the_truth_tables() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE logical (c BOOLEAN)")
        .await;
    harness
        .exec("INSERT INTO logical VALUES (TRUE), (FALSE), (NULL)")
        .await;
    check(
        &mut harness,
        &[
            // `sql-reference/ternary-logic`: "Given a BOOLEAN column C".
            // The same three rows in one row of output.
            (
                "SELECT NOT TRUE, NOT FALSE, NOT NULL",
                &["false", "true", ""],
            ),
            (
                "SELECT TRUE AND NULL, FALSE AND NULL, TRUE OR NULL, FALSE OR NULL",
                &["", "false", "true", ""],
            ),
        ],
    )
    .await;
    // The three-row table again, one truth value per case. The rows are pinned
    // with a predicate rather than `ORDER BY c`, because where NULL sorts is a
    // separate question this test is not about.
    check(
        &mut harness,
        &[
            (
                "SELECT c AND NULL, c OR NULL, NOT c FROM logical WHERE c",
                &["", "true", "false"],
            ),
            (
                "SELECT c AND NULL, c OR NULL, NOT c FROM logical WHERE NOT c",
                &["false", "", "true"],
            ),
            (
                "SELECT c AND NULL, c OR NULL, NOT c FROM logical WHERE c IS NULL",
                &["", "", ""],
            ),
            (
                "SELECT c AND NOT c, c OR NOT c, NOT (c OR NULL) FROM logical WHERE c",
                &["false", "true", "false"],
            ),
            (
                "SELECT c AND NOT c, c OR NOT c, NOT (c OR NULL) FROM logical WHERE NOT c",
                &["false", "true", ""],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn to_boolean_reads_text_numbers_and_booleans() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `functions/to_boolean`, "Usage notes": the accept list, in both
            // directions and case-insensitively.
            (
                "SELECT TO_BOOLEAN('true'), TO_BOOLEAN('t'), TO_BOOLEAN('yes'), \
                 TO_BOOLEAN('y'), TO_BOOLEAN('on'), TO_BOOLEAN('1')",
                &["true", "true", "true", "true", "true", "true"],
            ),
            (
                "SELECT TO_BOOLEAN('false'), TO_BOOLEAN('f'), TO_BOOLEAN('no'), \
                 TO_BOOLEAN('n'), TO_BOOLEAN('off'), TO_BOOLEAN('0')",
                &["false", "false", "false", "false", "false", "false"],
            ),
            (
                "SELECT TO_BOOLEAN('TRUE'), TO_BOOLEAN('Yes'), TO_BOOLEAN('OFF')",
                &["true", "true", "false"],
            ),
            // "For a numeric expression: 0 returns FALSE. All non-zero numeric
            // values return TRUE."
            (
                "SELECT TO_BOOLEAN(0), TO_BOOLEAN(1), TO_BOOLEAN(-1), TO_BOOLEAN(0.5)",
                &["false", "true", "true", "true"],
            ),
            // A BOOLEAN passes through (the page's argument is string or
            // numeric; a BOOLEAN is already the target type).
            (
                "SELECT TO_BOOLEAN(TRUE), TO_BOOLEAN(FALSE), TO_BOOLEAN(NULL)",
                &["true", "false", ""],
            ),
            // `functions/try_to_boolean`: the same accept list, NULL on failure.
            (
                "SELECT TRY_TO_BOOLEAN('True'), TRY_TO_BOOLEAN('Not valid'), TRY_TO_BOOLEAN(1)",
                &["true", "", "true"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn try_conversions_null_only_the_failing_row() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE words (w VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO words VALUES ('yes'), ('maybe'), ('no')")
        .await;
    // One bad value must not NULL the whole column: `TRY_*` is per row.
    let result = harness
        .exec("SELECT TRY_TO_BOOLEAN(w) FROM words ORDER BY w")
        .await;
    assert_eq!(rows(&result), vec![vec![""], vec!["false"], vec!["true"]]);
}

#[tokio::test]
async fn casts_use_the_conversion_function_rules() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER, s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO flags VALUES (TRUE, 1, 'yes'), (FALSE, 0, 'no'), (NULL, NULL, NULL)")
        .await;
    check(
        &mut harness,
        &[
            // `sql-reference/data-type-conversion`: a cast "calls the
            // appropriate conversion function", so CAST follows TO_BOOLEAN —
            // including `yes`, which the implicit list rejects.
            (
                "SELECT CAST('true' AS BOOLEAN), CAST('yes' AS BOOLEAN), CAST(1 AS BOOLEAN)",
                &["true", "true", "true"],
            ),
            (
                "SELECT CAST(0 AS BOOLEAN), CAST(-1 AS BOOLEAN), CAST(2.5 AS BOOLEAN)",
                &["false", "true", "true"],
            ),
            (
                "SELECT TRY_CAST('maybe' AS BOOLEAN), TRY_CAST('1' AS BOOLEAN)",
                &["", "true"],
            ),
            // BOOLEAN → NUMBER is "castable, not coercible": TRUE is 1, FALSE 0.
            (
                "SELECT CAST(TRUE AS NUMBER), TRUE::NUMBER, TRUE::INT, FALSE::NUMBER",
                &["1", "1", "1", "0"],
            ),
            (
                "SELECT CAST(TRUE AS NUMBER(1,0)), CAST(FALSE AS NUMBER(1,0))",
                &["1", "0"],
            ),
            // A bare DECIMAL is `NUMBER(38, 0)`, and a FLOAT target is allowed
            // too (the conversion matrix lists NUMBER/DECFLOAT/VARCHAR).
            (
                "SELECT CAST(TRUE AS DECIMAL), CAST(TRUE AS DECIMAL(5,2)), CAST(FALSE AS FLOAT)",
                &["1", "1.00", "0.0"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[(
            "SELECT b::NUMBER, s::BOOLEAN FROM flags ORDER BY b",
            &[&["0", "false"], &["1", "true"], &["", ""]],
        )],
    )
    .await;

    check_errors(
        &mut harness,
        &[
            // `Boolean value … is not recognized`, 100037 / 22018.
            (
                "SELECT TO_BOOLEAN('maybe')",
                "100037",
                "Boolean value 'maybe'",
            ),
            // The accept list is exact: a numeric *string* is not on it.
            ("SELECT TO_BOOLEAN('1.0')", "100037", "Boolean value '1.0'"),
            (
                "SELECT CAST('1.0' AS BOOLEAN)",
                "100037",
                "Boolean value '1.0'",
            ),
            // `functions/to_boolean`: NaN and INF are an error, not TRUE.
            (
                "SELECT 'NaN'::FLOAT::BOOLEAN",
                "100037",
                "Boolean value 'NaN'",
            ),
            (
                "SELECT 'inf'::FLOAT::BOOLEAN",
                "100037",
                "Boolean value 'inf'",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn boolean_concat_allows_literals_and_columns_only() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN)")
        .await;
    harness.exec("INSERT INTO flags VALUES (TRUE)").await;
    check(
        &mut harness,
        &[
            // "Implicit conversion to a text string works for BOOLEAN literals
            // and BOOLEAN columns" (`sql-reference/data-types-logical`).
            ("SELECT 'Text for ' || TRUE", &["Text for true"]),
            ("SELECT 'b=' || b FROM flags", &["b=true"]),
            ("SELECT b || '!' FROM flags", &["true!"]),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // "A computed BOOLEAN expression … isn't implicitly converted":
            // 001044 / 42P13, Invalid argument types for function '||'.
            (
                "SELECT 'A' || (0 = 1)",
                "001044",
                "Invalid argument types for function '||': (VARCHAR, BOOLEAN)",
            ),
            (
                "SELECT 'A' || (b = TRUE) FROM flags",
                "001044",
                "Invalid argument types for function '||'",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn the_implicit_list_is_narrower_than_the_explicit_one() {
    let mut harness = Harness::new().await;
    // `data-types-logical`, "Implicit conversion": only 'true'/'false'.
    check(
        &mut harness,
        &[
            (
                "SELECT TRUE = TRUE, TRUE = 1, TRUE = 'true', FALSE = 0",
                &["true", "true", "true", "true"],
            ),
            ("SELECT NOT 'true', 'false' OR TRUE", &["false", "true"]),
            ("SELECT IFF(NULL, 'then', 'else')", &["else"]),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // 'yes' is TRUE for TO_BOOLEAN and an error where the value is
            // implicitly converted.
            ("SELECT TRUE = 'yes'", "100037", "Boolean value 'yes'"),
            ("SELECT NOT 'maybe'", "100037", "Boolean value 'maybe'"),
        ],
    )
    .await;
}

#[tokio::test]
async fn boolean_surface_round_trips_through_the_catalog() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER)")
        .await;
    harness
        .exec("INSERT INTO flags VALUES (TRUE, 1), (FALSE, 0), (NULL, NULL)")
        .await;
    let result = harness.exec("DESCRIBE TABLE flags").await;
    assert_eq!(rows(&result)[0][1], "BOOLEAN");
    let result = harness
        .exec("SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'FLAGS'")
        .await;
    assert_eq!(rows(&result)[0], vec!["B", "BOOLEAN"]);
    check(
        &mut harness,
        &[
            ("SELECT COUNT(b), COUNT(*) FROM flags", &["2", "3"]),
            (
                "SELECT MIN(b), MAX(b), ANY_VALUE(b) FROM flags",
                &["false", "true", "true"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[(
            "SELECT b, COUNT(*) FROM flags GROUP BY b ORDER BY b",
            &[&["false", "1"], &["true", "1"], &["", "1"]],
        )],
    )
    .await;
}

#[tokio::test]
async fn system_typeof_reports_the_documented_spellings() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE typed (b BOOLEAN, n NUMBER(5,0), s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO typed VALUES (TRUE, 1, 'abc')")
        .await;
    check(
        &mut harness,
        &[
            // `functions/system_typeof`, all five examples on the page.
            (
                "SELECT SYSTEM$TYPEOF(NULL), SYSTEM$TYPEOF(1), SYSTEM$TYPEOF(10000), \
                 SYSTEM$TYPEOF(1e10), SYSTEM$TYPEOF('something')",
                &[
                    "NULL[LOB]",
                    "NUMBER(1,0)[SB1]",
                    "NUMBER(5,0)[SB2]",
                    "NUMBER(11,0)[SB8]",
                    "VARCHAR(9)[LOB]",
                ],
            ),
            // The boolean pages use it to show the type a conversion produced.
            (
                "SELECT SYSTEM$TYPEOF(TO_BOOLEAN('yes')), SYSTEM$TYPEOF(TRUE)",
                &["BOOLEAN[SB1]", "BOOLEAN[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(b), SYSTEM$TYPEOF(n) FROM typed",
                &["BOOLEAN[SB1]", "NUMBER(5,0)[SB2]"],
            ),
        ],
    )
    .await;
}
