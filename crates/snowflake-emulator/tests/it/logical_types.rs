//! Snowflake's BOOLEAN type and its functions, exercised through the engine.
//!
//! Every expectation here was checked against a live Snowflake account as well
//! as read on the pages: `sql-reference/data-types-logical` (the type, its
//! conversions, the `||` rule), `sql-reference/ternary-logic` (truth tables),
//! `sql-reference/data-type-conversion` (the castable/coercible matrix),
//! `functions/to_boolean`, `try_to_boolean`, `booland`, `boolor`, `boolxor`,
//! `boolnot`, `booland_agg`, `is_boolean`, `as_boolean` and `system_typeof`.
//!
//! The live run settled four things the pages do not state:
//!
//! * `WHERE <number>` and `WHERE <string>` are `002034` compile errors — a
//!   predicate is never coerced, in either direction;
//! * `CASE WHEN <number|string>` is `001038` and `IFF(<number|string>, …)` is
//!   `001044`, so function/`CASE` arguments are not coercion sites either;
//! * the implicit text conversion accepts the **whole** accept list
//!   (`NOT 'yes'` is FALSE), not just `'true'`/`'false'`;
//! * `BOOL*` text arguments are read as *numbers* (`100038` for `'yes'`), and
//!   `FLOAT`/`DOUBLE` is not convertible to BOOLEAN at all.
//!
//! Deviations that remain are collected in `docs/logical-types.md` §8.

use crate::common::{Harness, column_names, rows};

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
            // NULL values" — the page's own five cases (live: True, False,
            // False, None, None).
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
            // Text is a *number* here, so it goes through the numeric rule
            // (live probe): '1' is non-zero, '0.3' rounds to zero.
            (
                "SELECT BOOLAND('1', 1), BOOLAND('0.3', 1), BOOLAND('1.5', 0), BOOLNOT('0.4')",
                &["true", "false", "false", "true"],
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
            ("SELECT BOOLNOT(1.5::FLOAT)", &["false"]),
            ("SELECT BOOLAND(1.5::FLOAT, 1)", &["true"]),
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
            // sees 0.3 as non-zero, so it is TRUE (live: True, True, False).
            ("SELECT 2 AND 0.3", &["true"]),
            ("SELECT 0.4 OR 0.3", &["true"]),
            ("SELECT NOT -0.4", &["false"]),
            ("SELECT NOT 0", &["true"]),
            ("SELECT NOT 1", &["false"]),
            ("SELECT NOT 1.5::FLOAT", &["false"]),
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
            // Padded text is trimmed (live: True).
            ("SELECT TO_BOOLEAN('  yes  ')", &["true"]),
            // "For a numeric expression: 0 returns FALSE. All non-zero numeric
            // values return TRUE." — NUMBER, not FLOAT.
            (
                "SELECT TO_BOOLEAN(0), TO_BOOLEAN(1), TO_BOOLEAN(-1), TO_BOOLEAN(0.5)",
                &["false", "true", "true", "true"],
            ),
            // A BOOLEAN passes through.
            (
                "SELECT TO_BOOLEAN(TRUE), TO_BOOLEAN(FALSE), TO_BOOLEAN(NULL)",
                &["true", "false", ""],
            ),
            // `functions/try_to_boolean`: the same accept list, NULL on failure.
            (
                "SELECT TRY_TO_BOOLEAN('True'), TRY_TO_BOOLEAN('Not valid'), \
                 TRY_TO_BOOLEAN('yes')",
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
            // including `yes`, which the accept list has.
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
            (
                "SELECT CAST(TRUE AS DECIMAL), CAST(TRUE AS DECIMAL(5,2))",
                &["1", "1.00"],
            ),
            // BOOLEAN → VARCHAR (live: 'true', 'true').
            ("SELECT CAST(TRUE AS VARCHAR)", &["true"]),
            ("SELECT TRUE::VARCHAR", &["true"]),
            (
                "SELECT CAST(b::VARCHAR AS VARCHAR) FROM flags WHERE b",
                &["true"],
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
            // The accept list is exact; 100037 / 22018.
            (
                "SELECT TO_BOOLEAN('maybe')",
                "100037",
                "Boolean value 'maybe' is not recognized",
            ),
            (
                "SELECT TO_BOOLEAN('1.0')",
                "100037",
                "Boolean value '1.0' is not recognized",
            ),
            (
                "SELECT TO_BOOLEAN('-1')",
                "100037",
                "Boolean value '-1' is not recognized",
            ),
            (
                "SELECT CAST('1.0' AS BOOLEAN)",
                "100037",
                "Boolean value '1.0' is not recognized",
            ),
            // FLOAT is not convertible to BOOLEAN at all: 001007 / 22023.
            (
                "SELECT 'NaN'::FLOAT::BOOLEAN",
                "001007",
                "for parameter 'TO_BOOLEAN'",
            ),
            (
                "SELECT 'inf'::FLOAT::BOOLEAN",
                "001007",
                "for parameter 'TO_BOOLEAN'",
            ),
            (
                "SELECT CAST(1.5::FLOAT AS BOOLEAN)",
                "001007",
                "for parameter 'TO_BOOLEAN'",
            ),
            (
                "SELECT TO_BOOLEAN(1.5::FLOAT)",
                "001007",
                "for parameter 'TO_BOOLEAN'",
            ),
            // BOOLEAN is not convertible to FLOAT either.
            (
                "SELECT CAST(TRUE AS FLOAT)",
                "001007",
                "for parameter 'TO_DOUBLE'",
            ),
            (
                "SELECT CAST(TRUE AS DOUBLE)",
                "001007",
                "for parameter 'TO_DOUBLE'",
            ),
            (
                "SELECT TO_DOUBLE(TRUE)",
                "001007",
                "for parameter 'TO_DOUBLE'",
            ),
            // A type that is neither text nor numeric gets Snowflake's label
            // and code, not an Arrow name and a planner error.
            (
                "SELECT TO_BOOLEAN(CURRENT_DATE())",
                "001007",
                "invalid type [DATE] for parameter 'TO_BOOLEAN'",
            ),
            (
                "SELECT BOOLAND(CURRENT_DATE(), 1)",
                "001044",
                "Invalid argument types for function 'BOOLAND': (DATE, NUMBER(38,0))",
            ),
            // `TRY_` of a numeric is 001065 / 22023, even where CAST works.
            (
                "SELECT TRY_TO_BOOLEAN(1)",
                "001065",
                "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and BOOLEAN",
            ),
            (
                "SELECT TRY_CAST(2.5 AS BOOLEAN)",
                "001065",
                "Function TRY_CAST cannot be used with arguments of types NUMBER(2,1) and BOOLEAN",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn boolean_concat_rejects_predicates_but_converts_values() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN)")
        .await;
    harness.exec("INSERT INTO flags VALUES (TRUE)").await;
    check(
        &mut harness,
        &[
            // "Implicit conversion to a text string works for BOOLEAN literals
            // and BOOLEAN columns" — and, as the live probe shows, for other
            // boolean *values*.
            ("SELECT 'Text for ' || TRUE", &["Text for true"]),
            ("SELECT 'b=' || b FROM flags", &["b=true"]),
            ("SELECT b || '!' FROM flags", &["true!"]),
            ("SELECT 'A' || BOOLAND(1, 1)", &["Atrue"]),
            ("SELECT 'A' || TO_BOOLEAN('yes')", &["Atrue"]),
            (
                "SELECT 'A' || CASE WHEN TRUE THEN TRUE ELSE FALSE END",
                &["Atrue"],
            ),
            ("SELECT 'A' || IFF(TRUE, TRUE, FALSE)", &["Atrue"]),
            ("SELECT 'A' || (TRUE AND FALSE)", &["Afalse"]),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // "A computed BOOLEAN expression … isn't implicitly converted":
            // 001044 / 42P13. A *predicate* is the expression the probe finds
            // rejected — the operand types are printed verbatim.
            (
                "SELECT 'A' || (0 = 1)",
                "001044",
                "Invalid argument types for function '||': (VARCHAR(1), BOOLEAN)",
            ),
            (
                "SELECT 'A' || (1 < 2)",
                "001044",
                "Invalid argument types for function '||'",
            ),
            (
                "SELECT 'A' || (1 IS NULL)",
                "001044",
                "Invalid argument types for function '||'",
            ),
            (
                "SELECT 'A' || REGEXP_LIKE('a', 'a')",
                "001044",
                "Invalid argument types for function '||'",
            ),
            (
                "SELECT 'A' || EQUAL_NULL(1, 1)",
                "001044",
                "Invalid argument types for function '||'",
            ),
            (
                "SELECT 'A' || IS_BOOLEAN(PARSE_JSON('true'))",
                "001044",
                "Invalid argument types for function '||'",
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
async fn one_accept_list_serves_explicit_and_implicit_conversion() {
    let mut harness = Harness::new().await;
    // A live probe shows the implicit conversion accepts the whole list, not
    // just `'true'`/`'false'` as `data-types-logical` says: `NOT 'yes'` is
    // FALSE, `NOT 'on'` is FALSE, `NOT '1'` is FALSE.
    check(
        &mut harness,
        &[
            (
                "SELECT NOT 'true', NOT 'false', NOT 'yes', NOT 'on', NOT '1', NOT 't'",
                &["false", "true", "false", "false", "false", "false"],
            ),
            (
                "SELECT TRUE AND 'yes', FALSE OR 'off', TRUE = 'yes', TRUE = 'n'",
                &["true", "false", "true", "false"],
            ),
            (
                "SELECT TRUE = TRUE, TRUE = 1, TRUE = 'true', FALSE = 0",
                &["true", "true", "true", "true"],
            ),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // A value that is not on the list stays an error.
            ("SELECT TRUE = 'maybe'", "100037", "Boolean value 'maybe'"),
            ("SELECT NOT 'maybe'", "100037", "Boolean value 'maybe'"),
        ],
    )
    .await;
}

#[tokio::test]
async fn derived_table_and_cte_columns_keep_their_inferred_type() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE boolean_names (x BOOLEAN)")
        .await;
    harness
        .exec("INSERT INTO boolean_names VALUES (TRUE)")
        .await;
    // A derived projection converts like the literal it came from (live:
    // `NOT x` over `'false'` is TRUE, over `1` is FALSE).
    check(
        &mut harness,
        &[
            ("SELECT NOT x FROM (SELECT 'false' AS x)", &["true"]),
            ("SELECT NOT x FROM (SELECT 'true' AS x)", &["false"]),
            ("SELECT NOT x FROM (SELECT 1 AS x)", &["false"]),
            ("SELECT NOT x FROM (SELECT 0 AS x)", &["true"]),
            (
                "SELECT NOT x FROM (SELECT CAST(1 AS NUMBER) AS x)",
                &["false"],
            ),
            (
                "SELECT x AND TRUE FROM (SELECT 'false' AS x)",
                &["false"],
            ),
            (
                "SELECT x OR FALSE FROM (SELECT 1 AS x)",
                &["true"],
            ),
            (
                "WITH c AS (SELECT 'false' AS x) SELECT NOT x FROM c",
                &["true"],
            ),
            (
                "WITH a AS (SELECT 'false' AS x), b AS (SELECT x FROM a) SELECT NOT x FROM b",
                &["true"],
            ),
            ("SELECT NOT x FROM (SELECT 'false') t(x)", &["true"]),
            (
                "SELECT NOT x FROM (VALUES ('false')) AS t(x)",
                &["true"],
            ),
            ("SELECT NOT column1 FROM (VALUES ('false'))", &["true"]),
            (
                "WITH c(x) AS (SELECT 'false') SELECT NOT x FROM c",
                &["true"],
            ),
            // A same-named BOOLEAN column elsewhere in the statement must not
            // suppress the derived column's coercion.
            (
                "SELECT (SELECT NOT x FROM (SELECT 'false' AS x)) FROM boolean_names",
                &["true"],
            ),
            (
                "SELECT NOT b.x FROM (SELECT TRUE AS x) a, (SELECT 'false' AS x) b",
                &["true"],
            ),
            (
                "SELECT a.x AND TRUE, NOT b.x FROM (SELECT TRUE AS x) a, (SELECT 'false' AS x) b",
                &["true", "true"],
            ),
            // `COALESCE` is a `CASE` by the time this layer runs, and its common
            // type folds like Snowflake's: text + boolean is text, number +
            // boolean is boolean.
            (
                "SELECT NOT COALESCE('true', FALSE), NOT COALESCE('false', FALSE), \
                 NOT COALESCE(CAST(NULL AS VARCHAR), FALSE)",
                &["false", "true", "true"],
            ),
            (
                "SELECT NOT COALESCE(x, FALSE) FROM (SELECT 1 AS x)",
                &["false"],
            ),
            (
                "SELECT NOT COALESCE(x, 'false') FROM (SELECT 'true' AS x)",
                &["false"],
            ),
            (
                "SELECT NOT CASE WHEN TRUE THEN 'false' ELSE 'true' END",
                &["true"],
            ),
            (
                "SELECT 1 FROM (SELECT TRUE AS x) WHERE x",
                &["1"],
            ),
        ],
    )
    .await;
    // The same operand conversion rejects an unparseable string with 100037,
    // and a non-boolean WHERE predicate is 002034 — never coerced.
    check_errors(
        &mut harness,
        &[
            (
                "SELECT NOT x FROM (SELECT 'maybe' AS x)",
                "100037",
                "Boolean value 'maybe' is not recognized",
            ),
            (
                "SELECT NOT x FROM (SELECT 1 AS x) WHERE x",
                "002034",
                "Invalid data type [NUMBER(1,0)] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT 1.5 AS x) t WHERE x",
                "002034",
                "Invalid data type [NUMBER(2,1)] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT 'false' AS x) t WHERE x",
                "002034",
                "Invalid data type [VARCHAR(5)] for predicate [x]",
            ),
            (
                "SELECT NOT x FROM (VALUES ('false')) AS t(x) WHERE x",
                "002034",
                "Invalid data type [VARCHAR(5)] for predicate [x]",
            ),
            // Temporal and unbounded cast targets keep Snowflake's printed type.
            (
                "SELECT 1 FROM (SELECT CAST('2024-01-01' AS DATE) AS x) t WHERE x",
                "002034",
                "Invalid data type [DATE] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT DATE '2024-01-01' AS x) t WHERE x",
                "002034",
                "Invalid data type [DATE] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT TO_DATE('2024-01-01') AS x) t WHERE x",
                "002034",
                "Invalid data type [DATE] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT CAST('2024-01-01' AS TIMESTAMP_NTZ) AS x) t WHERE x",
                "002034",
                "Invalid data type [TIMESTAMP_NTZ(9)] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT CAST('2024-01-01' AS TIME) AS x) t WHERE x",
                "002034",
                "Invalid data type [TIME(9)] for predicate [x]",
            ),
            (
                "SELECT 1 FROM (SELECT CAST('false' AS VARCHAR) AS x) t WHERE x",
                "002034",
                "Invalid data type [VARCHAR(134217728)] for predicate [x]",
            ),
            (
                "SELECT NOT COALESCE(x, FALSE) FROM (SELECT 'maybe' AS x)",
                "100037",
                "Boolean value 'maybe' is not recognized",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn in_lists_and_between_bounds_coerce_like_comparisons() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER)")
        .await;
    harness
        .exec("INSERT INTO flags VALUES (TRUE, 1), (FALSE, 0)")
        .await;
    // `sql-reference/ternary-logic`: `c1 IN (c2, c3, …)` is syntactically
    // `(c1 = c2 OR c1 = c3 OR …)`, and `BETWEEN` is two comparisons, so both
    // convert their operands. Live: TRUE, TRUE, TRUE, TRUE.
    check(
        &mut harness,
        &[
            ("SELECT TRUE IN (TRUE, 1)", &["true"]),
            ("SELECT TRUE IN (1, 0)", &["true"]),
            ("SELECT 'true' IN (TRUE, FALSE)", &["true"]),
            ("SELECT TRUE BETWEEN FALSE AND 1", &["true"]),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[
            (
                "SELECT n FROM flags WHERE b IN (TRUE, 1) ORDER BY n",
                &[&["1"]],
            ),
            // A list with no BOOLEAN is left alone.
            (
                "SELECT n FROM flags WHERE n IN (0, 1) ORDER BY n",
                &[&["0"], &["1"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_view_body_is_validated_when_the_view_is_created() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER)")
        .await;
    harness
        .exec("INSERT INTO flags VALUES (TRUE, 1), (FALSE, 0)")
        .await;
    // A body Snowflake would refuse at creation must not be stored: CTAS
    // already fails, and the view path now runs the same chain.
    check_errors(
        &mut harness,
        &[
            (
                "CREATE OR REPLACE VIEW broken AS SELECT n FROM flags WHERE 1",
                "002034",
                "Invalid data type [NUMBER(1,0)] for predicate [1]",
            ),
            (
                "CREATE OR REPLACE VIEW broken AS SELECT CASE WHEN 1 THEN 1 END AS x",
                "001038",
                "Can not convert parameter '1' of type [NUMBER(1,0)]",
            ),
        ],
    )
    .await;
    // A valid body is still created and readable.
    harness
        .exec("CREATE OR REPLACE VIEW good AS SELECT n FROM flags WHERE b")
        .await;
    let result = harness.exec("SELECT * FROM good ORDER BY n").await;
    assert_eq!(rows(&result), vec![vec!["1"]]);
}

#[tokio::test]
async fn predicates_case_and_iff_are_not_coercion_sites() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN)")
        .await;
    harness.exec("INSERT INTO flags VALUES (TRUE)").await;
    check(
        &mut harness,
        &[
            // Only a real predicate is accepted where a predicate is required.
            ("SELECT 1 WHERE TRUE", &["1"]),
            ("SELECT 1 WHERE 1 = 1", &["1"]),
            ("SELECT b FROM flags WHERE b", &["true"]),
            ("SELECT CASE WHEN 1 = 1 THEN 'a' ELSE 'b' END", &["a"]),
            // A *simple* CASE compares values, so its WHEN parts are not
            // predicates and must not be coerced or rejected.
            ("SELECT CASE 1 WHEN 1 THEN 'a' ELSE 'b' END", &["a"]),
            ("SELECT CASE 'x' WHEN 'x' THEN 'a' ELSE 'b' END", &["a"]),
            ("SELECT IFF(1 = 1, 1, 2)", &["1"]),
            // `COUNT`, `MIN`, `MAX` and `ANY_VALUE` accept BOOLEAN.
            (
                "SELECT MIN(b), MAX(b), COUNT(b) FROM flags",
                &["true", "true", "1"],
            ),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // 002034 / 22000: the predicate is never coerced, either way.
            (
                "SELECT 1 WHERE 1",
                "002034",
                "Invalid data type [NUMBER(1,0)] for predicate [1]",
            ),
            (
                "SELECT 1 WHERE 'true'",
                "002034",
                "Invalid data type [VARCHAR(4)] for predicate ['true']",
            ),
            // `CASE` reports the value it could not convert: 001038 / 22023.
            (
                "SELECT CASE WHEN 1 THEN 'a' ELSE 'b' END",
                "001038",
                "Can not convert parameter '1' of type [NUMBER(1,0)] into expected type [BOOLEAN]",
            ),
            (
                "SELECT CASE WHEN 'true' THEN 'a' ELSE 'b' END",
                "001038",
                "Can not convert parameter ''true'' of type [VARCHAR(4)]",
            ),
            // `IFF` is a function: 001044 / 42P13.
            (
                "SELECT IFF(1, 1, 2)",
                "001044",
                "Invalid argument types for function 'IFF': (NUMBER(1,0), NUMBER(1,0), NUMBER(1,0))",
            ),
            (
                "SELECT IFF('true', 1, 2)",
                "001044",
                "Invalid argument types for function 'IFF'",
            ),
            // `BOOL*` takes numbers, not booleans, and not non-numeric text.
            (
                "SELECT BOOLAND(TRUE, TRUE)",
                "001044",
                "Invalid argument types for function 'BOOLAND': (BOOLEAN, BOOLEAN)",
            ),
            (
                "SELECT BOOLAND('yes', 1)",
                "100038",
                "Numeric value 'yes' is not recognized",
            ),
            (
                "SELECT BOOLAND('NaN', 1)",
                "100038",
                "Numeric value 'NaN' is not recognized",
            ),
            // A numeric aggregate rejects a BOOLEAN argument.
            (
                "SELECT SUM(TRUE)",
                "001044",
                "Invalid argument types for function 'SUM': (BOOLEAN)",
            ),
            (
                "SELECT AVG(TRUE)",
                "001044",
                "Invalid argument types for function 'AVG': (BOOLEAN)",
            ),
            // The guard sees through DISTINCT (the argument list is inspected,
            // not rebuilt).
            (
                "SELECT SUM(DISTINCT TRUE)",
                "001044",
                "Invalid argument types for function 'SUM': (BOOLEAN)",
            ),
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
        &[("SELECT COUNT(b), COUNT(*) FROM flags", &["2", "3"])],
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
async fn a_simple_case_compares_values_instead_of_conditions() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE mixed (b BOOLEAN, n NUMBER, s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO mixed VALUES (TRUE, 1, 'x'), (FALSE, 0, 'y')")
        .await;
    check_rows(
        &mut harness,
        &[
            (
                "SELECT CASE n WHEN 1 THEN 'one' ELSE 'other' END FROM mixed ORDER BY n",
                &[&["other"], &["one"]],
            ),
            (
                "SELECT CASE s WHEN 'x' THEN 'hit' ELSE 'miss' END FROM mixed ORDER BY n",
                &[&["miss"], &["hit"]],
            ),
            (
                "SELECT CASE b WHEN TRUE THEN 't' ELSE 'f' END FROM mixed ORDER BY n",
                &[&["f"], &["t"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_cast_projection_is_named_after_its_own_text() {
    let mut harness = Harness::new().await;
    // Two spellings of the same cast plan to the same DataFusion expression, so
    // without the name they collide ("Projections require unique expression
    // names"). Snowflake names each column after its text, and so does this.
    let result = harness
        .exec("SELECT CAST(TRUE AS VARCHAR), TRUE::VARCHAR")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["CAST(TRUE AS VARCHAR)", "TRUE::VARCHAR"]
    );
    assert_eq!(rows(&result), vec![vec!["true", "true"]]);
    // A cast with an alias keeps the alias.
    let result = harness.exec("SELECT CAST(1 AS INTEGER) AS x").await;
    assert_eq!(column_names(&result), vec!["X"]);
}

#[tokio::test]
async fn not_cannot_follow_the_concat_operator() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            ("SELECT 'A' || TRUE", &["Atrue"]),
            // Parenthesised, `NOT` is a value expression (live: Afalse).
            ("SELECT 'A' || (NOT TRUE)", &["Afalse"]),
            ("SELECT (NOT TRUE) || 'A'", &["falseA"]),
        ],
    )
    .await;
    check_errors(
        &mut harness,
        &[
            // `NOT` may not follow the operator, parenthesised or not:
            // `001003 (42000) … syntax error … unexpected 'NOT'`.
            (
                "SELECT 'A' || NOT TRUE",
                "001003",
                "syntax error line 1 unexpected 'NOT'",
            ),
            (
                "SELECT 'A' || NOT (TRUE)",
                "001003",
                "syntax error line 1 unexpected 'NOT'",
            ),
            // `NOT` binds looser than `||`, so `NOT a || b` converts the
            // *concatenation*: 100037 with the joined text (live).
            (
                "SELECT NOT TRUE || 'A'",
                "100037",
                "Boolean value 'trueA' is not recognized",
            ),
            (
                "SELECT NOT 'A' || 'B'",
                "100037",
                "Boolean value 'AB' is not recognized",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn update_and_delete_predicates_are_checked_too() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER)")
        .await;
    harness.exec("INSERT INTO flags VALUES (TRUE, 1)").await;
    check_errors(
        &mut harness,
        &[
            (
                "UPDATE flags SET n = 2 WHERE 1",
                "002034",
                "Invalid data type [NUMBER(1,0)] for predicate [1]",
            ),
            (
                "DELETE FROM flags WHERE 'true'",
                "002034",
                "Invalid data type [VARCHAR(4)] for predicate",
            ),
        ],
    )
    .await;
    // A real predicate still works.
    let result = harness.exec("UPDATE flags SET n = 2 WHERE n = 1").await;
    assert_eq!(rows(&result)[0][0], "1");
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
    harness
        .exec("CREATE OR REPLACE TABLE agg_t (n NUMBER(5,0), z NUMBER(10,2))")
        .await;
    harness
        .exec("INSERT INTO agg_t VALUES (1, 1.25), (2, 2.50)")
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
                "SELECT SYSTEM$TYPEOF(TO_BOOLEAN('yes')), SYSTEM$TYPEOF(TRUE), \
                 SYSTEM$TYPEOF(1.5)",
                &["BOOLEAN[SB1]", "BOOLEAN[SB1]", "NUMBER(2,1)[SB1]"],
            ),
            // A column read carries no value, so the storage class is the
            // narrow one; live reports `NUMBER(5,0)[SB1]` for a `NUMBER(5,0)`
            // column holding an ordinary value. A literal's class follows the
            // literal's own magnitude instead (see the `10000`/`1e10` rows).
            (
                "SELECT SYSTEM$TYPEOF(b), SYSTEM$TYPEOF(n) FROM typed",
                &["BOOLEAN[SB1]", "NUMBER(5,0)[SB1]"],
            ),
            // The class follows the scaled value, so a cast literal is scaled
            // before it is measured. Every row is a live answer.
            (
                "SELECT SYSTEM$TYPEOF(1.25::NUMBER(10,2)), SYSTEM$TYPEOF(1.35::NUMBER(10,2)), \
                 SYSTEM$TYPEOF(999::NUMBER(10,2)), SYSTEM$TYPEOF(1000::NUMBER(10,2)), \
                 SYSTEM$TYPEOF(1.35::NUMBER(13,12)), SYSTEM$TYPEOF(1.25::NUMBER(38,10))",
                &[
                    "NUMBER(10,2)[SB1]",
                    "NUMBER(10,2)[SB2]",
                    "NUMBER(10,2)[SB4]",
                    "NUMBER(10,2)[SB4]",
                    "NUMBER(13,12)[SB8]",
                    "NUMBER(38,10)[SB8]",
                ],
            ),
        ],
    )
    .await;

    // Structured types report their own name, not VARIANT (docs:
    // `sql-reference/data-types-structured` examples); only geospatial values
    // collapse to `VARIANT[LOB]`.
    check(
        &mut harness,
        &[(
            "SELECT SYSTEM$TYPEOF(CAST(NULL AS OBJECT)), SYSTEM$TYPEOF(CAST(NULL AS ARRAY)), \
                    SYSTEM$TYPEOF(CAST('{}' AS OBJECT)), SYSTEM$TYPEOF(ARRAY_CONSTRUCT(1)), \
                    SYSTEM$TYPEOF(OBJECT_CONSTRUCT('a', 1)), SYSTEM$TYPEOF(TO_VARIANT(1))",
            &[
                "OBJECT[LOB]",
                "ARRAY[LOB]",
                "OBJECT[LOB]",
                "ARRAY[LOB]",
                "OBJECT[LOB]",
                "VARIANT[LOB]",
            ],
        )],
    )
    .await;

    // An aggregate's output is a derived column, so `SYSTEM$TYPEOF` resolves it
    // through the aggregate's own rule (live answers: `NUMBER(18,0)`,
    // `NUMBER(13,0)`, `NUMBER(22,2)`).
    check(
        &mut harness,
        &[(
            "SELECT SYSTEM$TYPEOF(COUNT(*)), SYSTEM$TYPEOF(COUNT_IF(n > 0)), \
                    SYSTEM$TYPEOF(SUM(z)), SYSTEM$TYPEOF(AVG(z)) FROM agg_t",
            &[
                "NUMBER(18,0)[SB1]",
                "NUMBER(13,0)[SB1]",
                "NUMBER(22,2)[SB1]",
                "NUMBER(28,8)[SB1]",
            ],
        )],
    )
    .await;
}
