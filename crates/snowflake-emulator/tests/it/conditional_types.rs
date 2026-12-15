//! Snowflake's common type for the result branches of `CASE` and `IFF`.
//!
//! Neither page states the rule — `functions/case` has no returns section and
//! `functions/iff` only says "can return a value of any type" — so every
//! expectation here is the one a live account gave (`[live]` below), read
//! alongside the pair table on `sql-reference/data-type-conversion`. `IFF` has
//! no separate rule: it is rewritten to `CASE WHEN … THEN … ELSE … END` before
//! planning, so both spellings are exercised.
//!
//! The type is resolved by the pair table's fixed-point rule, so the *value* is
//! printed at the resolved scale (`THEN 1` next to `ELSE 2.5` is `1.0`). A
//! branch that is a literal contributes the `NUMBER` its digits spell
//! (`docs/number-functions.md` §4.4), which is what makes the resolved precision
//! Snowflake's: `THEN 1 … ELSE 2.5` is `NUMBER(2,1)`, not `NUMBER(38,1)`.
//!
//! A numeric branch next to a `BOOLEAN` one becomes `BOOLEAN` (`1` is TRUE, `0`
//! is FALSE), a numeric branch next to text keeps the number with the text read
//! as `NUMBER(18,5)`, and `BOOLEAN` beside text is decided by which comes first:
//! `[live]` `IFF(TRUE, 'true', TRUE)` is `'true'` while `IFF(TRUE, TRUE, 'a')` is
//! `TRUE`. The pairs `docs/number-functions.md` §9 still lists as different are
//! the ones with no rule here.

use crate::common::{Harness, rows};

/// Assert every `(sql, expected values)` case, one row each.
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
async fn a_numeric_branch_pair_prints_at_the_resolved_scale() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `[live]` 1.0, 2.5 — the integer branch takes the decimal's scale.
            ("SELECT IFF(TRUE, 1, 2.5)", &["1.0"]),
            ("SELECT IFF(FALSE, 1, 2.5)", &["2.5"]),
            ("SELECT CASE WHEN TRUE THEN 1 ELSE 2.5 END", &["1.0"]),
            ("SELECT CASE WHEN FALSE THEN 1 ELSE 2.5 END", &["2.5"]),
            // Two decimals keep the larger scale, whichever side comes first.
            ("SELECT IFF(TRUE, 1.5, 2.5)", &["1.5"]),
            ("SELECT IFF(FALSE, 1.5, 2.5)", &["2.5"]),
            // A nested `CASE` is resolved before its parent, so the parent sees
            // one decimal branch rather than an `Int64` and a `DECIMAL`.
            (
                "SELECT CASE WHEN TRUE THEN 1 ELSE CASE WHEN FALSE THEN 2.5 ELSE 3 END END",
                &["1.0"],
            ),
            // The resolved type is what the rest of the expression sees.
            ("SELECT IFF(TRUE, 1, 2.5) + 0.5", &["1.5"]),
            // A pair Snowflake reads as `FLOAT` follows the same table.
            ("SELECT IFF(TRUE, 1, 2.5::FLOAT)", &["1.0"]),
            // Unchanged: one type on both sides, or a NULL that adds none.
            ("SELECT IFF(TRUE, 1, 2)", &["1"]),
            ("SELECT IFF(TRUE, 1, NULL)", &["1"]),
            ("SELECT IFF(TRUE, 1.5, 2.50)", &["1.5"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_branch_pair_is_resolved_per_row_over_a_column() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE amounts (b BOOLEAN, n NUMBER(5,2))")
        .await;
    harness
        .exec("INSERT INTO amounts VALUES (TRUE, 2.5), (FALSE, 7.0)")
        .await;
    check_rows(
        &mut harness,
        &[
            // `[live]` 1.0 / 2.5 and 1.00 / 7.00: the integer column branch is
            // converted to the `NUMBER(5,2)` scale, not the other way round.
            (
                "SELECT CASE WHEN b THEN 1 ELSE 2.5 END FROM amounts ORDER BY b",
                &[&["2.5"], &["1.0"]],
            ),
            (
                "SELECT IFF(b, 1, n) FROM amounts ORDER BY b",
                &[&["7.00"], &["1.00"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn the_resolved_type_is_what_the_column_declares() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `[live]` NUMBER(2,1) / NUMBER(1,0) / FLOAT[DOUBLE].
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, 2.5))",
                &["NUMBER(2,1)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, 2))",
                &["NUMBER(1,0)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, 2.5::FLOAT))",
                &["FLOAT[DOUBLE]"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_resolved_branch_survives_the_plan_rewrite() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE amounts (b BOOLEAN, n NUMBER(5,2))")
        .await;
    harness
        .exec("INSERT INTO amounts VALUES (TRUE, 2.5), (FALSE, 7.0)")
        .await;
    // The resolved `CASE` formats itself differently once its branches carry
    // the `CAST`s, and a node above refers to these outputs *by name*: the
    // window column is named after the `ORDER BY` expression, the aggregate
    // after its argument, and a view or `CTAS` stores the resolved type. Each
    // would break on a rewrite that changed a name without following it.
    check_rows(
        &mut harness,
        &[
            (
                "SELECT ROW_NUMBER() OVER (ORDER BY CASE WHEN b THEN 1 ELSE 2.5 END) AS r \
                 FROM amounts ORDER BY r",
                &[&["1"], &["2"]],
            ),
            (
                "SELECT SUM(CASE WHEN b THEN 1 ELSE n END) FROM amounts",
                &[&["8.00"]],
            ),
            (
                "SELECT CASE WHEN b THEN 1 ELSE 2.5 END AS c, COUNT(*) \
                 FROM amounts GROUP BY c ORDER BY c",
                &[&["1.0", "1"], &["2.5", "1"]],
            ),
            (
                "SELECT IFF(b, IFF(b, 1, 2.5), 1) FROM amounts ORDER BY b",
                &[&["1.0"], &["1.0"]],
            ),
        ],
    )
    .await;

    harness
        .exec("CREATE OR REPLACE TABLE ctas_mixed AS SELECT CASE WHEN b THEN 1 ELSE 2.5 END AS c FROM amounts")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW view_mixed AS SELECT CASE WHEN b THEN 1 ELSE 2.5 END AS c FROM amounts")
        .await;
    check(
        &mut harness,
        &[
            ("SELECT COUNT(*) FROM ctas_mixed WHERE c = 1.0", &["1"]),
            ("SELECT COUNT(*) FROM view_mixed WHERE c = 2.5", &["1"]),
        ],
    )
    .await;
    let described = harness.exec("DESCRIBE TABLE ctas_mixed").await;
    assert_eq!(rows(&described)[0][1], "NUMBER(2,1)");
}

#[tokio::test]
async fn a_number_branch_beside_a_boolean_becomes_boolean() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE flags (b BOOLEAN, n NUMBER(5,2))")
        .await;
    harness
        .exec("INSERT INTO flags VALUES (TRUE, 2.5), (FALSE, 0)")
        .await;
    check(
        &mut harness,
        &[
            // `[live]` every one of these, and `BOOLEAN` regardless of order.
            ("SELECT IFF(TRUE, 1, TRUE)", &["true"]),
            ("SELECT IFF(TRUE, 0, TRUE)", &["false"]),
            ("SELECT IFF(TRUE, 2, TRUE)", &["true"]),
            ("SELECT IFF(TRUE, 1.5, TRUE)", &["true"]),
            ("SELECT IFF(TRUE, 0.0, FALSE)", &["false"]),
            ("SELECT IFF(TRUE, TRUE, 0)", &["true"]),
            ("SELECT IFF(FALSE, TRUE, 0)", &["false"]),
            ("SELECT IFF(FALSE, 0, TRUE)", &["true"]),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, TRUE))",
                &["BOOLEAN[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 2.5, TRUE))",
                &["BOOLEAN[SB1]"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[(
            "SELECT CASE WHEN b THEN 0 ELSE TRUE END FROM flags ORDER BY b",
            &[&["true"], &["false"]],
        )],
    )
    .await;
}

#[tokio::test]
async fn text_beside_a_boolean_is_decided_by_the_first_branch() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            // `[live]`: text first keeps text, the boolean becomes `'true'`/`'false'`.
            ("SELECT IFF(TRUE, 'true', TRUE)", &["true"]),
            ("SELECT IFF(FALSE, 'true', FALSE)", &["false"]),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 'x', TRUE))",
                &["VARCHAR(134217728)[LOB]"],
            ),
            // Boolean first keeps `BOOLEAN`; the text is read on the accept list.
            ("SELECT IFF(TRUE, TRUE, 'a')", &["true"]),
            ("SELECT IFF(FALSE, FALSE, 'yes')", &["true"]),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, TRUE, 'x'))",
                &["BOOLEAN[SB1]"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[
            // `[live]`: with both kinds present the order still decides, which a
            // pairwise fold would not give — `'a'` first is `VARCHAR` where `1`
            // first is `BOOLEAN` for the same three types.
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 'a' WHEN b THEN 1 ELSE TRUE END) \
                 FROM (VALUES (TRUE)) AS t(b)",
                &[&["VARCHAR(134217728)[LOB]"]],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 1 WHEN b THEN 'a' ELSE TRUE END) \
                 FROM (VALUES (TRUE)) AS t(b)",
                &[&["BOOLEAN[SB1]"]],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 'a' WHEN b THEN 1 \
                 WHEN b THEN TRUE ELSE 2.5 END) FROM (VALUES (TRUE)) AS t(b)",
                &[&["VARCHAR(134217728)[LOB]"]],
            ),
            // A `NULL` branch takes no part in the decision.
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN NULL WHEN b THEN 'a' ELSE TRUE END) \
                 FROM (VALUES (TRUE)) AS t(b)",
                &[&["VARCHAR(134217728)[LOB]"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_text_branch_beside_a_number_is_read_as_a_number() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE labelled (b BOOLEAN, s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO labelled VALUES (TRUE, '7'), (FALSE, '9.5')")
        .await;
    check_rows(
        &mut harness,
        &[
            // `[live]` 1.00000 / 9.50000: a text *value* is read as
            // `NUMBER(18,5)` (`data-type-conversion`), and the integer branch
            // takes its scale. The precision here is the integer-literal gap.
            (
                "SELECT CASE WHEN b THEN 1 ELSE s END FROM labelled ORDER BY b",
                &[&["9.50000"], &["1.00000"]],
            ),
        ],
    )
    .await;
    check(
        &mut harness,
        &[
            // A numeric string *constant* keeps the type of the number it
            // spells — `[live]` NUMBER(1,0) / NUMBER(2,1) / NUMBER(4,0).
            ("SELECT IFF(TRUE, '1', 2)", &["1"]),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, '1', 2))",
                &["NUMBER(1,0)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, '1.5', 2))",
                &["NUMBER(2,1)[SB1]"],
            ),
            // An exponent spelling is written positionally first, so the value
            // converts (`[live]` 1000).
            ("SELECT IFF(FALSE, 1, '1e3')", &["1000"]),
            // A space stops the fold, which is what Snowflake does too: the
            // argument becomes the non-constant `NUMBER(18,5)`.
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, ' 1', 2))",
                &["NUMBER(18,5)[SB1]"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_conversion_that_cannot_read_the_value_names_the_value() {
    let mut harness = Harness::new().await;
    // `[live]` both codes, and the same text in the message.
    check_errors(
        &mut harness,
        &[
            (
                "SELECT IFF(FALSE, FALSE, 'nope')",
                "100037",
                "Boolean value 'nope' is not recognized",
            ),
            (
                "SELECT IFF(FALSE, 1, '12abc')",
                "100038",
                "Numeric value '12abc' is not recognized",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_text_branch_beside_a_date_is_a_date() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE dated (b BOOLEAN, d DATE)")
        .await;
    harness
        .exec("INSERT INTO dated VALUES (TRUE, '2020-01-01'), (FALSE, '2020-01-02')")
        .await;
    check_rows(
        &mut harness,
        &[
            // `[live]` DATE in both orders, and the text is converted to it.
            (
                "SELECT CASE WHEN b THEN d ELSE '2020-03-04' END FROM dated ORDER BY b",
                &[&["2020-03-04"], &["2020-01-01"]],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 'x' ELSE d END) FROM dated",
                &[&["DATE[SB4]"], &["DATE[SB4]"]],
            ),
        ],
    )
    .await;
}

// ---------------------------------------------------------------------------
// Semi-structured branches, and `COALESCE` as the `CASE` chain it means
// ---------------------------------------------------------------------------

/// A branch pair that includes a semi-structured value, and the `COALESCE`
/// spelling of it.
///
/// `functions/coalesce` defines the call as "the first non-NULL expression among
/// its arguments" over a common type, which is the rule a `CASE` already follows
/// here (`conditional_rewrite` writes the call that way). DataFusion's own
/// `coalesce` instead insists the arguments already share a type, so
/// `COALESCE(text_col, TRUE)` was refused as `coalesce(Utf8, Boolean)` before the
/// rewrite existed. Every value and type below is `[live]`: a structured branch
/// loses only to text (`COALESCE(v:name, s)` answers the text, unquoted) and to a
/// boolean that comes first.
#[tokio::test]
async fn a_structured_branch_takes_snowflake_s_type() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE semi (id INTEGER, v VARIANT, s VARCHAR, b BOOLEAN, n INTEGER)",
        )
        .await;
    harness
        .exec(
            "INSERT INTO semi SELECT 1, \
             PARSE_JSON('{\"flag\": true, \"name\": \"a\", \"num\": 3}'), 'text2', TRUE, 5",
        )
        .await;
    harness
        .exec("INSERT INTO semi SELECT 2, PARSE_JSON('{\"name\": \"b\"}'), NULL, NULL, NULL")
        .await;

    check_rows(
        &mut harness,
        &[
            // `VARIANT` beside a boolean, in both orders: the variant first keeps
            // `VARIANT`, the boolean first keeps `BOOLEAN`.
            (
                "SELECT CASE WHEN TRUE THEN v:flag ELSE FALSE END FROM semi ORDER BY id",
                &[&["true"], &[""]],
            ),
            (
                "SELECT CASE WHEN TRUE THEN FALSE ELSE v:flag END FROM semi ORDER BY id",
                &[&["false"], &["false"]],
            ),
            // A number yields to the variant, a JSON string keeps its quotes when
            // nothing else is there to read it as text.
            (
                "SELECT CASE WHEN TRUE THEN v:num ELSE 7 END FROM semi ORDER BY id",
                &[&["3"], &[""]],
            ),
            (
                "SELECT CASE WHEN TRUE THEN v:name ELSE NULL END FROM semi ORDER BY id",
                &[&["\"a\""], &["\"b\""]],
            ),
            // Text wins, and the JSON string is unwrapped to the text it holds.
            (
                "SELECT CASE WHEN TRUE THEN v:name ELSE 'x' END FROM semi ORDER BY id",
                &[&["a"], &["b"]],
            ),
            // A typed `NULL` branch is a text branch; an untyped one takes the
            // other side's type.
            (
                "SELECT CASE WHEN id = 1 THEN v:name ELSE CAST(NULL AS VARCHAR) END FROM semi ORDER BY id",
                &[&["a"], &[""]],
            ),
            // Three branches resolve from the right: the number keeps the text
            // beside it out of the result, while a boolean beside text stays.
            (
                "SELECT id, CASE WHEN id = 1 THEN v:num WHEN id = 2 THEN 7 ELSE 'x' END FROM semi ORDER BY id",
                &[&["1", "3"], &["2", "7"]],
            ),
            (
                "SELECT id, CASE WHEN id = 1 THEN v:flag WHEN id = 2 THEN 'x' ELSE TRUE END FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "x"]],
            ),
            // `COALESCE` is the same rule, and the reason it had to be rewritten.
            (
                "SELECT id, COALESCE(v:flag, FALSE) FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "false"]],
            ),
            (
                "SELECT id, COALESCE(v:name, s) FROM semi ORDER BY id",
                &[&["1", "a"], &["2", "b"]],
            ),
            (
                "SELECT id, COALESCE(s, TRUE) FROM semi ORDER BY id",
                &[&["1", "text2"], &["2", "true"]],
            ),
            (
                "SELECT id, COALESCE(n, FALSE) FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "false"]],
            ),
            (
                "SELECT id, COALESCE(b, TRUE) FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "true"]],
            ),
            // The other two spellings of the same call.
            (
                "SELECT id, NVL(v:flag, FALSE) FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "false"]],
            ),
            (
                "SELECT id, IFNULL(v:flag, FALSE) FROM semi ORDER BY id",
                &[&["1", "true"], &["2", "false"]],
            ),
        ],
    )
    .await;

    // The declared type is the one Snowflake reports, which the arrow type — JSON
    // text in a `Utf8` column — cannot say.
    check(
        &mut harness,
        &[
            (
                "SELECT SYSTEM$TYPEOF(COALESCE(v:flag, FALSE)) FROM semi WHERE id = 1",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN TRUE THEN v:flag ELSE FALSE END) FROM semi WHERE id = 1",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(COALESCE(v:num, 7)) FROM semi WHERE id = 1",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN TRUE THEN FALSE ELSE v:flag END) FROM semi WHERE id = 1",
                &["BOOLEAN[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(COALESCE(n, FALSE)) FROM semi WHERE id = 1",
                &["BOOLEAN[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(COALESCE(v:name, s)) FROM semi WHERE id = 1",
                &["VARCHAR(134217728)[LOB]"],
            ),
        ],
    )
    .await;

    // A pair Snowflake cannot convert is still refused, at the value.
    check_errors(
        &mut harness,
        &[(
            "SELECT COALESCE('foo', 1)",
            "100038",
            "Numeric value 'foo' is not recognized",
        )],
    )
    .await;
}

#[tokio::test]
async fn a_branch_type_resolves_arithmetic_subqueries_and_a_udf_body() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE branches (b BOOLEAN, v VARIANT, s VARCHAR, x NUMBER)")
        .await;
    harness
        .exec(
            "INSERT INTO branches SELECT TRUE, \
             PARSE_JSON('{\"flag\":true,\"name\":\"a\",\"num\":3}'), 'abc', 4",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE FUNCTION plus_one(n NUMBER) RETURNS NUMBER AS 'n + 1'")
        .await;
    harness
        .exec("CREATE OR REPLACE FUNCTION add_b(t VARCHAR) RETURNS VARCHAR AS 't || ''b'''")
        .await;
    check(
        &mut harness,
        &[
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:flag ELSE plus_one(x) END) FROM branches",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:flag ELSE x + 1 END) FROM branches",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:num ELSE (SELECT 7) END) FROM branches",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:name ELSE add_b(s) END) FROM branches",
                &["VARCHAR(134217728)[LOB]"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[
            (
                "SELECT CASE WHEN b THEN v:flag ELSE plus_one(x) END FROM branches",
                &[&["true"]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:flag ELSE plus_one(x) END FROM branches",
                &[&["5"]],
            ),
            (
                "SELECT CASE WHEN b THEN v:num ELSE (SELECT 7) END FROM branches",
                &[&["3"]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:num ELSE (SELECT 7) END FROM branches",
                &[&["7"]],
            ),
            (
                "SELECT CASE WHEN b THEN v:name ELSE add_b(s) END FROM branches",
                &[&["a"]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:name ELSE add_b(s) END FROM branches",
                &[&["abcb"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_computed_text_expression_reports_the_maximum_length() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE semi (id INTEGER, v VARIANT, s VARCHAR, b BOOLEAN)")
        .await;
    harness
        .exec("INSERT INTO semi SELECT 1, PARSE_JSON('{\"name\":\"a\"}'), 'text', TRUE")
        .await;
    check(
        &mut harness,
        &[
            (
                "SELECT SYSTEM$TYPEOF(s) FROM semi",
                &["VARCHAR(16777216)[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(UPPER(s)) FROM semi",
                &["VARCHAR(134217728)[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN TRUE THEN v:name ELSE 'x' END) FROM semi",
                &["VARCHAR(134217728)[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(COALESCE(s, TRUE)) FROM semi",
                &["VARCHAR(134217728)[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CAST(1 AS VARCHAR))",
                &["VARCHAR(134217728)[LOB]"],
            ),
        ],
    )
    .await;
    let result = harness
        .exec(
            "SELECT UPPER(s), CASE WHEN TRUE THEN v:name ELSE 'x' END, \
             COALESCE(s, TRUE), s FROM semi",
        )
        .await;
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.length)
            .collect::<Vec<_>>(),
        vec![
            Some(134_217_728),
            Some(134_217_728),
            Some(134_217_728),
            Some(16_777_216),
        ]
    );
}

#[tokio::test]
async fn a_json_cast_or_scalar_function_branch_keeps_the_variant_pair() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE semi2 (b BOOLEAN, v VARIANT, s VARCHAR, n NUMBER)")
        .await;
    harness
        .exec(
            "INSERT INTO semi2 SELECT TRUE, \
             PARSE_JSON('{\"name\":\"a\",\"other\":\"b\",\"num\":3,\"flag\":true}'), 'abc', 4",
        )
        .await;
    check(
        &mut harness,
        &[
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:other ELSE v:name::VARCHAR END) FROM semi2",
                &["VARCHAR(134217728)[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:name ELSE v:num::NUMBER END) FROM semi2",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:name ELSE SQRT(n) END) FROM semi2",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:flag ELSE BOOLAND(1, 1) END) FROM semi2",
                &["VARIANT[LOB]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN v:other ELSE UPPER(s) END) FROM semi2",
                &["VARCHAR(134217728)[LOB]"],
            ),
        ],
    )
    .await;
    check_rows(
        &mut harness,
        &[
            (
                "SELECT CASE WHEN b THEN v:other ELSE v:name::VARCHAR END FROM semi2",
                &[&["b"]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:other ELSE v:name::VARCHAR END FROM semi2",
                &[&["a"]],
            ),
            (
                "SELECT CASE WHEN b THEN v:name ELSE v:num::NUMBER END FROM semi2",
                &[&["\"a\""]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:name ELSE v:num::NUMBER END FROM semi2",
                &[&["3"]],
            ),
            (
                "SELECT CASE WHEN b THEN v:name ELSE SQRT(n) END FROM semi2",
                &[&["\"a\""]],
            ),
            (
                "SELECT CASE WHEN b THEN v:other ELSE UPPER(s) END FROM semi2",
                &[&["b"]],
            ),
            (
                "SELECT CASE WHEN FALSE THEN v:other ELSE UPPER(s) END FROM semi2",
                &[&["ABC"]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn ctas_keeps_the_ddl_default_for_computed_text_expressions() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ctas_len (b BOOLEAN, v VARIANT, s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO ctas_len SELECT TRUE, PARSE_JSON('{\"name\":\"a\"}'), 'abc'")
        .await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE ctas_text AS SELECT \
             CASE WHEN b THEN v:name ELSE 'x' END AS c, UPPER(s) AS u, \
             CAST(1 AS VARCHAR(134217728)) AS m, s FROM ctas_len",
        )
        .await;
    let described = harness.exec("DESCRIBE TABLE ctas_text").await;
    assert_eq!(
        rows(&described)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec![
            "VARCHAR(16777216)",
            "VARCHAR(16777216)",
            "VARCHAR(134217728)",
            "VARCHAR(16777216)",
        ]
    );
}

#[tokio::test]
async fn greatest_and_least_poison_on_null_and_ignore_them_only_in_the_named_forms() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            ("SELECT GREATEST(1, NULL, 3), LEAST(1, NULL, 3)", &["", ""]),
            ("SELECT GREATEST(NULL, 3), LEAST(NULL, 3)", &["", ""]),
            (
                "SELECT GREATEST_IGNORE_NULLS(1, NULL, 3), LEAST_IGNORE_NULLS(1, NULL, 3)",
                &["3", "1"],
            ),
            (
                "SELECT GREATEST_IGNORE_NULLS(NULL, 3), LEAST_IGNORE_NULLS(NULL, 3)",
                &["3", "3"],
            ),
            (
                "SELECT GREATEST_IGNORE_NULLS(1, 3, 2), LEAST_IGNORE_NULLS(1, 3, 2)",
                &["3", "1"],
            ),
            (
                "SELECT GREATEST(NULL, NULL), GREATEST_IGNORE_NULLS(NULL, NULL), \
                 LEAST(NULL, NULL), LEAST_IGNORE_NULLS(NULL, NULL)",
                &["", "", "", ""],
            ),
            // One argument is the value itself, and so is its NULL.
            ("SELECT GREATEST(7), LEAST(7)", &["7", "7"]),
            ("SELECT GREATEST(NULL), LEAST(NULL)", &["", ""]),
            ("SELECT GREATEST(-1, -2), LEAST(-3, 2)", &["-1", "-3"]),
            // Unicode follows code point order, not ASCII-ish locale order.
            (
                "SELECT GREATEST('é', 'e', 'z'), LEAST('é', 'e', 'z')",
                &["é", "e"],
            ),
        ],
    )
    .await;

    harness
        .exec("CREATE OR REPLACE TABLE greatest_nums (id INTEGER, a INTEGER, b INTEGER, c INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO greatest_nums VALUES \
             (1, 1, 2, 3), (2, 1, NULL, 3), (3, NULL, NULL, NULL)",
        )
        .await;
    check_rows(
        &mut harness,
        &[
            (
                "SELECT id, GREATEST(a, b, c), LEAST(a, b, c), \
                        GREATEST_IGNORE_NULLS(a, b, c), LEAST_IGNORE_NULLS(a, b, c) \
                 FROM greatest_nums ORDER BY id",
                &[
                    &["1", "3", "1", "3", "1"],
                    &["2", "", "", "3", "1"],
                    &["3", "", "", "", ""],
                ],
            ),
            (
                "SELECT id, GREATEST(1, 3), GREATEST(a, 5) FROM greatest_nums ORDER BY id",
                &[&["1", "3", "5"], &["2", "3", "5"], &["3", "3", ""]],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn greatest_and_least_widen_numeric_arguments_and_keep_the_first_type() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            ("SELECT GREATEST(1, 3), LEAST(1, 3)", &["3", "1"]),
            ("SELECT GREATEST(1, 3.5), LEAST(1, 3.5)", &["3.5", "1.0"]),
            (
                "SELECT GREATEST(1, 3::INTEGER), LEAST(1, 3::INTEGER)",
                &["3", "1"],
            ),
            // A FLOAT anywhere widens the result to FLOAT.
            (
                "SELECT GREATEST(1, 2.5::FLOAT), LEAST(1, 2.5::FLOAT)",
                &["2.5", "1.0"],
            ),
            // The first argument decides a non-numeric result, so the number
            // is converted to text instead of the text failing as a number.
            ("SELECT GREATEST('b', 3), LEAST('b', 3)", &["b", "3"]),
            // A NULL first argument contributes no type, so the first real
            // argument still decides it.
            (
                "SELECT GREATEST_IGNORE_NULLS(NULL, 3), LEAST_IGNORE_NULLS(NULL, 3)",
                &["3", "3"],
            ),
            ("SELECT GREATEST(1, 3.5), LEAST(1, 3.5)", &["3.5", "1.0"]),
        ],
    )
    .await;

    let widened = harness.exec("SELECT GREATEST(1, 3.5)").await;
    let column = &widened.columns[0];
    assert_eq!(
        (column.wire_type.as_str(), column.precision, column.scale),
        ("fixed", Some(2), 1)
    );

    check(
        &mut harness,
        &[
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(1, 3))",
                &["NUMBER(1,0)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(1, 3.5))",
                &["NUMBER(2,1)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(1, 3::INTEGER))",
                &["NUMBER(38,0)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(1, 2.5::FLOAT))",
                &["FLOAT[DOUBLE]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST_IGNORE_NULLS(NULL, 3))",
                &["NUMBER(1,0)[SB1]"],
            ),
        ],
    )
    .await;

    let error = harness
        .try_exec("SELECT GREATEST(1, TRUE)")
        .await
        .expect_err("a numeric first argument rejects a boolean");
    assert!(
        error.to_string().contains("GREATEST"),
        "error should name the SQL function: {error}"
    );
}

#[tokio::test]
async fn greatest_and_least_order_variant_arguments_by_variant_rank() {
    let mut harness = Harness::new().await;
    check(
        &mut harness,
        &[
            (
                "SELECT GREATEST(PARSE_JSON('2'), PARSE_JSON('10')), \
                        LEAST(PARSE_JSON('2'), PARSE_JSON('10'))",
                &["10", "2"],
            ),
            // VARCHAR outranks NUMBER, and JSON null sorts last.
            (
                "SELECT GREATEST(PARSE_JSON('\"z\"'), PARSE_JSON('2')), \
                        LEAST(PARSE_JSON('\"z\"'), PARSE_JSON('2'))",
                &["\"z\"", "2"],
            ),
            (
                "SELECT GREATEST(PARSE_JSON('null'), PARSE_JSON('1')), \
                        LEAST(PARSE_JSON('null'), PARSE_JSON('1'))",
                &["null", "1"],
            ),
            // Arrays compare element by element; a shorter prefix is smaller.
            (
                "SELECT GREATEST(PARSE_JSON('[1]'), PARSE_JSON('[1,2]')), \
                        LEAST(PARSE_JSON('[1]'), PARSE_JSON('[1,2]'))",
                &["[\n  1,\n  2\n]", "[\n  1\n]"],
            ),
            // A SQL argument is wrapped as JSON and compared in the same order.
            (
                "SELECT GREATEST(PARSE_JSON('2'), 10), GREATEST(10, PARSE_JSON('2'))",
                &["10", "10"],
            ),
            (
                "SELECT GREATEST(PARSE_JSON('2'), NULL), \
                        GREATEST_IGNORE_NULLS(PARSE_JSON('2'), NULL)",
                &["", "2"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(PARSE_JSON('2'), PARSE_JSON('10')))",
                &["VARIANT[LOB]"],
            ),
            // A SQL-typed first argument still names the result type; the later
            // variant argument is converted to it rather than forcing VARIANT.
            (
                "SELECT SYSTEM$TYPEOF(GREATEST(10, PARSE_JSON('2')))",
                &["NUMBER(2,0)[SB1]"],
            ),
            (
                "SELECT GREATEST(10, PARSE_JSON('2')), GREATEST('a', PARSE_JSON('\"z\"'))",
                &["10", "z"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(GREATEST('a', PARSE_JSON('\"z\"')))",
                &["VARCHAR(134217728)[LOB]"],
            ),
        ],
    )
    .await;

    harness
        .exec("CREATE OR REPLACE TABLE variant_greatest (id INTEGER, a VARIANT, b VARIANT)")
        .await;
    harness
        .exec(
            "INSERT INTO variant_greatest \
             SELECT 1, PARSE_JSON('2'), PARSE_JSON('10') \
             UNION ALL SELECT 2, PARSE_JSON('\"z\"'), PARSE_JSON('2') \
             UNION ALL SELECT 3, NULL, PARSE_JSON('5')",
        )
        .await;
    check_rows(
        &mut harness,
        &[(
            "SELECT id, GREATEST(a, b), LEAST(a, b), \
                    GREATEST_IGNORE_NULLS(a, b), LEAST_IGNORE_NULLS(a, b) \
             FROM variant_greatest ORDER BY id",
            &[
                &["1", "10", "2", "10", "2"],
                &["2", "\"z\"", "2", "\"z\"", "2"],
                &["3", "", "", "5", "5"],
            ],
        )],
    )
    .await;

    harness
        .exec("CREATE OR REPLACE TABLE variant_shapes (o OBJECT, a ARRAY)")
        .await;
    harness
        .exec("INSERT INTO variant_shapes SELECT PARSE_JSON('{\"k\":1}'), PARSE_JSON('[1]')")
        .await;
    check(
        &mut harness,
        &[(
            "SELECT SYSTEM$TYPEOF(GREATEST(o, o)), SYSTEM$TYPEOF(LEAST(a, a)) FROM variant_shapes",
            &["OBJECT[LOB]", "ARRAY[LOB]"],
        )],
    )
    .await;
    let shaped = harness
        .exec("SELECT GREATEST(o, o) FROM variant_shapes")
        .await;
    assert_eq!(shaped.columns[0].wire_type, "object");
}

#[tokio::test]
async fn greatest_and_least_reject_invalid_and_incompatible_arguments() {
    let mut harness = Harness::new().await;
    check_errors(
        &mut harness,
        &[
            (
                "SELECT GREATEST(1, 'abc')",
                "100038",
                "Numeric value 'abc' is not recognized",
            ),
            (
                "SELECT GREATEST_IGNORE_NULLS(1, 'abc')",
                "100038",
                "Numeric value 'abc' is not recognized",
            ),
            (
                "SELECT GREATEST(TRUE, 'maybe')",
                "100037",
                "Boolean value 'maybe' is not recognized",
            ),
            (
                "SELECT GREATEST(DATE '2024-01-01', 'nope')",
                "100040",
                "Date 'nope' is not recognized",
            ),
            (
                "SELECT GREATEST(DATE '2024-01-01', TRUE)",
                "001044",
                "Invalid argument types for function 'GREATEST'",
            ),
            (
                "SELECT GREATEST(TRUE, 2.5::FLOAT)",
                "001044",
                "Invalid argument types for function 'GREATEST': (BOOLEAN, FLOAT)",
            ),
        ],
    )
    .await;

    harness
        .exec("CREATE OR REPLACE TABLE greatest_empty (d DATE)")
        .await;
    let error = harness
        .try_exec("SELECT GREATEST(d, TRUE) FROM greatest_empty")
        .await
        .expect_err("incompatible types must fail even with zero rows");
    assert_eq!(error.code(), "001044");

    for sql in [
        "SELECT GREATEST(DISTINCT 1, NULL, 3)",
        "SELECT GREATEST(1, NULL, 3) IGNORE NULLS",
        "SELECT GREATEST(1, NULL, 3) RESPECT NULLS",
    ] {
        assert!(
            harness.try_exec(sql).await.is_err(),
            "{sql} must not fall back to the null-skipping built-in"
        );
    }
}

#[tokio::test]
async fn greatest_text_results_report_the_widest_argument_length() {
    let mut harness = Harness::new().await;
    let result = harness
        .exec("SELECT GREATEST('a', 'long'), LEAST('a', 'long')")
        .await;
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.length)
            .collect::<Vec<_>>(),
        vec![Some(4), Some(4)]
    );
    check_rows(
        &mut harness,
        &[(
            "SELECT GREATEST('a', 'long'), LEAST('a', 'long'), \
                    SYSTEM$TYPEOF(GREATEST('a', 'long'))",
            &[&["long", "a", "VARCHAR(4)[LOB]"]],
        )],
    )
    .await;
}
