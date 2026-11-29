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
//! printed at the resolved scale (`THEN 1` next to `ELSE 2.5` is `1.0`). The
//! declared precision is wider than Snowflake's, and that is the integer-literal
//! gap rather than this rule: the engine types a bare integer as `NUMBER(38,0)`
//! where Snowflake types `1` as `NUMBER(1,0)` (`docs/number-functions.md` §9), so
//! the merged precision is `38` instead of `2`.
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
            ("SELECT IFF(TRUE, 1.5, 2.50)", &["1.50"]),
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
            // `[live]` NUMBER(2,1) / NUMBER(1,0) / FLOAT[DOUBLE]; the precision
            // here is the integer-literal gap, not this rule (see the module doc).
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, 2.5))",
                &["NUMBER(38,1)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, 1, 2))",
                &["NUMBER(38,0)[SB1]"],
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
    assert_eq!(rows(&described)[0][1], "NUMBER(38,1)");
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
                &["VARCHAR(16777216)[LOB]"],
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
                &[&["VARCHAR(16777216)[LOB]"]],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 1 WHEN b THEN 'a' ELSE TRUE END) \
                 FROM (VALUES (TRUE)) AS t(b)",
                &[&["BOOLEAN[SB1]"]],
            ),
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN 'a' WHEN b THEN 1 \
                 WHEN b THEN TRUE ELSE 2.5 END) FROM (VALUES (TRUE)) AS t(b)",
                &[&["VARCHAR(16777216)[LOB]"]],
            ),
            // A `NULL` branch takes no part in the decision.
            (
                "SELECT SYSTEM$TYPEOF(CASE WHEN b THEN NULL WHEN b THEN 'a' ELSE TRUE END) \
                 FROM (VALUES (TRUE)) AS t(b)",
                &[&["VARCHAR(16777216)[LOB]"]],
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
            // spells — `[live]` NUMBER(1,0) / NUMBER(2,1) / NUMBER(4,0), printed
            // here at the integer gap's precision.
            ("SELECT IFF(TRUE, '1', 2)", &["1"]),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, '1', 2))",
                &["NUMBER(38,0)[SB1]"],
            ),
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, '1.5', 2))",
                &["NUMBER(38,1)[SB1]"],
            ),
            // An exponent spelling is written positionally first, so the value
            // converts (`[live]` 1000).
            ("SELECT IFF(FALSE, 1, '1e3')", &["1000"]),
            // A space stops the fold, which is what Snowflake does too: the
            // argument becomes the non-constant `NUMBER(18,5)`.
            (
                "SELECT SYSTEM$TYPEOF(IFF(TRUE, ' 1', 2))",
                &["NUMBER(38,5)[SB1]"],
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
