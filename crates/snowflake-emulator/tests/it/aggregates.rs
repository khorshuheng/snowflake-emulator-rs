//! Snowflake aggregate semantics, exercised through the engine.
//!
//! The expectations come from the doc pages named per test — the list of
//! functions itself is `sql-reference/functions-aggregation`, and each behaviour
//! quoted below was read on its own page (`functions/count_if`,
//! `functions/max_by`, `functions/mode`, `functions/percentile_disc`,
//! `functions/kurtosis`, `functions/skew`, `functions/booland_agg`,
//! `functions/bitand_agg`, `functions/listagg`, `functions/median`,
//! `functions/percentile_cont`, `functions/var_samp`).
//!
//! Deviations from the pages are collected in `docs/aggregate-functions.md`.

use crate::common::{Harness, rows};

/// Assert every `(sql, expected single value)` case.
async fn check(harness: &mut Harness, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("statement failed: {sql}\n  {error}");
        });
        let values = rows(&result);
        assert_eq!(values.len(), 1, "{sql} returned {} rows", values.len());
        assert_eq!(
            values[0].len(),
            1,
            "{sql} returned {} columns",
            values[0].len()
        );
        assert_eq!(
            values[0][0], *expected,
            "{sql}\n  got      {}\n  expected {}",
            values[0][0], expected
        );
    }
}

/// Assert every `(sql, expected message fragment)` case raises.
async fn check_errors(harness: &mut Harness, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        let error = match harness.try_exec(sql).await {
            Ok(result) => panic!("{sql} was accepted, returned {:?}", rows(&result)),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains(expected),
            "{sql}\n  got      {error}\n  expected a message containing {expected}"
        );
    }
}

/// The first column of every row, in query order.
async fn single_column(harness: &mut Harness, sql: &str) -> Vec<String> {
    rows(&harness.exec(sql).await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

/// The emulator renders an ARRAY cell as indented JSON.
fn pretty_array(values: &[&str]) -> String {
    if values.is_empty() {
        return "[]".to_string();
    }
    format!("[\n  {}\n]", values.join(",\n  "))
}

/// `t` has a NULL in `x` and a row whose `y` is the maximum but whose `x` is
/// NULL, so `MAX_BY`'s NULL-preserving rule is observable.
async fn harness() -> Harness {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE t (x INTEGER, y INTEGER, ny INTEGER)")
        .await;
    harness
        .exec("INSERT INTO t VALUES (1, 10, NULL), (2, 20, NULL), (3, 30, NULL), (NULL, 40, NULL)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE d (v DECIMAL(10,2))")
        .await;
    harness
        .exec("INSERT INTO d VALUES (10.00), (20.00), (21.00)")
        .await;
    harness.exec("CREATE OR REPLACE TABLE s (c VARCHAR)").await;
    harness
        .exec("INSERT INTO s VALUES ('1.5'), ('2.5'), ('one')")
        .await;
    harness
}

#[tokio::test]
async fn count_if_counts_only_true_conditions() {
    // `functions/count_if`: "The condition is an expression that should evaluate
    // to a BOOLEAN value"; NULL does not satisfy it (ternary logic).
    let cases: &[(&str, &str)] = &[
        ("SELECT COUNT_IF(x > 1) FROM t", "2"),
        ("SELECT COUNT_IF(TRUE) FROM t", "4"),
        ("SELECT COUNT_IF(x > 100) FROM t", "0"),
        ("SELECT COUNT_IF(NULL) FROM t", "0"),
        (
            "SELECT COUNT_IF(x IS NOT NULL AND y IS NOT NULL) FROM t",
            "3",
        ),
    ];
    check(&mut harness().await, cases).await;
}

#[tokio::test]
async fn count_if_is_a_window_function() {
    let mut harness = harness().await;
    let values = rows(
        &harness
            .exec("SELECT COUNT_IF(x > 1) OVER (ORDER BY y) FROM t")
            .await,
    );
    assert_eq!(
        values,
        vec![
            vec!["0".to_string()],
            vec!["1".to_string()],
            vec!["2".to_string()],
            vec!["2".to_string()]
        ]
    );
}

#[tokio::test]
async fn max_by_and_min_by_pick_the_extreme_row() {
    // `functions/max_by`: NULLs in the `by` column are ignored; the returned
    // column keeps its own value, including NULL.
    let cases: &[(&str, &str)] = &[
        ("SELECT MIN_BY(x, y) FROM t", "1"),
        ("SELECT MAX_BY(y, x) FROM t", "30"),
        // The greatest y belongs to the row whose x is NULL.
        ("SELECT MAX_BY(x, y) IS NULL FROM t", "true"),
        // All-NULL `by` column: NULL, whatever the third argument says.
        ("SELECT MAX_BY(x, ny) IS NULL FROM t", "true"),
        ("SELECT MIN_BY(x, ny) IS NULL FROM t", "true"),
        ("SELECT MAX_BY(x, ny, 2) IS NULL FROM t", "true"),
        // With a count the result is an ARRAY ordered by the `by` column.
        ("SELECT MAX_BY(x, y, 2)::VARCHAR FROM t", "[null,3]"),
        ("SELECT MIN_BY(x, y, 2)::VARCHAR FROM t", "[1,2]"),
    ];
    check(&mut harness().await, cases).await;
}

#[tokio::test]
async fn max_by_is_aggregate_only() {
    // The page has no window-function form.
    check_errors(
        &mut harness().await,
        &[
            (
                "SELECT MAX_BY(x, y) OVER () FROM t",
                "MAX_BY cannot be used as a window function",
            ),
            (
                "SELECT MIN_BY(x, y) OVER () FROM t",
                "MIN_BY cannot be used as a window function",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn mode_returns_the_most_frequent_value() {
    // `functions/mode`: NULLs are ignored and "Even if NULL is the most
    // frequent value, the function does not return NULL"; ties return one of the
    // tied values, so only the unambiguous cases are asserted here.
    let mut harness = harness().await;
    harness.exec("CREATE OR REPLACE TABLE m (v INTEGER)").await;
    harness
        .exec("INSERT INTO m VALUES (1), (2), (2), (NULL), (NULL), (NULL)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT MODE(v) FROM m", "2"),
        ("SELECT MODE(c) FROM s", "1.5"),
        ("SELECT MODE(ny) IS NULL FROM t", "true"),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn percentile_disc_chooses_the_nearest_rank() {
    // `functions/percentile_disc` example: 0.25 of `(0, 10, 20, 30, 40)` is
    // `10.00`, and of `(10, 20, 25, 30)` also `10.00` — `ceil(p * n)`, not
    // interpolation.
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE p (k INT, v DECIMAL(10,2))")
        .await;
    harness
        .exec(
            "INSERT INTO p VALUES (0, 0), (0, 10), (0, 20), (0, 30), (0, 40), \
             (2, 10), (2, 20), (2, 25), (2, 30), (4, NULL)",
        )
        .await;
    let cases: &[(&str, &str)] = &[
        (
            "SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v) FROM p WHERE k = 0",
            "10.00",
        ),
        (
            "SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v) FROM p WHERE k = 2",
            "10.00",
        ),
        (
            "SELECT PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY v) FROM p WHERE k = 0",
            "40.00",
        ),
        (
            "SELECT PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY v) FROM p WHERE k = 0",
            "0.00",
        ),
        // Descending order mirrors the percentile.
        (
            "SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v DESC) FROM p WHERE k = 0",
            "30.00",
        ),
        // A single value is returned for any percentile.
        (
            "SELECT PERCENTILE_DISC(0.3) WITHIN GROUP (ORDER BY x) FROM t WHERE x = 2",
            "2",
        ),
        (
            "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY ny) IS NULL FROM t",
            "true",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn percentile_disc_requires_a_constant_percentile() {
    check_errors(
        &mut harness().await,
        &[(
            "SELECT PERCENTILE_DISC(x) WITHIN GROUP (ORDER BY y) FROM t",
            "Percentile value for 'PERCENTILE_DISC' must be a literal",
        )],
    )
    .await;
}

#[tokio::test]
async fn aggregate_merge_keeps_the_argument_type_and_scale() {
    // A UNION ALL makes the aggregate input multi-partition, so the plan keeps
    // Partial -> Final and actually calls merge_batch. The restored state must
    // carry the argument's declared type and scale.
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE mp (k INTEGER, i INTEGER, d DECIMAL(10,2), f FLOAT)")
        .await;
    harness
        .exec(
            "INSERT INTO mp VALUES (1, 1, 10.25, 1.5), (1, 2, 20.50, 2.5), \
             (2, 2, 20.50, 3.5), (2, 5, 40.00, 4.5)",
        )
        .await;
    let merged = "(SELECT * FROM mp WHERE k = 1 UNION ALL SELECT * FROM mp WHERE k = 2)";
    for (aggregate, expected, wire_type, scale) in [
        (
            "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY d)",
            "20.50",
            "fixed",
            2,
        ),
        (
            "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY i)",
            "2",
            "fixed",
            0,
        ),
        (
            "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY f)",
            "2.5",
            "real",
            0,
        ),
        ("MODE(d)", "20.50", "fixed", 2),
        ("MODE(i)", "2", "fixed", 0),
        ("MAX_BY(d, i)", "40.00", "fixed", 2),
        ("MIN_BY(i, d)", "1", "fixed", 0),
        (
            "LISTAGG(d, ',') WITHIN GROUP (ORDER BY i)",
            "10.25,20.50,20.50,40.00",
            "text",
            0,
        ),
    ] {
        let sql = format!("SELECT {aggregate} FROM {merged}");
        let result = harness.exec(&sql).await;
        let column = &result.columns[0];
        assert_eq!(column.wire_type, wire_type, "{sql}: {column:?}");
        assert_eq!(column.scale, scale, "{sql}: {column:?}");
        assert_eq!(rows(&result)[0][0], expected, "{sql}");
    }
    let window = harness
        .exec(
            "SELECT k, PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY d) \
             OVER (PARTITION BY k) FROM mp ORDER BY k",
        )
        .await;
    assert_eq!(window.columns[1].wire_type, "fixed");
    assert_eq!(window.columns[1].scale, 2);
    let values = rows(&window);
    assert_eq!(values[0][1], "10.25");
    assert_eq!(values[2][1], "20.50");
}

#[tokio::test]
async fn kurtosis_and_skew_match_the_documented_formulas() {
    // `functions/kurtosis` example: the table's k, v columns give
    // 5.000000000000 and -2.324218750000; `functions/skew` example gives
    // -2.236069766 for the same k.
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE aggr (k INT, v DECIMAL(10,2))")
        .await;
    harness
        .exec("INSERT INTO aggr VALUES (1,10), (2,10), (2,20), (2,25), (2,30)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT KURTOSIS(k) FROM aggr", "5.000000000000"),
        ("SELECT KURTOSIS(v) FROM aggr", "-2.324218750000"),
        // The page prints -2.236069766; the formula below gives -2.2360680, a
        // ~2e-6 difference in Snowflake's own accumulation, so this asserts the
        // leading digits only.
        ("SELECT ROUND(SKEW(k), 5) FROM aggr", "-2.23607"),
        // Fewer than four records: NULL (`functions/kurtosis`), three for SKEW.
        ("SELECT KURTOSIS(x) IS NULL FROM t", "true"),
        ("SELECT SKEW(x) IS NULL FROM t WHERE x < 3", "true"),
        ("SELECT SKEW(x) FROM t", "0.0"),
        ("SELECT KURTOSIS(ny) IS NULL FROM t", "true"),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn boolean_aggregates_convert_numbers_and_ignore_nulls() {
    // `functions/booland_agg`: "Numeric values are converted to TRUE if they are
    // non-zero", strings go through `TO_BOOLEAN`'s accept list.
    let mut harness = harness().await;
    harness.exec("CREATE OR REPLACE TABLE b (v BOOLEAN)").await;
    harness
        .exec("INSERT INTO b VALUES (TRUE), (TRUE), (FALSE), (NULL)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT BOOLAND_AGG(v) FROM b", "false"),
        ("SELECT BOOLOR_AGG(v) FROM b", "true"),
        // Two TRUE values: an even number, so BOOLXOR_AGG is FALSE.
        ("SELECT BOOLXOR_AGG(v) FROM b", "false"),
        ("SELECT BOOLXOR_AGG(x > 2) FROM t", "true"),
        ("SELECT BOOLAND_AGG(x) FROM t", "true"),
        ("SELECT BOOLOR_AGG(x) FROM t", "true"),
        ("SELECT BOOLAND_AGG(ny) IS NULL FROM t", "true"),
        ("SELECT BOOLOR_AGG(ny) IS NULL FROM t", "true"),
        ("SELECT BOOLXOR_AGG(ny) IS NULL FROM t", "true"),
    ];
    check(&mut harness, cases).await;
    check_errors(
        &mut harness,
        &[(
            "SELECT BOOLAND_AGG('invalid type') FROM t",
            "Boolean value 'invalid type' is not recognized",
        )],
    )
    .await;
}

#[tokio::test]
async fn bitwise_aggregates_fold_the_integers() {
    // `functions/bitand_agg`: "Numeric values are aggregated to the nearest
    // INTEGER"; "The data type of the returned value is NUMBER(38, 0)".
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE bits (v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO bits VALUES (6), (3), (NULL)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT BITAND_AGG(v) FROM bits", "2"),
        ("SELECT BITOR_AGG(v) FROM bits", "7"),
        ("SELECT BITXOR_AGG(v) FROM bits", "5"),
        ("SELECT BITAND_AGG(v + 0.4) FROM bits", "2"),
        ("SELECT BITOR_AGG(ny) IS NULL FROM t", "true"),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn variance_aliases_resolve_to_their_pages() {
    // `functions/variance` and `functions/variance_pop` are alias pages.
    let cases: &[(&str, &str)] = &[
        ("SELECT VAR_POP(x) FROM t", "0.6666666666666666"),
        ("SELECT VARIANCE_POP(x) FROM t", "0.6666666666666666"),
        ("SELECT VAR_SAMP(x) FROM t", "1.0"),
        ("SELECT VARIANCE(x) FROM t", "1.0"),
        ("SELECT VARIANCE_SAMP(x) FROM t", "1.0"),
    ];
    check(&mut harness().await, cases).await;
}

#[tokio::test]
async fn grouping_id_is_an_alias_for_grouping() {
    let mut harness = harness().await;
    let by_grouping = rows(
        &harness
            .exec("SELECT GROUPING(x) FROM t GROUP BY ROLLUP(x) ORDER BY 1")
            .await,
    );
    let by_alias = rows(
        &harness
            .exec("SELECT GROUPING_ID(x) FROM t GROUP BY ROLLUP(x) ORDER BY 1")
            .await,
    );
    assert_eq!(by_grouping, by_alias);
    assert_eq!(by_alias.first().unwrap()[0], "0");
    assert_eq!(by_alias.last().unwrap()[0], "1");
}

#[tokio::test]
async fn listagg_keeps_distinct_and_its_empty_string_rules() {
    // `functions/listagg`: DISTINCT is in the syntax; "If the input is empty, an
    // empty string is returned" and "If all input expressions evaluate to NULL,
    // the output is an empty string"; the delimiter is optional and defaults to
    // ''.
    let cases: &[(&str, &str)] = &[
        ("SELECT LISTAGG(x) FROM t", "123"),
        ("SELECT LISTAGG(x, '|') FROM t", "1|2|3"),
        ("SELECT LISTAGG(DISTINCT x) FROM t", "123"),
        (
            "SELECT LISTAGG(DISTINCT x) WITHIN GROUP (ORDER BY x) FROM t",
            "123",
        ),
        (
            "SELECT LISTAGG(DISTINCT x) WITHIN GROUP (ORDER BY x DESC) FROM t",
            "321",
        ),
        (
            "SELECT LISTAGG(x, ',') WITHIN GROUP (ORDER BY x DESC) FROM t",
            "3,2,1",
        ),
        // NULLs are skipped, so the all-NULL group is the empty string.
        ("SELECT LISTAGG(ny) FROM t", ""),
        // A group with no rows is the empty string too: live answers
        // `LISTAGG(x, ',')` over `WHERE 1 = 0` with `''`.
        ("SELECT LISTAGG(x) FROM t WHERE 1 = 0", ""),
        ("SELECT LISTAGG(x) IS NULL FROM t WHERE 1 = 0", "false"),
        // A non-string expression is cast, as the page requires.
        ("SELECT LISTAGG(v, '-') FROM d", "10.00-20.00-21.00"),
    ];
    check(&mut harness().await, cases).await;
}

#[tokio::test]
async fn listagg_distinct_must_order_by_the_aggregated_column() {
    // `functions/listagg`: "both must refer to the same column".
    check_errors(
        &mut harness().await,
        &[(
            "SELECT LISTAGG(DISTINCT x) WITHIN GROUP (ORDER BY y) FROM t",
            "LISTAGG with DISTINCT: [y] is not a valid order by expression",
        )],
    )
    .await;
}

#[tokio::test]
async fn listagg_is_a_window_function() {
    let mut harness = harness().await;
    let values = rows(
        &harness
            .exec("SELECT LISTAGG(x, ',') OVER (PARTITION BY y) FROM t")
            .await,
    );
    assert_eq!(
        values,
        vec![
            vec!["1".to_string()],
            vec!["2".to_string()],
            vec!["3".to_string()],
            vec![String::new()],
        ]
    );
}

#[tokio::test]
async fn moving_window_frames_match_live() {
    // `ARRAY_AGG` and `COUNT_IF` are the emulator aggregates live lets use a
    // moving frame. The expected rows were measured on `sf-live` over this
    // fixture; NULL values are omitted from `ARRAY_AGG` and an empty frame
    // answers `[]`.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE frames (x INTEGER, y INTEGER, g VARCHAR, s VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO frames VALUES \
             (1,1,'A','表'),(1,2,'A',''),(2,3,'A','é'), \
             (NULL,4,'A','表'),(3,5,'B',NULL),(2,6,'B','x')",
        )
        .await;
    let array_cases: &[(&str, &[&[&str]])] = &[
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM frames ORDER BY y",
            &[
                &["1"],
                &["1", "1"],
                &["1", "2"],
                &["2"],
                &["3"],
                &["3", "2"],
            ],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) \
             FROM frames ORDER BY y",
            &[
                &["1", "1"],
                &["1", "2"],
                &["2"],
                &["3"],
                &["3", "2"],
                &["2"],
            ],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) \
             FROM frames ORDER BY y",
            &[
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
                &["1", "2", "3", "2"],
                &["2", "3", "2"],
                &["3", "2"],
                &["3", "2"],
            ],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) FROM frames ORDER BY y",
            &[
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
                &["1", "1", "2", "3", "2"],
            ],
        ),
        (
            "SELECT ARRAY_AGG(s) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM frames ORDER BY y",
            &[
                &["\"表\""],
                &["\"表\"", "\"\""],
                &["\"\"", "\"é\""],
                &["\"é\"", "\"表\""],
                &["\"表\""],
                &["\"x\""],
            ],
        ),
        (
            "SELECT ARRAY_AGG(s) OVER (ORDER BY y ROWS BETWEEN 0 PRECEDING AND CURRENT ROW) \
             FROM frames ORDER BY y",
            &[
                &["\"表\""],
                &["\"\""],
                &["\"é\""],
                &["\"表\""],
                &[],
                &["\"x\""],
            ],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING) \
             FROM frames ORDER BY y",
            &[&[], &[], &["1"], &["1", "1"], &["1", "2"], &["2"]],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) \
             FROM frames ORDER BY y",
            &[&["2"], &["3"], &["3", "2"], &["2"], &[], &[]],
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y RANGE BETWEEN 5 PRECEDING AND 1 PRECEDING) \
             FROM (VALUES (1,1),(2,10),(3,20),(4,30)) AS t(x,y) ORDER BY y",
            &[&[], &[], &[], &[]],
        ),
    ];
    for (sql, expected) in array_cases {
        let got = single_column(&mut harness, sql).await;
        let expected: Vec<String> = expected.iter().map(|values| pretty_array(values)).collect();
        assert_eq!(got, expected, "{sql}");
    }

    let numeric_cases: &[(&str, &[&str])] = &[
        (
            "SELECT COUNT_IF(x > 1) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM frames ORDER BY y",
            &["0", "0", "1", "1", "1", "2"],
        ),
        (
            "SELECT COUNT_IF(x > 1) OVER (ORDER BY y ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) \
             FROM frames ORDER BY y",
            &["0", "1", "1", "1", "2", "1"],
        ),
        (
            "SELECT LISTAGG(x, ',') OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) FROM frames ORDER BY y",
            &["1,1,2,3,2"; 6],
        ),
        (
            "SELECT MODE(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) FROM frames ORDER BY y",
            &["1"; 6],
        ),
    ];
    for (sql, expected) in numeric_cases {
        let got = single_column(&mut harness, sql).await;
        let expected: Vec<String> = expected.iter().map(|value| value.to_string()).collect();
        assert_eq!(got, expected, "{sql}");
    }
}

#[tokio::test]
async fn unsupported_window_frames_match_live() {
    // Live allows moving frames only over the aggregates that can retract or
    // distribute over a frame; the rest refuse cumulative/sliding frames with
    // `002303 (0A000)`, an explicit frame without `ORDER BY` with
    // `002305 (42601)`, a bad frame with `002309 (42601)`, and `DISTINCT` with
    // an order or frame with `002336 (42601)`.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE frames (x INTEGER, y INTEGER)")
        .await;
    harness
        .exec("INSERT INTO frames VALUES (1,1),(2,2),(3,3),(4,4)")
        .await;
    let cases: &[(&str, &str)] = &[
        (
            "SELECT LISTAGG(x, ',') OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function LISTAGG",
        ),
        (
            "SELECT LISTAGG(x, ',') OVER (ORDER BY y) FROM frames",
            "Cumulative window frame unsupported for function LISTAGG",
        ),
        (
            "SELECT MODE(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function MODE",
        ),
        (
            "SELECT MODE(x) OVER (ORDER BY y ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM frames",
            "Cumulative window frame unsupported for function MODE",
        ),
        (
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x) \
             OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function PERCENTILE_CONT",
        ),
        (
            "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY x) \
             OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM frames",
            "Cumulative window frame unsupported for function PERCENTILE_DISC",
        ),
        (
            "SELECT BITAND_AGG(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function BITAND_AGG",
        ),
        (
            "SELECT BOOLOR_AGG(x > 2) OVER (ORDER BY y) FROM frames",
            "Cumulative window frame unsupported for function BOOLOR_AGG",
        ),
        (
            "SELECT KURTOSIS(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function KURTOSIS",
        ),
        (
            "SELECT ARRAY_UNIQUE_AGG(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function ARRAY_UNIQUE_AGG",
        ),
        (
            "SELECT ARRAY_SUM(ARRAY_CONSTRUCT(x)) \
             OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "Sliding window frame unsupported for function ARRAY_SUM",
        ),
        (
            "SELECT MODE(x) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM frames",
            "Window frame requires an ORDER BY clause.",
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) FROM frames",
            "Invalid window frame",
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 2 PRECEDING AND 4 PRECEDING) FROM frames",
            "Invalid window frame",
        ),
        (
            "SELECT ARRAY_AGG(DISTINCT x) OVER (ORDER BY y) FROM frames",
            "distinct cannot be used with a window frame or an order.",
        ),
        (
            "SELECT ARRAY_AGG(DISTINCT x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM frames",
            "distinct cannot be used with a window frame or an order.",
        ),
        (
            "SELECT MODE(x) OVER (ORDER BY y ROWS BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM frames",
            "Invalid window frame",
        ),
        (
            "SELECT ARRAY_AGG(x) OVER (ORDER BY y ROWS BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM frames",
            "Invalid window frame",
        ),
        (
            "SELECT MODE(x) OVER w FROM (VALUES (1,1),(2,2)) AS t(x,y) \
             WINDOW w AS (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            "syntax error unexpected 'WINDOW'",
        ),
        (
            "SELECT SUM(x) OVER w FROM (VALUES (1,1),(2,2)) AS t(x,y)",
            "syntax error unexpected 'w'",
        ),
    ];
    check_errors(&mut harness, cases).await;

    // A whole-partition frame is the shape `ARRAY_AGG(DISTINCT …)` keeps, and
    // the only frame the whole-frame accumulators accept.
    let distinct_whole = single_column(
        &mut harness,
        "SELECT ARRAY_AGG(DISTINCT x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING \
         AND UNBOUNDED FOLLOWING) FROM frames",
    )
    .await;
    let expected = pretty_array(&["1", "2", "3", "4"]);
    assert_eq!(distinct_whole, vec![expected; 4]);
}

#[tokio::test]
async fn array_agg_within_group_window_orders_the_array() {
    // Live gives `WITHIN GROUP` ordering precedence over the window order and
    // refuses `WITHIN GROUP … OVER (ORDER BY …)` unless the frame is the
    // whole-partition `ROWS` frame.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE wg (x INTEGER, y INTEGER, g VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO wg VALUES (30,1,'A'),(10,2,'A'),(20,3,'A'),(8,1,'B')")
        .await;
    for (sql, values) in [
        (
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY y) OVER (PARTITION BY g) \
             FROM wg WHERE g = 'A'",
            &["30", "10", "20"],
        ),
        (
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY g) \
             FROM wg WHERE g = 'A'",
            &["10", "20", "30"],
        ),
    ] {
        let got = single_column(&mut harness, sql).await;
        let expected = vec![pretty_array(values); 3];
        assert_eq!(got, expected, "{sql}");
    }
    let got = single_column(
        &mut harness,
        "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) OVER (ORDER BY y \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM wg",
    )
    .await;
    assert_eq!(got, vec![pretty_array(&["8", "10", "20", "30"]); 4]);
    check_errors(
        &mut harness,
        &[(
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY y) OVER (ORDER BY y) FROM wg",
            "WITHIN GROUP clause is not supported when the OVER clause contains an ORDER BY clause.",
        )],
    )
    .await;
}

#[tokio::test]
async fn median_and_percentile_cont_declare_the_documented_scale() {
    // `functions/median` prints `20.00000` for a `DECIMAL(10,2)` argument, and
    // `functions/percentile_cont` prints `10.00000` for the same type: scale
    // `s + 3`, not the input scale and not a float.
    let mut harness = harness().await;
    let result = harness
        .exec("SELECT MEDIAN(v), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) FROM d")
        .await;
    assert_eq!(result.columns[0].scale, 5, "{:?}", result.columns[0]);
    assert_eq!(result.columns[1].scale, 5, "{:?}", result.columns[1]);
    let values = rows(&result);
    assert_eq!(values[0], vec!["20.00000", "20.00000"]);
}

#[tokio::test]
async fn numeric_aggregates_implicitly_cast_varchar() {
    // `functions/avg`, `functions/sum` and `functions/stddev`: "When passed a
    // VARCHAR expression, this function implicitly casts the input to floating
    // point values. If the cast cannot be performed, an error is returned."
    let cases: &[(&str, &str)] = &[
        ("SELECT SUM('1.5')", "1.5"),
        ("SELECT AVG('2.5')", "2.5"),
        (
            "SELECT SUM(c) FROM (SELECT '1.5' c UNION ALL SELECT '2.5')",
            "4.0",
        ),
        (
            "SELECT STDDEV(c) FROM (SELECT '1' c UNION ALL SELECT '3')",
            "1.4142135623730951",
        ),
    ];
    check(&mut harness().await, cases).await;
    check_errors(
        &mut harness().await,
        &[
            (
                "SELECT SUM(c) FROM s",
                "Numeric value 'one' is not recognized",
            ),
            ("SELECT AVG('abc')", "Numeric value 'abc' is not recognized"),
        ],
    )
    .await;
}

#[tokio::test]
async fn aggregates_reject_the_syntax_their_pages_forbid() {
    let cases: &[(&str, &str)] = &[
        (
            "SELECT MEDIAN(DISTINCT x) FROM t",
            "MEDIAN does not support DISTINCT",
        ),
        (
            "SELECT PERCENTILE_CONT(DISTINCT 0.5) WITHIN GROUP (ORDER BY x) FROM t",
            "PERCENTILE_CONT does not support DISTINCT",
        ),
        (
            "SELECT MODE(DISTINCT x) FROM t",
            "MODE does not support DISTINCT",
        ),
        (
            "SELECT CORR(DISTINCT x, y) FROM t",
            "CORR does not support DISTINCT",
        ),
        (
            "SELECT REGR_SLOPE(DISTINCT y, x) FROM t",
            "REGR_SLOPE does not support DISTINCT",
        ),
        (
            "SELECT MEDIAN(x) OVER (ORDER BY y) FROM t",
            "Cumulative window frame unsupported for function MEDIAN",
        ),
        (
            "SELECT ANY_VALUE(x) OVER (ORDER BY y) FROM t",
            "Cumulative window frame unsupported for function ANY_VALUE",
        ),
        (
            "SELECT MODE(x) OVER (PARTITION BY y ORDER BY x) FROM t",
            "Cumulative window frame unsupported for function MODE",
        ),
        (
            "SELECT SKEW(x) OVER () FROM t",
            "SKEW cannot be used as a window function",
        ),
    ];
    check_errors(&mut harness().await, cases).await;
}

#[tokio::test]
async fn rewritten_aggregates_keep_their_sql_name() {
    // `cursor.description` should report the call the user wrote, not the
    // internal name the emulator registers.
    let mut harness = harness().await;
    let result = harness
        .exec("SELECT COUNT_IF(x > 1), MAX_BY(x, y), MODE(x) FROM t")
        .await;
    let names = result
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["COUNT_IF(X > 1)", "MAX_BY(X, Y)", "MODE(X)"]);
}

#[tokio::test]
async fn ratio_to_report_divides_by_the_partition_sum() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ratio (g INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO ratio VALUES (1, 1), (1, 3), (2, 5), (2, 5)")
        .await;

    // `functions/ratio_to_report`: the row's value over its partition's sum.
    let values = rows(
        &harness
            .exec(
                "SELECT g, v, RATIO_TO_REPORT(v) OVER (PARTITION BY g) AS r \
                 FROM ratio ORDER BY g, v",
            )
            .await,
    );
    assert_eq!(
        values,
        vec![
            vec!["1".to_string(), "1".to_string(), "0.250000".to_string()],
            vec!["1".to_string(), "3".to_string(), "0.750000".to_string()],
            vec!["2".to_string(), "5".to_string(), "0.500000".to_string()],
            vec!["2".to_string(), "5".to_string(), "0.500000".to_string()],
        ]
    );

    // ORDER BY inside OVER is allowed for syntax only and does not affect the
    // calculation: without dropping it the sum would become a running total.
    let ordered = rows(
        &harness
            .exec(
                "SELECT RATIO_TO_REPORT(v) OVER (PARTITION BY g ORDER BY v) \
                 FROM ratio ORDER BY g, v",
            )
            .await,
    );
    assert_eq!(
        ordered,
        vec![
            vec!["0.250000".to_string()],
            vec!["0.750000".to_string()],
            vec!["0.500000".to_string()],
            vec!["0.500000".to_string()],
        ]
    );

    // The literal-argument observable from the task: a group summing to 4
    // gives 2/4 = 0.5.
    let literal = rows(
        &harness
            .exec("SELECT RATIO_TO_REPORT(2) OVER (PARTITION BY g) FROM ratio WHERE g = 1")
            .await,
    );
    assert_eq!(
        literal,
        vec![vec!["0.500000".to_string()], vec!["0.500000".to_string()]]
    );

    // Without PARTITION BY the sum spans the whole result.
    let whole = harness
        .exec("SELECT RATIO_TO_REPORT(2) OVER () FROM ratio")
        .await;
    assert_eq!(rows(&whole)[0], vec!["0.250000".to_string()]);

    // A NULL value is NULL; a partition summing to zero yields NULL rather
    // than a division error.
    harness
        .exec("CREATE OR REPLACE TABLE ratio_null (g INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO ratio_null VALUES (1, NULL), (1, 4), (2, 0), (2, 0)")
        .await;
    let nulls = rows(
        &harness
            .exec(
                "SELECT g, RATIO_TO_REPORT(v) OVER (PARTITION BY g) \
                 FROM ratio_null ORDER BY g, v NULLS FIRST",
            )
            .await,
    );
    assert_eq!(
        nulls,
        vec![
            vec!["1".to_string(), String::new()],
            vec!["1".to_string(), "1.000000".to_string()],
            vec!["2".to_string(), String::new()],
            vec!["2".to_string(), String::new()],
        ]
    );

    // The page's own `store_profit` example: a fixed-point argument keeps
    // Snowflake's division scale (8 here) through the 100 * ratio.
    harness
        .exec(
            "CREATE OR REPLACE TABLE store_profit \
             (store_id INTEGER, province VARCHAR, profit NUMERIC(11, 2))",
        )
        .await;
    harness
        .exec(
            "INSERT INTO store_profit VALUES (1, 'Ontario', 300), \
             (2, 'Saskatchewan', 250), (3, 'Ontario', 450), (4, 'Ontario', NULL)",
        )
        .await;
    let doc = rows(
        &harness
            .exec(
                "SELECT store_id, \
                 100 * RATIO_TO_REPORT(profit) OVER (PARTITION BY province) AS percent_profit \
                 FROM store_profit ORDER BY store_id",
            )
            .await,
    );
    assert_eq!(
        doc,
        vec![
            vec!["1".to_string(), "40.00000000".to_string()],
            vec!["2".to_string(), "100.00000000".to_string()],
            vec!["3".to_string(), "60.00000000".to_string()],
            vec!["4".to_string(), String::new()],
        ]
    );

    let names = harness
        .exec("SELECT RATIO_TO_REPORT(v) OVER (PARTITION BY g) FROM ratio")
        .await;
    assert_eq!(
        names.columns[0].name,
        "RATIO_TO_REPORT(V) OVER (PARTITION BY G)"
    );

    // A literal NULL still takes the documented NULL branch.
    let null_literal = rows(&harness.exec("SELECT RATIO_TO_REPORT(NULL) OVER ()").await);
    assert_eq!(null_literal, vec![vec![String::new()]]);

    // The cookbook shape: the argument is the per-group aggregate, and the
    // window ratio runs over the grouped rows.
    let grouped = rows(
        &harness
            .exec(
                "SELECT g, RATIO_TO_REPORT(SUM(v)) OVER () \
                 FROM (SELECT 1 g, 1 v UNION ALL SELECT 1, 2 UNION ALL SELECT 2, 3) \
                 GROUP BY g ORDER BY g",
            )
            .await,
    );
    assert_eq!(
        grouped,
        vec![
            vec!["1".to_string(), "0.500000".to_string()],
            vec!["2".to_string(), "0.500000".to_string()],
        ]
    );

    // Fixed-point and FLOAT partitions whose sum is zero follow the same NULL
    // branch as the integer case.
    let decimal_zero = rows(
        &harness
            .exec(
                "SELECT RATIO_TO_REPORT(v) OVER () FROM (\
                 SELECT 0.00::NUMERIC(10,2) v UNION ALL SELECT 0.00::NUMERIC(10,2))",
            )
            .await,
    );
    assert_eq!(decimal_zero, vec![vec![String::new()], vec![String::new()]]);
    let float_zero = rows(
        &harness
            .exec(
                "SELECT RATIO_TO_REPORT(0.0::FLOAT) OVER () FROM (\
                 SELECT 1 UNION ALL SELECT 1)",
            )
            .await,
    );
    assert_eq!(float_zero, vec![vec![String::new()], vec![String::new()]]);
}

#[tokio::test]
async fn ratio_to_report_evaluates_a_volatile_argument_once_per_row() {
    let mut harness = Harness::new().await;
    // If the argument were evaluated twice (once for the numerator and once
    // inside SUM), the two independent RANDOM() sequences would make the
    // ratios disagree with the partition's own sum. Cast to FLOAT so the ratio
    // is not rounded at decimal scale 6 (RANDOM is a 64-bit integer).
    let values = rows(
        &harness
            .exec(
                "SELECT SUM(r) FROM (\
                 SELECT RATIO_TO_REPORT(RANDOM()::FLOAT) OVER () AS r \
                 FROM TABLE(GENERATOR(ROWCOUNT => 8)))",
            )
            .await,
    );
    let total: f64 = values[0][0].parse().expect("a float sum");
    assert!(
        (total - 1.0).abs() < 1e-9,
        "RATIO_TO_REPORT of a volatile argument must sum to 1, got {total}"
    );
}

#[tokio::test]
async fn ratio_to_report_rejects_the_shapes_the_page_forbids() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ratio (g INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO ratio VALUES (1, 1), (1, 3)")
        .await;
    check_errors(
        &mut harness,
        &[
            (
                "SELECT RATIO_TO_REPORT(v) FROM ratio",
                "RATIO_TO_REPORT requires an OVER clause",
            ),
            (
                "SELECT RATIO_TO_REPORT(v) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ratio",
                "Window frame requires an ORDER BY clause.",
            ),
            (
                "SELECT RATIO_TO_REPORT(v, 2) OVER () FROM ratio",
                "RATIO_TO_REPORT takes a single expression",
            ),
            (
                "SELECT RATIO_TO_REPORT(DISTINCT v) OVER () FROM ratio",
                "RATIO_TO_REPORT does not support DISTINCT",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn bitmap_functions_round_trip_positions() {
    // `functions/bitmap_absolute_position` example table, and the worked example
    // on `user-guide/querying-bitmaps-for-distinct-counts`.
    let cases: &[(&str, &str)] = &[
        ("SELECT BITMAP_BUCKET_NUMBER(1)", "1"),
        ("SELECT BITMAP_BIT_POSITION(1)", "0"),
        ("SELECT BITMAP_BUCKET_NUMBER(32768)", "1"),
        ("SELECT BITMAP_BIT_POSITION(32768)", "32767"),
        ("SELECT BITMAP_BUCKET_NUMBER(32769)", "2"),
        ("SELECT BITMAP_BIT_POSITION(32769)", "0"),
        ("SELECT BITMAP_BUCKET_NUMBER(123456)", "4"),
        ("SELECT BITMAP_BIT_POSITION(123456)", "25151"),
        ("SELECT BITMAP_BUCKET_NUMBER(1234567)", "38"),
        ("SELECT BITMAP_BIT_POSITION(1234567)", "22150"),
        (
            "SELECT BITMAP_ABSOLUTE_POSITION(BITMAP_BUCKET_NUMBER(123456), BITMAP_BIT_POSITION(123456))",
            "123456",
        ),
        // The physical payload of a one-bit bitmap is the doc's example output
        // (`00010000000000000000` in hex).
        (
            "SELECT HEX_ENCODE(BITMAP_CONSTRUCT_AGG(0))",
            "00010000000000000000",
        ),
        (
            "SELECT HEX_ENCODE(BITMAP_CONSTRUCT_AGG(3)) || ' ' || HEX_ENCODE(BITMAP_CONSTRUCT_AGG(0))",
            "00010300000000000000 00010000000000000000",
        ),
    ];
    check(&mut harness().await, cases).await;
}

#[tokio::test]
async fn bitmap_aggregates_count_distinct_values() {
    let mut harness = harness().await;
    harness.exec("CREATE OR REPLACE TABLE bt (v INTEGER)").await;
    harness
        .exec("INSERT INTO bt VALUES (1), (1), (5), (5), (100), (50000)")
        .await;
    let cases: &[(&str, &str)] = &[
        // The page's own idiom: one bitmap per bucket, then BITMAP_COUNT.
        (
            "SELECT BITMAP_COUNT(BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(v))) FROM bt \
             WHERE BITMAP_BUCKET_NUMBER(v) = 1",
            "3",
        ),
        (
            "SELECT SUM(cnt) FROM (SELECT BITMAP_COUNT(BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(v))) cnt \
             FROM bt GROUP BY BITMAP_BUCKET_NUMBER(v))",
            "4",
        ),
        (
            "SELECT BITMAP_TO_ARRAY(BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(v))) FROM bt \
             WHERE BITMAP_BUCKET_NUMBER(v) = 2",
            "[\n  17232\n]",
        ),
        // `functions/bitmap_to_array`: the second argument converts the relative
        // positions of bucket 2 back to absolute values.
        (
            "SELECT BITMAP_TO_ARRAY(BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(v)), 2) FROM bt \
             WHERE BITMAP_BUCKET_NUMBER(v) = 2",
            "[\n  50000\n]",
        ),
        (
            "SELECT BITMAP_TO_ARRAY(BITMAP_CONSTRUCT_AGG(0))",
            "[\n  1\n]",
        ),
        (
            "SELECT BITMAP_COUNT(BITMAP_CONSTRUCT_AGG(v)) FROM (SELECT 1 v WHERE 1 = 0)",
            "",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn bitmap_and_or_aggregate_over_rows() {
    let mut harness = harness().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE bmp AS SELECT BITMAP_CONSTRUCT_AGG(BITMAP_BIT_POSITION(v)) b \
                FROM (SELECT 1 v UNION ALL SELECT 2 UNION ALL SELECT 3) GROUP BY v",
        )
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT BITMAP_COUNT(BITMAP_OR_AGG(b)) FROM bmp", "3"),
        // Three bitmaps holding one bit each: the AND is empty.
        ("SELECT BITMAP_TO_ARRAY(BITMAP_AND_AGG(b)) FROM bmp", "[]"),
        (
            "SELECT BITMAP_COUNT(BITMAP_AND(BITMAP_OR(BITMAP_CONSTRUCT_AGG(0), BITMAP_CONSTRUCT_AGG(1)), \
             BITMAP_CONSTRUCT_AGG(1)))",
            "1",
        ),
        (
            "SELECT BITMAP_COUNT(BITMAP_OR(BITMAP_CONSTRUCT_AGG(0), BITMAP_CONSTRUCT_AGG(1)))",
            "2",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn bitmap_payloads_cover_dense_ranges() {
    // More positions than the index vector holds, so the bitset form is used.
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE dense (v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO dense SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 5000))")
        .await;
    let cases: &[(&str, &str)] = &[
        (
            "SELECT BITMAP_COUNT(BITMAP_CONSTRUCT_AGG(v)) FROM dense",
            "5000",
        ),
        (
            "SELECT BITMAP_TO_ARRAY(BITMAP_CONSTRUCT_AGG(v))[4999]::INT FROM dense",
            "5000",
        ),
    ];
    check(&mut harness, cases).await;
}

/// Eight distinct values, plus a column of NULLs; `h2` has two columns so the
/// multi-argument and `*` forms are observable.
async fn sketch_harness() -> Harness {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE h (v INTEGER, nv INTEGER)")
        .await;
    harness
        .exec("INSERT INTO h SELECT SEQ4(), NULL FROM TABLE(GENERATOR(ROWCOUNT => 8))")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE h2 (a INTEGER, b INTEGER)")
        .await;
    harness.exec("INSERT INTO h2 VALUES (1, 1), (1, 2)").await;
    harness
}

#[tokio::test]
async fn hll_family_estimates_cardinality() {
    // `functions/hll` returns INTEGER; `functions/hll_accumulate` returns the
    // state; `functions/hll_export`'s example asserts
    // `HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(x)))) = HLL(x)`.
    let cases: &[(&str, &str)] = &[
        ("SELECT HLL(v) FROM h", "8"),
        ("SELECT HLL(v, v) FROM h", "8"),
        ("SELECT HLL(*) FROM h", "8"),
        ("SELECT HLL(v) FROM h WHERE 1 = 0", "0"),
        ("SELECT HLL(nv) FROM h", "0"),
        ("SELECT HLL_ESTIMATE(HLL_ACCUMULATE(v)) FROM h", "8"),
        (
            "SELECT HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(v)))) FROM h",
            "8",
        ),
        // `APPROX_COUNT_DISTINCT` is the documented alias of HLL.
        ("SELECT APPROX_COUNT_DISTINCT(v) FROM h", "8"),
        (
            "SELECT TYPEOF(HLL_EXPORT(HLL_ACCUMULATE(v))) FROM h",
            "OBJECT",
        ),
        // The exported state round-trips into the binary form.
        (
            "SELECT HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(v)))) = HLL(v) FROM h",
            "true",
        ),
    ];
    check(&mut sketch_harness().await, cases).await;
}

#[tokio::test]
async fn hll_accumulate_states_combine_from_several_rows() {
    // `functions/hll_combine`'s example: accumulate per partition, combine, then
    // estimate.
    let mut harness = sketch_harness().await;
    let cases: &[(&str, &str)] = &[
        (
            "SELECT HLL_ESTIMATE(HLL_COMBINE(s)) FROM (\
               SELECT HLL_ACCUMULATE(v) s FROM h WHERE v < 4 \
               UNION ALL SELECT HLL_ACCUMULATE(v) FROM h WHERE v >= 4)",
            "8",
        ),
        (
            "SELECT HLL_COMBINE(s) IS NOT NULL FROM (\
               SELECT HLL_ACCUMULATE(v) s FROM h WHERE v < 4)",
            "true",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn datasketches_hll_returns_a_double() {
    // `functions/datasketches_hll`: "The function returns a value of type DOUBLE.
    // If the input is empty, the output is 0.0"; the estimate functions are
    // documented as a different type from `HLL_ESTIMATE`'s INTEGER.
    let mut harness = sketch_harness().await;
    let result = harness.exec("SELECT DATASKETCHES_HLL(v) FROM h").await;
    assert_eq!(result.columns[0].wire_type, "real");
    assert_eq!(rows(&result)[0][0], "8.0");
    let cases: &[(&str, &str)] = &[
        ("SELECT DATASKETCHES_HLL(v, 12) FROM h", "8.0"),
        ("SELECT DATASKETCHES_HLL(v) FROM h WHERE 1 = 0", "0.0"),
        (
            "SELECT DATASKETCHES_HLL_ESTIMATE(DATASKETCHES_HLL_ACCUMULATE(v)) FROM h",
            "8.0",
        ),
        (
            "SELECT DATASKETCHES_HLL_ESTIMATE(DATASKETCHES_HLL_COMBINE(s)) FROM (\
               SELECT DATASKETCHES_HLL_ACCUMULATE(v) s FROM h WHERE v < 4 \
               UNION ALL SELECT DATASKETCHES_HLL_ACCUMULATE(v) FROM h WHERE v >= 4)",
            "8.0",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn minhash_state_has_the_documented_shape() {
    // `functions/minhash` prints `{"state": [...], "type": "minhash", "version": 1}`
    // with `k` entries.
    let mut harness = sketch_harness().await;
    let result = harness
        .exec("SELECT MINHASH(5, v):type, MINHASH(5, v):version, ARRAY_SIZE(MINHASH(5, v):state) FROM h")
        .await;
    assert_eq!(rows(&result), vec![vec!["\"minhash\"", "1", "5"]]);
    let cases: &[(&str, &str)] = &[
        // `MINHASH(k, *)` hashes every column.
        ("SELECT MINHASH(3, *):type FROM h2", "\"minhash\""),
        (
            "SELECT MINHASH_COMBINE(m):type FROM (\
               SELECT MINHASH(10, v) m FROM h WHERE v < 4 \
               UNION ALL SELECT MINHASH(10, v) FROM h WHERE v >= 4)",
            "\"minhash\"",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn approximate_similarity_is_the_jaccard_index() {
    // `functions/approximate_similarity`: "1.0 indicates that the sets are
    // identical, and 0.0 indicates that the sets have no overlap"; the 0..7 data
    // split into {0..4} and {4..7} shares one value out of eight.
    let mut harness = sketch_harness().await;
    let cases: &[(&str, &str)] = &[
        (
            "SELECT APPROXIMATE_SIMILARITY(m) FROM (\
               SELECT MINHASH(100, v) m FROM h WHERE v <= 4 \
               UNION ALL SELECT MINHASH(100, v) FROM h WHERE v >= 4)",
            "0.125",
        ),
        (
            "SELECT APPROXIMATE_SIMILARITY(m) FROM (\
               SELECT MINHASH(10, v) m FROM h WHERE v < 4 \
               UNION ALL SELECT MINHASH(10, v) FROM h WHERE v < 4)",
            "1.0",
        ),
        (
            "SELECT APPROXIMATE_JACCARD_INDEX(m) FROM (\
               SELECT MINHASH(10, v) m FROM h WHERE v < 4 \
               UNION ALL SELECT MINHASH(10, v) m FROM h WHERE v >= 4)",
            "0.0",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn approx_top_k_returns_value_count_pairs() {
    // `functions/approx_top_k`: an ARRAY of `[value, count]` pairs, `k` defaulting
    // to 1, and the estimate/combine pair operating on the kept state.
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE k (v INTEGER)").await;
    harness
        .exec("INSERT INTO k VALUES (1), (1), (1), (2), (2), (3), (NULL)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT APPROX_TOP_K(v)::VARCHAR FROM k", "[[1,3]]"),
        ("SELECT APPROX_TOP_K(v, 2)::VARCHAR FROM k", "[[1,3],[2,2]]"),
        (
            "SELECT APPROX_TOP_K(v, 3, 5)::VARCHAR FROM k",
            "[[1,3],[2,2],[3,1]]",
        ),
        (
            "SELECT APPROX_TOP_K_ESTIMATE(APPROX_TOP_K_ACCUMULATE(v, 5), 2)::VARCHAR FROM k",
            "[[1,3],[2,2]]",
        ),
        (
            "SELECT APPROX_TOP_K_ESTIMATE(APPROX_TOP_K_COMBINE(s), 1)::VARCHAR FROM (\
               SELECT APPROX_TOP_K_ACCUMULATE(v, 5) s FROM k WHERE v = 1 \
               UNION ALL SELECT APPROX_TOP_K_ACCUMULATE(v, 5) FROM k WHERE v = 2)",
            "[[1,3]]",
        ),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn approx_percentile_returns_a_double() {
    // `functions/approx_percentile`: "The output is returned as a DOUBLE value",
    // with the percentile a constant in `[0.0, 1.0)`.
    let mut harness = sketch_harness().await;
    let result = harness
        .exec("SELECT APPROX_PERCENTILE(v, 0.5) FROM h")
        .await;
    assert_eq!(result.columns[0].wire_type, "real");
    let cases: &[(&str, &str)] = &[
        ("SELECT APPROX_PERCENTILE(v, 0.5) FROM h", "3.5"),
        ("SELECT APPROX_PERCENTILE(v, 0) FROM h", "0.0"),
        (
            "SELECT APPROX_PERCENTILE_ESTIMATE(APPROX_PERCENTILE_ACCUMULATE(v), 0.5) FROM h",
            "3.5",
        ),
        (
            "SELECT APPROX_PERCENTILE_ESTIMATE(APPROX_PERCENTILE_COMBINE(s), 0.5) FROM (\
               SELECT APPROX_PERCENTILE_ACCUMULATE(v) s FROM h WHERE v < 4 \
               UNION ALL SELECT APPROX_PERCENTILE_ACCUMULATE(v) FROM h WHERE v >= 4)",
            "3.5",
        ),
        ("SELECT APPROX_PERCENTILE(v, 0.5) FROM h WHERE 1 = 0", ""),
    ];
    check(&mut harness, cases).await;
    check_errors(
        &mut harness,
        &[(
            "SELECT APPROX_PERCENTILE(v, 1.5) FROM h",
            "Invalid percentile value",
        )],
    )
    .await;
}

#[tokio::test]
async fn hash_agg_accepts_every_documented_type() {
    // `functions/hash_agg`: "The expression can be a general expression of any
    // Snowflake data type, except GEOGRAPHY and GEOMETRY"; "HASH_AGG never
    // returns NULL, even if no input is provided. Empty input hashes to 0"; and
    // "the order of rows in an input table or query result does not influence
    // the result", while "changing the order of input columns does change it".
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE hg (i INTEGER, s VARCHAR, b BOOLEAN, dt DATE, d DECIMAL(10,2))")
        .await;
    harness
        .exec("INSERT INTO hg VALUES (1, 'a', TRUE, '2024-01-01', 1.50), (2, 'b', FALSE, '2024-01-02', 2.50)")
        .await;
    let cases: &[(&str, &str)] = &[
        ("SELECT HASH_AGG(i) FROM hg WHERE 1 = 0", "0"),
        // Never NULL.
        ("SELECT HASH_AGG(i) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(s) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(b) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(dt) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(d) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(*) IS NOT NULL FROM hg", "true"),
        ("SELECT HASH_AGG(i, s) IS NOT NULL FROM hg", "true"),
        // "changing the order of input columns does change the result".
        ("SELECT HASH_AGG(i, s) = HASH_AGG(s, i) FROM hg", "false"),
    ];
    check(&mut harness, cases).await;
}

#[tokio::test]
async fn hash_agg_is_order_insensitive() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE a (v INTEGER)").await;
    harness.exec("CREATE OR REPLACE TABLE b (v INTEGER)").await;
    harness.exec("INSERT INTO a VALUES (1), (2), (3)").await;
    harness.exec("INSERT INTO b VALUES (3), (1), (2)").await;
    let left = harness.exec("SELECT HASH_AGG(v) FROM a").await;
    let right = harness.exec("SELECT HASH_AGG(v) FROM b").await;
    assert_eq!(rows(&left), rows(&right));
}

#[tokio::test]
async fn agg_names_a_metric_in_a_semantic_view() {
    // `functions/agg`: "Metric that you want to return in a query of a semantic
    // view. Returns the value of the specified metric." The view expansion has
    // already aggregated the metric, so `AGG` names its column.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE orders (id INTEGER, region VARCHAR, amount NUMBER(10,2))")
        .await;
    harness
        .exec("INSERT INTO orders VALUES (1, 'west', 10), (2, 'east', 30)")
        .await;
    harness
        .exec(
            "CREATE OR REPLACE SEMANTIC VIEW sales_view TABLES (o AS orders PRIMARY KEY (id)) \
             DIMENSIONS (o.region AS o.region) METRICS (o.revenue AS SUM(o.amount))",
        )
        .await;

    let result = harness
        .exec("SELECT AGG(revenue) FROM SEMANTIC_VIEW(sales_view METRICS revenue)")
        .await;
    assert_eq!(rows(&result), vec![vec!["40.00"]]);

    let result = harness
        .exec(
            "SELECT region, AGG(revenue) FROM SEMANTIC_VIEW(sales_view METRICS revenue \
             DIMENSIONS region) ORDER BY region",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["east", "30.00"], vec!["west", "10.00"]]
    );

    // Outside a semantic view `AGG` has nothing to name.
    check_errors(&mut harness, &[("SELECT AGG(1)", "Invalid function 'agg'")]).await;
}

/// The aggregate result *types* a live account reports, which the pages either
/// leave implicit or state differently.
#[tokio::test]
async fn aggregate_types_match_a_live_account() {
    let mut harness = harness().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE typed_aggs (\
               a NUMBER(10,0), b NUMBER(2,0), c NUMBER(10,2), d INT)",
        )
        .await;
    harness
        .exec("INSERT INTO typed_aggs VALUES (6, 6, 6.5, 6)")
        .await;
    // `BITAND_AGG` keeps the input's integer width (the page says 38,0);
    // `HASH_AGG` is `NUMBER(19,0)`; `SKEW` is FLOAT and `KURTOSIS` NUMBER(38,12).
    let cases: &[(&str, &str)] = &[
        (
            "SELECT SYSTEM$TYPEOF(BITAND_AGG(a)) FROM typed_aggs",
            "NUMBER(10,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(BITAND_AGG(b)) FROM typed_aggs",
            "NUMBER(2,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(BITAND_AGG(c)) FROM typed_aggs",
            "NUMBER(8,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(BITAND_AGG(d)) FROM typed_aggs",
            "NUMBER(38,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(BITOR_AGG(a)) FROM typed_aggs",
            "NUMBER(10,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(BITXOR_AGG(a)) FROM typed_aggs",
            "NUMBER(10,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(HASH_AGG(a)) FROM typed_aggs",
            "NUMBER(19,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(SKEW(c)) FROM typed_aggs",
            "FLOAT[DOUBLE]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(KURTOSIS(c)) FROM typed_aggs",
            "NUMBER(38,12)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(COUNT_IF(a > 0)) FROM typed_aggs",
            "NUMBER(13,0)[SB1]",
        ),
        (
            "SELECT SYSTEM$TYPEOF(COUNT(*)) FROM typed_aggs",
            "NUMBER(18,0)[SB1]",
        ),
    ];
    check(&mut harness, cases).await;

    // The hash is signed, so it fits the declared 19 digits.
    let hash = harness.exec("SELECT HASH_AGG(a) FROM typed_aggs").await;
    let value = rows(&hash)[0][0].clone();
    assert!(
        value.trim_start_matches('-').len() <= 19,
        "HASH_AGG {value} does not fit NUMBER(19,0)"
    );
}
