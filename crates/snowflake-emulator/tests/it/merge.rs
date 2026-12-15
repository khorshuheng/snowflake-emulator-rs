//! `MERGE INTO` behaviour (<https://docs.snowflake.com/en/sql-reference/sql/merge>).
//!
//! The cases are the documented examples plus the semantics the page spells out:
//! clause order, `ALL BY NAME`, duplicate sources, and the nondeterministic
//! update/delete cases. Wire-level shape (row-count columns, driver mapping)
//! stays in `tests/connector/`.

use crate::common::{Harness, column_names, rows};

/// Run `sql` and compare its rows with `expected`.
async fn check(harness: &mut Harness, sql: &str, expected: &[&[&str]]) {
    let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
        panic!("statement failed: {sql}\n  {error}");
    });
    let actual = rows(&result);
    assert_eq!(
        actual.len(),
        expected.len(),
        "{sql}\n  got {actual:?}\n  expected {expected:?}"
    );
    for (row, expected_row) in actual.iter().zip(expected.iter()) {
        assert_eq!(row, expected_row, "{sql}");
    }
}

/// Run `sql` and check the DML row counts it reports.
async fn check_counts(harness: &mut Harness, sql: &str, expected: &[&str]) {
    let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
        panic!("statement failed: {sql}\n  {error}");
    });
    assert_eq!(
        column_names(&result),
        vec![
            "number of rows inserted",
            "number of rows updated",
            "number of rows deleted",
        ],
        "{sql}: row-count columns"
    );
    let actual = rows(&result);
    assert_eq!(actual.len(), 1, "{sql}\n  got {actual:?}");
    assert_eq!(actual[0], expected, "{sql}");
}

#[tokio::test]
async fn basic_update() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_example_target (id INTEGER, description VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_target (id, description) VALUES \
             (10, 'To be updated (this is the old value)')",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_example_source (id INTEGER, description VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_source (id, description) VALUES \
             (10, 'To be updated (this is the new value)')",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_example_target USING merge_example_source \
         ON merge_example_target.id = merge_example_source.id \
         WHEN MATCHED THEN UPDATE SET \
           merge_example_target.description = merge_example_source.description",
        &["0", "1", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_example_target",
        &[&["10", "To be updated (this is the new value)"]],
    )
    .await;
    // The source is unchanged.
    check(
        &mut harness,
        "SELECT * FROM merge_example_source",
        &[&["10", "To be updated (this is the new value)"]],
    )
    .await;
}

#[tokio::test]
async fn multiple_operations() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE merge_example_mult_target (id INTEGER, val INTEGER, \
             status VARCHAR)",
        )
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_mult_target (id, val, status) VALUES \
             (1, 10, 'Production'), (2, 20, 'Alpha'), (3, 30, 'Production')",
        )
        .await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE merge_example_mult_source (id INTEGER, marked VARCHAR, \
             isnewstatus INTEGER, newval INTEGER, newstatus VARCHAR)",
        )
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_mult_source (id, marked, isnewstatus, newval, newstatus) \
             VALUES (1, 'Y', 0, 10, 'Production'), (2, 'N', 1, 50, 'Beta'), \
                    (3, 'N', 0, 60, 'Deprecated'), (4, 'N', 0, 40, 'Production')",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_example_mult_target USING merge_example_mult_source \
         ON merge_example_mult_target.id = merge_example_mult_source.id \
         WHEN MATCHED AND merge_example_mult_source.marked = 'Y' THEN DELETE \
         WHEN MATCHED AND merge_example_mult_source.isnewstatus = 1 THEN \
           UPDATE SET val = merge_example_mult_source.newval, \
                       status = merge_example_mult_source.newstatus \
         WHEN MATCHED THEN UPDATE SET val = merge_example_mult_source.newval \
         WHEN NOT MATCHED THEN INSERT (id, val, status) VALUES (\
           merge_example_mult_source.id, merge_example_mult_source.newval, \
           merge_example_mult_source.newstatus)",
        &["1", "2", "1"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_example_mult_target ORDER BY id",
        &[
            &["2", "50", "Beta"],
            &["3", "60", "Production"],
            &["4", "40", "Production"],
        ],
    )
    .await;
}

#[tokio::test]
async fn all_by_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_example_target_all (id INTEGER, x INTEGER, y VARCHAR)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_example_source_all (id INTEGER, y VARCHAR, x INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_target_all (id, x, y) VALUES \
             (1, 10, 'Skiing'), (2, 20, 'Snowboarding')",
        )
        .await;
    harness
        .exec(
            "INSERT INTO merge_example_source_all (id, y, x) VALUES \
             (1, 'Skiing', 10), (2, 'Snowboarding', 25), (3, 'Skating', 30)",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_example_target_all USING merge_example_source_all \
         ON merge_example_target_all.id = merge_example_source_all.id \
         WHEN MATCHED THEN UPDATE ALL BY NAME \
         WHEN NOT MATCHED THEN INSERT ALL BY NAME",
        &["1", "2", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_example_target_all ORDER BY id",
        &[
            &["1", "10", "Skiing"],
            &["2", "25", "Snowboarding"],
            &["3", "30", "Skating"],
        ],
    )
    .await;
}

#[tokio::test]
async fn source_duplicates_insert_every_copy() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_target (id INTEGER, description VARCHAR)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_source (id INTEGER, description VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_source (id, description) VALUES \
             (50, 'duplicate'), (50, 'duplicate')",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_target USING merge_source ON merge_target.id = merge_source.id \
         WHEN MATCHED THEN UPDATE SET merge_target.description = merge_source.description \
         WHEN NOT MATCHED THEN INSERT (id, description) VALUES \
           (merge_source.id, merge_source.description)",
        &["2", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_target ORDER BY id",
        &[&["50", "duplicate"], &["50", "duplicate"]],
    )
    .await;
}

/// A source row that satisfies no clause does not make the update
/// nondeterministic (<https://docs.snowflake.com/en/sql-reference/sql/merge#label-merge-example-deterministic-nondeterministic>).
#[tokio::test]
async fn one_matching_clause_among_several_source_rows() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_target_orig (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_target_orig VALUES (0, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_example_src (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_example_src VALUES (0, 11), (0, 12), (0, 13)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE clone (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO clone SELECT * FROM merge_target_orig")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO clone USING merge_example_src ON clone.k = merge_example_src.k \
         WHEN MATCHED AND merge_example_src.v = 11 THEN UPDATE SET clone.v = merge_example_src.v",
        &["0", "1", "0"],
    )
    .await;
    check(&mut harness, "SELECT * FROM clone", &[&["0", "11"]]).await;
}

/// Several deletes do not conflict with each other.
#[tokio::test]
async fn several_deletes_are_deterministic() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_delete_target (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_delete_target VALUES (0, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_delete_src (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_delete_src VALUES (0, 11), (0, 12), (0, 13)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_delete_target USING merge_delete_src \
         ON merge_delete_target.k = merge_delete_src.k \
         WHEN MATCHED AND merge_delete_src.v <= 12 THEN DELETE",
        &["0", "0", "1"],
    )
    .await;
    check(&mut harness, "SELECT * FROM merge_delete_target", &[]).await;
}

#[tokio::test]
async fn nondeterministic_update_is_an_error() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_target_orig (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_target_orig VALUES (0, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_src (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_src VALUES (0, 11), (0, 12), (0, 13)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_target_orig USING merge_src \
             ON merge_target_orig.k = merge_src.k \
             WHEN MATCHED THEN UPDATE SET merge_target_orig.v = merge_src.v",
        )
        .await
        .expect_err("a duplicate match must be rejected");
    assert!(
        error.to_string().contains("nondeterministic"),
        "unexpected error: {error}"
    );
    // Nothing was written.
    check(
        &mut harness,
        "SELECT * FROM merge_target_orig",
        &[&["0", "10"]],
    )
    .await;
}

/// The `members` example: a derived source with an aggregate and an alias.
#[tokio::test]
async fn derived_source_with_alias() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE members (id INTEGER, name VARCHAR, fee INTEGER)")
        .await;
    harness
        .exec("INSERT INTO members VALUES (1, 'Ada', 0), (2, 'Bo', 0), (3, 'Cy', 0)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE signup (id INTEGER, date DATE)")
        .await;
    harness
        .exec(
            "INSERT INTO signup VALUES \
             (1, DATEADD(day, -60, CURRENT_DATE())), \
             (2, DATEADD(day, -10, CURRENT_DATE())), \
             (3, DATEADD(day, -31, CURRENT_DATE()))",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO members m USING (SELECT id, date FROM signup \
           WHERE DATEDIFF(day, CURRENT_DATE(), signup.date::DATE) < -30) s \
         ON m.id = s.id \
         WHEN MATCHED THEN UPDATE SET m.fee = 40",
        &["0", "2", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM members ORDER BY id",
        &[&["1", "Ada", "40"], &["2", "Bo", "0"], &["3", "Cy", "40"]],
    )
    .await;
}

/// `MERGE` inserts defaults for the columns its `INSERT` clause omits.
#[tokio::test]
async fn insert_uses_column_defaults() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE merge_defaults_target \
             (id INTEGER, label VARCHAR DEFAULT 'none', n INTEGER DEFAULT 7)",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_defaults_source (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_defaults_source VALUES (1), (2)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_defaults_target USING merge_defaults_source \
         ON merge_defaults_target.id = merge_defaults_source.id \
         WHEN NOT MATCHED THEN INSERT (id) VALUES (merge_defaults_source.id)",
        &["2", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_defaults_target ORDER BY id",
        &[&["1", "none", "7"], &["2", "none", "7"]],
    )
    .await;
}

/// A `WHEN NOT MATCHED` predicate is evaluated on the source row, in order.
#[tokio::test]
async fn not_matched_clause_order() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nm_target (id INTEGER, bucket VARCHAR)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nm_source (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_nm_source VALUES (1, 5), (2, 15), (3, 25)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_nm_target USING merge_nm_source \
         ON merge_nm_target.id = merge_nm_source.id \
         WHEN NOT MATCHED AND merge_nm_source.v < 10 THEN \
           INSERT (id, bucket) VALUES (merge_nm_source.id, 'low') \
         WHEN NOT MATCHED AND merge_nm_source.v < 20 THEN \
           INSERT (id, bucket) VALUES (merge_nm_source.id, 'mid') \
         WHEN NOT MATCHED THEN INSERT (id, bucket) VALUES (merge_nm_source.id, 'high')",
        &["3", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_nm_target ORDER BY id",
        &[&["1", "low"], &["2", "mid"], &["3", "high"]],
    )
    .await;
}

/// An unconditional clause followed by another clause of the same kind is
/// unreachable, which Snowflake rejects.
#[tokio::test]
async fn unreachable_clause_is_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_unreachable_target (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_unreachable_source (id INTEGER)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_unreachable_target USING merge_unreachable_source \
             ON merge_unreachable_target.id = merge_unreachable_source.id \
             WHEN MATCHED THEN DELETE \
             WHEN MATCHED AND merge_unreachable_source.id > 0 THEN DELETE",
        )
        .await
        .expect_err("an unreachable clause must be rejected");
    assert!(
        error.to_string().contains("unreachable"),
        "unexpected error: {error}"
    );
}

/// A target row with no match is never "matched", even when the clause
/// predicate would hold on the null-extended row.
#[tokio::test]
async fn unmatched_target_row_is_not_matched() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_null_target (id INTEGER, note VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO merge_null_target VALUES (1, 'keep')")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_null_source (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_null_source VALUES (2)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_null_target USING merge_null_source \
         ON merge_null_target.id = merge_null_source.id \
         WHEN MATCHED AND merge_null_source.id IS NULL THEN DELETE",
        &["0", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_null_target",
        &[&["1", "keep"]],
    )
    .await;
}

/// `MERGE` reports its row counts in the documented three columns.
#[tokio::test]
async fn merge_row_counts() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_counts_target (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_counts_target VALUES (1), (2)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_counts_source (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_counts_source VALUES (2), (3)")
        .await;
    let result = harness
        .exec(
            "MERGE INTO merge_counts_target USING merge_counts_source \
             ON merge_counts_target.id = merge_counts_source.id \
             WHEN MATCHED THEN DELETE \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (merge_counts_source.id)",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec![
            "number of rows inserted",
            "number of rows updated",
            "number of rows deleted"
        ]
    );
    assert_eq!(rows(&result), vec![vec!["1", "0", "1"]]);
}

/// A positional `?` appears in more than one generated expression; the value it
/// was bound to must still be the one used everywhere.
#[tokio::test]
async fn positional_bind_parameters() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_bind_target (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_bind_target VALUES (1, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_bind_source (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_bind_source VALUES (1, 11), (2, 22)")
        .await;
    let bindings = serde_json::json!({
        "1": {"type": "FIXED", "value": "11"},
        "2": {"type": "FIXED", "value": "99"},
    });
    let result = harness
        .try_exec_bound(
            "MERGE INTO merge_bind_target USING merge_bind_source \
             ON merge_bind_target.id = merge_bind_source.id \
             WHEN MATCHED AND merge_bind_source.v = ? THEN \
               UPDATE SET merge_bind_target.v = ?",
            &bindings,
        )
        .await
        .expect("a mergized bind parameter is inlined");
    assert_eq!(rows(&result), vec![vec!["0", "1", "0"]]);
    check(
        &mut harness,
        "SELECT * FROM merge_bind_target",
        &[&["1", "99"]],
    )
    .await;
}

/// `TIMESTAMP_TZ` values keep the offset they were written with, and a row that
/// is not touched keeps the offset it already had.
#[tokio::test]
async fn timestamp_tz_offsets() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_tz_target (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_tz_target VALUES \
             (1, '2024-01-01 00:00:00 +00:00'::TIMESTAMP_TZ), \
             (2, '2024-01-02 00:00:00 +00:00'::TIMESTAMP_TZ)",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_tz_source (id INTEGER, ts TIMESTAMP_TZ)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_tz_source VALUES \
             (1, '2024-03-01 10:00:00 +05:00'::TIMESTAMP_TZ), \
             (3, '2024-03-02 10:00:00 -07:00'::TIMESTAMP_TZ)",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_tz_target USING merge_tz_source \
         ON merge_tz_target.id = merge_tz_source.id \
         WHEN MATCHED THEN UPDATE SET merge_tz_target.ts = merge_tz_source.ts \
         WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (merge_tz_source.id, merge_tz_source.ts)",
        &["1", "1", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT id, TO_VARCHAR(ts) FROM merge_tz_target ORDER BY id",
        &[
            &["1", "2024-03-01 10:00:00.000 +0500"],
            &["2", "2024-01-02 00:00:00.000 +0000"],
            &["3", "2024-03-02 10:00:00.000 -0700"],
        ],
    )
    .await;
}

/// A `MERGE`'s assigned value is converted like an `INSERT`/`UPDATE` value: the
/// wallclock is kept and the written offset dropped for `TIMESTAMP_NTZ`.
///
/// Each arm of the generated `CASE` reaches the column next to the column's own
/// value, so the planner would coerce a text arm to a timestamp before the
/// statement's cast saw it.
#[tokio::test]
async fn timestamp_ntz_offsets() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_ntz_target (id INTEGER, ts TIMESTAMP_NTZ)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_ntz_target VALUES (1, '2024-01-01 00:00:00'), (2, '2024-01-02 00:00:00')",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_ntz_source (id INTEGER, ts VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO merge_ntz_source VALUES \
             (1, '2024-03-01 10:00:00 +05:00'), \
             (3, '2024-03-02 10:00:00 -07:00')",
        )
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_ntz_target USING merge_ntz_source \
         ON merge_ntz_target.id = merge_ntz_source.id \
         WHEN MATCHED THEN UPDATE SET merge_ntz_target.ts = merge_ntz_source.ts \
         WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (merge_ntz_source.id, merge_ntz_source.ts)",
        &["1", "1", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT id, ts FROM merge_ntz_target ORDER BY id",
        &[
            &["1", "2024-03-01T10:00:00"],
            &["2", "2024-01-02T00:00:00"],
            &["3", "2024-03-02T10:00:00"],
        ],
    )
    .await;
}

/// A `MERGE` that assigns a `TIMESTAMP_TZ` value keeps that value's own
/// wallclock, like the `INSERT`/`UPDATE` paths do: the instant alone cannot say
/// which zone the value was written in, so the offset travels with it.
#[tokio::test]
async fn timestamp_ntz_offsets_from_a_tz_value() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_ntz_tz (id INTEGER, ts TIMESTAMP_NTZ)")
        .await;
    harness
        .exec("INSERT INTO merge_ntz_tz VALUES (1, '2024-01-01 00:00:00')")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_ntz_tz t USING (SELECT 1 AS id UNION ALL SELECT 2 AS id) s \
         ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.ts = TO_TIMESTAMP_TZ('2024-01-02 16:00:00 -07:00') \
         WHEN NOT MATCHED THEN INSERT (id, ts) \
             VALUES (s.id, TO_TIMESTAMP_TZ('2024-01-03 08:00:00 +05:00'))",
        &["1", "1", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT id, ts FROM merge_ntz_tz ORDER BY id",
        &[&["1", "2024-01-02T16:00:00"], &["2", "2024-01-03T08:00:00"]],
    )
    .await;
}

/// `AUTOINCREMENT` columns a `MERGE` insert omits still advance the sequence.
#[tokio::test]
async fn insert_uses_the_identity_sequence() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE merge_identity_target \
             (n INTEGER AUTOINCREMENT, label VARCHAR)",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_identity_source (label VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO merge_identity_source VALUES ('a'), ('b')")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_identity_target USING merge_identity_source \
         ON FALSE \
         WHEN NOT MATCHED THEN INSERT (label) VALUES (merge_identity_source.label)",
        &["2", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_identity_target ORDER BY n",
        &[&["1", "a"], &["2", "b"]],
    )
    .await;
}

/// A merge cannot write a `NULL` into a `NOT NULL` column.
#[tokio::test]
async fn not_null_is_enforced() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nn_target (id INTEGER NOT NULL, v INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nn_source (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_nn_source VALUES (1, 10)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_nn_target USING merge_nn_source \
             ON merge_nn_target.id = merge_nn_source.id \
             WHEN NOT MATCHED THEN INSERT (v) VALUES (merge_nn_source.v)",
        )
        .await
        .expect_err("a NULL key must be rejected");
    assert!(
        error.to_string().to_lowercase().contains("null"),
        "unexpected error: {error}"
    );
    // The overwrite is one Delta commit, so a rejected row leaves the table as
    // it was.
    check(&mut harness, "SELECT * FROM merge_nn_target", &[]).await;
}

/// `ALL BY NAME` needs the two relations to have the same columns.
#[tokio::test]
async fn all_by_name_requires_matching_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_abn_target (id INTEGER, x INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_abn_source (id INTEGER, y INTEGER)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_abn_target USING merge_abn_source \
             ON merge_abn_target.id = merge_abn_source.id \
             WHEN NOT MATCHED THEN INSERT ALL BY NAME",
        )
        .await
        .expect_err("mismatched columns must be rejected");
    assert!(
        error.to_string().contains("ALL BY NAME"),
        "unexpected error: {error}"
    );
}

/// A view is not a valid merge target.
#[tokio::test]
async fn view_target_is_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_view_base (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW merge_view AS SELECT * FROM merge_view_base")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_view_source (id INTEGER)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_view USING merge_view_source \
             ON merge_view.id = merge_view_source.id \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (merge_view_source.id)",
        )
        .await
        .expect_err("a view cannot be merged into");
    assert!(
        error.to_string().contains("MERGE"),
        "unexpected error: {error}"
    );
}

/// `ERROR_ON_NONDETERMINISTIC_MERGE = FALSE` allows the duplicate, picking one
/// of the source rows (which Snowflake leaves undefined).
#[tokio::test]
async fn nondeterministic_update_can_be_allowed() {
    let mut harness = Harness::new().await;
    harness
        .exec("ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_MERGE = FALSE")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nd_target (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_nd_target VALUES (0, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_nd_source (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_nd_source VALUES (0, 11), (0, 12), (0, 13)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_nd_target USING merge_nd_source \
         ON merge_nd_target.k = merge_nd_source.k \
         WHEN MATCHED THEN UPDATE SET merge_nd_target.v = merge_nd_source.v",
        &["0", "1", "0"],
    )
    .await;
    let result = harness.exec("SELECT v FROM merge_nd_target").await;
    let value = rows(&result)[0][0].clone();
    assert!(
        ["11", "12", "13"].contains(&value.as_str()),
        "unexpected value {value}"
    );
}

/// Updating and deleting the same target row from two source rows is
/// nondeterministic too (<https://docs.snowflake.com/en/sql-reference/sql/merge#label-merge-example-deterministic-nondeterministic>).
#[tokio::test]
async fn update_and_delete_conflict_is_an_error() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_ud_target (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_ud_target VALUES (0, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_ud_source (k NUMBER, v NUMBER)")
        .await;
    harness
        .exec("INSERT INTO merge_ud_source VALUES (0, 11), (0, 12), (0, 13)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_ud_target USING merge_ud_source \
             ON merge_ud_target.k = merge_ud_source.k \
             WHEN MATCHED AND merge_ud_source.v = 11 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET merge_ud_target.v = merge_ud_source.v",
        )
        .await
        .expect_err("an update and a delete of the same row must be rejected");
    assert!(
        error.to_string().contains("nondeterministic"),
        "unexpected error: {error}"
    );
}

/// A `MERGE` is checked against the target's `CHECK` constraints.
#[tokio::test]
async fn check_constraints_are_enforced() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE merge_check_target \
             (id INTEGER, v INTEGER CHECK (v >= 0))",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_check_source (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_check_source VALUES (1, -1)")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_check_target USING merge_check_source \
             ON merge_check_target.id = merge_check_source.id \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (merge_check_source.id, merge_check_source.v)",
        )
        .await
        .expect_err("a failing CHECK must be rejected");
    assert!(
        error.to_string().contains("CHECK constraint"),
        "unexpected error: {error}"
    );
}

/// The source may read the target table: both are read once, before the write.
#[tokio::test]
async fn source_can_read_the_target() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_self (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_self VALUES (1, 10), (2, 20)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_self USING (SELECT id, v FROM merge_self) s \
         ON merge_self.id = s.id \
         WHEN MATCHED THEN UPDATE SET merge_self.v = s.v * 2",
        &["0", "2", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_self ORDER BY id",
        &[&["1", "20"], &["2", "40"]],
    )
    .await;
}

/// An empty source leaves the target untouched.
#[tokio::test]
async fn empty_source_is_a_no_op() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_empty_target (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_empty_target VALUES (1)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_empty_source (id INTEGER)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_empty_target USING merge_empty_source \
         ON merge_empty_target.id = merge_empty_source.id \
         WHEN MATCHED THEN DELETE \
         WHEN NOT MATCHED THEN INSERT (id) VALUES (merge_empty_source.id)",
        &["0", "0", "0"],
    )
    .await;
    check(&mut harness, "SELECT * FROM merge_empty_target", &[&["1"]]).await;
}

/// A temporary table can be merged into, and only its session sees it.
#[tokio::test]
async fn temporary_table_target() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TEMPORARY TABLE merge_temp_target (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_temp_target VALUES (1, 10)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_temp_source (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_temp_source VALUES (1, 11), (2, 22)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_temp_target USING merge_temp_source \
         ON merge_temp_target.id = merge_temp_source.id \
         WHEN MATCHED THEN UPDATE SET merge_temp_target.v = merge_temp_source.v \
         WHEN NOT MATCHED THEN INSERT (id, v) VALUES (merge_temp_source.id, merge_temp_source.v)",
        &["1", "1", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT * FROM merge_temp_target ORDER BY id",
        &[&["1", "11"], &["2", "22"]],
    )
    .await;
}

/// A merge that assigns a string longer than a `VARCHAR(n)` column reports
/// Snowflake's error instead of storing it.
#[tokio::test]
async fn text_length_is_enforced() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_len_target (id INTEGER, a VARCHAR(3))")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_len_source (id INTEGER, a VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO merge_len_source VALUES (1, 'abcdef')")
        .await;
    let error = harness
        .try_exec(
            "MERGE INTO merge_len_target USING merge_len_source \
             ON merge_len_target.id = merge_len_source.id \
             WHEN NOT MATCHED THEN INSERT (id, a) VALUES (merge_len_source.id, merge_len_source.a)",
        )
        .await
        .expect_err("an oversized string must be rejected");
    assert!(
        error.to_string().to_lowercase().contains("too long"),
        "unexpected error: {error}"
    );
    check(&mut harness, "SELECT * FROM merge_len_target", &[]).await;
}

/// A merge whose assignment is a constant runs the length guard once per matched
/// row: the guarded value is a scalar argument to `sf_str_check_length`, so it has
/// to be materialised at the batch's row count instead of being read out of a
/// one-element array (a batch of two matched rows read row 1 of a one-element
/// array and panicked inside Arrow). Every `sf_str_*` function over a constant
/// takes that same path, which `SUBSTR` covers here.
#[tokio::test]
async fn a_constant_assignment_is_length_guarded_on_every_matched_row() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_const_target (id INTEGER, a VARCHAR(20))")
        .await;
    harness
        .exec("INSERT INTO merge_const_target VALUES (1, 'old'), (2, 'old')")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_const_source (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_const_source VALUES (1), (2)")
        .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_const_target USING merge_const_source \
         ON merge_const_target.id = merge_const_source.id \
         WHEN MATCHED THEN UPDATE SET merge_const_target.a = 'literal'",
        &["0", "2", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT id, a FROM merge_const_target ORDER BY id",
        &[&["1", "literal"], &["2", "literal"]],
    )
    .await;
    check_counts(
        &mut harness,
        "MERGE INTO merge_const_target USING merge_const_source \
         ON merge_const_target.id = merge_const_source.id \
         WHEN MATCHED THEN UPDATE SET merge_const_target.a = SUBSTR('constant', 1, 4)",
        &["0", "2", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT id, a FROM merge_const_target ORDER BY id",
        &[&["1", "cons"], &["2", "cons"]],
    )
    .await;
    // A constant that does not fit the declared length is still rejected, and it
    // is rejected on every row rather than only the first.
    let error = harness
        .try_exec(
            "MERGE INTO merge_const_target USING merge_const_source \
             ON merge_const_target.id = merge_const_source.id \
             WHEN MATCHED THEN UPDATE SET merge_const_target.a = 'far too long for twenty'",
        )
        .await
        .expect_err("a constant longer than the column must be rejected");
    assert!(
        error.to_string().to_lowercase().contains("too long"),
        "unexpected error: {error}"
    );
    check(
        &mut harness,
        "SELECT id, a FROM merge_const_target ORDER BY id",
        &[&["1", "cons"], &["2", "cons"]],
    )
    .await;
}

/// The table's statistics are refreshed after a merge, as after any write.
#[tokio::test]
async fn information_schema_row_count_tracks_a_merge() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_rc_target (id INTEGER)")
        .await;
    harness.exec("INSERT INTO merge_rc_target VALUES (1)").await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_rc_source (id INTEGER)")
        .await;
    harness
        .exec("INSERT INTO merge_rc_source VALUES (2), (3)")
        .await;
    harness
        .exec(
            "MERGE INTO merge_rc_target USING merge_rc_source \
             ON merge_rc_target.id = merge_rc_source.id \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (merge_rc_source.id)",
        )
        .await;
    check(
        &mut harness,
        "SELECT ROW_COUNT FROM INFORMATION_SCHEMA.TABLES \
         WHERE TABLE_NAME = 'MERGE_RC_TARGET'",
        &[&["3"]],
    )
    .await;
}

/// A literal holding a backslash immediately before a quote reaches every
/// statement a builder assembles itself — the assignment of an `UPDATE … FROM`
/// and of a `MERGE`, and the predicate of a `DELETE`.
///
/// The value is `a\'b` (four characters: Snowflake decodes `\\` to a backslash and
/// `\'` to a quote). Each of these plans SQL text it renders from the AST, so a
/// boundary that skips `str_lex::render` answers the wrong value or fails to
/// parse; a live account stores and matches the four characters.
#[tokio::test]
async fn a_quoted_backslash_survives_the_built_dml_statements() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE quoted_target (id INTEGER, c VARCHAR(8))")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE quoted_source (id INTEGER, c VARCHAR)")
        .await;
    harness
        .exec(r"INSERT INTO quoted_target VALUES (1, 'a'), (2, 'b')")
        .await;
    harness
        .exec(r"INSERT INTO quoted_source VALUES (1, 'x')")
        .await;

    // The length guard rewrites this insert, which is the path that evaluates the
    // source through its rendered text.
    harness
        .exec(r"INSERT INTO quoted_target SELECT 3, 'a\\\'b'")
        .await;
    check(
        &mut harness,
        "SELECT id, c, LENGTH(c) FROM quoted_target WHERE id = 3",
        &[&["3", r"a\'b", "4"]],
    )
    .await;

    harness
        .exec(r"UPDATE quoted_target SET c = 'o\\\'p' FROM quoted_source s WHERE s.id = quoted_target.id")
        .await;
    check(
        &mut harness,
        "SELECT id, c, LENGTH(c) FROM quoted_target WHERE id = 1",
        &[&["1", r"o\'p", "4"]],
    )
    .await;

    harness
        .exec(r"MERGE INTO quoted_target t USING quoted_source s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.c = 'm\\\'n'")
        .await;
    check(
        &mut harness,
        "SELECT id, c, LENGTH(c) FROM quoted_target WHERE id = 1",
        &[&["1", r"m\'n", "4"]],
    )
    .await;

    // The predicate is compared as text, so a degraded literal matches nothing.
    assert_eq!(
        rows(
            &harness
                .exec(r"DELETE FROM quoted_target WHERE c = 'm\\\'n'")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
    check(
        &mut harness,
        "SELECT id FROM quoted_target ORDER BY id",
        &[&["2"], &["3"]],
    )
    .await;
}

/// A merge reading a JSON stage path can evaluate its generated temporal casts
/// on a zero-row batch; a scalar argument must not turn that into a one-row
/// read, and an omitted `TIMESTAMP_NTZ` or `TIME` column is written as NULL.
#[tokio::test]
async fn stage_source_omitted_temporal_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE merge_stage_target (k INTEGER, ts TIMESTAMP_NTZ, tm TIME)")
        .await;
    harness
        .exec("CREATE STAGE merge_stage_src FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness
        .catalog()
        .stage_dir("EMULATOR_DB", "PUBLIC", "merge_stage_src");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(stage_dir.join("file.json"), "{\"K\":1}\n").unwrap();
    check_counts(
        &mut harness,
        "MERGE INTO merge_stage_target USING \
           (SELECT $1:K AS K FROM @merge_stage_src/file.json) AS s \
         ON merge_stage_target.k = s.k \
         WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)",
        &["1", "0", "0"],
    )
    .await;
    check(
        &mut harness,
        "SELECT k, ts IS NULL AS ts_null, tm IS NULL AS tm_null FROM merge_stage_target",
        &[&["1", "true", "true"]],
    )
    .await;
}
