//! `INSERT` / `UPDATE` fidelity: the documented statements `sqlparser` cannot
//! express, the value rules that only a write path can enforce, and the DELETE
//! predicate that DataFusion would otherwise drop.
//!
//! The cases follow the Snowflake pages `sql-reference/sql/insert`,
//! `sql-reference/sql/insert-multi-table`, `sql-reference/sql/update`,
//! `sql-reference/binary-input-output`, and the documented error example
//! `100038 (22018): … Numeric value 'd' is not recognized`.

mod common;

use common::{Harness, rows};
use snowflake_emulator::error::EmulatorError;

/// Run one statement and return its rows.
async fn exec(harness: &mut Harness, sql: &str) -> Vec<Vec<String>> {
    let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
        panic!("statement failed: {sql}\n  {error}");
    });
    rows(&result)
}

/// Run one statement that must fail, and return the error.
async fn failure(harness: &mut Harness, sql: &str) -> EmulatorError {
    match harness.try_exec(sql).await {
        Ok(_) => panic!("statement unexpectedly succeeded: {sql}"),
        Err(error) => error,
    }
}

async fn select_all(harness: &mut Harness, table: &str) -> Vec<Vec<String>> {
    exec(harness, &format!("SELECT * FROM {table} ORDER BY ALL")).await
}

// ---------------------------------------------------------------------------
// `INSERT … VALUES (…, DEFAULT, …)`
// ---------------------------------------------------------------------------

/// The INSERT page lists `DEFAULT` as a permitted value: "Inserts the default
/// value for the corresponding column". A column without a default receives
/// `NULL`.
#[tokio::test]
async fn insert_default_keyword_fills_values() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE dflt (a INTEGER, b INTEGER DEFAULT 5, c VARCHAR DEFAULT 'cc', e INTEGER)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO dflt VALUES (1, DEFAULT, DEFAULT, DEFAULT)",
    )
    .await;
    exec(&mut h, "INSERT INTO dflt (a, b) VALUES (2, DEFAULT)").await;
    exec(&mut h, "INSERT INTO dflt (a) VALUES (DEFAULT)").await;
    assert_eq!(
        select_all(&mut h, "dflt").await,
        vec![
            vec![
                "1".to_string(),
                "5".to_string(),
                "cc".to_string(),
                "".to_string()
            ],
            vec![
                "2".to_string(),
                "5".to_string(),
                "cc".to_string(),
                "".to_string()
            ],
            vec![
                "".to_string(),
                "5".to_string(),
                "cc".to_string(),
                "".to_string()
            ],
        ]
    );
}

/// Only the rows that spell `DEFAULT` consume a sequence value, so an explicit
/// value does not leave a gap.
#[tokio::test]
async fn insert_default_keyword_consumes_identity_per_row() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE dseq (id INTEGER AUTOINCREMENT, v VARCHAR)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO dseq VALUES (DEFAULT, 'a'), (DEFAULT, 'b')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO dseq (id, v) VALUES (100, 'c'), (DEFAULT, 'd')",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "dseq").await,
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["2".to_string(), "b".to_string()],
            vec!["3".to_string(), "d".to_string()],
            vec!["100".to_string(), "c".to_string()],
        ]
    );
}

/// A value list that is longer than the target column list is Snowflake's
/// "Insert value list does not match column list".
#[tokio::test]
async fn insert_default_keyword_reports_column_mismatch() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dmis (a INTEGER, b INTEGER)").await;
    let error = failure(&mut h, "INSERT INTO dmis (a) VALUES (1, DEFAULT)").await;
    assert!(
        error.to_string().contains("does not match column list"),
        "{error}"
    );
    assert_eq!(select_all(&mut h, "dmis").await, Vec::<Vec<String>>::new());
}

// ---------------------------------------------------------------------------
// `UPDATE` value rules
// ---------------------------------------------------------------------------

/// `UPDATE` writes through the Delta provider, not `catalog::write_batches`, so
/// the declared `VARCHAR(n)` limit has to be guarded on the assigned value.
#[tokio::test]
async fn update_enforces_declared_text_length() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ulen (id INTEGER, s VARCHAR(3))").await;
    exec(&mut h, "INSERT INTO ulen VALUES (1, 'ab')").await;
    let error = failure(&mut h, "UPDATE ulen SET s = 'toolong'").await;
    assert!(matches!(error, EmulatorError::DataFusion(_)), "{error}");
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    exec(&mut h, "UPDATE ulen SET s = 'abc'").await;
    assert_eq!(
        select_all(&mut h, "ulen").await,
        vec![vec!["1".to_string(), "abc".to_string()]]
    );
}

/// Hex is the default `BINARY_INPUT_FORMAT`, so a text value assigned to a
/// BINARY column has to be decoded exactly as an `INSERT` decodes it.
#[tokio::test]
async fn update_decodes_hex_for_binary_columns() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ubin (id INTEGER, v BINARY)").await;
    exec(&mut h, "INSERT INTO ubin VALUES (1, '4142'), (2, '4142')").await;
    exec(&mut h, "UPDATE ubin SET v = '4142' WHERE id = 1").await;
    // A value that is already binary must not be decoded again.
    exec(&mut h, "UPDATE ubin SET v = TO_BINARY('4142') WHERE id = 2").await;
    assert_eq!(
        exec(&mut h, "SELECT id, v, LENGTH(v) FROM ubin ORDER BY id").await,
        vec![
            vec!["1".to_string(), "4142".to_string(), "2".to_string()],
            vec!["2".to_string(), "4142".to_string(), "2".to_string()],
        ]
    );
}

// ---------------------------------------------------------------------------
// `TIMESTAMP_TZ` sources
// ---------------------------------------------------------------------------

/// A string literal that carries an offset provides the hidden offset for a
/// `TIMESTAMP_TZ` target on the `INSERT … SELECT` path, as it already does for
/// `VALUES`. The same applies to a column `DEFAULT`.
#[tokio::test]
async fn insert_select_accepts_offset_bearing_timestamp_literal() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE tzsrc (id INTEGER, ts TIMESTAMP_TZ)").await;
    exec(
        &mut h,
        "CREATE TABLE tzdflt (id INTEGER, ts TIMESTAMP_TZ DEFAULT '2024-01-01 00:00:00 +0100')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO tzsrc (id, ts) VALUES (1, '2024-01-01 00:00:00 +0100')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO tzsrc (id, ts) SELECT 2, '2024-01-01 00:00:00 +0100'",
    )
    .await;
    exec(&mut h, "INSERT INTO tzdflt (id) SELECT 3").await;
    assert_eq!(
        exec(&mut h, "SELECT id, ts FROM tzsrc ORDER BY id").await,
        vec![
            vec!["1".to_string(), "2023-12-31T23:00:00Z".to_string()],
            vec!["2".to_string(), "2023-12-31T23:00:00Z".to_string()],
        ]
    );
    assert_eq!(
        exec(&mut h, "SELECT id, ts FROM tzdflt").await,
        vec![vec!["3".to_string(), "2023-12-31T23:00:00Z".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// `INSERT OVERWRITE … DELETING WHERE`
// ---------------------------------------------------------------------------

/// The first example of the INSERT page's "Replace selected rows using DELETING
/// WHERE": both rows with `id = 1` are removed, `id = 2` survives, and the
/// replacement row is inserted.
#[tokio::test]
async fn conditional_overwrite_replaces_selected_rows() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE OR REPLACE TABLE replacement_target (id INT, label VARCHAR)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO replacement_target VALUES (1, 'old'), (1, 'old'), (2, 'keep')",
    )
    .await;
    exec(
        &mut h,
        "INSERT OVERWRITE INTO replacement_target AS t \
           USING (SELECT 1 AS id, 'new' AS label) AS delta \
           DELETING WHERE (t.id IN (SELECT id FROM delta)) \
           SELECT id, label FROM delta",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "replacement_target").await,
        vec![
            vec!["1".to_string(), "new".to_string()],
            vec!["2".to_string(), "keep".to_string()],
        ]
    );
}

/// The second example: a source that returns no rows still removes the matching
/// target rows, and the count is the number of inserted rows.
#[tokio::test]
async fn conditional_overwrite_with_empty_source_keeps_deletion() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE cwe (id INT, label VARCHAR)").await;
    exec(&mut h, "INSERT INTO cwe VALUES (1, 'old'), (2, 'keep')").await;
    let result = h
        .try_exec(
            "INSERT OVERWRITE INTO cwe DELETING WHERE (id = 1) SELECT 1, 'unused' WHERE FALSE",
        )
        .await
        .expect("conditional overwrite");
    assert_eq!(rows(&result), vec![vec!["0".to_string()]]);
    assert_eq!(
        select_all(&mut h, "cwe").await,
        vec![vec!["2".to_string(), "keep".to_string()]]
    );
}

/// The target column list goes *after* `DELETING WHERE`.
#[tokio::test]
async fn conditional_overwrite_column_list_after_deleting_where() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE cwc (id INT, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO cwc VALUES (1, 'a'), (2, 'b')").await;
    exec(
        &mut h,
        "INSERT OVERWRITE INTO cwc DELETING WHERE (id = 2) (id) VALUES (7)",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "cwc").await,
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["7".to_string(), "".to_string()],
        ]
    );
}

// ---------------------------------------------------------------------------
// Multi-table INSERT
// ---------------------------------------------------------------------------

/// `INSERT ALL` runs every `INTO` clause for each source row, once per clause,
/// and each `INTO` may project the source columns differently.
#[tokio::test]
async fn multi_table_insert_unconditional() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE mt1 (c1 INTEGER, c2 INTEGER, c3 INTEGER)",
    )
    .await;
    exec(
        &mut h,
        "CREATE TABLE mt2 (c1 INTEGER, c2 INTEGER, c3 INTEGER)",
    )
    .await;
    exec(
        &mut h,
        "CREATE TABLE mts (n1 INTEGER, n2 INTEGER, n3 INTEGER)",
    )
    .await;
    exec(&mut h, "INSERT INTO mts VALUES (1, 2, 3)").await;
    exec(
        &mut h,
        "INSERT ALL \
           INTO mt1 \
           INTO mt1 (c1, c2, c3) VALUES (n2, n1, DEFAULT) \
           INTO mt2 VALUES (n3, n2, n1) \
           SELECT n1, n2, n3 FROM mts",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "mt1").await,
        vec![
            vec!["1".to_string(), "2".to_string(), "3".to_string()],
            vec!["2".to_string(), "1".to_string(), "".to_string()],
        ]
    );
    assert_eq!(
        select_all(&mut h, "mt2").await,
        vec![vec!["3".to_string(), "2".to_string(), "1".to_string()]]
    );
}

/// `INSERT ALL` executes every matching `WHEN` clause, `INSERT FIRST` only the
/// first; `ELSE` runs when nothing matched. Values follow the page's `1/11/101`
/// example.
#[tokio::test]
async fn multi_table_insert_conditional_all_and_first() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mss (n1 INTEGER)").await;
    exec(&mut h, "INSERT INTO mss VALUES (1), (11), (101)").await;
    for table in ["mall_t1", "mall_t2", "mfirst_t1", "mfirst_t2"] {
        exec(&mut h, &format!("CREATE TABLE {table} (v INTEGER)")).await;
    }
    exec(
        &mut h,
        "INSERT ALL \
           WHEN n1 > 100 THEN INTO mall_t1 \
           WHEN n1 > 10 THEN INTO mall_t1 INTO mall_t2 \
           ELSE INTO mall_t2 \
           SELECT n1 FROM mss",
    )
    .await;
    exec(
        &mut h,
        "INSERT FIRST \
           WHEN n1 > 100 THEN INTO mfirst_t1 \
           WHEN n1 > 10 THEN INTO mfirst_t1 INTO mfirst_t2 \
           ELSE INTO mfirst_t2 \
           SELECT n1 FROM mss",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT v FROM mall_t1 ORDER BY v").await,
        vec![
            vec!["11".to_string()],
            vec!["101".to_string()],
            vec!["101".to_string()]
        ]
    );
    assert_eq!(
        exec(&mut h, "SELECT v FROM mall_t2 ORDER BY v").await,
        vec![
            vec!["1".to_string()],
            vec!["11".to_string()],
            vec!["101".to_string()]
        ]
    );
    assert_eq!(
        exec(&mut h, "SELECT v FROM mfirst_t1 ORDER BY v").await,
        vec![vec!["11".to_string()], vec!["101".to_string()]]
    );
    assert_eq!(
        exec(&mut h, "SELECT v FROM mfirst_t2 ORDER BY v").await,
        vec![vec!["1".to_string()], vec!["11".to_string()]]
    );
}

/// `$1` is the positional alias of the first source column, and an unaliased
/// expression keeps its own text as the default alias.
#[tokio::test]
async fn multi_table_insert_source_aliases() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE mta (c1 INTEGER, c2 INTEGER, c3 INTEGER)",
    )
    .await;
    exec(
        &mut h,
        "INSERT ALL INTO mta VALUES ($1, an_alias, \"10 + 20\") \
           SELECT 1, 50 AS an_alias, 10 + 20",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "mta").await,
        vec![vec!["1".to_string(), "50".to_string(), "30".to_string()]]
    );
}

/// `INSERT OVERWRITE ALL` truncates every target before inserting.
#[tokio::test]
async fn multi_table_insert_overwrite_truncates_targets() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mto1 (v INTEGER)").await;
    exec(&mut h, "CREATE TABLE mto2 (v INTEGER)").await;
    exec(&mut h, "INSERT INTO mto1 VALUES (99)").await;
    exec(&mut h, "INSERT INTO mto2 VALUES (98)").await;
    exec(&mut h, "CREATE TABLE mtos (n INTEGER)").await;
    exec(&mut h, "INSERT INTO mtos VALUES (1), (2)").await;
    exec(
        &mut h,
        "INSERT OVERWRITE ALL INTO mto1 INTO mto2 SELECT n FROM mtos",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT v FROM mto1 ORDER BY v").await,
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
    assert_eq!(
        exec(&mut h, "SELECT v FROM mto2 ORDER BY v").await,
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// `DELETE` predicates
// ---------------------------------------------------------------------------

/// A subquery predicate used to make DataFusion hand the provider no filter at
/// all, which deleted every row. An `IN (SELECT …)` is folded into a literal
/// list, so only the matching rows go.
#[tokio::test]
async fn delete_in_subquery_removes_only_matching_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dele (id INTEGER, v VARCHAR)").await;
    exec(
        &mut h,
        "INSERT INTO dele VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    )
    .await;
    exec(&mut h, "CREATE TABLE deles (id INTEGER)").await;
    exec(&mut h, "INSERT INTO deles VALUES (1), (2)").await;
    let result = h
        .try_exec("DELETE FROM dele WHERE id IN (SELECT id FROM deles)")
        .await
        .expect("delete with an IN subquery");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
    assert_eq!(
        select_all(&mut h, "dele").await,
        vec![vec!["3".to_string(), "c".to_string()]]
    );
}

/// A predicate whose subquery cannot be folded is refused instead of applied as
/// "delete everything".
#[tokio::test]
async fn delete_with_unfoldable_subquery_is_refused() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE delr (id INTEGER)").await;
    exec(&mut h, "INSERT INTO delr VALUES (1), (2)").await;
    let error = failure(
        &mut h,
        "DELETE FROM delr WHERE EXISTS (SELECT 1 FROM delr d WHERE d.id = delr.id)",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
    assert_eq!(
        select_all(&mut h, "delr").await,
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// `UPDATE … FROM`
// ---------------------------------------------------------------------------

/// The UPDATE page's two-table example: only matching rows change, and the
/// result counts the rows that were updated.
#[tokio::test]
async fn update_from_joins_the_source() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE ufe (id INTEGER, name VARCHAR, salary NUMBER(10,2))",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ufe VALUES (1, 'Alice', 50000), (2, 'Bob', 60000), (3, 'Carol', 70000)",
    )
    .await;
    exec(&mut h, "CREATE TABLE ufb (id INTEGER, amount NUMBER(10,2))").await;
    exec(&mut h, "INSERT INTO ufb VALUES (1, 5000), (2, 1000)").await;
    let result = h
        .try_exec(
            "UPDATE ufe SET salary = ufe.salary + ufb.amount FROM ufb \
             WHERE ufe.id = ufb.id",
        )
        .await
        .expect("update from");
    assert_eq!(rows(&result), vec![vec!["2".to_string(), "0".to_string()]]);
    assert_eq!(
        select_all(&mut h, "ufe").await,
        vec![
            vec!["1".to_string(), "Alice".to_string(), "55000.00".to_string()],
            vec!["2".to_string(), "Bob".to_string(), "61000.00".to_string()],
            vec!["3".to_string(), "Carol".to_string(), "70000.00".to_string()],
        ]
    );
}

/// The target alias is the spelling the predicate uses.
#[tokio::test]
async fn update_from_honours_a_target_alias() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ufa (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO ufa VALUES (1, 'a'), (2, 'b')").await;
    exec(&mut h, "CREATE TABLE ufas (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO ufas VALUES (1, 'A')").await;
    exec(
        &mut h,
        "UPDATE ufa AS x SET v = ufas.v FROM ufas WHERE x.id = ufas.id",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "ufa").await,
        vec![
            vec!["1".to_string(), "A".to_string()],
            vec!["2".to_string(), "b".to_string()],
        ]
    );
}

/// A target row whose column is `NULL` still has to be matched; the row filter
/// compares every visible column of the current row.
#[tokio::test]
async fn update_from_matches_rows_with_nulls() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ufn (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO ufn VALUES (1, NULL), (2, 'x')").await;
    exec(&mut h, "CREATE TABLE ufns (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO ufns VALUES (1, 'fixed'), (2, 'y')").await;
    exec(
        &mut h,
        "UPDATE ufn SET v = ufns.v FROM ufns WHERE ufn.id = ufns.id",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "ufn").await,
        vec![
            vec!["1".to_string(), "fixed".to_string()],
            vec!["2".to_string(), "y".to_string()],
        ]
    );
}

/// Every type the assignment can produce: the literal is taken from the join's
/// own result set, so no value has to be rendered to SQL text.
#[tokio::test]
async fn update_from_assigns_dates_times_binaries_and_variants() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE uft (id INTEGER, d DATE, ts TIMESTAMP_NTZ, tz TIMESTAMP_TZ, \
         b BINARY, j VARIANT, t TIME, s VARCHAR(4))",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO uft VALUES (1, '2024-01-01', '2024-01-01 10:00:00', \
         '2024-01-01 10:00:00 +0100', '4142', '{\"a\":1}', '10:00:00', 'old')",
    )
    .await;
    exec(
        &mut h,
        "CREATE TABLE ufts (id INTEGER, d DATE, ts TIMESTAMP_NTZ, tz TIMESTAMP_TZ, \
         b BINARY, j VARIANT, t TIME, s VARCHAR(4))",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ufts VALUES (1, '2025-02-02', '2025-02-02 11:00:00', \
         '2025-02-02 11:00:00 +0300', '4344', '{\"b\":2}', '11:00:00', 'new')",
    )
    .await;
    exec(
        &mut h,
        "UPDATE uft SET d = ufts.d, ts = ufts.ts, tz = ufts.tz, b = ufts.b, \
         j = ufts.j, t = ufts.t, s = ufts.s FROM ufts WHERE uft.id = ufts.id",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT * FROM uft").await,
        vec![vec![
            "1".to_string(),
            "2025-02-02".to_string(),
            "2025-02-02T11:00:00".to_string(),
            "2025-02-02T08:00:00Z".to_string(),
            "4344".to_string(),
            "{\"b\":2}".to_string(),
            "11:00:00".to_string(),
            "new".to_string(),
        ]]
    );
}

/// A target row that joins several source rows is "multi-joined": one of the
/// joined rows is used, the count reports it, and
/// `ERROR_ON_NONDETERMINISTIC_UPDATE = TRUE` refuses the statement instead.
#[tokio::test]
async fn update_from_reports_multi_joined_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ufm (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO ufm VALUES (0, 10)").await;
    exec(&mut h, "CREATE TABLE ufms (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO ufms VALUES (0, 11), (0, 12), (0, 13)").await;
    let result = h
        .try_exec("UPDATE ufm SET v = ufms.v FROM ufms WHERE ufm.k = ufms.k")
        .await
        .expect("multi-joined update");
    assert_eq!(rows(&result), vec![vec!["1".to_string(), "1".to_string()]]);
    let value = exec(&mut h, "SELECT v FROM ufm").await;
    assert!(
        matches!(value[0][0].as_str(), "11" | "12" | "13"),
        "{value:?}"
    );

    exec(
        &mut h,
        "ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_UPDATE = TRUE",
    )
    .await;
    let error = failure(
        &mut h,
        "UPDATE ufm SET v = ufms.v FROM ufms WHERE ufm.k = ufms.k",
    )
    .await;
    assert!(error.to_string().contains("Duplicate DML row"), "{error}");
    // The refused statement must not have touched the table.
    assert_eq!(
        exec(&mut h, "SELECT v FROM ufm").await,
        vec![value[0].clone()]
    );
}

/// The UPDATE page's documented way to make the join deterministic: aggregate
/// the source first, so each target row matches once.
#[tokio::test]
async fn update_from_accepts_an_aggregated_source() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ufd (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO ufd VALUES (0, 10)").await;
    exec(&mut h, "CREATE TABLE ufds (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO ufds VALUES (0, 11), (0, 12)").await;
    let result = h
        .try_exec(
            "UPDATE ufd SET v = b.v FROM (SELECT k, MIN(v) v FROM ufds GROUP BY k) b \
             WHERE ufd.k = b.k",
        )
        .await
        .expect("aggregated source");
    assert_eq!(rows(&result), vec![vec!["1".to_string(), "0".to_string()]]);
    assert_eq!(
        exec(&mut h, "SELECT v FROM ufd").await,
        vec![vec!["11".to_string()]]
    );
}

/// Repeating the target table in `FROM` is a self-join. An alias keeps the two
/// references apart (`FROM ufself s`), so the update works; without one the
/// generated query cannot tell them apart and the statement is refused.
#[tokio::test]
async fn update_from_self_join_needs_an_alias() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ufself (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO ufself VALUES (1, 1), (2, 2)").await;
    exec(
        &mut h,
        "UPDATE ufself SET v = s.v + 10 FROM ufself s WHERE ufself.k = s.k",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "ufself").await,
        vec![
            vec!["1".to_string(), "11".to_string()],
            vec!["2".to_string(), "12".to_string()],
        ]
    );
    let error = failure(
        &mut h,
        "UPDATE ufself SET v = s.v FROM ufself s, ufself WHERE 1 = 1",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
}
