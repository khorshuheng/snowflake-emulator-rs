//! `INSERT` / `UPDATE` fidelity: the documented statements `sqlparser` cannot
//! express, the value rules that only a write path can enforce, and the DELETE
//! predicate that DataFusion would otherwise drop.
//!
//! The cases follow the Snowflake pages `sql-reference/sql/insert`,
//! `sql-reference/sql/insert-multi-table`, `sql-reference/sql/update`,
//! `sql-reference/binary-input-output`, and the documented error example
//! `100038 (22018): … Numeric value 'd' is not recognized`.

use crate::common::{Harness, column_names, rows};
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
        "CREATE TABLE dseq (id INTEGER AUTOINCREMENT ORDER, v VARCHAR)",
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

/// A `VALUES` in the source's `FROM` is a row source of its own: its width and
/// column types come from its rows (`sql-reference/constructs/values`), so it
/// need not match the INSERT's column list. The planner types every `VALUES`
/// node with the INSERT's target schema, so a nested one of another width is
/// lowered before the statement is planned.
#[tokio::test]
async fn insert_select_reads_a_nested_values_of_another_width() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE nvw (a INTEGER, b INTEGER)").await;
    for sql in [
        "INSERT INTO nvw (a) SELECT v.$1 FROM (VALUES (1, 2), (3, 4)) AS v",
        "INSERT INTO nvw (a) SELECT column1 FROM (VALUES (5, 6), (7, 8))",
        "INSERT INTO nvw (a) SELECT $1 FROM (VALUES (9, 10), (11, 12))",
    ] {
        exec(&mut h, sql).await;
    }
    assert_eq!(
        select_all(&mut h, "nvw").await,
        vec![
            vec!["1", ""],
            vec!["3", ""],
            vec!["5", ""],
            vec!["7", ""],
            vec!["9", ""],
            vec!["11", ""],
        ]
    );
}

/// The fill wrapper names the source's columns for the omitted columns it
/// appends, so the source a nested `VALUES` produces is the fill's own width, not
/// the table's.
#[tokio::test]
async fn insert_select_fills_defaults_over_a_nested_values() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE nvd (a INTEGER, b INTEGER DEFAULT 5, c INTEGER DEFAULT 7)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO nvd (a) SELECT * FROM (VALUES (1), (2))",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "nvd").await,
        vec![
            vec!["1".to_string(), "5".to_string(), "7".to_string()],
            vec!["2".to_string(), "5".to_string(), "7".to_string()],
        ]
    );
}

/// A value list Snowflake does not accept answers one of two errors, and which
/// one depends on *what* disagrees — `[live]`:
///
/// - the rows of one `VALUES` list disagree on width → `002012 (22000)`
///   "Inconsistent number of values in the VALUES clause expecting N but got M",
///   where N is the first row's width. It takes precedence over the target check:
///   `VALUES (1), (2, 3)` against a two-column target is `002012` expecting 1.
/// - the list is consistent but its width is not the target's → `002020 (21S01)`
///   "Insert value list does not match column list expecting N but got M", which
///   is also the answer for a `SELECT` source of the wrong width. The planner's
///   own messages ("Inconsistent data length across values list", "Column count
///   doesn't match insert query!") name no numbers, so each is caught before the
///   statement is planned.
#[tokio::test]
async fn insert_value_width_mismatches_answer_snowflake_s_errors() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE nvm (a INTEGER, b INTEGER)").await;
    exec(
        &mut h,
        "CREATE TABLE nvd (a INTEGER, b INTEGER DEFAULT 5, c INTEGER DEFAULT 7)",
    )
    .await;
    for (sql, code, sql_state, message) in [
        // The statement's own list against the column list.
        (
            "INSERT INTO nvm (a) VALUES (1, 2)",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 1 but got 2",
        ),
        (
            "INSERT INTO nvm VALUES (1, 2, 3)",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 2 but got 3",
        ),
        (
            "INSERT INTO nvd VALUES (1, 2)",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 3 but got 2",
        ),
        // The rows of one list against each other, first row's width first.
        (
            "INSERT INTO nvm VALUES (1), (2, 3)",
            "002012",
            "22000",
            "Inconsistent number of values in the VALUES clause expecting 1 but got 2",
        ),
        (
            "INSERT INTO nvm VALUES (1, 2), (3), (4, 5)",
            "002012",
            "22000",
            "Inconsistent number of values in the VALUES clause expecting 2 but got 1",
        ),
        // A nested `VALUES`: inconsistent rows are `002012`, a consistent width
        // that does not fit the target is `002020`.
        (
            "INSERT INTO nvm SELECT * FROM (VALUES (1, 2), (3))",
            "002012",
            "22000",
            "Inconsistent number of values in the VALUES clause expecting 2 but got 1",
        ),
        (
            "INSERT INTO nvm SELECT * FROM (VALUES (1, 2, 3))",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 2 but got 3",
        ),
        (
            "INSERT INTO nvm SELECT * FROM (VALUES (1))",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 2 but got 1",
        ),
        // A `SELECT` source, which has no `VALUES` list to speak of.
        (
            "INSERT INTO nvm SELECT 1, 2, 3",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 2 but got 3",
        ),
        (
            "INSERT INTO nvm (a) SELECT column1, column2 FROM (VALUES (1, 2))",
            "002020",
            "21S01",
            "Insert value list does not match column list expecting 1 but got 2",
        ),
    ] {
        let error = failure(&mut h, sql).await;
        assert_eq!(
            (error.code(), error.sql_state()),
            (code, sql_state),
            "{sql}: {error}"
        );
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
    assert_eq!(select_all(&mut h, "nvm").await, Vec::<Vec<String>>::new());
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
    // The limit is enforced inside Delta's writer, so what matters is the code
    // and message a client sees — not which variant carried them there.
    assert_eq!(error.code(), "100078", "{error}");
    // Live reports the length error as `100078 (22000)`.
    assert_eq!(error.sql_state(), "22000", "{error}");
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
// `TIMESTAMP_NTZ` writes
// ---------------------------------------------------------------------------

/// A text value written to a `TIMESTAMP_NTZ` column keeps the wallclock it was
/// written as and drops the offset, on every write path.
///
/// `functions/to_timestamp`: "When you use the TO_TIMESTAMP_NTZ or
/// TRY_TO_TIMESTAMP_NTZ function to convert a timestamp with time zone
/// information, the time zone information is lost", and
/// `sql-reference/data-type-conversion` gives the implicit VARCHAR → TIMESTAMP
/// conversion as `TO_TIMESTAMP` — so a write converts the way
/// `CAST(… AS TIMESTAMP_NTZ)` already does. The two offsets below sit on
/// opposite sides of UTC, so reading either as UTC or as the session zone
/// changes the value the row holds.
#[tokio::test]
async fn timestamp_ntz_writes_keep_the_written_wallclock() {
    let mut h = Harness::new().await;
    exec(&mut h, "ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'").await;
    exec(&mut h, "CREATE TABLE ntzw (id INTEGER, ts TIMESTAMP_NTZ)").await;
    exec(
        &mut h,
        "CREATE TABLE ntzd (id INTEGER, ts TIMESTAMP_NTZ DEFAULT '2024-01-02 16:00:00 -07:00')",
    )
    .await;
    exec(&mut h, "CREATE TABLE ntzs (ts VARCHAR)").await;
    exec(
        &mut h,
        "INSERT INTO ntzs VALUES ('2024-01-02 16:00:00 -07:00')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ntzw VALUES (1, '2024-01-02 16:00:00 -07:00'), \
         (2, '2024-01-02 16:00:00 +02:00')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ntzw SELECT 3, '2024-01-02 16:00:00 -07:00'",
    )
    .await;
    exec(&mut h, "INSERT INTO ntzw SELECT 5, ts FROM ntzs").await;
    exec(&mut h, "INSERT INTO ntzd (id) SELECT 6").await;
    exec(
        &mut h,
        "UPDATE ntzw SET ts = '2024-03-04 05:06:07 +09:00' WHERE id = 2",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "ntzw").await,
        vec![
            vec!["1".to_string(), "2024-01-02T16:00:00".to_string()],
            vec!["2".to_string(), "2024-03-04T05:06:07".to_string()],
            vec!["3".to_string(), "2024-01-02T16:00:00".to_string()],
            vec!["5".to_string(), "2024-01-02T16:00:00".to_string()],
        ]
    );
    assert_eq!(
        select_all(&mut h, "ntzd").await,
        vec![vec!["6".to_string(), "2024-01-02T16:00:00".to_string()]]
    );
}

/// A `TIMESTAMP_TZ` value written to a `TIMESTAMP_NTZ` column keeps the wallclock
/// of the offset it was written with — the same answer `TO_TIMESTAMP_NTZ`/`CAST`
/// give it in a query (§8.3), where converting the instant as a wallclock would
/// move it into the session zone.
///
/// The value is `16:00 -07:00` and the session is `America/Los_Angeles`, whose
/// offset that day is `-08:00`: reading the instant in the session zone would
/// store `15:00`.
#[tokio::test]
async fn timestamp_ntz_writes_take_a_tz_values_wallclock() {
    let mut h = Harness::new().await;
    exec(&mut h, "ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'").await;
    exec(&mut h, "CREATE TABLE ntzv (id INTEGER, ts TIMESTAMP_NTZ)").await;
    exec(&mut h, "CREATE TABLE ntzsrc (id INTEGER, ts TIMESTAMP_TZ)").await;
    exec(
        &mut h,
        "INSERT INTO ntzsrc VALUES (1, '2024-01-02 16:00:00 -07:00')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ntzv VALUES (1, TO_TIMESTAMP_TZ('2024-01-02 16:00:00 -07:00'))",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ntzv SELECT 2, TO_TIMESTAMP_TZ('2024-01-02 16:00:00 -07:00')",
    )
    .await;
    exec(&mut h, "INSERT INTO ntzv SELECT 3, ts FROM ntzsrc").await;
    exec(
        &mut h,
        "UPDATE ntzv SET ts = TO_TIMESTAMP_TZ('2024-01-02 16:00:00 -07:00') WHERE id = 1",
    )
    .await;
    exec(
        &mut h,
        "CREATE TABLE ntzown (id INTEGER, ts TIMESTAMP_NTZ, src TIMESTAMP_TZ)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO ntzown VALUES (1, '2020-01-01 00:00:00', '2024-01-02 16:00:00 -07:00')",
    )
    .await;
    exec(&mut h, "UPDATE ntzown SET ts = src WHERE id = 1").await;
    assert_eq!(
        select_all(&mut h, "ntzv").await,
        vec![
            vec!["1".to_string(), "2024-01-02T16:00:00".to_string()],
            vec!["2".to_string(), "2024-01-02T16:00:00".to_string()],
            vec!["3".to_string(), "2024-01-02T16:00:00".to_string()],
        ]
    );
    assert_eq!(
        exec(&mut h, "SELECT ts FROM ntzown").await,
        vec![vec!["2024-01-02T16:00:00".to_string()]]
    );
}

/// The write's conversion carries the column's precision: a value is narrowed by
/// the write the way a cast narrows it, and the fraction stops at microseconds
/// because that is what every timestamp column is stored as
/// (`model::types::STORAGE_TIME_UNIT`).
#[tokio::test]
async fn timestamp_ntz_write_narrows_to_the_column_precision() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ntzp (ts TIMESTAMP_NTZ(3))").await;
    exec(
        &mut h,
        "INSERT INTO ntzp VALUES ('2024-01-02 16:00:00.123456789 -07:00'), (NULL)",
    )
    .await;
    exec(&mut h, "CREATE TABLE ntzp9 (ts TIMESTAMP_NTZ(9))").await;
    exec(
        &mut h,
        "INSERT INTO ntzp9 VALUES ('2024-01-02 16:00:00.123456789 -07:00')",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "ntzp").await,
        vec![
            vec!["2024-01-02T16:00:00.123".to_string()],
            vec![String::new()],
        ]
    );
    assert_eq!(
        select_all(&mut h, "ntzp9").await,
        vec![vec!["2024-01-02T16:00:00.123456".to_string()]]
    );
}

/// A write predicate compares text with the column's own type.
///
/// `DELETE … WHERE ts > '1500-01-01'` reads the literal as a timestamp; arrow's
/// coercion would build a nanosecond literal, which cannot hold 1500
/// (`dt_operands`). Live deletes the two later rows and leaves year 1.
#[tokio::test]
async fn a_write_predicate_reads_text_as_the_columns_timestamp() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE wide (v TIMESTAMP_NTZ(9))").await;
    exec(
        &mut h,
        "INSERT INTO wide VALUES ('0001-01-01'), ('2000-01-01'), ('9999-12-31')",
    )
    .await;
    exec(&mut h, "DELETE FROM wide WHERE v > '1500-01-01'").await;
    assert_eq!(
        select_all(&mut h, "wide").await,
        vec![vec!["0001-01-01T00:00:00".to_string()]]
    );
    exec(
        &mut h,
        "UPDATE wide SET v = '9999-12-31' WHERE v = '0001-01-01'",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "wide").await,
        vec![vec!["9999-12-31T00:00:00".to_string()]]
    );
}

/// A date text written to a `DATE` column is read by `DATE_INPUT_FORMAT = AUTO`,
/// the grammar `TO_DATE` uses: a one-digit year, month or day is accepted, where
/// Arrow's cast takes four-digit components only.
#[tokio::test]
async fn a_written_date_text_uses_the_auto_grammar() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dtxt (k INTEGER, d DATE)").await;
    exec(&mut h, "CREATE TABLE dsrc (k INTEGER, t VARCHAR)").await;
    exec(
        &mut h,
        "INSERT INTO dsrc VALUES (1, '1-01-01'), (2, '1-1-1'),          (3, '01-01-01'), (4, NULL)",
    )
    .await;

    // The statement's own value list, a SELECT literal and a text column all
    // reach the same reader.
    exec(&mut h, "INSERT INTO dtxt VALUES (1, '1-01-01')").await;
    exec(&mut h, "INSERT INTO dtxt SELECT 2, '1-1-1'").await;
    exec(
        &mut h,
        "INSERT INTO dtxt SELECT k, t FROM dsrc WHERE k >= 3",
    )
    .await;
    // UPDATE and UPDATE … FROM apply the same write coercion.
    exec(&mut h, "UPDATE dtxt SET d = '01-01-01' WHERE k = 1").await;
    exec(
        &mut h,
        "UPDATE dtxt SET d = dsrc.t FROM dsrc WHERE dtxt.k = 2 AND dsrc.k = 2",
    )
    .await;

    assert_eq!(
        exec(&mut h, "SELECT k, d FROM dtxt ORDER BY k").await,
        vec![
            vec!["1", "0001-01-01"],
            vec!["2", "0001-01-01"],
            vec!["3", "0001-01-01"],
            vec!["4", ""],
        ]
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

/// A subquery predicate must not leave the provider with no filter at all: that
/// deletes every row. An `IN (SELECT …)` is folded into a literal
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
/// A correlated `EXISTS` is planned as a join, which leaves the provider with no
/// filter at all; the matched rows are therefore selected by their values.
#[tokio::test]
async fn delete_with_an_exists_subquery_removes_matching_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE delr (id INTEGER, v VARCHAR)").await;
    exec(
        &mut h,
        "INSERT INTO delr VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    )
    .await;
    let result = h
        .try_exec(
            "DELETE FROM delr WHERE EXISTS \
             (SELECT 1 FROM (SELECT 2 AS id) AS keep WHERE keep.id = delr.id)",
        )
        .await
        .expect("delete with EXISTS");
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);
    assert_eq!(
        select_all(&mut h, "delr").await,
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["3".to_string(), "c".to_string()],
        ]
    );
}

/// A scalar-subquery comparison is the other shape the planner cannot push.
#[tokio::test]
async fn delete_with_a_scalar_subquery_removes_matching_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dels (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dels VALUES (1), (5), (9)").await;
    let result = h
        .try_exec("DELETE FROM dels WHERE id < (SELECT MAX(v) FROM (SELECT 5 AS v) AS s)")
        .await
        .expect("delete with a scalar subquery");
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);
    assert_eq!(
        exec(&mut h, "SELECT id FROM dels ORDER BY id").await,
        vec![vec!["5".to_string()], vec!["9".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// `UPDATE` with a subquery
// ---------------------------------------------------------------------------

async fn update_subquery_setup(harness: &mut Harness) {
    exec(
        harness,
        "CREATE OR REPLACE TABLE upd_sub (id INTEGER, thr INTEGER, nm VARCHAR)",
    )
    .await;
    exec(
        harness,
        "CREATE OR REPLACE TABLE upd_ord (id INTEGER, cid INTEGER, amt INTEGER)",
    )
    .await;
    exec(
        harness,
        "INSERT INTO upd_sub VALUES (1, 5, 'a'), (2, 50, 'b'), (3, 0, 'c')",
    )
    .await;
    exec(
        harness,
        "INSERT INTO upd_ord VALUES (10, 1, 10), (11, 1, 30), (12, 2, 20), (13, 2, NULL)",
    )
    .await;
}

/// Snowflake's `UPDATE` page allows an expression whose value comes from a
/// subquery, and the subquery may read the row being updated. The Delta update
/// builder evaluates each assignment over that row alone, so the statement is
/// computed as a query first. Live answers 30/20/NULL.
#[tokio::test]
async fn update_assigns_a_correlated_scalar_subquery() {
    let mut h = Harness::new().await;
    update_subquery_setup(&mut h).await;

    let result = exec(
        &mut h,
        "UPDATE upd_sub c SET thr = (SELECT MAX(o.amt) FROM upd_ord o WHERE o.cid = c.id)",
    )
    .await;
    assert_eq!(result[0][0], "3", "three rows updated: {result:?}");
    assert_eq!(
        exec(&mut h, "SELECT id, thr FROM upd_sub ORDER BY id").await,
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );

    // A predicate that also reads the subquery keeps its own answer.
    let result = exec(
        &mut h,
        "UPDATE upd_sub c SET thr = 1 \
         WHERE c.id = 1 AND c.thr = (SELECT MAX(o.amt) FROM upd_ord o WHERE o.cid = c.id)",
    )
    .await;
    assert_eq!(result[0][0], "1");
    assert_eq!(
        exec(&mut h, "SELECT thr FROM upd_sub ORDER BY id").await,
        vec![
            vec!["1".to_string()],
            vec!["20".to_string()],
            vec![String::new()],
        ]
    );
}

/// A predicate holding a subquery selects its rows through the subquery: the
/// update must rewrite only the rows the predicate matched, whichever shape it
/// is written as.
#[tokio::test]
async fn update_honours_a_predicate_that_holds_a_subquery() {
    let mut h = Harness::new().await;
    update_subquery_setup(&mut h).await;

    let result = exec(
        &mut h,
        "UPDATE upd_sub SET nm = 'y' WHERE id IN (SELECT cid FROM upd_ord)",
    )
    .await;
    assert_eq!(result[0][0], "2", "two rows matched: {result:?}");
    assert_eq!(
        exec(&mut h, "SELECT nm FROM upd_sub ORDER BY id").await,
        vec![vec!["y"], vec!["y"], vec!["c"]]
    );

    exec(&mut h, "UPDATE upd_sub SET nm = 'a'").await;
    let result = exec(
        &mut h,
        "UPDATE upd_sub SET nm = 'z' WHERE EXISTS (SELECT 1 FROM upd_ord o WHERE o.amt > 100)",
    )
    .await;
    assert_eq!(result[0][0], "0", "no row matched: {result:?}");
    assert_eq!(
        exec(&mut h, "SELECT nm FROM upd_sub ORDER BY id").await,
        vec![vec!["a"], vec!["a"], vec!["a"]]
    );

    // Correlated IN and EXISTS read the row being updated.
    let result = exec(
        &mut h,
        "UPDATE upd_sub u SET nm = 'q' WHERE u.id IN (SELECT o.cid FROM upd_ord o WHERE o.amt > u.thr)",
    )
    .await;
    assert_eq!(result[0][0], "1");
    let result = exec(
        &mut h,
        "UPDATE upd_sub u SET nm = 'e' WHERE EXISTS (SELECT 1 FROM upd_ord o WHERE o.cid = u.id AND o.amt > 25)",
    )
    .await;
    assert_eq!(result[0][0], "1");
    assert_eq!(
        exec(&mut h, "SELECT id, nm FROM upd_sub ORDER BY id").await,
        vec![
            vec!["1".to_string(), "e".to_string()],
            vec!["2".to_string(), "a".to_string()],
            vec!["3".to_string(), "a".to_string()],
        ]
    );
}

/// The value rules still run before the first write: a `NULL` a subquery
/// produced for a `NOT NULL` column fails the statement and leaves the table
/// alone.
#[tokio::test]
async fn update_subquery_cannot_write_null_to_a_not_null_column() {
    let mut h = Harness::new().await;
    update_subquery_setup(&mut h).await;
    exec(
        &mut h,
        "CREATE OR REPLACE TABLE upd_nn (id INTEGER, v INTEGER NOT NULL)",
    )
    .await;
    exec(&mut h, "INSERT INTO upd_nn VALUES (1, 7)").await;

    let error = failure(
        &mut h,
        "UPDATE upd_nn SET v = (SELECT MAX(o.amt) FROM upd_ord o WHERE o.cid = upd_nn.id + 100)",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("NULL result in a non-nullable column"),
        "{error}"
    );
    assert_eq!(
        exec(&mut h, "SELECT id, v FROM upd_nn").await,
        vec![vec!["1".to_string(), "7".to_string()]]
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
            "{\n  \"b\": 2\n}".to_string(),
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

// ---------------------------------------------------------------------------
// Review regressions
// ---------------------------------------------------------------------------

/// Inlining the `USING` query into itself expands without bound and ends the
/// server with an allocation failure, so the alias is refused.
#[tokio::test]
async fn conditional_overwrite_rejects_a_self_referencing_using() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE cwu (id INT)").await;
    exec(&mut h, "INSERT INTO cwu VALUES (1)").await;
    let error = failure(
        &mut h,
        "INSERT OVERWRITE INTO cwu USING (SELECT * FROM delta) AS delta \
         DELETING WHERE (id IN (SELECT id FROM delta)) VALUES (2)",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
    assert_eq!(select_all(&mut h, "cwu").await, vec![vec!["1".to_string()]]);
}

/// A rewritten statement must not swallow the statements after it, and must work
/// anywhere in a request, not only first.
#[tokio::test]
async fn rewrites_keep_the_surrounding_statements() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mss_target (id INT)").await;
    // The rewrite is first: the SELECT that follows still runs and is the answer.
    let result = h
        .try_exec(
            "INSERT OVERWRITE INTO mss_target DELETING WHERE (id = 99) VALUES (1); \
             SELECT 42 AS marker",
        )
        .await
        .expect("conditional overwrite with a following statement");
    assert_eq!(rows(&result), vec![vec!["42".to_string()]]);
    // The rewrite is last: it runs, and its count is the answer.
    let result = h
        .try_exec(
            "SELECT 1 AS marker; \
             INSERT OVERWRITE INTO mss_target DELETING WHERE (id = 1) VALUES (2)",
        )
        .await
        .expect("conditional overwrite after another statement");
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);
    assert_eq!(
        select_all(&mut h, "mss_target").await,
        vec![vec!["2".to_string()]]
    );
}

/// `INSERT OVERWRITE ALL` counts inserted rows only; the `TRUNCATE` that
/// `OVERWRITE` emits must not add a row per target table.
#[tokio::test]
async fn multi_table_insert_overwrite_reports_only_inserted_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mto_c1 (v INTEGER)").await;
    exec(&mut h, "CREATE TABLE mto_c2 (v INTEGER)").await;
    exec(&mut h, "CREATE TABLE mto_cs (v INTEGER)").await;
    exec(&mut h, "INSERT INTO mto_cs VALUES (1), (2)").await;
    let result = h
        .try_exec("INSERT OVERWRITE ALL INTO mto_c1 INTO mto_c2 SELECT v FROM mto_cs")
        .await
        .expect("multi-table overwrite");
    assert_eq!(rows(&result), vec![vec!["4".to_string()]]);
    exec(&mut h, "INSERT INTO mto_c1 VALUES (9)").await;
    let result = h
        .try_exec("INSERT OVERWRITE ALL INTO mto_c1 INTO mto_c2 SELECT v FROM mto_cs")
        .await
        .expect("multi-table overwrite with rows to truncate");
    // Four inserted rows, not four plus the truncated ones.
    assert_eq!(rows(&result), vec![vec!["4".to_string()]]);
}

/// An empty `IN (SELECT …)` folds to `FALSE`, and `NOT IN` to `TRUE`. A
/// predicate DataFusion folds to a constant must keep its filter: losing it
/// deletes every row.
#[tokio::test]
async fn delete_with_an_empty_in_subquery_removes_nothing() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dei (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dei VALUES (1), (2)").await;
    exec(&mut h, "CREATE TABLE deis (id INTEGER)").await;
    let result = h
        .try_exec("DELETE FROM dei WHERE id IN (SELECT id FROM deis)")
        .await
        .expect("empty IN");
    assert_eq!(rows(&result), vec![vec!["0".to_string()]]);
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM dei").await[0][0], "2");
    let result = h
        .try_exec("DELETE FROM dei WHERE id NOT IN (SELECT id FROM deis)")
        .await
        .expect("empty NOT IN");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM dei").await[0][0], "0");
}

/// A predicate that simplifies to a constant is evaluated before the delete, so
/// `WHERE 1 = 0` no longer removes the table.
#[tokio::test]
async fn delete_with_a_constant_false_predicate_removes_nothing() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dcf (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dcf VALUES (1), (2)").await;
    for predicate in ["1 = 0", "NULL", "id > 5 AND 1 = 0", "id > 5 AND FALSE"] {
        let result = h
            .try_exec(&format!("DELETE FROM dcf WHERE {predicate}"))
            .await
            .expect("constant false predicate");
        assert_eq!(rows(&result), vec![vec!["0".to_string()]], "{predicate}");
        assert_eq!(
            exec(&mut h, "SELECT COUNT(*) FROM dcf").await[0][0],
            "2",
            "{predicate}"
        );
    }
    let result = h
        .try_exec("DELETE FROM dcf WHERE 1 = 1")
        .await
        .expect("constant true predicate");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
}

/// `UPDATE … FROM` writes through the same value rules as a plain `UPDATE`:
/// declared length, hex text for `BINARY`, JSON canonicalisation, and the
/// hidden `TIMESTAMP_TZ` offset of the row the instant came from.
#[tokio::test]
async fn update_from_enforces_the_value_rules() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE uvr (id INTEGER, s VARCHAR(2), b BINARY, j VARIANT, tz TIMESTAMP_TZ)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO uvr VALUES (1, 'ab', '4142', '{\"a\":1}', '2024-01-01 10:00:00 +0100')",
    )
    .await;
    exec(
        &mut h,
        "CREATE TABLE uvrs (id INTEGER, s VARCHAR(8), b VARCHAR(8), j VARCHAR(40), tz TIMESTAMP_TZ)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO uvrs VALUES (1, 'toolong', '4142', '{ \"b\" : 2 }', '2024-06-01 10:00:00 +0300')",
    )
    .await;
    let error = failure(
        &mut h,
        "UPDATE uvr SET s = uvrs.s FROM uvrs WHERE uvr.id = uvrs.id",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    assert_eq!(exec(&mut h, "SELECT s FROM uvr").await[0][0], "ab");
    // A hex literal is decoded on the way in, exactly as an INSERT decodes it.
    exec(
        &mut h,
        "UPDATE uvr SET b = '4142' FROM uvrs WHERE uvr.id = uvrs.id",
    )
    .await;
    assert_eq!(exec(&mut h, "SELECT LENGTH(b) FROM uvr").await[0][0], "2");
    exec(
        &mut h,
        "UPDATE uvr SET j = uvrs.j FROM uvrs WHERE uvr.id = uvrs.id",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT j FROM uvr").await[0][0],
        "{\n  \"b\": 2\n}"
    );
    exec(
        &mut h,
        "UPDATE uvr SET tz = uvrs.tz FROM uvrs WHERE uvr.id = uvrs.id",
    )
    .await;
    // The instant is the joined value; the offset travels with it, so the local
    // time is the source's 10:00 at +03:00.
    assert_eq!(
        exec(&mut h, "SELECT tz FROM uvr").await[0][0],
        "2024-06-01T07:00:00Z"
    );
}

/// A row that fails validation leaves the table untouched: the values are
/// checked before the first per-row commit.
#[tokio::test]
async fn update_from_rejects_the_whole_statement_before_writing() {
    let mut h = Harness::new().await;
    for _ in 0..3 {
        exec(
            &mut h,
            "CREATE OR REPLACE TABLE urw (id INTEGER, v INTEGER NOT NULL)",
        )
        .await;
        exec(&mut h, "INSERT INTO urw VALUES (1, 1), (2, 2)").await;
        exec(
            &mut h,
            "CREATE OR REPLACE TABLE urws (id INTEGER, v INTEGER)",
        )
        .await;
        exec(&mut h, "INSERT INTO urws VALUES (1, 10), (2, NULL)").await;
        let error = failure(
            &mut h,
            "UPDATE urw SET v = urws.v FROM urws WHERE urw.id = urws.id",
        )
        .await;
        assert!(error.to_string().contains("non-nullable"), "{error}");
        assert_eq!(
            select_all(&mut h, "urw").await,
            vec![
                vec!["1".to_string(), "1".to_string()],
                vec!["2".to_string(), "2".to_string()],
            ]
        );
    }
}
/// Rows are matched by value, so a large match is deleted in chunks rather than
/// one expression per row — and it is no longer refused.
#[tokio::test]
async fn delete_with_many_matched_rows_is_chunked() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dchunk (id INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO dchunk SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 6000))",
    )
    .await;
    exec(&mut h, "CREATE TABLE dchunks (id INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO dchunks SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 5500))",
    )
    .await;
    let result = h
        .try_exec("DELETE FROM dchunk WHERE id IN (SELECT id FROM dchunks)")
        .await
        .expect("chunked delete");
    assert_eq!(rows(&result), vec![vec!["5500".to_string()]]);
    assert_eq!(
        exec(&mut h, "SELECT COUNT(*) FROM dchunk").await[0][0],
        "500"
    );
}

// ---------------------------------------------------------------------------
// Remaining review items
// ---------------------------------------------------------------------------

/// Writing a text *column* to a `BINARY` column decodes it as hex, exactly as a
/// literal is decoded, and a value that is already binary is passed through.
#[tokio::test]
async fn text_columns_are_decoded_when_written_to_binary() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE bcast (id INTEGER, src VARCHAR(8))").await;
    exec(&mut h, "INSERT INTO bcast VALUES (1, '4142')").await;
    exec(&mut h, "CREATE TABLE bdst (id INTEGER, b BINARY)").await;
    exec(&mut h, "INSERT INTO bdst SELECT id, src FROM bcast").await;
    assert_eq!(exec(&mut h, "SELECT LENGTH(b) FROM bdst").await[0][0], "2");
    // A binary column copied into a binary column is not decoded twice.
    exec(&mut h, "INSERT INTO bdst SELECT id + 10, b FROM bdst").await;
    assert_eq!(
        exec(&mut h, "SELECT LENGTH(b) FROM bdst ORDER BY id").await,
        vec![vec!["2".to_string()], vec!["2".to_string()]]
    );
    // The UPDATE path decodes the same way.
    exec(
        &mut h,
        "UPDATE bdst SET b = bcast.src FROM bcast WHERE bdst.id = bcast.id",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT LENGTH(b) FROM bdst ORDER BY id").await,
        vec![vec!["2".to_string()], vec!["2".to_string()]]
    );
}

/// A text value written to a fixed-point column is read with Snowflake's
/// grammar rather than Arrow's string-to-decimal cast: a zero mantissa is zero
/// whatever the exponent says, surrounding whitespace is trimmed, and a
/// fractional value rounds half away from zero into the declared scale.
#[tokio::test]
async fn a_text_write_reads_a_number_with_snowflake_grammar() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE txtnum (v NUMBER(10,5), i INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO txtnum VALUES ('0e-10', '1.6'), ('  1.5e2 ', '0e5'), ('1e-3', '-2.5')",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT v, i FROM txtnum").await,
        vec![
            vec!["0.00000".to_string(), "2".to_string()],
            vec!["150.00000".to_string(), "0".to_string()],
            vec!["0.00100".to_string(), "-3".to_string()],
        ]
    );

    // A text *column* converts the same way, through both write forms.
    exec(&mut h, "CREATE TABLE txtsrc (s VARCHAR)").await;
    exec(&mut h, "INSERT INTO txtsrc VALUES ('2e2'), ('-0.5e1')").await;
    exec(&mut h, "INSERT INTO txtnum (v) SELECT s FROM txtsrc").await;
    assert_eq!(
        exec(&mut h, "SELECT v FROM txtnum WHERE v IN (200, -5)").await,
        vec![vec!["200.00000".to_string()], vec!["-5.00000".to_string()]]
    );
    exec(
        &mut h,
        "UPDATE txtnum SET i = s FROM txtsrc WHERE txtnum.v = 200",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT i FROM txtnum WHERE v = 200").await,
        vec![vec!["200".to_string()]]
    );

    // The two failure codes split on the declared precision exactly as the cast
    // does, so a value the exponent carries past it is still refused.
    for (sql, code, message) in [
        (
            "INSERT INTO txtnum (v) VALUES ('1e10')",
            "100039",
            "Numeric value '1e10' is out of range",
        ),
        (
            "INSERT INTO txtnum (v) VALUES ('abc')",
            "100038",
            "Numeric value 'abc' is not recognized",
        ),
    ] {
        let error = failure(&mut h, sql).await;
        assert_eq!(error.code(), code, "{sql}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}

/// Identical target rows cannot be told apart by their values, so the row count
/// of a repeated value decides how many source rows each physical row matched.
#[tokio::test]
async fn update_from_counts_identical_rows_separately() {
    let mut h = Harness::new().await;
    // Two identical rows, one joined row each: neither is multi-joined.
    exec(&mut h, "CREATE TABLE dup1 (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO dup1 VALUES (1, 10), (1, 10)").await;
    exec(&mut h, "CREATE TABLE dup1s (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO dup1s VALUES (1, 11)").await;
    let result = h
        .try_exec("UPDATE dup1 SET v = dup1s.v FROM dup1s WHERE dup1.k = dup1s.k")
        .await
        .expect("identical rows, one match");
    assert_eq!(rows(&result), vec![vec!["2".to_string(), "0".to_string()]]);
    // Two identical rows, two joined rows each: both are multi-joined.
    exec(&mut h, "CREATE TABLE dup2 (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO dup2 VALUES (1, 10), (1, 10)").await;
    exec(&mut h, "CREATE TABLE dup2s (k INTEGER, v INTEGER)").await;
    exec(&mut h, "INSERT INTO dup2s VALUES (1, 11), (1, 12)").await;
    let result = h
        .try_exec("UPDATE dup2 SET v = dup2s.v FROM dup2s WHERE dup2.k = dup2s.k")
        .await
        .expect("identical rows, two matches");
    assert_eq!(rows(&result), vec![vec!["2".to_string(), "2".to_string()]]);
}

/// The conditional overwrite inserts before it deletes, so a rejected insertion
/// leaves the rows that would have been removed in place.
#[tokio::test]
async fn conditional_overwrite_keeps_rows_when_the_insert_is_rejected() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE coe (id INTEGER, s VARCHAR(2))").await;
    exec(&mut h, "INSERT INTO coe VALUES (1, 'ab'), (2, 'cd')").await;
    let error = failure(
        &mut h,
        "INSERT OVERWRITE INTO coe DELETING WHERE (id = 1) VALUES (9, 'toolong')",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    assert_eq!(
        select_all(&mut h, "coe").await,
        vec![
            vec!["1".to_string(), "ab".to_string()],
            vec!["2".to_string(), "cd".to_string()],
        ]
    );
}

/// `UPDATE … FROM` is one Delta commit, not one per row: every matched row is
/// updated by a single `CASE` assignment, so a rejected row cannot strand the
/// others.
#[tokio::test]
async fn update_from_applies_every_row_in_one_update() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE ouc (id INTEGER, v INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO ouc SELECT SEQ4(), 0 FROM TABLE(GENERATOR(ROWCOUNT => 500))",
    )
    .await;
    exec(&mut h, "CREATE TABLE oucs (id INTEGER, v INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO oucs SELECT SEQ4(), SEQ4() + 1000 FROM TABLE(GENERATOR(ROWCOUNT => 500))",
    )
    .await;
    let result = h
        .try_exec("UPDATE ouc SET v = oucs.v FROM oucs WHERE ouc.id = oucs.id")
        .await
        .expect("bulk joined update");
    assert_eq!(
        rows(&result),
        vec![vec!["500".to_string(), "0".to_string()]]
    );
    assert_eq!(
        exec(&mut h, "SELECT COUNT(*) FROM ouc WHERE v >= 1000").await[0][0],
        "500"
    );
}

/// A subquery delete that matches many rows is still one balanced predicate, so
/// the expression depth stays logarithmic instead of overflowing the stack.
#[tokio::test]
async fn delete_with_many_matched_rows_uses_a_balanced_predicate() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dbal (id INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO dbal SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 2000))",
    )
    .await;
    exec(&mut h, "CREATE TABLE dbals (id INTEGER)").await;
    exec(
        &mut h,
        "INSERT INTO dbals SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 1000))",
    )
    .await;
    let result = h
        .try_exec("DELETE FROM dbal WHERE id IN (SELECT id FROM dbals)")
        .await
        .expect("thousand-row delete");
    assert_eq!(rows(&result), vec![vec!["1000".to_string()]]);
    assert_eq!(
        exec(&mut h, "SELECT COUNT(*) FROM dbal").await[0][0],
        "1000"
    );
}

/// `DELETE FROM t USING <table> WHERE …` refers to another table in the
/// predicate; the matched target rows are found through the join.
#[tokio::test]
async fn delete_using_removes_rows_matched_through_another_table() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE du (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO du VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    exec(&mut h, "CREATE TABLE dus (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dus VALUES (1), (3)").await;
    let result = h
        .try_exec("DELETE FROM du USING dus WHERE du.id = dus.id")
        .await
        .expect("delete using");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
    assert_eq!(
        select_all(&mut h, "du").await,
        vec![vec!["2".to_string(), "b".to_string()]]
    );
}

/// A `USING` subquery works the same way, and one target row matched by several
/// `USING` rows is still deleted once.
#[tokio::test]
async fn delete_using_handles_a_multi_matched_row() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dum (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dum VALUES (1), (2), (3)").await;
    let result = h
        .try_exec(
            "DELETE FROM dum USING (SELECT 1 AS id UNION ALL SELECT 1) AS u \
             WHERE dum.id = u.id",
        )
        .await
        .expect("delete using a subquery");
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);
    assert_eq!(
        exec(&mut h, "SELECT id FROM dum ORDER BY id").await,
        vec![vec!["2".to_string()], vec!["3".to_string()]]
    );
}

/// A multi-table insert validates every clause before the first one writes, and
/// the validation must not consume `AUTOINCREMENT` values.
#[tokio::test]
async fn multi_table_insert_validates_before_writing() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE mvt (id INTEGER AUTOINCREMENT, s VARCHAR(2))",
    )
    .await;
    exec(&mut h, "CREATE TABLE mvb (s VARCHAR(2))").await;
    exec(&mut h, "CREATE TABLE mvs (s VARCHAR(8))").await;
    exec(&mut h, "INSERT INTO mvs VALUES ('ab'), ('toolong')").await;
    let error = failure(
        &mut h,
        "INSERT ALL INTO mvt (s) INTO mvb (s) SELECT s FROM mvs",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    // Neither target was written: the first clause's rows are not there either.
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mvt").await[0][0], "0");
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mvb").await[0][0], "0");
    // The validation pass did not consume a sequence value.
    exec(&mut h, "INSERT INTO mvt (s) VALUES ('ok')").await;
    assert_eq!(
        exec(&mut h, "SELECT id, s FROM mvt").await,
        vec![vec!["1".to_string(), "ok".to_string()]]
    );
}

/// A wildcard source leaves no value expression to guard, so the declared
/// `VARCHAR(n)` limit is also checked on the write itself — on every insert
/// path, including the multi-table one.
#[tokio::test]
async fn wildcard_inserts_still_enforce_the_declared_length() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE wl_target (s VARCHAR(2))").await;
    exec(&mut h, "CREATE TABLE wl_source (s VARCHAR(8))").await;
    exec(&mut h, "INSERT INTO wl_source VALUES ('ok'), ('toolong')").await;
    for sql in [
        "INSERT INTO wl_target SELECT * FROM wl_source",
        "INSERT ALL INTO wl_target SELECT * FROM wl_source",
    ] {
        let error = failure(&mut h, sql).await;
        assert!(
            error
                .to_string()
                .contains("too long and would be truncated"),
            "{sql}: {error}"
        );
        assert_eq!(
            exec(&mut h, "SELECT COUNT(*) FROM wl_target").await[0][0],
            "0",
            "{sql}"
        );
    }
}

/// `apply_insert_defaults` states an omitted column's fill as
/// `SELECT *, <fills> FROM (…) AS __sf_defaults(<source columns>)`, and the value
/// rewrites address the projection by target position. Widening the wrapper's
/// wildcard first is what keeps that position the *target's* position: with the
/// wildcard still there, the fill sits at the index of the column before it, and a
/// `VARIANT` target sends the fill's default through `sf_json_canon`.
#[tokio::test]
async fn an_omitted_default_keeps_the_shapes_of_the_columns_before_it() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE shp (a VARCHAR, v VARIANT, b BINARY, w VARCHAR DEFAULT 'P')",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO shp (a, v, b) SELECT 'x', PARSE_JSON('1'), '0102'",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO shp (a, v, b) SELECT 'y', '{ \"b\" : 1, \"a\" : 2 }', 'ff'",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "shp").await,
        vec![
            vec![
                "x".to_string(),
                "1".to_string(),
                "0102".to_string(),
                "P".to_string()
            ],
            vec![
                "y".to_string(),
                "{\n  \"a\": 2,\n  \"b\": 1\n}".to_string(),
                "ff".to_string(),
                "P".to_string(),
            ],
        ]
    );
}

/// A derived table's alias column list renames the body's output columns by
/// position: `d(c0, c1)` names the first and second projection columns, not
/// whichever column a hash map visits first. The second column is the only one
/// whose type is known here, so pairing the alias list off the map would hand
/// `c0` `VARIANT` and reject `NULL` for a `BINARY` target.
#[tokio::test]
async fn a_derived_alias_list_names_the_columns_by_position() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE shpalias (b BINARY)").await;
    exec(
        &mut h,
        "INSERT INTO shpalias SELECT c0 FROM (SELECT NULL, PARSE_JSON('1')) AS d(c0, c1)",
    )
    .await;
    assert_eq!(
        select_all(&mut h, "shpalias").await,
        vec![vec!["".to_string()]]
    );
}

/// A `SELECT *` source leaves the column shapes to the projection's width, so the
/// wildcard is widened before the writes are rewritten: JSON text stored into a
/// `VARIANT` column is canonicalised rather than copied verbatim.
#[tokio::test]
async fn a_wildcard_source_is_canonicalised_into_a_variant_column() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE wv_target (a VARCHAR, v VARIANT)").await;
    exec(&mut h, "CREATE TABLE wv_source (a VARCHAR, v VARCHAR)").await;
    exec(
        &mut h,
        "INSERT INTO wv_source VALUES ('x', '{ \"b\" : 1, \"a\" : 2 }')",
    )
    .await;
    exec(&mut h, "INSERT INTO wv_target SELECT * FROM wv_source").await;
    assert_eq!(
        select_all(&mut h, "wv_target").await,
        vec![vec![
            "x".to_string(),
            "{\n  \"a\": 2,\n  \"b\": 1\n}".to_string(),
        ]]
    );
}

/// The fill a wrapper appends is the projection's last item and the target list's
/// last column, so once the wildcard is widened the length guard reaches each
/// position with the limit of the column that position fills.
#[tokio::test]
async fn a_default_fill_is_length_guarded_at_its_own_position() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE dfw (a VARCHAR(4), b VARCHAR(2), flag BOOLEAN DEFAULT TRUE)",
    )
    .await;
    // The `flag` fill is the projection's third item and the third column, so a
    // guard placed by item index would reach `sf_str_check_length(TRUE, 2)`.
    exec(&mut h, "INSERT INTO dfw (a, b) SELECT 'x', 'y'").await;
    assert_eq!(
        select_all(&mut h, "dfw").await,
        vec![vec!["x".to_string(), "y".to_string(), "true".to_string()]]
    );
    let error = failure(&mut h, "INSERT INTO dfw (a, b) SELECT 'x', 'toolong'").await;
    assert_eq!(error.code(), "100078", "{error}");
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM dfw").await[0][0], "1");
    // A default that overflows its own column is rejected too, before the write.
    exec(
        &mut h,
        "CREATE TABLE dfx (a VARCHAR(4), b VARCHAR(2), label VARCHAR(2) DEFAULT 'long')",
    )
    .await;
    let error = failure(&mut h, "INSERT INTO dfx (a, b) SELECT 'x', 'y'").await;
    assert_eq!(error.code(), "100078", "{error}");
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM dfx").await[0][0], "0");
}

/// A joined target (`DELETE FROM t JOIN s ON …`) refers to the other table
/// through the join, the same way `USING` does.
#[tokio::test]
async fn delete_from_a_joined_target_removes_matching_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dj (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO dj VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    exec(&mut h, "CREATE TABLE djs (id INTEGER)").await;
    exec(&mut h, "INSERT INTO djs VALUES (1), (3)").await;
    let result = h
        .try_exec("DELETE FROM dj JOIN djs ON dj.id = djs.id")
        .await
        .expect("delete with a joined target");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
    assert_eq!(
        select_all(&mut h, "dj").await,
        vec![vec!["2".to_string(), "b".to_string()]]
    );
}

/// A multi-table insert that fails on a later clause is undone: the targets are
/// restored to the versions they had before the statement, including the
/// `TRUNCATE`s of `OVERWRITE`.
#[tokio::test]
async fn multi_table_insert_rolls_back_a_later_failure() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mrb1 (s VARCHAR(2))").await;
    exec(&mut h, "CREATE TABLE mrb2 (s VARCHAR(2))").await;
    exec(&mut h, "CREATE TABLE mrbs (s VARCHAR(8))").await;
    exec(&mut h, "INSERT INTO mrbs VALUES ('ok'), ('toolong')").await;
    // Both clauses read the same source, but only the second one takes every
    // column, so the too-long value fails at the write — after the first clause
    // has already committed.
    let error = failure(
        &mut h,
        "INSERT ALL INTO mrb1 (s) VALUES ('ab') INTO mrb2 SELECT * FROM mrbs",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mrb1").await[0][0], "0");
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mrb2").await[0][0], "0");
}

/// The same rollback undoes the `TRUNCATE`s an `OVERWRITE` commits.
#[tokio::test]
async fn multi_table_insert_overwrite_restores_truncated_targets() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mro1 (s VARCHAR(2))").await;
    exec(&mut h, "CREATE TABLE mro2 (s VARCHAR(2))").await;
    exec(&mut h, "INSERT INTO mro1 VALUES ('a')").await;
    exec(&mut h, "INSERT INTO mro2 VALUES ('b')").await;
    exec(&mut h, "CREATE TABLE mros (s VARCHAR(8))").await;
    exec(&mut h, "INSERT INTO mros VALUES ('ok'), ('toolong')").await;
    let error = failure(
        &mut h,
        "INSERT OVERWRITE ALL INTO mro1 (s) VALUES ('ab') INTO mro2 SELECT * FROM mros",
    )
    .await;
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    // The rows the statement truncated are back.
    assert_eq!(
        select_all(&mut h, "mro1").await,
        vec![vec!["a".to_string()]]
    );
    assert_eq!(
        select_all(&mut h, "mro2").await,
        vec![vec!["b".to_string()]]
    );
}

/// `DELETE … USING` without a `WHERE` removes every target row, which is the
/// documented default for the predicate — even when the `USING` query is empty.
#[tokio::test]
async fn delete_using_without_a_predicate_removes_every_row() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dun (id INTEGER)").await;
    exec(&mut h, "INSERT INTO dun VALUES (1), (2)").await;
    exec(&mut h, "CREATE TABLE duns (id INTEGER)").await;
    let result = h
        .try_exec("DELETE FROM dun USING duns")
        .await
        .expect("delete using without a predicate");
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM dun").await[0][0], "0");
}

/// The source is evaluated once per `INTO` clause, so a source that reads a
/// target would see rows an earlier clause wrote (or, under `OVERWRITE`, the
/// rows the truncation removed). That shape is refused instead of returning
/// wrong rows.
#[tokio::test]
async fn multi_table_insert_refuses_a_self_referencing_source() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mself (id INTEGER)").await;
    exec(&mut h, "INSERT INTO mself VALUES (1), (2)").await;
    let error = failure(
        &mut h,
        "INSERT ALL INTO mself INTO mself SELECT * FROM mself",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
    assert!(
        error.to_string().contains("cannot read its own target"),
        "{error}"
    );
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mself").await[0][0], "2");
    // The `OVERWRITE` shape would truncate before reading the source.
    let error = failure(
        &mut h,
        "INSERT OVERWRITE ALL INTO mself INTO mself SELECT * FROM mself",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
    assert_eq!(exec(&mut h, "SELECT COUNT(*) FROM mself").await[0][0], "2");
}

/// A multi-table insert into a `TIMESTAMP_TZ` column needs the source's hidden
/// offsets, which only a wildcard source carries through the derived table.
#[tokio::test]
async fn multi_table_insert_needs_a_wildcard_source_for_timestamp_tz() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE mtzt (id INTEGER, ts TIMESTAMP_TZ)").await;
    exec(&mut h, "CREATE TABLE mtzt2 (id INTEGER, ts TIMESTAMP_TZ)").await;
    exec(&mut h, "CREATE TABLE mtzs (id INTEGER, ts TIMESTAMP_TZ)").await;
    exec(
        &mut h,
        "INSERT INTO mtzs VALUES (1, '2024-01-01 10:00:00 +0300')",
    )
    .await;
    // A wildcard source exposes the offset and works.
    exec(&mut h, "INSERT ALL INTO mtzt SELECT * FROM mtzs").await;
    assert_eq!(
        exec(&mut h, "SELECT id, ts FROM mtzt").await,
        vec![vec!["1".to_string(), "2024-01-01T07:00:00Z".to_string()]]
    );
    // An explicit list does not; the shape is refused with a clear message
    // instead of an unresolved-column error from deep inside the planner.
    let error = failure(
        &mut h,
        "INSERT ALL INTO mtzt (id, ts) VALUES (id, ts) INTO mtzt2 (id, ts) VALUES (id, ts) \
         SELECT id, ts FROM mtzs",
    )
    .await;
    assert!(matches!(error, EmulatorError::Unsupported(_)), "{error}");
    assert!(
        error.to_string().contains("needs the source's offsets"),
        "{error}"
    );
}

/// An aliased delete target is rewritten to the table name, so the predicate can
/// resolve and the statement addresses the table directly.
#[tokio::test]
async fn delete_with_an_aliased_target_reaches_the_rows() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dat (id INTEGER, v VARCHAR)").await;
    exec(&mut h, "INSERT INTO dat VALUES (1, 'a'), (2, 'b')").await;
    let result = h
        .try_exec("DELETE FROM dat AS x WHERE x.id = 1")
        .await
        .expect("delete with a target alias");
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);
    assert_eq!(
        select_all(&mut h, "dat").await,
        vec![vec!["2".to_string(), "b".to_string()]]
    );
}

/// `querying-sequences`: "If the internal representation of a sequence's next
/// value exceeds this range … an error results and the query fails." Handing
/// out the boundary value is fine; the value past it is the error, and a failed
/// reservation must not disturb any other table's sequence (panicking inside the
/// shared map would poison it and make every identity column
/// re-issue its `START` for the rest of the process).
#[tokio::test]
async fn an_exhausted_sequence_errors_without_disturbing_other_tables() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE at_top (id INTEGER AUTOINCREMENT START 9223372036854775807 INCREMENT 1, v INTEGER)",
    )
    .await;
    exec(&mut h, "INSERT INTO at_top (v) VALUES (1)").await;
    assert_eq!(
        select_all(&mut h, "at_top").await,
        vec![vec!["9223372036854775807".to_string(), "1".to_string()]]
    );

    let error = failure(&mut h, "INSERT INTO at_top (v) VALUES (2)").await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
    // The refused statement wrote nothing.
    assert_eq!(select_all(&mut h, "at_top").await.len(), 1);

    // An unrelated identity column still advances.
    exec(
        &mut h,
        "CREATE TABLE below (id INTEGER AUTOINCREMENT ORDER, v INTEGER)",
    )
    .await;
    exec(&mut h, "INSERT INTO below (v) VALUES (1)").await;
    exec(&mut h, "INSERT INTO below (v) VALUES (2)").await;
    assert_eq!(
        select_all(&mut h, "below").await,
        vec![
            vec!["1".to_string(), "1".to_string()],
            vec!["2".to_string(), "2".to_string()],
        ]
    );
}

/// The lower bound is an error in the same way as the upper one (`START` accepts
/// `-2^63`).
#[tokio::test]
async fn a_descending_sequence_errors_at_the_bound() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE at_bottom (id INTEGER AUTOINCREMENT START -9223372036854775808 INCREMENT -1, v INTEGER)",
    )
    .await;
    exec(&mut h, "INSERT INTO at_bottom (v) VALUES (1)").await;
    assert_eq!(
        select_all(&mut h, "at_bottom").await,
        vec![vec!["-9223372036854775808".to_string(), "1".to_string()]]
    );
    let error = failure(&mut h, "INSERT INTO at_bottom (v) VALUES (2)").await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
}

/// A reserved block has to be representable in full: the per-row expansion
/// (`first + step*row`) is plain integer arithmetic, so a block crossing the end
/// of the range would panic in a debug build and wrap to duplicates in a release
/// one. The refusal happens before anything is written.
#[tokio::test]
async fn a_block_that_would_cross_the_range_is_refused() {
    let mut h = Harness::new().await;

    // Column omitted from the list.
    exec(
        &mut h,
        "CREATE TABLE over_values (id INTEGER AUTOINCREMENT START 9223372036854775806 INCREMENT 1, v INTEGER)",
    )
    .await;
    let error = failure(&mut h, "INSERT INTO over_values (v) VALUES (1), (2), (3)").await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
    assert_eq!(
        select_all(&mut h, "over_values").await,
        Vec::<Vec<String>>::new()
    );

    // Spelled `DEFAULT`, which goes through the cursor rather than the fill.
    exec(
        &mut h,
        "CREATE TABLE over_markers (id INTEGER AUTOINCREMENT START 9223372036854775806 INCREMENT 1, v INTEGER)",
    )
    .await;
    let error = failure(
        &mut h,
        "INSERT INTO over_markers VALUES (DEFAULT, 1), (DEFAULT, 2), (DEFAULT, 3)",
    )
    .await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
    assert_eq!(
        select_all(&mut h, "over_markers").await,
        Vec::<Vec<String>>::new()
    );

    // A source relation is expanded in the generated SQL, where nothing rejected a
    // value past the range: the column is `DECIMAL(38,0)`, so it stored 2^63.
    exec(
        &mut h,
        "CREATE TABLE over_source (id INTEGER AUTOINCREMENT START 9223372036854775806 INCREMENT 1, v INTEGER)",
    )
    .await;
    exec(&mut h, "CREATE TABLE over_input (v INTEGER)").await;
    exec(&mut h, "INSERT INTO over_input VALUES (1), (2), (3)").await;
    let error = failure(
        &mut h,
        "INSERT INTO over_source (v) SELECT v FROM over_input",
    )
    .await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
    assert_eq!(
        select_all(&mut h, "over_source").await,
        Vec::<Vec<String>>::new()
    );

    // A block that ends exactly on the boundary is still handed out.
    exec(
        &mut h,
        "CREATE TABLE at_edge (id INTEGER AUTOINCREMENT START 9223372036854775803 INCREMENT 1, v INTEGER)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO at_edge (v) VALUES (1), (2), (3), (4), (5)",
    )
    .await;
    assert_eq!(select_all(&mut h, "at_edge").await.len(), 5);
    let error = failure(&mut h, "INSERT INTO at_edge (v) VALUES (6)").await;
    assert!(
        error.to_string().contains("no values left"),
        "unexpected error: {error}"
    );
}

/// A bind value is arbitrary text and the `UPDATE` write path parses a TIME
/// text value itself. The fraction is sliced on char boundaries: a fixed byte
/// index lands inside a multibyte character and ends the request, dropping the
/// connection instead of answering.
#[tokio::test]
async fn a_multibyte_time_bind_value_is_rejected_instead_of_panicking() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE OR REPLACE TABLE time_bind (x TIME)").await;
    exec(&mut h, "INSERT INTO time_bind VALUES ('12:00:00')").await;

    let bindings = serde_json::json!({
        "1": { "type": "text", "value": "12:00:00.ééééé" }
    });
    let outcome = h
        .try_exec_bound("UPDATE time_bind SET x = ?", &bindings)
        .await;

    // The statement is answered - a panic would have taken the connection down
    // before any error could be returned.
    let error = outcome
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(
        error.contains("é") || error.contains("time") || error.contains("cast"),
        "a bad TIME text must be rejected by name, got {error:?}"
    );

    // The rejection did not stop the session: a good value still writes.
    exec(&mut h, "UPDATE time_bind SET x = '01:02:03.5'").await;
    assert_eq!(
        exec(&mut h, "SELECT x FROM time_bind").await,
        vec![vec!["01:02:03.500".to_string()]]
    );
}

/// The same parser owns TIMEs from a literal, a bind value and a stored value,
/// so a text bind reaches checked `i64` arithmetic: a component outside the
/// documented range would overflow the multiply and end the request, and
/// `99:99:99` was accepted where the literal path rejects it.
#[tokio::test]
async fn a_time_bind_value_outside_the_documented_range_is_rejected() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE OR REPLACE TABLE time_range (x TIME)").await;
    exec(&mut h, "INSERT INTO time_range VALUES ('12:00:00')").await;

    for out_of_range in [
        "9223372036854775807:00:00",
        "4503599627370496:00:00",
        "12:9223372036854775807:00",
        "99:99:99",
        "24:00:00",
        "-1:00:00",
        "12:00:-1",
    ] {
        let bindings = serde_json::json!({ "1": { "type": "text", "value": out_of_range } });
        let error = h
            .try_exec_bound("UPDATE time_range SET x = ?", &bindings)
            .await
            .expect_err("an out-of-range TIME is rejected, not stored");
        assert_eq!(error.code(), "100108", "{out_of_range}: {error}");
        assert_eq!(error.sql_state(), "22007", "{out_of_range}: {error}");
        assert!(
            error.to_string().ends_with("is not recognized"),
            "{out_of_range}: unexpected error {error}"
        );
    }

    // The documented edges of the range are values, not errors.
    for in_range in ["00:00:00", "23:59:59.999999999"] {
        let bindings = serde_json::json!({ "1": { "type": "text", "value": in_range } });
        h.try_exec_bound("UPDATE time_range SET x = ?", &bindings)
            .await
            .unwrap_or_else(|error| panic!("{in_range} must be a TIME: {error}"));
    }
}

/// A column list and an assignment target are names, not syntax: `identifier`,
/// `trim` and `top` are not reserved words (`sql-reference/reserved-keywords`),
/// so a write names them like any other column — quoted in the same spelling the
/// projection uses, and folded to the lower-cased field the table stores.
#[tokio::test]
async fn insert_and_update_target_syntax_shaped_columns() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE named_targets (identifier INTEGER, trim INTEGER, top INTEGER, a INTEGER)",
    )
    .await;

    exec(
        &mut h,
        "INSERT INTO named_targets (identifier, trim, top, a) VALUES (1, 2, 3, 4)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO named_targets (a, identifier) VALUES (5, 6)",
    )
    .await;
    // A quoted spelling of the same name reaches the same column.
    exec(
        &mut h,
        "INSERT INTO named_targets (\"TRIM\", a) VALUES (7, 8)",
    )
    .await;

    assert_eq!(
        exec(
            &mut h,
            "SELECT identifier, trim, top, a FROM named_targets ORDER BY a"
        )
        .await,
        vec![
            vec!["1", "2", "3", "4"],
            vec!["6", "", "", "5"],
            vec!["", "7", "", "8"],
        ]
    );

    exec(
        &mut h,
        "UPDATE named_targets SET identifier = 10, trim = 20 WHERE a = 4",
    )
    .await;
    let result = exec(
        &mut h,
        "SELECT identifier, trim FROM named_targets WHERE a = 4",
    )
    .await;
    assert_eq!(result, vec![vec!["10", "20"]]);

    // The predicate and the order clause read the same names.
    exec(&mut h, "DELETE FROM named_targets WHERE trim = 20").await;
    assert_eq!(
        exec(&mut h, "SELECT COUNT(*) FROM named_targets").await,
        vec![vec!["2"]]
    );
}

/// A storage key can carry characters an unquoted identifier cannot: two
/// spellings of one `TIMESTAMP_TZ` column fold onto one key and the second is
/// stored under a collision key (`ts~…`), and a quoted name may contain a dot.
/// Every generated identifier (the hidden offset, the insert column list, the
/// update's offset assignment) still has to parse.
#[tokio::test]
async fn timestamp_tz_collision_columns_keep_their_generated_keys_parseable() {
    let mut h = Harness::new().await;
    exec(
        &mut h,
        "CREATE TABLE tzcol (\"Ts\" TIMESTAMP_TZ, ts TIMESTAMP_TZ)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO tzcol (\"Ts\", ts) VALUES \
         ('2024-01-01 10:00:00 +0100', '2024-01-02 10:00:00 +0100')",
    )
    .await;
    assert_eq!(
        column_names(&h.exec("SELECT * FROM tzcol").await),
        vec!["Ts".to_string(), "TS".to_string()]
    );

    exec(
        &mut h,
        "CREATE TABLE tzcol_copy (\"Ts\" TIMESTAMP_TZ, ts TIMESTAMP_TZ)",
    )
    .await;
    exec(
        &mut h,
        "INSERT INTO tzcol_copy (\"Ts\", ts) SELECT \"Ts\", ts FROM tzcol",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT * FROM tzcol_copy").await,
        exec(&mut h, "SELECT * FROM tzcol").await
    );

    exec(&mut h, "UPDATE tzcol SET ts = '2024-01-03 10:00:00 +0100'").await;
    exec(&mut h, "UPDATE tzcol SET ts = \"Ts\"").await;
    assert_eq!(
        exec(&mut h, "SELECT \"Ts\" = ts FROM tzcol").await,
        vec![vec!["true".to_string()]]
    );

    exec(
        &mut h,
        "ALTER TABLE tzcol ADD COLUMN extra INTEGER DEFAULT 5",
    )
    .await;
    assert_eq!(
        column_names(&h.exec("SELECT * FROM tzcol").await),
        vec!["Ts".to_string(), "TS".to_string(), "EXTRA".to_string()]
    );
    assert_eq!(
        exec(&mut h, "SELECT \"Ts\" = ts, extra FROM tzcol").await,
        vec![vec!["true".to_string(), "5".to_string()]]
    );

    exec(&mut h, "CREATE TABLE tzdot (\"a.b\" TIMESTAMP_TZ)").await;
    exec(
        &mut h,
        "INSERT INTO tzdot (\"a.b\") VALUES ('2024-01-04 10:00:00 +0100')",
    )
    .await;
    assert_eq!(
        column_names(&h.exec("SELECT * FROM tzdot").await),
        vec!["a.b".to_string()]
    );
    exec(&mut h, "CREATE TABLE tz_alias_src (\"a.b\" TIMESTAMP_TZ)").await;
    exec(
        &mut h,
        "INSERT INTO tz_alias_src VALUES ('2024-01-05 10:00:00 +0100')",
    )
    .await;
    exec(
        &mut h,
        "UPDATE tzdot SET \"a.b\" = S.\"a.b\" FROM tz_alias_src S",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT \"a.b\" FROM tzdot").await,
        exec(&mut h, "SELECT \"a.b\" FROM tz_alias_src").await
    );
}

/// A quoted column name can contain a dot, and the engine's generated row
/// identity and update expressions must name the unqualified column directly
/// rather than letting `col()` parse the key as a qualified name.
#[tokio::test]
async fn update_and_delete_reach_a_quoted_column_whose_name_has_a_dot() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TABLE dot_tgt (\"a.b\" INTEGER)").await;
    exec(&mut h, "CREATE TABLE dot_src (x INTEGER, y INTEGER)").await;
    exec(&mut h, "INSERT INTO dot_tgt VALUES (1)").await;
    exec(&mut h, "INSERT INTO dot_src VALUES (1, 10), (2, 20)").await;

    exec(
        &mut h,
        "UPDATE dot_tgt SET \"a.b\" = s.y FROM dot_src s WHERE \"a.b\" = s.x",
    )
    .await;
    assert_eq!(
        exec(&mut h, "SELECT \"a.b\" FROM dot_tgt").await,
        vec![vec!["10".to_string()]]
    );

    exec(
        &mut h,
        "DELETE FROM dot_tgt WHERE \"a.b\" IN (SELECT y FROM dot_src)",
    )
    .await;
    assert!(exec(&mut h, "SELECT \"a.b\" FROM dot_tgt").await.is_empty());

    exec(&mut h, "INSERT INTO dot_tgt VALUES (7)").await;
    exec(&mut h, "UPDATE dot_tgt SET \"a.b\" = 9").await;
    assert_eq!(
        exec(&mut h, "SELECT \"a.b\" FROM dot_tgt").await,
        vec![vec!["9".to_string()]]
    );
}

/// The INSERT length guard resolves the target table through
/// `self.lookup_table_provider(session, …)`, which checks the session temp
/// store before the shared catalog. Without that, a temporary table's
/// `VARCHAR(n)` limit was silently skipped.
#[tokio::test]
async fn insert_into_temp_table_enforces_declared_text_length() {
    let mut h = Harness::new().await;
    exec(&mut h, "CREATE TEMPORARY TABLE temp_len (s VARCHAR(3))").await;
    let error = failure(&mut h, "INSERT INTO temp_len VALUES ('toolong')").await;
    assert_eq!(error.code(), "100078", "{error}");
    assert!(
        error
            .to_string()
            .contains("too long and would be truncated"),
        "{error}"
    );
    exec(&mut h, "INSERT INTO temp_len VALUES ('abc')").await;
    assert_eq!(
        exec(&mut h, "SELECT s FROM temp_len").await,
        vec![vec!["abc".to_string()]]
    );
}
