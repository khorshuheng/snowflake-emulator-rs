//! Table DDL fidelity: constraints, `ALTER TABLE`, clones, and
//! `CREATE OR ALTER TABLE`.
//!
//! Snowflake documents which of these are metadata-only and which are enforced
//! (`sql-reference/constraints`), so the cases here are the observable behaviour
//! rather than the parser's.

mod common;

use common::{Harness, rows};

fn cells(result: &snowflake_emulator::model::result::QueryResult) -> Vec<Vec<String>> {
    rows(result)
}

async fn error_of(harness: &mut Harness, sql: &str) -> String {
    match harness.try_exec(sql).await {
        Ok(_) => panic!("expected `{sql}` to fail"),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn check_constraint_rejects_false_and_allows_null() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE checked (a INT CHECK (a > 0), b INT)")
        .await;
    harness.exec("INSERT INTO checked VALUES (NULL, 1)").await;

    let message = error_of(&mut harness, "INSERT INTO checked VALUES (-1, 1)").await;
    assert!(
        message.contains("CHECK constraint") && message.contains("is violated"),
        "unexpected error: {message}"
    );
    assert_eq!(cells(&harness.exec("SELECT a FROM checked").await), [[""]]);

    // UPDATE is enforced too, and a violation leaves the table untouched.
    harness.exec("INSERT INTO checked VALUES (2, 1)").await;
    let message = error_of(&mut harness, "UPDATE checked SET a = -1 WHERE a = 2").await;
    assert!(
        message.contains("CHECK constraint"),
        "unexpected error: {message}"
    );
    assert_eq!(
        cells(
            &harness
                .exec("SELECT COUNT(*) FROM checked WHERE a IS NULL")
                .await
        ),
        [["1"]]
    );
    assert_eq!(
        cells(
            &harness
                .exec("SELECT a FROM checked WHERE a IS NOT NULL")
                .await
        ),
        [["2"]]
    );

    // A NOT NULL violation on UPDATE is also rejected before the commit.
    harness.exec("CREATE TABLE strict (x INT NOT NULL)").await;
    harness.exec("INSERT INTO strict VALUES (1)").await;
    let message = error_of(&mut harness, "UPDATE strict SET x = NULL").await;
    assert!(
        message.contains("non-nullable column"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn out_of_line_check_is_reported_on_the_referenced_column() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE chk (a INT, b INT, CONSTRAINT chk_b CHECK (b > 0))")
        .await;
    let described = cells(&harness.exec("DESCRIBE TABLE chk").await);
    assert_eq!(
        described[0][7], "",
        "the check does not cover A: {described:?}"
    );
    assert_eq!(described[1][7], "b > 0");
}

#[tokio::test]
async fn adding_a_check_validates_existing_rows() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE rows (b INT)").await;
    harness.exec("INSERT INTO rows VALUES (1)").await;
    let message = error_of(
        &mut harness,
        "ALTER TABLE rows ADD CONSTRAINT ck CHECK (b > 5)",
    )
    .await;
    assert!(
        message.contains("CHECK constraint"),
        "unexpected error: {message}"
    );
    let described = cells(&harness.exec("DESCRIBE TABLE rows").await);
    assert_eq!(described[0][7], "");
    assert_eq!(
        cells(&harness.exec("SELECT COUNT(*) FROM rows").await),
        [["1"]]
    );

    harness
        .exec("ALTER TABLE rows ADD CONSTRAINT ck CHECK (b > 0)")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE TABLE rows").await)[0][7],
        "b > 0"
    );
}

#[tokio::test]
async fn alter_column_operations_rewrite_the_data() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE t (a INT NOT NULL, b VARCHAR DEFAULT 'x', c INT CHECK (c > 0))")
        .await;
    harness.exec("INSERT INTO t (a, c) VALUES (1, 5)").await;

    harness.exec("ALTER TABLE t RENAME COLUMN b TO b2").await;
    harness
        .exec("ALTER TABLE t ALTER COLUMN a SET DATA TYPE NUMBER(10,0)")
        .await;
    harness
        .exec("ALTER TABLE t ALTER COLUMN b2 DROP NOT NULL")
        .await;
    harness
        .exec("ALTER TABLE t ALTER COLUMN a COMMENT 'key'")
        .await;
    harness
        .exec("ALTER TABLE t ADD COLUMN d INT DEFAULT 9")
        .await;
    harness.exec("INSERT INTO t (a, c) VALUES (2, 6)").await;

    let described = cells(&harness.exec("DESCRIBE TABLE t").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        ["A", "B2", "C", "D"]
    );
    assert_eq!(described[0][1], "NUMBER(10,0)");
    assert_eq!(described[0][9], "key");
    assert_eq!(described[1][4], "'x'");

    // The added column's default applies to rows inserted afterwards, while the
    // row inserted before it keeps NULL (`alter-table-column` docs).
    assert_eq!(
        cells(&harness.exec("SELECT a, b2, c, d FROM t ORDER BY a").await),
        [["1", "x", "5", ""], ["2", "x", "6", "9"]]
    );

    harness.exec("ALTER TABLE t DROP COLUMN c").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, b2 FROM t ORDER BY a").await),
        [["1", "x"], ["2", "x"]]
    );
}

#[tokio::test]
async fn add_column_if_not_exists_is_a_no_op_but_a_duplicate_errors() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE dup (a INT)").await;
    harness.exec("ALTER TABLE dup ADD COLUMN b INT").await;
    harness
        .exec("ALTER TABLE dup ADD COLUMN IF NOT EXISTS b INT")
        .await;
    harness
        .exec("ALTER TABLE dup ADD COLUMN IF NOT EXISTS c VARCHAR")
        .await;
    let message = error_of(&mut harness, "ALTER TABLE dup ADD COLUMN b INT").await;
    assert!(
        message.contains("already exists"),
        "unexpected error: {message}"
    );
    let described = cells(&harness.exec("DESCRIBE TABLE dup").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        ["A", "B", "C"]
    );
}

#[tokio::test]
async fn alter_table_properties_constraints_and_clustering() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE props (a INT)").await;
    harness
        .exec("ALTER TABLE props SET COMMENT = 'table comment'")
        .await;
    harness
        .exec("ALTER TABLE props SET DATA_RETENTION_TIME_IN_DAYS = 2 CHANGE_TRACKING = TRUE")
        .await;
    assert_eq!(
        cells(&harness.exec(
            "SELECT COMMENT, RETENTION_TIME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'PROPS'"
        ).await),
        [["table comment", "2"]]
    );

    harness.exec("ALTER TABLE props UNSET COMMENT").await;
    assert_eq!(
        cells(
            &harness
                .exec("SELECT COMMENT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'PROPS'")
                .await
        ),
        [[""]]
    );

    harness.exec("ALTER TABLE props CLUSTER BY (a)").await;
    assert_eq!(
        cells(&harness.exec(
            "SELECT CLUSTERING_KEY FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'PROPS'"
        ).await),
        [["LINEAR(a)"]]
    );
    harness.exec("ALTER TABLE props DROP CLUSTERING KEY").await;
    assert_eq!(
        cells(&harness.exec(
            "SELECT CLUSTERING_KEY FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'PROPS'"
        ).await),
        [[""]]
    );

    harness
        .exec("ALTER TABLE props ADD CONSTRAINT pk_props PRIMARY KEY (a)")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE TABLE props").await)[0][5],
        "Y"
    );
    harness
        .exec("ALTER TABLE props RENAME CONSTRAINT pk_props TO pk_props2")
        .await;
    harness
        .exec("ALTER TABLE props DROP CONSTRAINT pk_props2")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE TABLE props").await)[0][5],
        "N"
    );
    let message = error_of(&mut harness, "ALTER TABLE props DROP CONSTRAINT pk_props2").await;
    assert!(
        message.contains("does not exist"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn alter_table_rename_and_swap_move_the_objects() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE first (a INT)").await;
    harness.exec("INSERT INTO first VALUES (1)").await;
    harness.exec("CREATE TABLE second (z INT)").await;
    harness.exec("INSERT INTO second VALUES (99)").await;

    harness.exec("ALTER TABLE first SWAP WITH second").await;
    assert_eq!(cells(&harness.exec("SELECT * FROM first").await), [["99"]]);
    assert_eq!(cells(&harness.exec("SELECT * FROM second").await), [["1"]]);

    harness.exec("ALTER TABLE second RENAME TO renamed").await;
    assert_eq!(cells(&harness.exec("SELECT * FROM renamed").await), [["1"]]);
    let message = error_of(&mut harness, "SELECT * FROM second").await;
    assert!(
        message.contains("not found") || message.contains("does not exist"),
        "unexpected error: {message}"
    );

    // `ALTER TABLE IF EXISTS` on a missing table is a no-op.
    harness
        .exec("ALTER TABLE IF EXISTS missing ADD COLUMN x INT")
        .await;
}

#[tokio::test]
async fn alter_table_on_a_temporary_table_keeps_it_session_scoped() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMPORARY TABLE tmp (a INT, b VARCHAR)")
        .await;
    harness.exec("INSERT INTO tmp VALUES (1, 'x')").await;
    harness.exec("ALTER TABLE tmp RENAME COLUMN b TO c").await;
    harness.exec("ALTER TABLE tmp DROP COLUMN c").await;
    harness.exec("ALTER TABLE tmp RENAME TO tmp2").await;
    assert_eq!(cells(&harness.exec("SELECT * FROM tmp2").await), [["1"]]);
}

#[tokio::test]
async fn create_or_alter_is_a_target_state() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE shaped (a INT, b VARCHAR, junk INT)")
        .await;
    harness.exec("INSERT INTO shaped VALUES (1, 'x', 7)").await;
    harness
        .exec("CREATE OR ALTER TABLE shaped (a NUMBER(10,0), extra VARCHAR)")
        .await;
    let described = cells(&harness.exec("DESCRIBE TABLE shaped").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        ["A", "EXTRA"]
    );
    assert_eq!(described[0][1], "NUMBER(10,0)");
    // Kept column keeps its data; the new one is NULL for existing rows.
    assert_eq!(
        cells(&harness.exec("SELECT a, extra FROM shaped").await),
        [["1", ""]]
    );
    assert_eq!(
        cells(&harness.exec("SELECT COUNT(*) FROM shaped").await),
        [["1"]]
    );
}

#[tokio::test]
async fn clone_at_a_statement_reads_that_version() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE source (a INT)").await;
    let handle = harness.exec("INSERT INTO source VALUES (1)").await.handle;
    // The statement handle's timestamp is millisecond-granular; a short gap
    // keeps the second commit in a later millisecond so the two versions differ.
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("INSERT INTO source VALUES (2)").await;
    harness
        .exec(&format!(
            "CREATE TABLE historical CLONE source AT (STATEMENT => '{handle}')"
        ))
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT * FROM historical ORDER BY a").await),
        [["1"]]
    );
    // A point before the first version fails rather than silently cloning now.
    let message = error_of(
        &mut harness,
        "CREATE TABLE too_old CLONE source AT (OFFSET => -86400)",
    )
    .await;
    assert!(
        message.contains("older than the table's first version"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn like_and_clone_carry_the_source_definition() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE base (a INT PRIMARY KEY) CLUSTER BY (a) \
             DATA_RETENTION_TIME_IN_DAYS = 3 COMMENT = 'base'",
        )
        .await;
    harness.exec("INSERT INTO base VALUES (1)").await;

    harness.exec("CREATE TABLE copied LIKE base").await;
    let described = cells(&harness.exec("DESCRIBE TABLE copied").await);
    assert_eq!(described[0][5], "Y", "primary key is copied: {described:?}");
    assert_eq!(
        cells(&harness.exec(
            "SELECT CLUSTERING_KEY, COMMENT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'COPIED'"
        ).await),
        [["LINEAR(a)", ""]]
    );

    harness.exec("CREATE TABLE cloned CLONE base").await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT CLUSTERING_KEY, COMMENT, RETENTION_TIME FROM INFORMATION_SCHEMA.TABLES \
             WHERE TABLE_NAME = 'CLONED'"
                )
                .await
        ),
        [["LINEAR(a)", "base", "3"]]
    );
    assert_eq!(cells(&harness.exec("SELECT * FROM cloned").await), [["1"]]);
}

#[tokio::test]
async fn schema_and_database_clone_copy_their_children() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA source_schema").await;
    harness.exec("CREATE TABLE source_schema.t (a INT)").await;
    harness.exec("INSERT INTO source_schema.t VALUES (7)").await;
    harness
        .exec("CREATE VIEW source_schema.v AS SELECT * FROM source_schema.t")
        .await;
    harness.exec("CREATE STAGE source_schema.st").await;

    harness
        .exec("CREATE SCHEMA cloned_schema CLONE source_schema")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT * FROM cloned_schema.t").await),
        [["7"]]
    );
    assert_eq!(
        cells(&harness.exec("SELECT * FROM cloned_schema.v").await),
        [["7"]]
    );
    harness.exec("USE SCHEMA cloned_schema").await;
    let stages = cells(&harness.exec("SHOW STAGES").await);
    assert!(
        stages.iter().any(|row| row[1] == "ST"),
        "stage was not cloned: {stages:?}"
    );

    harness.exec("CREATE DATABASE source_db").await;
    harness
        .exec("CREATE TABLE source_db.public.t (a INT)")
        .await;
    harness
        .exec("INSERT INTO source_db.public.t VALUES (8)")
        .await;
    harness
        .exec("CREATE DATABASE cloned_db CLONE source_db")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT * FROM cloned_db.public.t").await),
        [["8"]]
    );
}

#[tokio::test]
async fn renamed_columns_update_stored_expressions() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE expressions (a INT, b INT CHECK (a > 0))")
        .await;
    harness
        .exec("ALTER TABLE expressions RENAME COLUMN a TO aa")
        .await;
    let described = cells(&harness.exec("DESCRIBE TABLE expressions").await);
    assert_eq!(described[0][0], "AA");
    assert!(
        described[0][7].to_lowercase().contains("aa"),
        "check expression should follow the rename: {described:?}"
    );
    // The constraint is still the one enforced on writes.
    let message = error_of(&mut harness, "INSERT INTO expressions VALUES (-1, 1)").await;
    assert!(
        message.contains("CHECK constraint"),
        "unexpected error: {message}"
    );
    harness.exec("INSERT INTO expressions VALUES (3, 1)").await;
}
