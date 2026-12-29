//! Table DDL fidelity: constraints, `ALTER TABLE`, clones, and
//! `CREATE OR ALTER TABLE`.
//!
//! Snowflake documents which of these are metadata-only and which are enforced
//! (`sql-reference/constraints`), so the cases here are the observable behaviour
//! rather than the parser's.

use crate::common::{Harness, column_names, rows};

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
async fn alter_column_rename_type_and_comment_rewrite_the_data() {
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

    let described = cells(&harness.exec("DESCRIBE TABLE t").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        ["A", "B2", "C"]
    );
    assert_eq!(described[0][1], "NUMBER(10,0)");
    assert_eq!(described[0][9], "key");
    assert_eq!(described[1][4], "'x'");
    assert_eq!(
        cells(&harness.exec("SELECT a, b2, c FROM t").await),
        [["1", "x", "5"]]
    );
}

#[tokio::test]
async fn added_default_column_backfills_and_drop_column_rewrites() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE t (a INT NOT NULL, b VARCHAR DEFAULT 'x', c INT CHECK (c > 0))")
        .await;
    harness.exec("INSERT INTO t (a, c) VALUES (1, 5)").await;

    // `alter-table` usage notes: existing rows are populated with the default.
    harness
        .exec("ALTER TABLE t ADD COLUMN d INT DEFAULT 9")
        .await;
    harness.exec("INSERT INTO t (a, c) VALUES (2, 6)").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, b, c, d FROM t ORDER BY a").await),
        [["1", "x", "5", "9"], ["2", "x", "6", "9"]]
    );

    harness.exec("ALTER TABLE t DROP COLUMN c").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, b FROM t ORDER BY a").await),
        [["1", "x"], ["2", "x"]]
    );
}

#[tokio::test]
async fn adding_a_not_null_column_without_a_default_is_rejected() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE t (a INT)").await;
    harness.exec("INSERT INTO t VALUES (1)").await;
    let message = error_of(&mut harness, "ALTER TABLE t ADD COLUMN b INT NOT NULL").await;
    assert!(
        message.contains("non-nullable column"),
        "unexpected error: {message}"
    );
    // The failed ALTER must leave the table readable.
    assert_eq!(cells(&harness.exec("SELECT * FROM t").await), [["1"]]);
    harness.exec("ALTER TABLE t ADD COLUMN b INT").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, b FROM t").await),
        [["1", ""]]
    );
}

#[tokio::test]
async fn adding_an_autoincrement_column_requires_an_empty_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE t (a INT)").await;
    harness.exec("INSERT INTO t VALUES (1), (2)").await;
    let error = harness
        .try_exec("ALTER TABLE t ADD COLUMN id INT AUTOINCREMENT")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002201", "{error}");
    assert_eq!(error.sql_state(), "22023", "{error}");
    assert!(
        error
            .to_string()
            .contains("Cannot add column 'ID' with non-constant default to non-empty table 'T'."),
        "{error}"
    );
    assert_eq!(
        cells(&harness.exec("SELECT a FROM t ORDER BY a").await),
        [["1"], ["2"]]
    );

    // An empty table can take the column, and the sequence starts at `START`.
    harness.exec("CREATE TABLE e (a INT)").await;
    harness
        .exec("ALTER TABLE e ADD COLUMN id INT AUTOINCREMENT ORDER")
        .await;
    harness.exec("INSERT INTO e (a) VALUES (1), (2)").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, id FROM e ORDER BY a").await),
        [["1", "1"], ["2", "2"]]
    );

    // A non-constant `DEFAULT` follows the same rule.
    harness
        .exec("CREATE SEQUENCE sd ORDER START 10 INCREMENT 2")
        .await;
    let error = harness
        .try_exec("ALTER TABLE t ADD COLUMN id2 INT DEFAULT sd.NEXTVAL")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002201", "{error}");
    assert_eq!(error.sql_state(), "22023", "{error}");
    harness.exec("CREATE TABLE es (a INT)").await;
    harness
        .exec("ALTER TABLE es ADD COLUMN id INT DEFAULT sd.NEXTVAL")
        .await;
    harness.exec("INSERT INTO es (a) VALUES (1)").await;
    assert_eq!(
        cells(&harness.exec("SELECT a, id FROM es").await),
        [["1", "10"]]
    );
}

#[tokio::test]
async fn inline_constraints_on_an_added_column_are_kept() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE t (a INT)").await;
    harness
        .exec("ALTER TABLE t ADD COLUMN b INT CHECK (b > 0)")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE TABLE t").await)[1][7],
        "b > 0"
    );
    let message = error_of(&mut harness, "INSERT INTO t VALUES (1, -1)").await;
    assert!(
        message.contains("CHECK constraint"),
        "unexpected error: {message}"
    );
    harness.exec("INSERT INTO t VALUES (1, 1)").await;

    harness.exec("ALTER TABLE t ADD COLUMN c INT UNIQUE").await;
    assert_eq!(cells(&harness.exec("DESCRIBE TABLE t").await)[2][6], "Y");
}

#[tokio::test]
async fn check_expressions_use_snowflake_names_and_semantics() {
    let mut harness = Harness::new().await;
    // A quoted mixed-case column resolves exactly like it does in a SELECT.
    harness
        .exec("CREATE TABLE qc (\"Weird Col\" INT CHECK (\"Weird Col\" > 0))")
        .await;
    harness.exec("INSERT INTO qc VALUES (1)").await;
    let message = error_of(&mut harness, "INSERT INTO qc VALUES (-1)").await;
    assert!(message.contains("CHECK constraint"));

    // RLIKE and LEFT keep the engine's Snowflake implementations.
    harness
        .exec("CREATE TABLE rx (c VARCHAR CHECK (RLIKE(c, 'x.*')))")
        .await;
    harness.exec("INSERT INTO rx VALUES ('xy')").await;
    let message = error_of(&mut harness, "INSERT INTO rx VALUES ('ab')").await;
    assert!(message.contains("CHECK constraint"));

    harness
        .exec("CREATE TABLE lc (c VARCHAR CHECK (LEFT(c, -1) = ''))")
        .await;
    harness.exec("INSERT INTO lc VALUES ('abc')").await;
    harness
        .exec("CREATE TABLE sc (c VARCHAR CHECK (SUBSTR(c, 1, -1) = ''))")
        .await;
    harness.exec("INSERT INTO sc VALUES ('abc')").await;
}

#[tokio::test]
async fn invalid_checks_are_rejected_when_the_table_is_created() {
    let mut harness = Harness::new().await;
    let message = error_of(&mut harness, "CREATE TABLE bad (a INT CHECK (a + 1))").await;
    assert!(
        message.contains("must be a boolean expression"),
        "unexpected error: {message}"
    );
    let message = error_of(
        &mut harness,
        "CREATE TABLE missing (a INT CHECK (nope > 0))",
    )
    .await;
    assert!(
        message.contains("No field named nope"),
        "unexpected error: {message}"
    );
    let message = error_of(&mut harness, "DESCRIBE TABLE bad").await;
    assert!(
        message.contains("not found") || message.contains("does not exist"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn unicode_alter_text_round_trips() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE utf (a INT)").await;
    harness
        .exec("ALTER TABLE utf SET COMMENT = 'héllo wörld'")
        .await;
    assert_eq!(
        cells(
            &harness
                .exec("SELECT COMMENT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'UTF'")
                .await
        ),
        [["héllo wörld"]]
    );

    harness
        .exec("CREATE TABLE \"utf tbl\" (\"café\" INT)")
        .await;
    harness
        .exec("ALTER TABLE \"utf tbl\" ALTER COLUMN \"café\" COMMENT 'déjà'")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE TABLE \"utf tbl\"").await)[0][9],
        "déjà"
    );
    harness
        .exec("ALTER TABLE \"utf tbl\" ADD COLUMN IF NOT EXISTS \"naïve\" INT")
        .await;
    harness
        .exec("ALTER TABLE \"utf tbl\" ADD COLUMN IF NOT EXISTS \"naïve\" INT")
        .await;
}

#[tokio::test]
async fn clone_rejects_a_missing_source_but_allows_a_self_replace() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE selfc (a INT)").await;
    harness.exec("INSERT INTO selfc VALUES (1)").await;
    // A staged self-clone is safe, so replacing a table with its own clone works.
    harness
        .exec("CREATE OR REPLACE TABLE selfc CLONE selfc")
        .await;
    assert_eq!(cells(&harness.exec("SELECT * FROM selfc").await), [["1"]]);

    let message = error_of(&mut harness, "CREATE SCHEMA ghost CLONE missing_schema").await;
    assert!(
        message.contains("does not exist"),
        "unexpected error: {message}"
    );
    let message = error_of(&mut harness, "CREATE DATABASE ghost CLONE missing_db").await;
    assert!(
        message.contains("does not exist"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn clustering_key_columns_cannot_be_renamed_and_drop_clears_the_key() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE clu (a INT, b INT) CLUSTER BY (a)")
        .await;
    let message = error_of(&mut harness, "ALTER TABLE clu RENAME COLUMN a TO aa").await;
    assert!(
        message.contains("clustering key"),
        "unexpected error: {message}"
    );
    harness.exec("ALTER TABLE clu DROP COLUMN a").await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT CLUSTERING_KEY FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'CLU'"
                )
                .await
        ),
        [[""]]
    );
}

#[tokio::test]
async fn duplicate_object_errors_report_snowflake_codes() {
    // Measured on a live account: a name already held by the same kind of object
    // is `002002 (42710) Object 'X' already exists.`, and one held by the other
    // kind in the table/view namespace is `001998 (42710)` followed by the kind
    // it found — no closing period, and no extra clause for `OR REPLACE`.
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE taken (a INT)").await;
    let error = harness
        .try_exec("CREATE TABLE taken (a INT)")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002002", "{error}");
    assert_eq!(error.sql_state(), "42710", "{error}");
    assert_eq!(error.to_string(), "Object 'TAKEN' already exists.");

    harness.exec("CREATE VIEW held AS SELECT 1 AS x").await;
    let error = harness
        .try_exec("CREATE VIEW held AS SELECT 1 AS x")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002002", "{error}");
    assert_eq!(error.to_string(), "Object 'HELD' already exists.");

    // A rename onto either kind is the same duplicate-object error: the live
    // account does not report `as VIEW` for a view.
    harness.exec("CREATE TABLE movable (a INT)").await;
    let error = harness
        .try_exec("ALTER TABLE movable RENAME TO held")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002002", "{error}");
    assert_eq!(error.sql_state(), "42710", "{error}");
    assert_eq!(error.to_string(), "Object 'HELD' already exists.");

    // A name of the other kind names the kind that holds it, whatever `OR
    // REPLACE` or `IF NOT EXISTS` says.
    for sql in [
        "CREATE VIEW taken AS SELECT 1 AS x",
        "CREATE VIEW IF NOT EXISTS taken AS SELECT 1 AS x",
    ] {
        let error = harness.try_exec(sql).await.unwrap_err();
        assert_eq!(error.code(), "001998", "{sql}: {error}");
        assert_eq!(error.sql_state(), "42710", "{sql}: {error}");
        assert_eq!(error.to_string(), "Object 'TAKEN' already exists as TABLE");
    }
    for sql in [
        "CREATE TABLE held (a INT)",
        "CREATE OR REPLACE TABLE held (a INT)",
    ] {
        let error = harness.try_exec(sql).await.unwrap_err();
        assert_eq!(error.code(), "001998", "{sql}: {error}");
        assert_eq!(error.to_string(), "Object 'HELD' already exists as VIEW");
    }
}

/// A temporary table holds its name in the table/view namespace too:
/// `CREATE VIEW` must see it through the session-aware lookup, not just the
/// shared catalog.
#[tokio::test]
async fn create_view_rejects_a_name_held_by_a_temp_table() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMPORARY TABLE temp_taken (a INT)")
        .await;
    let error = harness
        .try_exec("CREATE VIEW temp_taken AS SELECT 1 AS x")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "001998", "{error}");
    assert_eq!(
        error.to_string(),
        "Object 'TEMP_TAKEN' already exists as TABLE"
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
async fn alter_table_properties_are_reported() {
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
}

#[tokio::test]
async fn alter_table_clustering_key_can_be_set_and_dropped() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE clu (a INT)").await;
    harness.exec("ALTER TABLE clu CLUSTER BY (a)").await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT CLUSTERING_KEY FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'CLU'"
                )
                .await
        ),
        [["LINEAR(a)"]]
    );
    harness.exec("ALTER TABLE clu DROP CLUSTERING KEY").await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT CLUSTERING_KEY FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'CLU'"
                )
                .await
        ),
        [[""]]
    );
}

#[tokio::test]
async fn alter_table_constraints_can_be_added_renamed_and_dropped() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE props (a INT)").await;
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

/// `SHOW PRIMARY KEYS` reports the shape live 10.44 answers — nine columns
/// with `constraint_name`, `rely` and `comment` last — one row per key column,
/// with the declaration order as `key_sequence` and the declared or generated
/// constraint name. (The published `show-primary-keys` page lists an older
/// eight-column shape without `rely`.)
#[tokio::test]
async fn show_primary_keys_reports_key_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE pk_simple (id INT PRIMARY KEY, v VARCHAR)")
        .await;
    let result = harness.exec("SHOW PRIMARY KEYS").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "database_name",
            "schema_name",
            "table_name",
            "column_name",
            "key_sequence",
            "constraint_name",
            "rely",
            "comment",
        ]
    );
    let shown = rows(&result);
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert!(!shown[0][0].is_empty(), "created_on: {shown:?}");
    assert_eq!(shown[0][1], "EMULATOR_DB");
    assert_eq!(shown[0][2], "PUBLIC");
    assert_eq!(shown[0][3], "PK_SIMPLE");
    assert_eq!(shown[0][4], "ID");
    assert_eq!(shown[0][5], "1");
    assert_eq!(shown[0][6], "SYS_CONSTRAINT_PK_SIMPLE_PRIMARY_KEY_1");
    assert_eq!(shown[0][7], "false");
    assert_eq!(shown[0][8], "");

    // A composite key emits one row per column in declaration order, and a
    // quoted table/column keeps its stored spelling.
    harness
        .exec(
            "CREATE TABLE \"MiXeD\" (\"ColA\" INT, b INT, \
             CONSTRAINT pk_mixed PRIMARY KEY (b, \"ColA\"))",
        )
        .await;
    let shown = rows(&harness.exec("SHOW PRIMARY KEYS IN \"MiXeD\"").await);
    assert_eq!(shown.len(), 2, "{shown:?}");
    assert_eq!(shown[0][3], "MiXeD");
    assert_eq!(shown[0][4], "B");
    assert_eq!(shown[0][5], "1");
    assert_eq!(shown[0][6], "PK_MIXED");
    assert_eq!(shown[1][4], "ColA");
    assert_eq!(shown[1][5], "2");
    assert_eq!(shown[1][6], "PK_MIXED");

    // `TERSE` is accepted and has no effect on the output.
    let terse = harness
        .exec("SHOW TERSE PRIMARY KEYS IN TABLE pk_simple")
        .await;
    assert_eq!(column_names(&terse), column_names(&result));
    assert_eq!(rows(&terse).len(), 1);
}

/// `SHOW PRIMARY KEYS` resolves every documented `IN` form, defaults to the
/// current database, and rejects a missing namespace or an undocumented clause.
#[tokio::test]
async fn show_primary_keys_scope_follows_the_documented_in_clauses() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE pk_pub (id INT PRIMARY KEY)")
        .await;
    harness
        .exec("CREATE TABLE no_pk (a INT UNIQUE CHECK (a > 0))")
        .await;
    harness.exec("CREATE SCHEMA other").await;
    harness
        .exec("CREATE TABLE other.pk_other (a INT, b INT, PRIMARY KEY (a, b))")
        .await;
    harness.exec("CREATE DATABASE other_db").await;
    harness
        .exec("CREATE TABLE other_db.public.pk_db (id INT PRIMARY KEY)")
        .await;

    let tables = |result: &snowflake_emulator::model::result::QueryResult| -> Vec<String> {
        rows(result)
            .into_iter()
            .map(|row| format!("{}.{}:{}", row[2], row[3], row[4]))
            .collect()
    };

    // No `IN`: every schema of the current database, including `other`.
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS").await),
        vec!["OTHER.PK_OTHER:A", "OTHER.PK_OTHER:B", "PUBLIC.PK_PUB:ID"]
    );
    // A leading comment does not hide the statement.
    assert_eq!(
        tables(
            &harness
                .exec("/* app */ SHOW PRIMARY KEYS IN TABLE pk_pub")
                .await
        ),
        vec!["PUBLIC.PK_PUB:ID"]
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN SCHEMA").await),
        vec!["PUBLIC.PK_PUB:ID"]
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN SCHEMA other").await),
        vec!["OTHER.PK_OTHER:A", "OTHER.PK_OTHER:B"]
    );
    assert_eq!(
        tables(
            &harness
                .exec("SHOW PRIMARY KEYS IN SCHEMA emulator_db.other")
                .await
        ),
        vec!["OTHER.PK_OTHER:A", "OTHER.PK_OTHER:B"]
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN DATABASE").await).len(),
        3
    );
    assert_eq!(
        tables(
            &harness
                .exec("SHOW PRIMARY KEYS IN DATABASE emulator_db")
                .await
        )
        .len(),
        3
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN DATABASE other_db").await),
        vec!["PUBLIC.PK_DB:ID"]
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN ACCOUNT").await).len(),
        4
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN TABLE").await),
        vec!["PUBLIC.PK_PUB:ID"]
    );
    assert_eq!(
        tables(
            &harness
                .exec("SHOW PRIMARY KEYS IN TABLE other.pk_other")
                .await
        ),
        vec!["OTHER.PK_OTHER:A", "OTHER.PK_OTHER:B"]
    );
    assert_eq!(
        tables(&harness.exec("SHOW PRIMARY KEYS IN pk_pub").await),
        vec!["PUBLIC.PK_PUB:ID"]
    );
    assert_eq!(
        tables(
            &harness
                .exec("SHOW PRIMARY KEYS IN other_db.public.pk_db")
                .await
        ),
        vec!["PUBLIC.PK_DB:ID"]
    );

    let message = error_of(&mut harness, "SHOW PRIMARY KEYS IN SCHEMA nosuch").await;
    assert!(message.contains("does not exist"), "{message}");
    let message = error_of(&mut harness, "SHOW PRIMARY KEYS IN DATABASE nosuch").await;
    assert!(message.contains("does not exist"), "{message}");
    let message = error_of(&mut harness, "SHOW PRIMARY KEYS IN TABLE nosuch").await;
    assert!(message.contains("does not exist"), "{message}");
    let message = error_of(&mut harness, "SHOW PRIMARY KEYS IN TABLE pk_pub LIKE 'I%'").await;
    assert!(message.contains("not documented"), "{message}");
    let message = error_of(&mut harness, "SHOW PRIMARY KEYS IN VIEW pk_pub").await;
    assert!(message.contains("not documented"), "{message}");
}

/// `ALTER TABLE` constraint changes are visible to `SHOW PRIMARY KEYS`, and
/// only primary-key constraints contribute rows.
#[tokio::test]
async fn show_primary_keys_tracks_alter_table_constraints() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE pk_alter (a INT, b INT)").await;
    let empty = harness.exec("SHOW PRIMARY KEYS IN TABLE pk_alter").await;
    assert_eq!(column_names(&empty).len(), 9);
    assert!(rows(&empty).is_empty());

    harness
        .exec("ALTER TABLE pk_alter ADD CONSTRAINT pk_a PRIMARY KEY (a)")
        .await;
    let shown = rows(&harness.exec("SHOW PRIMARY KEYS IN TABLE pk_alter").await);
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(shown[0][4], "A");
    assert_eq!(shown[0][6], "PK_A");

    harness
        .exec("ALTER TABLE pk_alter RENAME CONSTRAINT pk_a TO pk_b")
        .await;
    let shown = rows(&harness.exec("SHOW PRIMARY KEYS IN TABLE pk_alter").await);
    assert_eq!(shown[0][6], "PK_B");

    harness
        .exec("ALTER TABLE pk_alter DROP CONSTRAINT pk_b")
        .await;
    assert!(rows(&harness.exec("SHOW PRIMARY KEYS IN TABLE pk_alter").await).is_empty());
}

/// `SHOW UNIQUE KEYS` reports the same nine-column shape as `SHOW PRIMARY
/// KEYS`, one row per key column in declaration order, across the same scopes
/// and `ALTER TABLE` changes.
#[tokio::test]
async fn show_unique_keys_reports_key_columns() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE uk_empty (a INT)").await;
    let empty = harness.exec("SHOW UNIQUE KEYS IN TABLE uk_empty").await;
    assert_eq!(
        column_names(&empty),
        vec![
            "created_on",
            "database_name",
            "schema_name",
            "table_name",
            "column_name",
            "key_sequence",
            "constraint_name",
            "rely",
            "comment",
        ]
    );
    assert!(rows(&empty).is_empty());

    harness
        .exec(
            "CREATE TABLE uk_simple (email VARCHAR UNIQUE, a INT, b INT, \
             CONSTRAINT uk_ab UNIQUE (b, a))",
        )
        .await;
    let shown = rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE uk_simple").await);
    assert_eq!(shown.len(), 3, "{shown:?}");
    assert_eq!(shown[0][4], "EMAIL");
    assert_eq!(shown[0][5], "1");
    assert_eq!(shown[0][6], "SYS_CONSTRAINT_UK_SIMPLE_UNIQUE_1");
    assert_eq!(shown[0][7], "false");
    assert_eq!(shown[1][4], "B");
    assert_eq!(shown[1][5], "1");
    assert_eq!(shown[1][6], "UK_AB");
    assert_eq!(shown[2][4], "A");
    assert_eq!(shown[2][5], "2");
    assert_eq!(shown[2][6], "UK_AB");

    // `TERSE` is accepted with no effect, and `IN SCHEMA` lists the schema.
    let terse = harness
        .exec("SHOW TERSE UNIQUE KEYS IN TABLE uk_simple")
        .await;
    assert_eq!(column_names(&terse), column_names(&empty));
    assert_eq!(rows(&terse), shown);
    assert_eq!(
        rows(&harness.exec("SHOW UNIQUE KEYS IN SCHEMA").await).len(),
        3
    );

    // A constraint added, renamed and dropped by `ALTER TABLE` is visible.
    harness
        .exec("ALTER TABLE uk_simple ADD CONSTRAINT uk_a UNIQUE (a)")
        .await;
    assert!(
        rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE uk_simple").await)
            .iter()
            .any(|row| row[6] == "UK_A" && row[4] == "A")
    );
    harness
        .exec("ALTER TABLE uk_simple RENAME CONSTRAINT uk_a TO uk_r")
        .await;
    assert!(
        rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE uk_simple").await)
            .iter()
            .any(|row| row[6] == "UK_R" && row[4] == "A")
    );
    harness
        .exec("ALTER TABLE uk_simple DROP CONSTRAINT uk_r")
        .await;
    assert!(
        !rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE uk_simple").await)
            .iter()
            .any(|row| row[6] == "UK_R")
    );
}

/// `SHOW IMPORTED KEYS` reports the seventeen-column reference shape live
/// answers: composite columns in key order, the referenced key's name and
/// columns from the parent sidecar, and the default rules. `SHOW FOREIGN
/// KEYS` is not a statement live answers — it fails as a syntax error.
#[tokio::test]
async fn show_imported_keys_reports_the_reference() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE fk_parent (id1 INT, id2 INT, CONSTRAINT fk_parent_pk PRIMARY KEY (id1, id2))")
        .await;
    harness
        .exec(
            "CREATE TABLE fk_child (px INT, py INT, v VARCHAR, \
             CONSTRAINT fk_child_ref FOREIGN KEY (px, py) REFERENCES fk_parent (id1, id2))",
        )
        .await;
    harness
        .exec(
            "CREATE TABLE fk_default (a INT, b INT, \
             FOREIGN KEY (a, b) REFERENCES fk_parent)",
        )
        .await;

    let result = harness.exec("SHOW IMPORTED KEYS IN TABLE fk_child").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "pk_database_name",
            "pk_schema_name",
            "pk_table_name",
            "pk_column_name",
            "fk_database_name",
            "fk_schema_name",
            "fk_table_name",
            "fk_column_name",
            "key_sequence",
            "update_rule",
            "delete_rule",
            "fk_name",
            "pk_name",
            "deferrability",
            "rely",
            "comment",
        ]
    );
    let shown = rows(&result);
    assert_eq!(shown.len(), 2, "{shown:?}");
    assert!(!shown[0][0].is_empty(), "created_on: {shown:?}");
    assert_eq!(shown[0][1], "EMULATOR_DB");
    assert_eq!(shown[0][2], "PUBLIC");
    assert_eq!(shown[0][3], "FK_PARENT");
    assert_eq!(shown[0][4], "ID1");
    assert_eq!(shown[0][5], "EMULATOR_DB");
    assert_eq!(shown[0][6], "PUBLIC");
    assert_eq!(shown[0][7], "FK_CHILD");
    assert_eq!(shown[0][8], "PX");
    assert_eq!(shown[0][9], "1");
    assert_eq!(shown[0][10], "NO ACTION");
    assert_eq!(shown[0][11], "NO ACTION");
    assert_eq!(shown[0][12], "FK_CHILD_REF");
    assert_eq!(shown[0][13], "FK_PARENT_PK");
    assert_eq!(shown[0][14], "NOT DEFERRABLE");
    assert_eq!(shown[0][15], "false");
    assert_eq!(shown[0][16], "");
    assert_eq!(shown[1][4], "ID2");
    assert_eq!(shown[1][8], "PY");
    assert_eq!(shown[1][9], "2");

    // `SHOW FOREIGN KEYS` is not a statement live answers: it fails rather
    // than aliasing `SHOW IMPORTED KEYS`.
    error_of(&mut harness, "SHOW FOREIGN KEYS IN TABLE fk_child").await;

    // Without a referred column list, the parent's primary key supplies the
    // columns and name; the documented defaults fill the rule columns.
    let defaulted = rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE fk_default").await);
    assert_eq!(defaulted.len(), 2, "{defaulted:?}");
    assert_eq!(defaulted[0][4], "ID1");
    assert_eq!(defaulted[0][8], "A");
    assert_eq!(defaulted[0][10], "NO ACTION");
    assert_eq!(defaulted[0][11], "NO ACTION");
    assert_eq!(defaulted[0][13], "FK_PARENT_PK");
    assert_eq!(defaulted[1][4], "ID2");
    assert_eq!(defaulted[1][8], "B");
    assert_eq!(defaulted[1][9], "2");

    // A table scope naming a view or a missing table fails and names the object.
    harness.exec("CREATE VIEW fk_view AS SELECT 1 AS x").await;
    let message = error_of(&mut harness, "SHOW UNIQUE KEYS IN TABLE fk_view").await;
    assert!(
        message.contains("does not exist") && message.contains("fk_view"),
        "{message}"
    );
    let message = error_of(&mut harness, "SHOW IMPORTED KEYS IN TABLE nosuch").await;
    assert!(
        message.contains("does not exist") && message.contains("nosuch"),
        "{message}"
    );
}

/// Live Snowflake accepts a foreign key whose referential actions are not the
/// defaults but records no constraint for it: the DDL succeeds and the key is
/// absent from `SHOW IMPORTED KEYS` and every INFORMATION_SCHEMA view. Only
/// the default actions (`NO ACTION`, spelled out or not) and `MATCH FULL` are
/// recorded. The emulator mirrors the observed behavior.
#[tokio::test]
async fn foreign_keys_with_nondefault_actions_are_accepted_but_not_recorded() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE nd_parent (x INT, CONSTRAINT nd_parent_pk PRIMARY KEY (x))")
        .await;
    for (table, clause) in [
        ("nd_cascade", "ON DELETE CASCADE"),
        ("nd_setupd", "ON UPDATE SET NULL"),
        ("nd_matchs", "MATCH SIMPLE"),
        ("nd_matchp", "MATCH PARTIAL"),
    ] {
        harness
            .exec(&format!(
                "CREATE TABLE {table} (a INT, CONSTRAINT {table}_fk \
                 FOREIGN KEY (a) REFERENCES nd_parent (x) {clause})"
            ))
            .await;
        // The DDL succeeded, but no surface reports the constraint.
        let shown = harness.exec(&format!("SHOW IMPORTED KEYS IN TABLE {table}")).await;
        assert!(rows(&shown).is_empty(), "{table}: {shown:?}");
        let view = harness
            .exec(&format!(
                "SELECT constraint_name FROM information_schema.table_constraints \
                 WHERE constraint_name = '{table}_fk'"
            ))
            .await;
        assert!(rows(&view).is_empty(), "{table}: {view:?}");
    }
    // Inline column-level references with a non-default action drop as well.
    harness
        .exec("CREATE TABLE nd_inline (a INT REFERENCES nd_parent (x) ON DELETE CASCADE)")
        .await;
    assert!(rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE nd_inline").await).is_empty());

    // The default action spelled out, and MATCH FULL, are recorded.
    harness
        .exec(
            "CREATE TABLE nd_kept (a INT, CONSTRAINT nd_kept_fk FOREIGN KEY (a) \
             REFERENCES nd_parent (x) ON DELETE NO ACTION ON UPDATE NO ACTION MATCH FULL)",
        )
        .await;
    let shown = rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE nd_kept").await);
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(shown[0][10], "NO ACTION");
    assert_eq!(shown[0][11], "NO ACTION");
    assert_eq!(shown[0][13], "ND_PARENT_PK");
    let view = rows(
        &harness
            .exec(
                "SELECT match_option, update_rule, delete_rule \
                 FROM information_schema.referential_constraints \
                 WHERE constraint_name = 'ND_KEPT_FK'",
            )
            .await,
    );
    assert_eq!(view, vec![vec!["FULL", "NO ACTION", "NO ACTION"]]);
}

/// The five constraint views read the same sidecar as `SHOW … KEYS` and
/// `DESCRIBE`: documented column sets, composite key ordering, FK rules, and a
/// `UNIQUE` row set that agrees column for column with `SHOW UNIQUE KEYS`.
#[tokio::test]
async fn information_schema_constraint_views_agree_with_show_keys() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE ci_parent (a INT, b INT, CONSTRAINT ci_parent_pk PRIMARY KEY (a, b))")
        .await;
    harness
        .exec(
            "CREATE TABLE ci_child (id INT PRIMARY KEY, email VARCHAR UNIQUE, \
             fa INT, fb INT, score INT CHECK (score > 0), \
             CONSTRAINT ci_child_uq UNIQUE (email, id), \
             CONSTRAINT ci_child_fk FOREIGN KEY (fa, fb) REFERENCES ci_parent (a, b) \
             MATCH FULL)",
        )
        .await;

    // Each view exposes its documented column set.
    let expected_columns = [
        (
            "table_constraints",
            vec![
                "CONSTRAINT_CATALOG",
                "CONSTRAINT_SCHEMA",
                "CONSTRAINT_NAME",
                "TABLE_CATALOG",
                "TABLE_SCHEMA",
                "TABLE_NAME",
                "CONSTRAINT_TYPE",
                "IS_DEFERRABLE",
                "INITIALLY_DEFERRED",
                "ENFORCED",
                "COMMENT",
                "CREATED",
                "LAST_ALTERED",
                "RELY",
            ],
        ),
        (
            "key_column_usage",
            vec![
                "CONSTRAINT_CATALOG",
                "CONSTRAINT_SCHEMA",
                "CONSTRAINT_NAME",
                "TABLE_CATALOG",
                "TABLE_SCHEMA",
                "TABLE_NAME",
                "COLUMN_NAME",
                "ORDINAL_POSITION",
                "POSITION_IN_UNIQUE_CONSTRAINT",
            ],
        ),
        (
            "constraint_column_usage",
            vec![
                "CONSTRAINT_CATALOG",
                "CONSTRAINT_SCHEMA",
                "CONSTRAINT_NAME",
                "TABLE_CATALOG",
                "TABLE_SCHEMA",
                "TABLE_NAME",
                "COLUMN_NAME",
            ],
        ),
        (
            "referential_constraints",
            vec![
                "CONSTRAINT_CATALOG",
                "CONSTRAINT_SCHEMA",
                "CONSTRAINT_NAME",
                "UNIQUE_CONSTRAINT_CATALOG",
                "UNIQUE_CONSTRAINT_SCHEMA",
                "UNIQUE_CONSTRAINT_NAME",
                "MATCH_OPTION",
                "UPDATE_RULE",
                "DELETE_RULE",
                "COMMENT",
                "CREATED",
                "LAST_ALTERED",
            ],
        ),
        (
            "check_constraints",
            vec![
                "CONSTRAINT_CATALOG",
                "CONSTRAINT_SCHEMA",
                "CONSTRAINT_TABLE",
                "CONSTRAINT_NAME",
                "CHECK_CLAUSE",
            ],
        ),
    ];
    for (view, expected) in expected_columns {
        let result = harness
            .exec(&format!(
                "SELECT * FROM information_schema.{view} WHERE 1 = 0"
            ))
            .await;
        assert_eq!(column_names(&result), expected, "{view}");
    }

    // TABLE_CONSTRAINTS lists the key constraints (not CHECK) with the
    // documented flags, and excludes the child's CHECK constraint.
    let table_constraints = rows(
        &harness
            .exec(
                "SELECT constraint_name, table_name, constraint_type, enforced, rely \
                 FROM information_schema.table_constraints \
                 WHERE table_name IN ('CI_PARENT', 'CI_CHILD') \
                 ORDER BY table_name, constraint_type, constraint_name",
            )
            .await,
    );
    assert_eq!(
        table_constraints,
        vec![
            vec!["CI_CHILD_FK", "CI_CHILD", "FOREIGN KEY", "NO", "NO"],
            vec![
                "SYS_CONSTRAINT_CI_CHILD_PRIMARY_KEY_1",
                "CI_CHILD",
                "PRIMARY KEY",
                "NO",
                "NO"
            ],
            vec!["CI_CHILD_UQ", "CI_CHILD", "UNIQUE", "NO", "NO"],
            vec![
                "SYS_CONSTRAINT_CI_CHILD_UNIQUE_2",
                "CI_CHILD",
                "UNIQUE",
                "NO",
                "NO"
            ],
            vec!["CI_PARENT_PK", "CI_PARENT", "PRIMARY KEY", "NO", "NO"],
        ]
    );

    // KEY_COLUMN_USAGE agrees with `SHOW UNIQUE KEYS` for every unique key.
    let shown_unique = rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE ci_child").await);
    let mut shown_unique: Vec<(String, String, String)> = shown_unique
        .into_iter()
        .map(|row| (row[6].clone(), row[4].clone(), row[5].clone()))
        .collect();
    shown_unique.sort();
    let usage_unique = rows(
        &harness
            .exec(
                "SELECT k.constraint_name, k.column_name, k.ordinal_position \
                 FROM information_schema.key_column_usage k \
                 JOIN information_schema.table_constraints t \
                   ON k.constraint_name = t.constraint_name \
                   AND k.table_name = t.table_name \
                 WHERE k.table_name = 'CI_CHILD' AND t.constraint_type = 'UNIQUE' \
                 ORDER BY k.constraint_name, k.ordinal_position",
            )
            .await,
    );
    let mut usage_unique: Vec<(String, String, String)> = usage_unique
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone(), row[2].clone()))
        .collect();
    usage_unique.sort();
    assert_eq!(usage_unique, shown_unique);

    // Composite ordering and the referenced-unique position: the FK pairs
    // (FA, FB) with (A, B), and the parent's primary key has no such position.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT column_name, ordinal_position, position_in_unique_constraint \
                     FROM information_schema.key_column_usage \
                     WHERE constraint_name = 'CI_CHILD_FK' ORDER BY ordinal_position",
                )
                .await
        ),
        vec![vec!["FA", "1", "1"], vec!["FB", "2", "2"],]
    );
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT column_name, ordinal_position, position_in_unique_constraint \
                     FROM information_schema.key_column_usage \
                     WHERE constraint_name = 'CI_PARENT_PK' ORDER BY ordinal_position",
                )
                .await
        ),
        vec![vec!["A", "1", ""], vec!["B", "2", ""],]
    );

    // REFERENTIAL_CONSTRAINTS names the referenced key and carries the rules.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT constraint_name, unique_constraint_catalog, unique_constraint_schema, \
                     unique_constraint_name, match_option, update_rule, delete_rule \
                     FROM information_schema.referential_constraints \
                     WHERE constraint_name = 'CI_CHILD_FK'",
                )
                .await
        ),
        vec![vec![
            "CI_CHILD_FK",
            "EMULATOR_DB",
            "PUBLIC",
            "CI_PARENT_PK",
            "FULL",
            "NO ACTION",
            "NO ACTION",
        ]]
    );

    // CHECK_CONSTRAINTS carries the same clause `DESCRIBE` prints.
    let described = rows(&harness.exec("DESCRIBE TABLE ci_child").await);
    let described_check = described
        .iter()
        .find(|row| row[0] == "SCORE")
        .map(|row| row[7].clone())
        .expect("SCORE row");
    let checks = rows(
        &harness
            .exec(
                "SELECT constraint_table, check_clause FROM information_schema.check_constraints \
                 WHERE constraint_table = 'CI_CHILD'",
            )
            .await,
    );
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0][0], "CI_CHILD");
    assert_eq!(checks[0][1], described_check);

    // CONSTRAINT_COLUMN_USAGE covers every constraint kind, CHECK included.
    assert!(
        rows(
            &harness
                .exec(
                    "SELECT constraint_name, table_name, column_name \
                     FROM information_schema.constraint_column_usage \
                     WHERE table_name = 'CI_CHILD' AND column_name = 'SCORE'",
                )
                .await
        )
        .iter()
        .any(|row| row[0] == "SYS_CONSTRAINT_CI_CHILD_CHECK_3")
    );
}

/// One `KEY_COLUMN_USAGE` projection for a constraint, ordered by position.
async fn key_positions(harness: &mut Harness, constraint: &str) -> Vec<Vec<String>> {
    rows(
        &harness
            .exec(&format!(
                "SELECT column_name, ordinal_position, position_in_unique_constraint \
                 FROM information_schema.key_column_usage \
                 WHERE constraint_name = '{constraint}' ORDER BY ordinal_position"
            ))
            .await,
    )
}

/// `POSITION_IN_UNIQUE_CONSTRAINT` is the referenced column's position in the
/// key the reference matched, and NULL when the reference matches no primary
/// or unique key exactly and in declaration order — the same condition under
/// which `pk_name` and `UNIQUE_CONSTRAINT_NAME` are NULL.
#[tokio::test]
async fn key_column_usage_positions_come_from_the_referenced_key() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE ku_parent (x INT, y INT, z INT, \
             CONSTRAINT ku_parent_pk PRIMARY KEY (x, y))",
        )
        .await;
    harness
        .exec(
            "CREATE TABLE ku_aligned (a INT, b INT, \
             CONSTRAINT ku_aligned_fk FOREIGN KEY (a, b) REFERENCES ku_parent (x, y))",
        )
        .await;
    harness
        .exec(
            "CREATE TABLE ku_default (a INT, b INT, \
             CONSTRAINT ku_default_fk FOREIGN KEY (a, b) REFERENCES ku_parent)",
        )
        .await;
    harness
        .exec(
            "CREATE TABLE ku_reordered (a INT, b INT, \
             CONSTRAINT ku_reordered_fk FOREIGN KEY (b, a) REFERENCES ku_parent (y, x))",
        )
        .await;
    harness
        .exec(
            "CREATE TABLE ku_nonkey (a INT, \
             CONSTRAINT ku_nonkey_fk FOREIGN KEY (a) REFERENCES ku_parent (z))",
        )
        .await;

    // Aligned and defaulted references resolve to the parent key's positions.
    assert_eq!(
        key_positions(&mut harness, "KU_ALIGNED_FK").await,
        vec![vec!["A", "1", "1"], vec!["B", "2", "2"]]
    );
    assert_eq!(
        key_positions(&mut harness, "KU_DEFAULT_FK").await,
        vec![vec!["A", "1", "1"], vec!["B", "2", "2"]]
    );
    // A reordered list and a column no key covers match no key: NULL, not a
    // fabricated position.
    assert_eq!(
        key_positions(&mut harness, "KU_REORDERED_FK").await,
        vec![vec!["B", "1", ""], vec!["A", "2", ""]]
    );
    assert_eq!(
        key_positions(&mut harness, "KU_NONKEY_FK").await,
        vec![vec!["A", "1", ""]]
    );

    // The named reference agrees across the surfaces.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT constraint_name, unique_constraint_name \
                     FROM information_schema.referential_constraints \
                     WHERE constraint_name IN ('KU_ALIGNED_FK', 'KU_DEFAULT_FK', \
                     'KU_NONKEY_FK', 'KU_REORDERED_FK') ORDER BY constraint_name",
                )
                .await
        ),
        vec![
            vec!["KU_ALIGNED_FK", "KU_PARENT_PK"],
            vec!["KU_DEFAULT_FK", "KU_PARENT_PK"],
            vec!["KU_NONKEY_FK", ""],
            vec!["KU_REORDERED_FK", ""],
        ]
    );
    let shown = rows(
        &harness
            .exec("SHOW IMPORTED KEYS IN TABLE ku_reordered")
            .await,
    );
    assert_eq!(shown[0][13], "", "pk_name: {shown:?}");
}

/// A temporary parent resolves in `REFERENTIAL_CONSTRAINTS` the way
/// `SHOW IMPORTED KEYS` already resolved it, and shadows a permanent
/// namesake in both surfaces.
#[tokio::test]
async fn referential_constraints_resolve_temporary_parents() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMP TABLE tp (id INT, CONSTRAINT tp_pk PRIMARY KEY (id))")
        .await;
    harness
        .exec(
            "CREATE TEMP TABLE tc (pid INT, \
             CONSTRAINT tc_fk FOREIGN KEY (pid) REFERENCES tp (id))",
        )
        .await;
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT unique_constraint_name FROM information_schema.referential_constraints \
                     WHERE constraint_name = 'TC_FK'",
                )
                .await
        ),
        vec![vec!["TP_PK"]]
    );
    let shown = rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE tc").await);
    assert_eq!(shown[0][13], "TP_PK", "{shown:?}");

    // A temporary parent shadows a permanent namesake in both surfaces.
    harness
        .exec("CREATE TABLE sp (id INT, CONSTRAINT sp_permanent_pk PRIMARY KEY (id))")
        .await;
    harness
        .exec("CREATE TEMP TABLE sp (id INT, CONSTRAINT sp_temporary_pk PRIMARY KEY (id))")
        .await;
    harness
        .exec(
            "CREATE TABLE sc (pid INT, \
             CONSTRAINT sc_fk FOREIGN KEY (pid) REFERENCES sp (id))",
        )
        .await;
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT unique_constraint_name FROM information_schema.referential_constraints \
                     WHERE constraint_name = 'SC_FK'",
                )
                .await
        ),
        vec![vec!["SP_TEMPORARY_PK"]]
    );
    let shown = rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE sc").await);
    assert_eq!(shown[0][13], "SP_TEMPORARY_PK", "{shown:?}");
}

/// A foreign key whose column count differs from its reference list is
/// refused in every DDL shape, as a live account answers; an empty reference
/// list stays legal because it takes the parent's primary key.
#[tokio::test]
async fn foreign_key_column_count_must_match_the_reference_list() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE ar_parent (x INT, y INT, \
             CONSTRAINT ar_parent_pk PRIMARY KEY (x, y))",
        )
        .await;
    for sql in [
        "CREATE TABLE ar_wide (a INT, b INT, c INT, \
         CONSTRAINT ar_wide_fk FOREIGN KEY (a, b, c) REFERENCES ar_parent (x, y))",
        "CREATE TABLE ar_narrow (a INT, b INT, \
         CONSTRAINT ar_narrow_fk FOREIGN KEY (a, b) REFERENCES ar_parent (x))",
        "CREATE TABLE ar_inline (a INT REFERENCES ar_parent (x, y))",
        "ALTER TABLE ar_parent ADD CONSTRAINT ar_alter_fk \
         FOREIGN KEY (x) REFERENCES ar_parent (x, y)",
    ] {
        let message = error_of(&mut harness, sql).await;
        assert!(
            message.contains("does not match number of reference columns"),
            "{sql}: {message}"
        );
    }
    harness
        .exec(
            "CREATE TABLE ar_ok (a INT, b INT, \
             CONSTRAINT ar_ok_fk FOREIGN KEY (a, b) REFERENCES ar_parent)",
        )
        .await;
    let shown = rows(&harness.exec("SHOW IMPORTED KEYS IN TABLE ar_ok").await);
    assert_eq!(shown.len(), 2, "{shown:?}");
    assert_eq!(shown[0][13], "AR_PARENT_PK", "{shown:?}");
}

/// A temporary table keeps its created spelling in the constraint views and
/// `INFORMATION_SCHEMA.TABLES`, agreeing with `SHOW … KEYS`.
#[tokio::test]
async fn temporary_tables_keep_their_created_spelling_in_metadata() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMP TABLE \"MyT\" (a INT, CONSTRAINT \"MyUk\" UNIQUE (a))")
        .await;
    let shown = rows(&harness.exec("SHOW UNIQUE KEYS IN TABLE \"MyT\"").await);
    assert_eq!(shown[0][3], "MyT", "{shown:?}");
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT table_name FROM information_schema.table_constraints \
                     WHERE constraint_name = 'MyUk'",
                )
                .await
        ),
        vec![vec!["MyT"]]
    );
    assert_eq!(
        rows(
            &harness
                .exec("SELECT table_name FROM information_schema.tables WHERE table_name = 'MyT'")
                .await
        ),
        vec![vec!["MyT"]]
    );
}

/// An unsupported flag is refused under the name it was written with; only
/// the first flag is read, so a second one never supplies the name.
#[tokio::test]
async fn show_keys_refuses_unsupported_flags_by_name() {
    let mut harness = Harness::new().await;
    for (sql, expected) in [
        (
            "SHOW FULL PRIMARY KEYS",
            "SHOW FULL PRIMARY KEYS is not supported",
        ),
        (
            "SHOW EXTENDED UNIQUE KEYS",
            "SHOW EXTENDED UNIQUE KEYS is not supported",
        ),
        (
            "SHOW EXTERNAL IMPORTED KEYS",
            "SHOW EXTERNAL IMPORTED KEYS is not supported",
        ),
        (
            "SHOW FULL IMPORTED KEYS",
            "SHOW FULL IMPORTED KEYS is not supported",
        ),
    ] {
        let message = error_of(&mut harness, sql).await;
        assert!(message.contains(expected), "{sql}: {message}");
    }
    let message = error_of(&mut harness, "SHOW FULL EXTENDED PRIMARY KEYS").await;
    assert!(
        !message.contains("SHOW EXTENDED PRIMARY KEYS is not supported"),
        "{message}"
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
        message.contains("Time travel data is not available"),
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
async fn schema_clone_copies_its_children() {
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
}

#[tokio::test]
async fn schema_clone_keeps_quoted_table_names() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA quoted_source").await;
    harness
        .exec("CREATE TABLE quoted_source.\"Tbl Sp\" (a INT)")
        .await;
    harness
        .exec("CREATE SCHEMA quoted_clone CLONE quoted_source")
        .await;
    harness.exec("USE SCHEMA quoted_clone").await;
    let names = cells(&harness.exec("SHOW TABLES").await)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    assert!(
        names.iter().any(|name| name == "Tbl Sp"),
        "quoted display name was not kept: {names:?}"
    );
}

#[tokio::test]
async fn checks_and_locked_defaults_survive_a_restart() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE kept (a INT CHECK (a > 0))")
        .await;
    harness.exec("INSERT INTO kept VALUES (1)").await;
    harness
        .exec("ALTER TABLE kept ADD COLUMN b INT DEFAULT 7")
        .await;
    let mut harness = harness.restart().await;
    let message = error_of(&mut harness, "INSERT INTO kept VALUES (-1, 7)").await;
    assert!(
        message.contains("CHECK constraint"),
        "unexpected error: {message}"
    );
    let message = error_of(&mut harness, "ALTER TABLE kept ALTER COLUMN b DROP DEFAULT").await;
    assert!(
        message.contains("Cannot drop the default"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn database_clone_copies_its_schemas() {
    let mut harness = Harness::new().await;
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

#[tokio::test]
async fn dropping_the_default_of_an_added_column_is_rejected() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE dl (a INT)").await;
    harness.exec("INSERT INTO dl VALUES (1)").await;
    harness
        .exec("ALTER TABLE dl ADD COLUMN b INT DEFAULT 7")
        .await;
    let message = error_of(&mut harness, "ALTER TABLE dl ALTER COLUMN b DROP DEFAULT").await;
    assert!(
        message.contains("Cannot drop the default"),
        "unexpected error: {message}"
    );
    assert_eq!(cells(&harness.exec("SELECT b FROM dl").await), [["7"]]);
}

#[tokio::test]
async fn type_changes_follow_the_number_and_text_rule() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE ty (s VARCHAR(5))").await;
    let message = error_of(
        &mut harness,
        "ALTER TABLE ty ALTER COLUMN s SET DATA TYPE VARCHAR(2)",
    )
    .await;
    assert!(
        message.contains("Cannot reduce the length"),
        "unexpected error: {message}"
    );
    harness
        .exec("ALTER TABLE ty ALTER COLUMN s SET DATA TYPE VARCHAR(10)")
        .await;
    harness
        .exec("ALTER TABLE ty ALTER COLUMN s SET DATA TYPE NUMBER(10,0)")
        .await;
}

#[tokio::test]
async fn create_or_alter_backfills_new_columns() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE coa (a INT)").await;
    harness.exec("INSERT INTO coa VALUES (1), (2)").await;
    harness
        .exec("CREATE OR ALTER TABLE coa (a INT, d INT DEFAULT 7)")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT a, d FROM coa ORDER BY a").await),
        [["1", "7"], ["2", "7"]]
    );

    harness.exec("CREATE TABLE ids (a INT)").await;
    harness.exec("INSERT INTO ids VALUES (1)").await;
    harness
        .exec("CREATE OR ALTER TABLE ids (a INT, id INT AUTOINCREMENT)")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT a, id FROM ids").await),
        [["1", "1"]]
    );
}

#[tokio::test]
async fn a_failed_check_validation_does_not_replace_the_old_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE replaced (a INT)").await;
    harness.exec("INSERT INTO replaced VALUES (1)").await;
    let message = error_of(
        &mut harness,
        "CREATE OR REPLACE TABLE replaced (a INT CHECK (a + 1))",
    )
    .await;
    assert!(
        message.contains("must be a boolean expression"),
        "unexpected error: {message}"
    );
    assert_eq!(
        cells(&harness.exec("SELECT * FROM replaced").await),
        [["1"]]
    );
}

#[tokio::test]
async fn a_literal_null_check_passes_every_row() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE nullcheck (a INT CHECK (NULL))")
        .await;
    harness.exec("INSERT INTO nullcheck VALUES (1)").await;
    assert_eq!(
        cells(&harness.exec("SELECT * FROM nullcheck").await),
        [["1"]]
    );
}

#[tokio::test]
async fn dml_and_schema_rewrites_take_table_locks() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE locked (a INT)").await;
    let lock = harness
        .catalog()
        .table_lock("emulator_db", "public", "locked");

    // A rebuild holds the write side; DML waits instead of writing into the
    // table that is about to be replaced.
    let write = lock.clone().write_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(200),
        harness.try_exec("INSERT INTO locked VALUES (1)"),
    )
    .await;
    assert!(blocked.is_err(), "INSERT should wait for the write lock");
    drop(write);
    harness.exec("INSERT INTO locked VALUES (1)").await;

    // A DML statement holds the read side; a schema rewrite waits for it.
    let read = lock.clone().read_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(200),
        harness.try_exec("ALTER TABLE locked ADD COLUMN b INT"),
    )
    .await;
    assert!(blocked.is_err(), "ALTER should wait for the read lock");
    drop(read);
    harness.exec("ALTER TABLE locked ADD COLUMN b INT").await;
    assert_eq!(cells(&harness.exec("SELECT a FROM locked").await), [["1"]]);
}

/// Capture the real UTC time between a write and a schema change.
///
/// `CURRENT_TIMESTAMP()` renders in the session timezone, so the test takes the
/// time from the clock directly; the Time Travel anchors are UTC milliseconds.
fn captured_timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[tokio::test]
async fn time_travel_reads_the_schema_from_before_a_rebuild() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE hist (a INT, b VARCHAR)").await;
    harness.exec("INSERT INTO hist VALUES (1, 'x')").await;
    let captured = captured_timestamp();
    // Keep the rebuild commit in a later millisecond than the captured point.
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist RENAME COLUMN b TO c").await;

    // The current table has A, C; the old point still has A, B.
    assert_eq!(
        cells(&harness.exec("SELECT * FROM hist").await),
        [["1", "x"]]
    );
    let old = cells(
        &harness
            .exec(&format!(
                "SELECT a, b FROM hist AT (TIMESTAMP => '{captured}')"
            ))
            .await,
    );
    assert_eq!(old, [["1", "x"]], "old column B should be queryable");
    let message = error_of(
        &mut harness,
        &format!("SELECT c FROM hist AT (TIMESTAMP => '{captured}')"),
    )
    .await;
    assert!(
        message.contains("c") && (message.contains("No field") || message.contains("not found")),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn time_travel_history_survives_a_restart_and_a_rename() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE hist (a INT, b INT)").await;
    harness.exec("INSERT INTO hist VALUES (1, 2)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist DROP COLUMN b").await;
    harness.exec("ALTER TABLE hist RENAME TO hist2").await;
    let mut harness = harness.restart().await;
    assert_eq!(
        cells(
            &harness
                .exec(&format!(
                    "SELECT a, b FROM hist2 AT (TIMESTAMP => '{captured}')"
                ))
                .await
        ),
        [["1", "2"]]
    );
}

#[tokio::test]
async fn dropping_a_table_discards_its_history() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE hist (a INT)").await;
    harness.exec("INSERT INTO hist VALUES (1)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist ADD COLUMN b INT").await;
    harness.exec("DROP TABLE hist").await;
    harness.exec("CREATE TABLE hist (a INT)").await;
    let message = error_of(
        &mut harness,
        &format!("SELECT * FROM hist AT (TIMESTAMP => '{captured}')"),
    )
    .await;
    assert!(
        message.contains("Time travel data is not available"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn a_transient_rebuild_keeps_no_history() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TRANSIENT TABLE hist (a INT, b INT)")
        .await;
    harness.exec("INSERT INTO hist VALUES (1, 2)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist DROP COLUMN b").await;
    let message = error_of(
        &mut harness,
        &format!("SELECT * FROM hist AT (TIMESTAMP => '{captured}')"),
    )
    .await;
    assert!(
        message.contains("Time travel"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn time_travel_chain_spans_several_rebuilds() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE hist (a INT, b INT, c INT)")
        .await;
    harness.exec("INSERT INTO hist VALUES (1, 2, 3)").await;
    let first = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist DROP COLUMN b").await;
    let second = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist DROP COLUMN c").await;

    assert_eq!(
        cells(
            &harness
                .exec(&format!(
                    "SELECT a, b, c FROM hist AT (TIMESTAMP => '{first}')"
                ))
                .await
        ),
        [["1", "2", "3"]]
    );
    assert_eq!(
        cells(
            &harness
                .exec(&format!(
                    "SELECT a, c FROM hist AT (TIMESTAMP => '{second}')"
                ))
                .await
        ),
        [["1", "3"]]
    );
    // The middle snapshot has no B.
    let message = error_of(
        &mut harness,
        &format!("SELECT b FROM hist AT (TIMESTAMP => '{second}')"),
    )
    .await;
    assert!(message.contains("No field"), "unexpected error: {message}");
    assert_eq!(cells(&harness.exec("SELECT a FROM hist").await), [["1"]]);
}

#[tokio::test]
async fn replacing_a_table_discards_its_history() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE hist (a INT, b INT)").await;
    harness.exec("INSERT INTO hist VALUES (1, 2)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE hist DROP COLUMN b").await;
    harness.exec("CREATE OR REPLACE TABLE hist (a INT)").await;
    let message = error_of(
        &mut harness,
        &format!("SELECT * FROM hist AT (TIMESTAMP => '{captured}')"),
    )
    .await;
    assert!(
        message.contains("Time travel data is not available"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn cloning_at_the_current_point_works() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE clone_now (a INT)").await;
    harness.exec("INSERT INTO clone_now VALUES (1)").await;
    harness
        .exec("CREATE TABLE clone_now_copy CLONE clone_now AT (OFFSET => 0)")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT * FROM clone_now_copy").await),
        [["1"]]
    );
}

#[tokio::test]
async fn cloning_before_a_rebuild_uses_the_snapshot() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE clone_hist (a INT, b INT)").await;
    harness.exec("INSERT INTO clone_hist VALUES (1, 2)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness
        .exec("ALTER TABLE clone_hist RENAME COLUMN b TO c")
        .await;
    harness
        .exec(&format!(
            "CREATE TABLE clone_hist_old CLONE clone_hist AT (TIMESTAMP => '{captured}')"
        ))
        .await;
    // The clone keeps the schema and rows from before the rebuild.
    assert_eq!(
        cells(&harness.exec("SELECT a, b FROM clone_hist_old").await),
        [["1", "2"]]
    );
}

#[tokio::test]
async fn before_a_rebuild_crosses_to_the_archived_table() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE before_hist (a INT, b INT)")
        .await;
    harness.exec("INSERT INTO before_hist VALUES (1, 2)").await;
    harness
        .exec("ALTER TABLE before_hist RENAME COLUMN b TO c")
        .await;
    // `OFFSET => 0` lands after the rebuild: BEFORE must show the pre-rebuild
    // table (2 rows), not the rebuild's internal staging create (0 rows).
    assert_eq!(
        cells(
            &harness
                .exec("SELECT COUNT(*) FROM before_hist BEFORE (OFFSET => 0)")
                .await
        ),
        [["1"]]
    );
    assert_eq!(
        cells(
            &harness
                .exec("SELECT b FROM before_hist BEFORE (OFFSET => 0)")
                .await
        ),
        [["2"]]
    );
}

#[tokio::test]
async fn a_view_read_locks_its_base_table() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE lock_base (a INT)").await;
    harness
        .exec("CREATE VIEW lock_view AS SELECT * FROM lock_base")
        .await;
    let base = harness
        .catalog()
        .table_lock("emulator_db", "public", "lock_base");
    let write = base.clone().write_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(200),
        harness.try_exec("SELECT * FROM lock_view"),
    )
    .await;
    assert!(
        blocked.is_err(),
        "a view read must take the base table's read lock"
    );
    drop(write);
    harness.exec("SELECT * FROM lock_view").await;
}

#[tokio::test]
async fn dropping_a_view_waits_for_its_readers() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE view_lock_base (a INT)").await;
    harness
        .exec("CREATE VIEW view_lock AS SELECT * FROM view_lock_base")
        .await;
    let view = harness
        .catalog()
        .table_lock("emulator_db", "public", "view_lock");
    let read = view.clone().read_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(200),
        harness.try_exec("DROP VIEW view_lock"),
    )
    .await;
    assert!(blocked.is_err(), "DROP VIEW should take the write lock");
    drop(read);
    harness.exec("DROP VIEW view_lock").await;
}

#[tokio::test]
async fn dropping_a_schema_waits_for_statements_in_it() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA guarded").await;
    harness.exec("CREATE TABLE guarded.t (a INT)").await;
    let schema = harness
        .catalog()
        .named_lock("s:emulator_db.guarded".to_string());
    let read = schema.clone().read_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(200),
        harness.try_exec("DROP SCHEMA guarded"),
    )
    .await;
    assert!(
        blocked.is_err(),
        "DROP SCHEMA should take the schema's write lock"
    );
    drop(read);
    harness.exec("DROP SCHEMA guarded").await;
}

#[tokio::test]
async fn views_resolve_unqualified_tables_in_the_view_schema() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA s2").await;
    harness.exec("CREATE TABLE base (a INT)").await;
    harness.exec("INSERT INTO base VALUES (1)").await;
    harness.exec("CREATE TABLE s2.base (a INT)").await;
    harness.exec("INSERT INTO s2.base VALUES (2)").await;
    // Created from the public session, but the body belongs to s2.
    harness.exec("CREATE VIEW s2.v AS SELECT * FROM base").await;
    assert_eq!(cells(&harness.exec("SELECT * FROM s2.v").await), [["2"]]);
    harness.exec("USE SCHEMA s2").await;
    assert_eq!(cells(&harness.exec("SELECT * FROM v").await), [["2"]]);
}

#[tokio::test]
async fn a_cross_schema_view_locks_the_table_it_reads() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA s2").await;
    harness.exec("CREATE TABLE base (a INT)").await;
    harness.exec("INSERT INTO base VALUES (1)").await;
    harness.exec("CREATE TABLE s2.base (a INT)").await;
    harness.exec("INSERT INTO s2.base VALUES (2)").await;
    harness.exec("CREATE VIEW s2.v AS SELECT * FROM base").await;

    // The view reads s2.base, so a lock on public.base must not matter.
    let public = harness
        .catalog()
        .table_lock("emulator_db", "public", "base");
    let held = public.clone().write_owned().await;
    let ran = tokio::time::timeout(
        Duration::from_millis(300),
        harness.try_exec("SELECT * FROM s2.v"),
    )
    .await;
    assert!(
        ran.is_ok(),
        "the view must not be blocked by the unrelated public.base"
    );
    drop(held);

    // The table it does read must block it.
    let s2 = harness.catalog().table_lock("emulator_db", "s2", "base");
    let held = s2.clone().write_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(300),
        harness.try_exec("SELECT * FROM s2.v"),
    )
    .await;
    assert!(blocked.is_err(), "the view reads s2.base and must lock it");
    drop(held);
    assert_eq!(cells(&harness.exec("SELECT * FROM s2.v").await), [["2"]]);
}

#[tokio::test]
async fn replacing_ddl_takes_read_locks_on_sources() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE base (a INT)").await;
    harness.exec("CREATE TABLE source_t (a INT)").await;
    harness.exec("CREATE TABLE target_t (a INT)").await;
    let base = harness
        .catalog()
        .table_lock("emulator_db", "public", "base");
    let held = base.clone().read_owned().await;
    let ran = tokio::time::timeout(
        Duration::from_millis(300),
        harness.try_exec("CREATE OR REPLACE VIEW v AS SELECT * FROM base"),
    )
    .await;
    assert!(
        ran.is_ok(),
        "a source read lock must not block a view replace"
    );
    drop(held);

    let source = harness
        .catalog()
        .table_lock("emulator_db", "public", "source_t");
    let held = source.clone().read_owned().await;
    let ran = tokio::time::timeout(
        Duration::from_millis(300),
        harness.try_exec("CREATE OR REPLACE TABLE target_t CLONE source_t"),
    )
    .await;
    assert!(ran.is_ok(), "a source read lock must not block a clone");
    drop(held);
}

#[tokio::test]
async fn create_schema_takes_the_schema_lock() {
    use std::time::Duration;

    let mut harness = Harness::new().await;
    let lock = harness
        .catalog()
        .named_lock("s:emulator_db.new_schema".to_string());
    let held = lock.clone().write_owned().await;
    let blocked = tokio::time::timeout(
        Duration::from_millis(300),
        harness.try_exec("CREATE SCHEMA new_schema"),
    )
    .await;
    assert!(
        blocked.is_err(),
        "CREATE SCHEMA should take the schema lock"
    );
    drop(held);
    harness.exec("CREATE SCHEMA new_schema").await;
}

#[tokio::test]
async fn swap_keeps_properties_with_the_data_and_names_with_the_object() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE first (x INT) CLUSTER BY (x) COMMENT 'A' \
             DATA_RETENTION_TIME_IN_DAYS = 3",
        )
        .await;
    harness.exec("INSERT INTO first VALUES (1)").await;
    harness
        .exec(
            "CREATE TABLE second (y INT) CLUSTER BY (y) COMMENT 'B' \
             DATA_RETENTION_TIME_IN_DAYS = 5",
        )
        .await;
    harness.exec("INSERT INTO second VALUES (2)").await;
    harness.exec("ALTER TABLE first SWAP WITH second").await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT TABLE_NAME, COMMENT, CLUSTERING_KEY, RETENTION_TIME \
             FROM INFORMATION_SCHEMA.TABLES \
             WHERE TABLE_NAME IN ('FIRST','SECOND') ORDER BY TABLE_NAME"
                )
                .await
        ),
        [
            ["FIRST", "B", "LINEAR(y)", "5"],
            ["SECOND", "A", "LINEAR(x)", "3"]
        ]
    );
    assert_eq!(cells(&harness.exec("SELECT * FROM first").await), [["2"]]);
    assert_eq!(cells(&harness.exec("SELECT * FROM second").await), [["1"]]);

    harness.exec("CREATE TABLE \"Table A\" (a INT)").await;
    harness.exec("CREATE TABLE \"Table B\" (b INT)").await;
    harness
        .exec("ALTER TABLE \"Table A\" SWAP WITH \"Table B\"")
        .await;
    let names = cells(&harness.exec("SHOW TABLES").await)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    assert!(names.iter().any(|name| name == "Table A"), "{names:?}");
    assert!(names.iter().any(|name| name == "Table B"), "{names:?}");
}

#[tokio::test]
async fn a_table_can_replace_itself_with_a_clone() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE selfc (a INT)").await;
    harness.exec("INSERT INTO selfc VALUES (1)").await;
    harness
        .exec("CREATE OR REPLACE TABLE selfc CLONE selfc")
        .await;
    assert_eq!(cells(&harness.exec("SELECT * FROM selfc").await), [["1"]]);

    harness.exec("CREATE TABLE selfh (a INT, b INT)").await;
    harness.exec("INSERT INTO selfh VALUES (1, 2)").await;
    let captured = captured_timestamp();
    std::thread::sleep(std::time::Duration::from_millis(5));
    harness.exec("ALTER TABLE selfh DROP COLUMN b").await;
    harness
        .exec(&format!(
            "CREATE OR REPLACE TABLE selfh CLONE selfh AT (TIMESTAMP => '{captured}')"
        ))
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT a, b FROM selfh").await),
        [["1", "2"]]
    );
}

/// `SHOW COLUMNS` and `DESCRIBE TABLE` report the live shapes: 13 columns with
/// lower-case names, `null?` as text (`NOT_NULL`/`true` in `SHOW COLUMNS`,
/// `Y`/`N` in `DESCRIBE`), and the column metadata the emulator already models
/// (default, comment, identity, NOT NULL) projected into both.
#[tokio::test]
async fn show_columns_and_describe_report_the_documented_shape() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE shown (\
               a INT NOT NULL, b INT DEFAULT 7, c INT AUTOINCREMENT, \
               d VARCHAR(5) COMMENT 'hello', e TIMESTAMP_NTZ(3), f BINARY(8), \
               g NUMBER(10,2), h VARIANT, i FLOAT, j GEOGRAPHY)",
        )
        .await;

    let show = harness.exec("SHOW COLUMNS IN TABLE shown").await;
    assert_eq!(
        column_names(&show),
        [
            "table_name",
            "schema_name",
            "column_name",
            "data_type",
            "null?",
            "default",
            "kind",
            "expression",
            "comment",
            "database_name",
            "autoincrement",
            "schema_evolution_record",
            "write_default",
        ]
    );
    let shown = rows(&show);
    let by_name = |name: &str| -> &Vec<String> {
        shown
            .iter()
            .find(|row| row[2] == name)
            .unwrap_or_else(|| panic!("column {name} is missing"))
    };

    // A NOT NULL column says so in both places.
    assert_eq!(
        by_name("A")[3],
        r#"{"type":"FIXED","precision":38,"scale":0,"nullable":false}"#
    );
    assert_eq!(by_name("A")[4], "NOT_NULL");
    assert_eq!(by_name("B")[4], "true");
    // `default` holds the default expression, `autoincrement` the identity.
    assert_eq!(by_name("B")[5], "7");
    assert_eq!(by_name("C")[10], "IDENTITY START 1 INCREMENT 1 NOORDER");
    assert_eq!(by_name("D")[8], "hello");
    // Text reserves four bytes per character; binary is fixed-width.
    assert_eq!(
        by_name("D")[3],
        r#"{"type":"TEXT","length":5,"byteLength":20,"nullable":true,"fixed":false}"#
    );
    assert_eq!(
        by_name("F")[3],
        r#"{"type":"BINARY","length":8,"byteLength":8,"nullable":true,"fixed":true}"#
    );
    // A temporal payload carries the precision in `scale`, with precision 0.
    assert_eq!(
        by_name("E")[3],
        r#"{"type":"TIMESTAMP_NTZ","precision":0,"scale":3,"nullable":true}"#
    );
    assert_eq!(
        by_name("J")[3],
        r#"{"type":"GEOGRAPHY","outputType":"OBJECT","nullable":true}"#
    );
    assert_eq!(by_name("H")[3], r#"{"type":"VARIANT","nullable":true}"#);

    let describe = harness.exec("DESCRIBE TABLE shown").await;
    assert_eq!(
        column_names(&describe),
        [
            "name",
            "type",
            "kind",
            "null?",
            "default",
            "primary key",
            "unique key",
            "check",
            "expression",
            "comment",
            "policy name",
            "privacy domain",
            "write default",
        ]
    );
    let described = rows(&describe);
    let row_of = |name: &str| -> &Vec<String> {
        described
            .iter()
            .find(|row| row[0] == name)
            .unwrap_or_else(|| panic!("column {name} is missing"))
    };
    assert_eq!(row_of("A")[3], "N");
    assert_eq!(row_of("B")[3], "Y");
    assert_eq!(row_of("B")[4], "7");
    // An identity column reports the IDENTITY clause, not an AUTOINCREMENT one.
    assert_eq!(row_of("C")[4], "IDENTITY START 1 INCREMENT 1 NOORDER");
    assert_eq!(row_of("D")[9], "hello");
    assert_eq!(row_of("A")[4], "");
}

/// `SHOW COLUMNS` filters on the *column* name with `LIKE`, and a live account
/// ignores `STARTS WITH`/`LIMIT` when the object is already named by
/// `IN TABLE <name>` (the clauses filter object names, so with one table named
/// there is nothing left to filter):
///
/// ```
/// SHOW COLUMNS IN TABLE t STARTS WITH 'N'   -- all columns
/// SHOW COLUMNS IN TABLE t LIMIT 2           -- all columns
/// SHOW COLUMNS LIKE 'N%' IN TABLE t         -- the columns starting with N
/// ```
#[tokio::test]
async fn show_columns_filters_columns_and_ignores_name_only_clauses() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE shown (n_a INT, n_b INT, other INT)")
        .await;

    let columns = |result: &snowflake_emulator::model::result::QueryResult| -> Vec<String> {
        rows(result).into_iter().map(|row| row[2].clone()).collect()
    };

    assert_eq!(
        columns(
            &harness
                .exec("SHOW COLUMNS IN TABLE shown STARTS WITH 'N'")
                .await
        ),
        ["N_A", "N_B", "OTHER"]
    );
    assert_eq!(
        columns(&harness.exec("SHOW COLUMNS IN TABLE shown LIMIT 2").await),
        ["N_A", "N_B", "OTHER"]
    );
    // `LIKE` is the clause that does filter, on the column name.
    assert_eq!(
        columns(&harness.exec("SHOW COLUMNS LIKE 'N%' IN TABLE shown").await),
        ["N_A", "N_B"]
    );
    // Without a named object there is nothing to fall back to, so an
    // unimplemented clause stays an error instead of returning everything.
    let message = error_of(&mut harness, "SHOW COLUMNS IN SCHEMA PUBLIC LIMIT 2").await;
    assert!(
        message.contains("STARTS WITH/LIMIT"),
        "unexpected error: {message}"
    );
}

/// `SHOW COLUMNS` without a named table enumerates the shared catalog; the
/// session's temporary tables must be merged into that enumeration and
/// resolved through the session-aware provider lookup.
#[tokio::test]
async fn show_columns_includes_temp_tables_in_enumeration() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMPORARY TABLE temp_shown (a INT, b VARCHAR(5))")
        .await;
    harness.exec("CREATE TABLE perm_shown (x INT)").await;

    // Enumeration path (no IN TABLE): both permanent and temp tables appear.
    let show = harness.exec("SHOW COLUMNS IN SCHEMA PUBLIC").await;
    let table_names: Vec<String> = rows(&show)
        .iter()
        .map(|row| row[0].clone())
        .collect();
    assert!(
        table_names.iter().any(|name| name.eq_ignore_ascii_case("TEMP_SHOWN")),
        "temp table missing from SHOW COLUMNS enumeration: {table_names:?}"
    );
    assert!(
        table_names.iter().any(|name| name.eq_ignore_ascii_case("PERM_SHOWN")),
        "permanent table missing from SHOW COLUMNS enumeration: {table_names:?}"
    );

    // Named path (IN TABLE): already worked, verify it still does.
    let named = harness.exec("SHOW COLUMNS IN TABLE temp_shown").await;
    let named_columns: Vec<String> = rows(&named)
        .iter()
        .map(|row| row[2].clone())
        .collect();
    assert!(named_columns.iter().any(|c| c.eq_ignore_ascii_case("A")));
    assert!(named_columns.iter().any(|c| c.eq_ignore_ascii_case("B")));
}

/// `info-schema/columns` defines the identity fields: `IS_IDENTITY`, a `BY
/// DEFAULT` generation, the clause's own `START`/`INCREMENT`, a `NO` cycle, and
/// `IDENTITY_ORDERED` as `YES`/`NO` for `ORDER`/`NOORDER`. `IDENTITY_MAXIMUM` and
/// `IDENTITY_MINIMUM` are "Not applicable for Snowflake".
#[tokio::test]
async fn information_schema_columns_reports_identity_metadata() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE ident_cols (\
               ordered INT AUTOINCREMENT START 5 INCREMENT 2 ORDER, \
               noorder INT IDENTITY, \
               plain INT NOT NULL, \
               with_default INT DEFAULT 7)",
        )
        .await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, IS_IDENTITY, \
                     IDENTITY_GENERATION, IDENTITY_START, IDENTITY_INCREMENT, \
                     IDENTITY_MAXIMUM, IDENTITY_MINIMUM, IDENTITY_CYCLE, IDENTITY_ORDERED \
                     FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'IDENT_COLS' \
                     ORDER BY ORDINAL_POSITION",
                )
                .await
        ),
        [
            [
                "ORDERED",
                "YES",
                "",
                "YES",
                "BY DEFAULT",
                "5",
                "2",
                "",
                "",
                "NO",
                "YES"
            ],
            [
                "NOORDER",
                "YES",
                "",
                "YES",
                "BY DEFAULT",
                "1",
                "1",
                "",
                "",
                "NO",
                "NO"
            ],
            ["PLAIN", "NO", "", "NO", "", "", "", "", "", "", ""],
            ["WITH_DEFAULT", "YES", "7", "NO", "", "", "", "", "", "", ""],
        ]
    );
}

/// `create-table`: "DEFAULT and AUTOINCREMENT are mutually exclusive; only one
/// can be specified for a column", the increment is "any non-zero value that can
/// be represented by a 64-bit two's complement integer", and the clause is
/// allowed on "numeric data types, such as NUMBER, INT, FLOAT".
#[tokio::test]
async fn autoincrement_declarations_are_validated() {
    let mut harness = Harness::new().await;
    for (sql, code, state, expected) in [
        (
            "CREATE TABLE v1 (id INT AUTOINCREMENT DEFAULT 1)",
            "001003",
            "42000",
            "mutually exclusive",
        ),
        (
            "CREATE TABLE v2 (id INT AUTOINCREMENT START 1 INCREMENT 0)",
            "001422",
            "22023",
            "invalid value '0' for property 'SEQUENCE_INCREMENT'",
        ),
        (
            "CREATE TABLE v3 (id INT AUTOINCREMENT START 1 INCREMENT 1.5)",
            "001003",
            "42000",
            "syntax error",
        ),
        (
            "CREATE TABLE v4 (id INT AUTOINCREMENT START 1.5 INCREMENT 1)",
            "001003",
            "42000",
            "syntax error",
        ),
        (
            "CREATE TABLE v5 (id VARCHAR AUTOINCREMENT)",
            "002261",
            "0A000",
            "Autoincrement/Identity is not supported on non-numeric column 'ID VARCHAR(16777216)'.",
        ),
    ] {
        let error = harness.try_exec(sql).await.unwrap_err();
        let message = error.to_string();
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.sql_state(), state, "{sql}: {error}");
        assert!(
            message.contains(expected),
            "unexpected error for `{sql}`: {message}"
        );
    }
    // `FLOAT` is one of the documented numeric types.
    harness
        .exec("CREATE TABLE v6 (id FLOAT AUTOINCREMENT, v INT)")
        .await;
    harness.exec("INSERT INTO v6 (v) VALUES (1), (2)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id FROM v6 ORDER BY v").await),
        [["1.0"], ["2.0"]]
    );
}

/// `show-columns`' documented output reports an `AUTOINCREMENT` column as
/// nullable (`N3_BIGINT BIGINT AUTOINCREMENT` has `null?` `true` and
/// `"nullable":true`), and `create-table` never says the clause implies `NOT
/// NULL`, so the constraint has to be spelled out.
#[tokio::test]
async fn identity_columns_are_nullable_unless_declared_not_null() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE idn (id INT AUTOINCREMENT, pinned INT NOT NULL AUTOINCREMENT, v INT)")
        .await;
    let showed = rows(&harness.exec("SHOW COLUMNS IN TABLE idn").await);
    assert_eq!(
        showed[0][3],
        r#"{"type":"FIXED","precision":38,"scale":0,"nullable":true}"#
    );
    assert_eq!(showed[0][4], "true");
    assert_eq!(showed[1][4], "NOT_NULL");
    let described = rows(&harness.exec("DESCRIBE TABLE idn").await);
    assert_eq!(described[0][3], "Y");
    assert_eq!(described[1][3], "N");

    // An explicit NULL is stored as NULL; it does not take a generated value.
    harness
        .exec("CREATE TABLE idn_null (id INT AUTOINCREMENT, v INT)")
        .await;
    harness.exec("INSERT INTO idn_null VALUES (NULL, 1)").await;
    harness.exec("INSERT INTO idn_null (v) VALUES (2)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id FROM idn_null ORDER BY v").await),
        [[""], ["1"]]
    );
}

/// `create-table`: "DEFAULT and AUTOINCREMENT are mutually exclusive; only one
/// can be specified for a column" — a rule about the column, not about the
/// statement that declares it. Attaching a default later must not leave the
/// identity clause in place but never running, or every insert gets the constant.
#[tokio::test]
async fn a_default_cannot_be_attached_to_an_identity_column() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE altdef (id INT AUTOINCREMENT, v INT)")
        .await;
    let message = error_of(
        &mut harness,
        "ALTER TABLE altdef ALTER COLUMN id SET DEFAULT 5",
    )
    .await;
    assert!(
        message.contains("mutually exclusive"),
        "unexpected error: {message}"
    );
    // The refusal leaves the column alone: the identity still advances.
    harness.exec("INSERT INTO altdef (v) VALUES (1), (2)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id FROM altdef ORDER BY v").await),
        [["1"], ["2"]]
    );
    // A column without an identity still takes a default, and can drop it.
    harness
        .exec("ALTER TABLE altdef ALTER COLUMN v SET DEFAULT 7")
        .await;
    harness
        .exec("ALTER TABLE altdef ALTER COLUMN v DROP DEFAULT")
        .await;
}

/// An identity sequence starts at its `START` and ignores explicit values in
/// the column; it is persisted with the table so a restart continues it even
/// after every row was removed. A table rename carries the state with the table.
#[tokio::test]
async fn identity_sequence_ignores_explicit_values_and_survives_restart() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE assigned_ids (id INT AUTOINCREMENT ORDER, v INT)")
        .await;
    harness
        .exec("INSERT INTO assigned_ids VALUES (100, 1)")
        .await;
    harness
        .exec("INSERT INTO assigned_ids (v) VALUES (2)")
        .await;
    assert_eq!(
        cells(
            &harness
                .exec("SELECT id, v FROM assigned_ids ORDER BY v")
                .await
        ),
        [["100", "1"], ["1", "2"]]
    );

    // A descending sequence also starts at `START`, even when the column already
    // holds that value, and explicit inserts do not move it.
    harness
        .exec("CREATE TABLE desc_ids (id INT AUTOINCREMENT START 100 INCREMENT -1 ORDER, v INT)")
        .await;
    harness
        .exec("INSERT INTO desc_ids VALUES (100, 1), (99, 2)")
        .await;
    harness.exec("INSERT INTO desc_ids (v) VALUES (3)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id, v FROM desc_ids ORDER BY v").await),
        [["100", "1"], ["99", "2"], ["100", "3"]]
    );

    // `FLOAT` is a valid identity type and still starts at `START`.
    harness
        .exec(
            "CREATE TABLE float_start (id FLOAT AUTOINCREMENT START 100 INCREMENT 5 ORDER, v INT)",
        )
        .await;
    harness.exec("INSERT INTO float_start (v) VALUES (1)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id FROM float_start").await),
        [["100.0"]]
    );

    // An `ALTER TABLE` rebuild carries the counter to its replacement.
    harness
        .exec("CREATE TABLE rebuild_ids (id INT AUTOINCREMENT ORDER, v INT)")
        .await;
    harness.exec("INSERT INTO rebuild_ids (v) VALUES (1)").await;
    harness
        .exec("ALTER TABLE rebuild_ids RENAME COLUMN v TO label")
        .await;
    harness
        .exec("INSERT INTO rebuild_ids (label) VALUES (2)")
        .await;
    assert_eq!(
        cells(
            &harness
                .exec("SELECT id, label FROM rebuild_ids ORDER BY label")
                .await
        ),
        [["1", "1"], ["2", "2"]]
    );

    // The counter is persisted, not reconstructed from the rows: clear them,
    // rename the table, and restart before the next insert.
    harness.exec("TRUNCATE TABLE assigned_ids").await;
    harness
        .exec("ALTER TABLE assigned_ids RENAME TO renamed_ids")
        .await;
    let mut restarted = harness.restart().await;
    restarted
        .exec("INSERT INTO renamed_ids (v) VALUES (4)")
        .await;
    assert_eq!(
        cells(&restarted.exec("SELECT id, v FROM renamed_ids").await),
        [["2", "4"]]
    );
}

/// The `COLUMNS` rows about `INFORMATION_SCHEMA`'s own views are ordinary view
/// columns: `KIND` is `COLUMN` and the identity fields are NULL. The builder used
/// to emit one value too many, which pushed `KIND` off the end and reported the
/// undefined `'NO'` generation for every one of them.
#[tokio::test]
async fn information_schema_reports_its_own_columns_as_columns() {
    let mut harness = Harness::new().await;
    assert_eq!(
        cells(
            &harness
                .exec(
                    "SELECT COLUMN_NAME, KIND, IS_SELF_REFERENCING, IS_IDENTITY, \
                     IDENTITY_GENERATION, IDENTITY_ORDERED \
                     FROM INFORMATION_SCHEMA.COLUMNS \
                     WHERE TABLE_SCHEMA = 'INFORMATION_SCHEMA' AND TABLE_NAME = 'TABLES' \
                     ORDER BY ORDINAL_POSITION LIMIT 2",
                )
                .await
        ),
        [
            ["TABLE_CATALOG", "COLUMN", "NO", "NO", "", ""],
            ["TABLE_SCHEMA", "COLUMN", "NO", "NO", "", ""],
        ]
    );
}

#[tokio::test]
async fn sequences_create_show_information_schema_and_drop() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE sq").await;
    let first = harness.exec("SELECT sq.NEXTVAL").await;
    assert_eq!(column_names(&first)[0].to_uppercase(), "NEXTVAL");
    assert_eq!(cells(&first), [["1"]]);
    assert_eq!(cells(&harness.exec("SELECT sq.NEXTVAL").await), [["101"]]);

    harness
        .exec("CREATE SEQUENCE seq5 START = 10 INCREMENT = 5 ORDER COMMENT = 'c''s'")
        .await;
    assert_eq!(cells(&harness.exec("SELECT seq5.NEXTVAL").await), [["10"]]);

    let shown = harness.exec("SHOW SEQUENCES").await;
    assert_eq!(
        column_names(&shown),
        [
            "name",
            "database_name",
            "schema_name",
            "next_value",
            "interval",
            "created_on",
            "owner",
            "comment",
            "owner_role_type",
            "ordered",
        ]
    );
    let rows = cells(&shown);
    let seq5 = rows
        .iter()
        .find(|row| row[0] == "SEQ5")
        .unwrap_or_else(|| panic!("SEQ5 missing from {rows:?}"));
    assert_eq!(seq5[1], "EMULATOR_DB");
    assert_eq!(seq5[2], "PUBLIC");
    assert_eq!(seq5[3], "15");
    assert_eq!(seq5[4], "5");
    assert_eq!(seq5[6], "ACCOUNTADMIN");
    assert_eq!(seq5[7], "c's");
    assert_eq!(seq5[8], "ROLE");
    assert_eq!(seq5[9], "Y");
    let plain = rows
        .iter()
        .find(|row| row[0] == "SQ")
        .unwrap_or_else(|| panic!("SQ missing from {rows:?}"));
    assert_eq!(plain[3], "201");
    assert_eq!(plain[4], "1");
    assert_eq!(plain[9], "N");

    let info = harness
        .exec(
            "SELECT SEQUENCE_CATALOG, SEQUENCE_SCHEMA, SEQUENCE_NAME, SEQUENCE_OWNER, \
             DATA_TYPE, NUMERIC_PRECISION, NUMERIC_PRECISION_RADIX, NUMERIC_SCALE, \
             START_VALUE, MINIMUM_VALUE, MAXIMUM_VALUE, NEXT_VALUE, INCREMENT, \
             CYCLE_OPTION, ORDERED, COMMENT, CREATED, LAST_ALTERED \
             FROM INFORMATION_SCHEMA.SEQUENCES WHERE SEQUENCE_NAME = 'SEQ5'",
        )
        .await;
    assert_eq!(column_names(&info).len(), 18);
    let row = &cells(&info)[0];
    assert_eq!(
        &row[..14],
        [
            "EMULATOR_DB",
            "PUBLIC",
            "SEQ5",
            "ACCOUNTADMIN",
            "NUMBER",
            "38",
            "10",
            "0",
            "10",
            "-9223372036854775808",
            "9223372036854775807",
            "15",
            "5",
            "NO",
        ]
    );
    assert_eq!(row[14], "YES");
    assert_eq!(row[15], "c's");
    assert_ne!(row[16], "");
    assert_ne!(row[17], "");

    let error = harness.try_exec("SELECT seq5.CURRVAL").await.unwrap_err();
    assert_eq!(error.code(), "000904", "{error}");
    assert_eq!(error.sql_state(), "42000", "{error}");
    assert!(error.to_string().contains("SEQ5.CURRVAL"), "{error}");

    harness.exec("DROP SEQUENCE seq5").await;
    let rows = cells(&harness.exec("SHOW SEQUENCES").await);
    assert!(rows.iter().all(|row| row[0] != "SEQ5"), "{rows:?}");
    let error = harness.try_exec("SELECT seq5.NEXTVAL").await.unwrap_err();
    assert_eq!(error.code(), "000904", "{error}");
    assert_eq!(error.sql_state(), "42000", "{error}");
    assert!(error.to_string().contains("SEQ5.NEXTVAL"), "{error}");

    // Recreating starts a new version at START, not where the old one stopped.
    harness
        .exec("CREATE SEQUENCE seq5 START = 10 INCREMENT = 5")
        .await;
    assert_eq!(cells(&harness.exec("SELECT seq5.NEXTVAL").await), [["10"]]);
}

/// A default `NOORDER` sequence hands values out from three rotating 100-value
/// cache blocks, as a live account does, so consecutive statements are not
/// contiguous while `ORDER` stays contiguous.
#[tokio::test]
async fn noorder_sequence_interleaves_cache_blocks() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE noisy").await;
    let mut values = Vec::new();
    for _ in 0..4 {
        values
            .push(cells(&harness.exec("SELECT noisy.NEXTVAL FROM (SELECT 1)").await)[0][0].clone());
    }
    assert_eq!(values, ["1", "101", "201", "2"]);
    let shown = cells(
        &harness
            .exec(
                "SELECT NEXT_VALUE FROM INFORMATION_SCHEMA.SEQUENCES WHERE SEQUENCE_NAME = 'NOISY'",
            )
            .await,
    );
    assert_eq!(shown, [["301"]]);

    harness
        .exec("CREATE SEQUENCE stepped START = 1 INCREMENT = 2")
        .await;
    let mut stepped_values = Vec::new();
    for _ in 0..4 {
        stepped_values.push(
            cells(&harness.exec("SELECT stepped.NEXTVAL FROM (SELECT 1)").await)[0][0].clone(),
        );
    }
    assert_eq!(stepped_values, ["1", "201", "401", "3"]);

    // One statement's values stay in one block; the next statement rotates.
    harness
        .exec("CREATE SEQUENCE batch START = 1 INCREMENT = 1")
        .await;
    let batch = cells(
        &harness
            .exec("SELECT batch.NEXTVAL FROM (VALUES (1),(2),(3))")
            .await,
    )
    .into_iter()
    .map(|row| row[0].clone())
    .collect::<Vec<_>>();
    assert_eq!(batch, ["1", "2", "3"]);
    let next = cells(&harness.exec("SELECT batch.NEXTVAL FROM (SELECT 1)").await);
    assert_eq!(next, [["101"]]);

    // Every NEXTVAL call in one statement shares the statement's cache slot.
    harness.exec("CREATE SEQUENCE pair").await;
    let paired = rows(
        &harness
            .exec("SELECT pair.NEXTVAL a, pair.NEXTVAL b FROM (SELECT 1)")
            .await,
    );
    assert_eq!(paired, [["1", "2"]]);

    // A request larger than a 100-value block consumes consecutive blocks and
    // leaves the next block base where live reports it.
    harness.exec("CREATE SEQUENCE bulk").await;
    let values_sql = (0..150)
        .map(|index| format!("({index})"))
        .collect::<Vec<_>>()
        .join(",");
    let bulk = rows(
        &harness
            .exec(&format!("SELECT bulk.NEXTVAL FROM (VALUES {values_sql})"))
            .await,
    );
    assert_eq!(bulk.len(), 150);
    assert_eq!(bulk[0][0], "1");
    assert_eq!(bulk[149][0], "150");
    let shown = cells(
        &harness
            .exec(
                "SELECT NEXT_VALUE FROM INFORMATION_SCHEMA.SEQUENCES WHERE SEQUENCE_NAME = 'BULK'",
            )
            .await,
    );
    assert_eq!(shown, [["201"]]);
    let next = cells(&harness.exec("SELECT bulk.NEXTVAL FROM (SELECT 1)").await);
    assert_eq!(next, [["201"]]);
}

#[tokio::test]
async fn noorder_identity_rotates_cache_blocks() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE noisy_ids (id INT AUTOINCREMENT, v INT)")
        .await;
    harness
        .exec("INSERT INTO noisy_ids (v) VALUES (1), (2)")
        .await;
    harness.exec("INSERT INTO noisy_ids (v) VALUES (3)").await;
    harness.exec("INSERT INTO noisy_ids (v) VALUES (4)").await;
    assert_eq!(
        cells(&harness.exec("SELECT id, v FROM noisy_ids ORDER BY v").await),
        [
            ["1".to_string(), "1".to_string()],
            ["2".to_string(), "2".to_string()],
            ["101".to_string(), "3".to_string()],
            ["201".to_string(), "4".to_string()],
        ]
    );
}

#[tokio::test]
async fn sequences_handle_unicode_boundaries_and_refusals() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE SEQUENCE \"Ünïcode Séq\" START = -3 INCREMENT = -2")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT \"Ünïcode Séq\".NEXTVAL").await),
        [["-3"]]
    );
    let rows = cells(&harness.exec("SHOW SEQUENCES").await);
    assert!(rows.iter().any(|row| row[0] == "Ünïcode Séq"), "{rows:?}");
    harness.exec("DROP SEQUENCE \"Ünïcode Séq\"").await;

    // The 64-bit edges: the boundary value itself is handed out, the next one is
    // the error rather than a wrapped duplicate.
    harness
        .exec("CREATE SEQUENCE at_max START = 9223372036854775807 INCREMENT = 1")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT at_max.NEXTVAL").await),
        [["9223372036854775807"]]
    );
    let error = harness.try_exec("SELECT at_max.NEXTVAL").await.unwrap_err();
    assert_eq!(error.code(), "100046", "{error}");
    assert_eq!(error.sql_state(), "22003", "{error}");

    harness
        .exec("CREATE SEQUENCE at_min START = -9223372036854775808 INCREMENT = -1")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT at_min.NEXTVAL").await),
        [["-9223372036854775808"]]
    );
    assert!(harness.try_exec("SELECT at_min.NEXTVAL").await.is_err());

    // Duplicate, invalid options and missing objects carry Snowflake codes.
    harness.exec("CREATE SEQUENCE dup").await;
    let error = harness.try_exec("CREATE SEQUENCE dup").await.unwrap_err();
    assert_eq!(error.code(), "002002", "{error}");
    assert_eq!(error.sql_state(), "42710", "{error}");
    assert_eq!(error.to_string(), "Object 'DUP' already exists.");
    let kept = cells(&harness.exec("CREATE SEQUENCE IF NOT EXISTS dup").await);
    assert!(
        kept[0][0].contains("already exists"),
        "unexpected status {kept:?}"
    );
    let error = harness
        .try_exec("CREATE OR REPLACE SEQUENCE IF NOT EXISTS dup")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "001003", "{error}");
    assert_eq!(error.sql_state(), "42000", "{error}");
    assert_eq!(cells(&harness.exec("SELECT dup.NEXTVAL").await), [["1"]]);

    for (sql, code, state) in [
        ("CREATE SEQUENCE bad START = abc", "001003", "42000"),
        ("CREATE SEQUENCE bad START = 1.5", "001003", "42000"),
        (
            "CREATE SEQUENCE bad START = 9223372036854775808",
            "001008",
            "22023",
        ),
        ("CREATE SEQUENCE bad INCREMENT = 0", "001422", "22023"),
        ("CREATE SEQUENCE bad ORDER ORDER", "001424", "22023"),
    ] {
        let error = harness.try_exec(sql).await.unwrap_err();
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.sql_state(), state, "{sql}: {error}");
    }

    let described = harness.exec("DESCRIBE SEQUENCE dup").await;
    assert_eq!(column_names(&described).len(), 10);
    assert_eq!(cells(&described)[0][0], "DUP");
    harness.exec("ALTER SEQUENCE dup SET INCREMENT = 5").await;
    assert_eq!(cells(&described)[0][4], "1");
    assert_eq!(
        cells(&harness.exec("DESCRIBE SEQUENCE dup").await)[0][4],
        "5"
    );
    harness
        .exec("ALTER SEQUENCE dup SET COMMENT = 'altered'")
        .await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE SEQUENCE dup").await)[0][7],
        "altered"
    );
    harness.exec("ALTER SEQUENCE dup UNSET COMMENT").await;
    assert_eq!(
        cells(&harness.exec("DESCRIBE SEQUENCE dup").await)[0][7],
        ""
    );
    let error = harness
        .try_exec("DROP SEQUENCE dup, dup")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "001003", "{error}");

    harness.exec("DROP SEQUENCE IF EXISTS absent").await;
    let error = harness.try_exec("DROP SEQUENCE absent").await.unwrap_err();
    assert_eq!(error.code(), "002003", "{error}");
    harness.exec("DROP SEQUENCE dup CASCADE").await;

    // Cascade: a schema or database drop removes its sequences from the catalog.
    harness.exec("CREATE SCHEMA cascade_s").await;
    harness.exec("CREATE SEQUENCE cascade_s.c1").await;
    harness.exec("DROP SCHEMA cascade_s").await;
    assert!(
        harness
            .catalog()
            .sequence_definition("EMULATOR_DB", "CASCADE_S", "C1")
            .is_none()
    );
    harness.exec("CREATE DATABASE cascade_db").await;
    harness.exec("CREATE SCHEMA cascade_db.s").await;
    harness.exec("CREATE SEQUENCE cascade_db.s.c2").await;
    harness.exec("DROP DATABASE cascade_db").await;
    assert!(
        harness
            .catalog()
            .sequence_definition("CASCADE_DB", "S", "C2")
            .is_none()
    );
}

#[tokio::test]
async fn sequence_counter_is_shared_across_sessions_and_survives_restart() {
    use crate::common::exec_on;

    let mut harness = Harness::new().await;
    harness
        .exec("CREATE SEQUENCE shared START = 10 INCREMENT = 3 ORDER")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT shared.NEXTVAL").await),
        [["10"]]
    );

    let engine = harness.engine();
    let mut second = harness.second_session();
    exec_on(&engine, &mut second, "USE SCHEMA emulator_db.public").await;
    assert_eq!(
        cells(&exec_on(&engine, &mut second, "SELECT shared.NEXTVAL").await),
        [["13"]]
    );
    assert_eq!(
        cells(&harness.exec("SELECT shared.NEXTVAL").await),
        [["16"]]
    );

    let mut restarted = harness.restart().await;
    assert_eq!(
        cells(&restarted.exec("SELECT shared.NEXTVAL").await),
        [["19"]]
    );
    let engine = restarted.engine();
    let mut second = restarted.second_session();
    exec_on(&engine, &mut second, "USE SCHEMA emulator_db.public").await;
    assert_eq!(
        cells(&exec_on(&engine, &mut second, "SELECT shared.NEXTVAL").await),
        [["22"]]
    );
}

#[tokio::test]
async fn show_sequences_honours_like_starts_with_limit_and_scope() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE alpha").await;
    harness.exec("CREATE SEQUENCE beta").await;
    harness.exec("CREATE SCHEMA other_s").await;
    harness.exec("CREATE SEQUENCE other_s.gamma").await;

    let names = |result: &snowflake_emulator::model::result::QueryResult| -> Vec<String> {
        cells(result)
            .into_iter()
            .map(|row| row[0].clone())
            .collect()
    };
    assert_eq!(
        names(&harness.exec("SHOW SEQUENCES LIKE 'AL%'").await),
        ["ALPHA"]
    );
    assert_eq!(
        names(&harness.exec("SHOW SEQUENCES STARTS WITH 'B'").await),
        ["BETA"]
    );
    assert_eq!(
        names(&harness.exec("SHOW SEQUENCES LIMIT 1").await).len(),
        1
    );
    assert_eq!(
        names(&harness.exec("SHOW SEQUENCES IN SCHEMA other_s").await),
        ["GAMMA"]
    );
    let mut database = names(&harness.exec("SHOW SEQUENCES IN DATABASE emulator_db").await);
    database.sort();
    assert_eq!(database, ["ALPHA", "BETA", "GAMMA"]);
    assert!(
        harness
            .try_exec("SHOW SEQUENCES IN TABLE alpha")
            .await
            .unwrap_err()
            .to_string()
            .contains("not")
    );
}

#[tokio::test]
async fn sequence_if_not_exists_keeps_the_counter_and_or_replace_resets_it() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE SEQUENCE reseed START = 100 INCREMENT = 10 ORDER")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT reseed.NEXTVAL").await),
        [["100"]]
    );
    let kept = cells(
        &harness
            .exec("CREATE SEQUENCE IF NOT EXISTS reseed START = 1")
            .await,
    );
    assert!(kept[0][0].contains("already exists"), "{kept:?}");
    assert_eq!(
        cells(&harness.exec("SELECT reseed.NEXTVAL").await),
        [["110"]]
    );
    harness
        .exec("CREATE OR REPLACE SEQUENCE reseed START = 100 INCREMENT = 10 ORDER")
        .await;
    assert_eq!(
        cells(&harness.exec("SELECT reseed.NEXTVAL").await),
        [["100"]]
    );
}

#[tokio::test]
async fn sequence_creation_requires_existing_database_and_schema() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec("CREATE SEQUENCE NOSUCH_DB.NOSUCH_SCHEMA.S")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002003", "{error}");
    assert!(
        error.to_string().to_uppercase().contains("NOSUCH_DB"),
        "{error}"
    );
    assert!(
        !harness
            .catalog()
            .database_names()
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case("NOSUCH_DB")),
        "the missing database was created"
    );

    let error = harness
        .try_exec("CREATE SEQUENCE NOSUCH_SCHEMA.S")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "002003", "{error}");
    assert!(
        error.to_string().to_uppercase().contains("NOSUCH_SCHEMA"),
        "{error}"
    );
    assert!(
        harness
            .catalog()
            .schema_names("EMULATOR_DB")
            .await
            .iter()
            .all(|name| name != "nosuch_schema")
    );
}

#[tokio::test]
async fn sequences_work_inside_multi_statement_requests() {
    let mut harness = Harness::new().await;
    let result = harness
        .exec("CREATE SEQUENCE multi_seq ORDER; SELECT multi_seq.NEXTVAL AS n")
        .await;
    assert_eq!(cells(&result), [["1"]]);

    let result = harness
        .exec(
            "SELECT 1 AS x; CREATE SEQUENCE multi_seq2 ORDER; \
             SELECT multi_seq2.NEXTVAL AS n, multi_seq.NEXTVAL AS m",
        )
        .await;
    assert_eq!(cells(&result), [["1", "2"]]);

    let shown = harness
        .exec("SELECT 1 AS x; SHOW SEQUENCES LIKE 'MULTI_SEQ2'")
        .await;
    assert_eq!(cells(&shown)[0][0], "MULTI_SEQ2");

    harness
        .exec("SELECT 1 AS x; DROP SEQUENCE multi_seq2")
        .await;
    assert!(
        harness
            .catalog()
            .sequence_definition("EMULATOR_DB", "PUBLIC", "MULTI_SEQ2")
            .is_none()
    );
    assert_eq!(
        cells(
            &harness
                .exec("SELECT 1 AS x; DROP SEQUENCE IF EXISTS multi_seq2; SELECT 2 AS y")
                .await
        ),
        [["2"]]
    );
}

#[tokio::test]
async fn sequence_names_resolve_by_exact_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE \"MiXeD_Seq\" ORDER").await;
    assert_eq!(
        cells(&harness.exec("SELECT \"MiXeD_Seq\".NEXTVAL").await),
        [["1"]]
    );
    let error = harness
        .try_exec("SELECT MIXED_SEQ.NEXTVAL")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "000904", "{error}");
    assert_eq!(error.sql_state(), "42000", "{error}");

    // An unquoted spelling is a distinct object, not a second name for the
    // quoted one.
    harness.exec("CREATE SEQUENCE MIXED_SEQ ORDER").await;
    assert_eq!(
        cells(&harness.exec("SELECT MIXED_SEQ.NEXTVAL").await),
        [["1"]]
    );
    assert_eq!(
        cells(&harness.exec("SELECT \"MiXeD_Seq\".NEXTVAL").await),
        [["2"]]
    );
    let named: Vec<String> = cells(&harness.exec("SHOW SEQUENCES").await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert!(named.contains(&"MiXeD_Seq".to_string()), "{named:?}");
    assert!(named.contains(&"MIXED_SEQ".to_string()), "{named:?}");

    let mut restarted = harness.restart().await;
    assert_eq!(
        cells(&restarted.exec("SELECT \"MiXeD_Seq\".NEXTVAL").await),
        [["3"]]
    );
    assert_eq!(
        cells(&restarted.exec("SELECT MIXED_SEQ.NEXTVAL").await),
        [["2"]]
    );
    restarted.exec("DROP SEQUENCE MIXED_SEQ").await;
    assert!(
        restarted
            .catalog()
            .sequence_definition("EMULATOR_DB", "PUBLIC", "MiXeD_Seq")
            .is_some()
    );
    assert!(
        restarted
            .catalog()
            .sequence_definition("EMULATOR_DB", "PUBLIC", "MIXED_SEQ")
            .is_none()
    );
}

#[tokio::test]
async fn inner_relation_alias_does_not_shadow_outer_sequence() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE shadow_seq").await;
    let result = harness
        .exec(
            "SELECT shadow_seq.NEXTVAL FROM (SELECT 1 AS x) AS t \
             WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) AS shadow_seq)",
        )
        .await;
    assert_eq!(cells(&result), [["1"]]);
}

#[tokio::test]
async fn sequence_ddl_commits_the_open_transaction() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE tx_table (i INT)").await;
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO tx_table VALUES (1)").await;
    harness.exec("CREATE SEQUENCE tx_seq").await;
    harness.exec("ROLLBACK").await;
    assert_eq!(
        cells(&harness.exec("SELECT COUNT(*) FROM tx_table").await),
        [["1"]],
        "CREATE SEQUENCE committed the open transaction"
    );

    // A no-op IF NOT EXISTS keeps the transaction open.
    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO tx_table VALUES (2)").await;
    harness.exec("CREATE SEQUENCE IF NOT EXISTS tx_seq").await;
    harness.exec("ROLLBACK").await;
    assert_eq!(
        cells(&harness.exec("SELECT COUNT(*) FROM tx_table").await),
        [["1"]],
        "the no-op did not commit the insert"
    );

    harness.exec("BEGIN").await;
    harness.exec("INSERT INTO tx_table VALUES (3)").await;
    harness.exec("DROP SEQUENCE tx_seq").await;
    harness.exec("ROLLBACK").await;
    assert_eq!(
        cells(&harness.exec("SELECT COUNT(*) FROM tx_table").await),
        [["2"]],
        "DROP SEQUENCE committed the open transaction"
    );
}
