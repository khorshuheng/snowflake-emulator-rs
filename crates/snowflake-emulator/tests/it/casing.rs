//! Exact object-name resolution.
//!
//! A reference carries the stored spelling of the object it names: an unquoted
//! identifier is upper-cased, a quoted one is exact, and a statement that spells
//! an existing object another way is refused instead of silently resolved
//! (`sql-reference/identifiers-syntax`). The messages and codes below were
//! measured on a live account — `SELECT * FROM "USER$solemnpriest".INFORMATION_SCHEMA."Tables"`
//! answers `002003 (42S02) Object '"USER$solemnpriest".INFORMATION_SCHEMA."Tables"'
//! does not exist or not authorized.` and a wrong database spelling answers
//! `002003 (02000) Database '"Snowflake"' does not exist or not authorized.`

use crate::common::{Harness, column_names, rows, try_exec_on};
use snowflake_emulator::error::EmulatorError;

/// The error a statement is expected to produce, with its Snowflake code and
/// sqlstate.
async fn refusal(harness: &mut Harness, sql: &str) -> (String, &'static str, &'static str) {
    let error = harness.try_exec(sql).await.expect_err(sql);
    (error.to_string(), error.code(), error.sql_state())
}

#[tokio::test]
async fn a_quoted_table_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"MiXeD\" VALUES (1)").await;

    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );

    // The unquoted spellings fold to upper case, which is a different name. The
    // message names the *resolved* spelling, so both read `MIXED` — live answers
    // the same for `SELECT * FROM …mixed`.
    for sql in ["SELECT * FROM MIXED", "SELECT * FROM mixed"] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message, "Object 'MIXED' does not exist or not authorized.",
            "{sql}"
        );
        assert_eq!((code, state), ("002003", "42S02"), "{sql}");
    }
    // A qualified reference is echoed qualified, as the statement wrote it.
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM emulator_db.public.mixed")
            .await
            .0,
        "Object 'EMULATOR_DB.PUBLIC.MIXED' does not exist or not authorized."
    );
}

/// An unquoted name is stored upper-cased, so the quoted lower-case spelling is
/// a different name — the case that makes the rule symmetric.
#[tokio::test]
async fn an_unquoted_table_name_is_stored_upper_cased() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE plain_tbl (i INTEGER)").await;

    for sql in ["SELECT * FROM plain_tbl", "SELECT * FROM PLAIN_TBL"] {
        assert_eq!(
            column_names(&harness.exec(sql).await),
            vec!["I".to_string()],
            "{sql}"
        );
    }
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM \"plain_tbl\"").await.0,
        "Object '\"plain_tbl\"' does not exist or not authorized."
    );
}

#[tokio::test]
async fn a_quoted_view_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE VIEW \"MiXeDView\" AS SELECT 1 AS i")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeDView\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM mixedview").await.0,
        "Object 'MIXEDVIEW' does not exist or not authorized."
    );
    // A view is dropped by its stored name like a table is.
    assert_eq!(
        refusal(&mut harness, "DROP VIEW MIXEDVIEW").await.0,
        "View 'MIXEDVIEW' does not exist or not authorized."
    );
}

/// Every statement that names a table resolves it the same way.
#[tokio::test]
async fn every_statement_shape_refuses_a_wrong_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("CREATE TABLE other (i INTEGER)").await;
    let statements = [
        "SELECT * FROM MIXED",
        "INSERT INTO MIXED VALUES (1)",
        "UPDATE MIXED SET i = 1",
        "DELETE FROM MIXED",
        "MERGE INTO MIXED USING other ON MIXED.i = other.i \
         WHEN MATCHED THEN DELETE",
        "TRUNCATE TABLE MIXED",
        "ALTER TABLE MIXED ADD COLUMN j INTEGER",
        "DROP TABLE MIXED",
        "CREATE VIEW v AS SELECT * FROM MIXED",
        // A derived table and a join reach the same lookup.
        "SELECT * FROM (SELECT * FROM MIXED)",
        "SELECT * FROM other JOIN MIXED ON other.i = MIXED.i",
        "WITH t AS (SELECT 1 AS i) SELECT * FROM t JOIN MIXED ON t.i = MIXED.i",
    ];
    // The label is the one the statement uses for a missing object, measured on
    // a live account: a write target is a `Table`, a projection is an `Object`.
    let label = |sql: &str| {
        if sql.starts_with("INSERT")
            || sql.starts_with("TRUNCATE")
            || sql.starts_with("DROP TABLE")
            || sql.starts_with("ALTER TABLE")
        {
            "Table"
        } else {
            "Object"
        }
    };
    for sql in statements {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("{} 'MIXED' does not exist or not authorized.", label(sql)),
            "{sql}"
        );
        assert_eq!((code, state), ("002003", "42S02"), "{sql}");
    }
    // Nothing was dropped, updated or truncated by a refused statement.
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        Vec::<Vec<String>>::new()
    );
}

/// A `WITH` name is not an object reference, even when a table of that name
/// exists under another spelling.
#[tokio::test]
async fn a_cte_name_is_not_an_object_reference() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"Cte\" (i INTEGER)").await;
    assert_eq!(
        rows(
            &harness
                .exec("WITH \"Cte\" AS (SELECT 1 AS i) SELECT * FROM \"Cte\"")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        column_names(
            &harness
                .exec("WITH cte AS (SELECT 2 AS i) SELECT * FROM cte")
                .await
        ),
        vec!["I".to_string()]
    );
}

#[tokio::test]
async fn a_quoted_schema_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA \"MiXeDSchema\"").await;
    harness
        .exec("CREATE TABLE \"MiXeDSchema\".t (i INTEGER)")
        .await;

    let (message, code, state) = refusal(&mut harness, "SELECT * FROM MIXEDSCHEMA.t").await;
    assert_eq!(
        message, "Schema 'MIXEDSCHEMA' does not exist or not authorized.",
        "the namespace kind is named, not the object"
    );
    assert_eq!((code, state), ("002003", "02000"));

    // `USE` reports the payload-free `002043` live gives for a name that does
    // not resolve, whether the object is there under another spelling or not.
    let (message, code, state) = refusal(&mut harness, "USE SCHEMA MIXEDSCHEMA").await;
    assert_eq!(
        message,
        "SQL compilation error: Object does not exist, or operation cannot be performed."
    );
    assert_eq!((code, state), ("002043", "02000"));
    harness.exec("USE SCHEMA \"MiXeDSchema\"").await;
}

#[tokio::test]
async fn a_quoted_database_name_is_resolved_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE \"MiXeDDb\"").await;
    harness
        .exec("CREATE TABLE \"MiXeDDb\".public.t (i INTEGER)")
        .await;

    let (message, code, state) = refusal(&mut harness, "SELECT * FROM MIXEDDB.public.t").await;
    assert_eq!(
        message,
        "Database 'MIXEDDB' does not exist or not authorized."
    );
    assert_eq!((code, state), ("002003", "02000"));
    assert_eq!(
        refusal(&mut harness, "USE DATABASE \"MiXedDb\"").await.0,
        "SQL compilation error: Object does not exist, or operation cannot be performed."
    );
    // The stored spelling still resolves.
    harness.exec("USE DATABASE \"MiXeDDb\"").await;
    harness.exec("USE SCHEMA \"MiXeDDb\".public").await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM t").await),
        vec!["I".to_string()]
    );
}

/// The traversal guard runs before the spelling rule: a name that is not a legal
/// path component is rejected as such, not reported as a missing database.
#[tokio::test]
async fn a_traversal_name_is_still_an_invalid_identifier() {
    let mut harness = Harness::new().await;
    let error = harness.try_exec("DROP DATABASE \"../../victim\"").await;
    assert!(
        matches!(error, Err(EmulatorError::InvalidIdentifier(_))),
        "{error:?}"
    );
}

/// The rule applies to every session of one catalog, and to a table the second
/// session reaches by its stored name only.
#[tokio::test]
async fn a_second_session_resolves_the_stored_spelling() {
    let harness = Harness::new().await;
    let engine = harness.engine();
    let mut session = harness.second_session();
    let stored = "CREATE TABLE \"MiXeD\" (i INTEGER)";
    let wrong = "SELECT * FROM mixed";
    crate::common::exec_on(&engine, &mut session, "USE SCHEMA emulator_db.public").await;
    crate::common::exec_on(&engine, &mut session, stored).await;
    let error = try_exec_on(&engine, &mut session, wrong).await;
    assert!(
        matches!(&error, Err(EmulatorError::ObjectNotFound(name)) if name == "MIXED"),
        "{error:?}"
    );
}

/// A temporary table shadows a permanent one of the same key, so the check steps
/// aside: the session's namespace decides which object the name reaches, and a
/// temporary table records no spelling to compare.
#[tokio::test]
async fn a_temporary_table_shadows_a_permanent_one() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness
        .exec("CREATE TEMPORARY TABLE mixed (i INTEGER)")
        .await;
    harness.exec("INSERT INTO mixed VALUES (1)").await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM mixed").await),
        vec![vec!["1".to_string()]]
    );
}

/// A `WITH` clause exempts its own scope only. The statement's write target and a
/// sibling subquery's reference are still objects.
#[tokio::test]
async fn a_cte_exempts_its_own_scope_only() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    assert_eq!(
        refusal(
            &mut harness,
            "INSERT INTO MIXED WITH mixed AS (SELECT 1 AS i) SELECT i FROM mixed"
        )
        .await
        .0,
        "Table 'MIXED' does not exist or not authorized."
    );
    assert_eq!(
        refusal(
            &mut harness,
            "SELECT * FROM MIXED WHERE EXISTS (WITH mixed AS (SELECT 1 AS i) SELECT i FROM mixed)"
        )
        .await
        .0,
        "Object 'MIXED' does not exist or not authorized."
    );
    // The CTE itself is still not an object reference.
    harness
        .exec("WITH mixed AS (SELECT 1 AS i) SELECT i FROM mixed")
        .await;
}

/// The positions `sqlparser` does not mark as a relation are checked too: a
/// `CLONE` source, a `LIKE` source and an `ALTER TABLE … SWAP WITH` target are
/// resolved by storage key like any other reference.
#[tokio::test]
async fn clone_like_and_swap_resolve_exactly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("CREATE TABLE held (i INTEGER)").await;
    for sql in [
        "CREATE TABLE c1 CLONE MIXED",
        "CREATE TABLE l1 LIKE MIXED",
        "ALTER TABLE held SWAP WITH MIXED",
    ] {
        assert_eq!(
            refusal(&mut harness, sql).await.0,
            "Object 'MIXED' does not exist or not authorized.",
            "{sql}"
        );
    }
}

/// One object named twice with different spellings is checked twice: the valid
/// one does not excuse the invalid one.
#[tokio::test]
async fn two_spellings_in_one_statement_are_both_checked() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    assert_eq!(
        refusal(&mut harness, "SELECT * FROM \"MiXeD\" AS a, MIXED AS b")
            .await
            .0,
        "Object 'MIXED' does not exist or not authorized."
    );
    harness
        .exec("SELECT * FROM \"MiXeD\" AS a, \"MiXeD\" AS b")
        .await;
}

/// A schema the statement creates still has to sit in a database that resolves.
#[tokio::test]
async fn a_created_schema_checks_its_database_part() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE \"MiXeDDb\"").await;
    assert_eq!(
        refusal(&mut harness, "CREATE SCHEMA MIXEDDB.s").await.0,
        "Database 'MIXEDDB' does not exist or not authorized."
    );
    harness.exec("CREATE SCHEMA \"MiXeDDb\".s").await;
}

/// A `SHOW … IN` clause names a namespace or an object depending on its own
/// keyword, so a two-part parent is not read as `schema.table`.
#[tokio::test]
async fn show_statements_are_not_read_as_schema_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness
        .exec("SHOW TABLES IN SCHEMA emulator_db.public")
        .await;
    harness.exec("SHOW COLUMNS IN TABLE \"MiXeD\"").await;
}

/// A quoted database part keeps its quotes in the message, as a quoted table does.
#[tokio::test]
async fn a_quoted_database_keeps_its_quotes() {
    let mut harness = Harness::new().await;
    assert_eq!(
        refusal(
            &mut harness,
            "SELECT * FROM \"Snowflake\".INFORMATION_SCHEMA.tables"
        )
        .await
        .0,
        "Database '\"Snowflake\"' does not exist or not authorized."
    );
}

/// An unquoted identifier has to be ASCII, so the fold never sees a name whose
/// upper case is a different string; a quoted one keeps its characters and its
/// case.
///
/// Measured on a live account: `CREATE TABLE ıd`, `straße` and `ﬀoo` are syntax
/// errors (`001003`), while `"ßtraße"` and `"İd"` are created and reported as
/// written — `SELECT * FROM "İd"` resolves, `"id"` and `"İD"` are `002003`.
#[tokio::test]
async fn an_unquoted_identifier_is_ascii_and_a_quoted_one_keeps_its_characters() {
    let mut harness = Harness::new().await;
    for sql in [
        "CREATE TABLE ıd (i INTEGER)",
        "CREATE TABLE straße (i INTEGER)",
        "CREATE TABLE ﬀoo (i INTEGER)",
    ] {
        let error = harness.try_exec(sql).await.expect_err(sql);
        assert!(matches!(error, EmulatorError::Parser(_)), "{sql}: {error}");
    }

    harness.exec("CREATE TABLE \"ßtraße\" (i INTEGER)").await;
    assert_eq!(
        rows(&harness.exec("SHOW TABLES").await)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec!["ßtraße".to_string()]
    );
    harness.exec("CREATE TABLE \"İd\" (i INTEGER)").await;
    harness.exec("SELECT * FROM \"İd\"").await;
    // A spelling of the stored name is refused by the resolution rule...
    let (message, code, state) = refusal(&mut harness, "SELECT * FROM \"İD\"").await;
    assert_eq!(message, "Object '\"İD\"' does not exist or not authorized.");
    assert_eq!((code, state), ("002003", "42S02"));
    // ...and a name nothing is stored under fails on its own path, which reports
    // the planner's message rather than Snowflake's sentence.
    harness
        .try_exec("SELECT * FROM \"id\"")
        .await
        .expect_err("nothing is stored under that key");
}

/// `DESCRIBE TABLE` answers `Table '…'`, measured on a live account; `DESCRIBE
/// VIEW` is a text rewrite into the same statement here, so it reports `Table`
/// where live reports `View`.
#[tokio::test]
async fn describe_table_labels_the_object_it_asked_for() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE spell_t (a INTEGER)").await;
    let (message, code, state) = refusal(&mut harness, "DESCRIBE TABLE \"spell_t\"").await;
    assert_eq!(
        message,
        "Table '\"spell_t\"' does not exist or not authorized."
    );
    assert_eq!((code, state), ("002003", "42S02"));
    // The stored spelling resolves, and describes.
    harness.exec("DESCRIBE TABLE spell_t").await;
}

/// Two tables whose names differ only by case coexist, and each reference reaches
/// the one it spells.
///
/// Measured on a live account: `CREATE TABLE "MiXeD"` then `CREATE TABLE MIXED`
/// both succeed, `SHOW TABLES` lists `MiXeD` and `MIXED`, and each name reads its
/// own rows. The storage key is the folded name, so the second object lives under
/// a key derived from its spelling (`catalog::collision_key`) and the resolution
/// pass points a reference at that key before the planner folds it away.
#[tokio::test]
async fn two_tables_differing_only_by_case_coexist() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"MiXeD\" VALUES (1)").await;
    harness.exec("CREATE TABLE MIXED (i INTEGER)").await;
    harness.exec("INSERT INTO MIXED VALUES (2)").await;

    // Each spelling reads its own table — unqualified, qualified, and in a join.
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM MIXED").await),
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM mixed").await),
        vec![vec!["2".to_string()]],
        "an unquoted name folds to the stored spelling"
    );
    assert_eq!(
        rows(&harness.exec("SELECT MIXED.i FROM MIXED").await),
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT \"MiXeD\".i FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(
            &harness
                .exec("SELECT MIXED.i, \"MiXeD\".i FROM MIXED, \"MiXeD\"")
                .await
        ),
        vec![vec!["2".to_string(), "1".to_string()]]
    );

    // Both are listed, under their own spelling.
    let listed = rows(
        &harness
            .exec(
                "SELECT table_name FROM information_schema.tables \
                 WHERE table_schema = 'PUBLIC' ORDER BY table_name",
            )
            .await,
    )
    .into_iter()
    .map(|row| row[0].clone())
    .collect::<Vec<_>>();
    assert_eq!(listed, vec!["MIXED".to_string(), "MiXeD".to_string()]);

    // A write, a rename-shaped alter and a clone each reach the spelled table.
    harness.exec("UPDATE MIXED SET i = 3").await;
    assert_eq!(
        rows(&harness.exec("SELECT i FROM MIXED").await),
        vec![vec!["3".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT i FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    harness.exec("ALTER TABLE MIXED ADD COLUMN j INTEGER").await;
    let altered = rows(&harness.exec("SHOW COLUMNS IN TABLE MIXED").await).len();
    let untouched = rows(&harness.exec("SHOW COLUMNS IN TABLE \"MiXeD\"").await).len();
    assert_eq!(
        altered,
        untouched + 1,
        "only the altered table gained a column"
    );
    harness.exec("CREATE TABLE clone_b CLONE MIXED").await;
    assert_eq!(
        rows(&harness.exec("SELECT i FROM clone_b").await),
        vec![vec!["3".to_string()]]
    );

    // Dropping one leaves the other, and a restore keeps them apart.
    harness.exec("DROP TABLE MIXED").await;
    assert_eq!(
        rows(&harness.exec("SELECT i FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    assert!(harness.try_exec("SELECT * FROM MIXED").await.is_err());

    let mut harness = harness.restart().await;
    assert_eq!(
        rows(&harness.exec("SELECT i FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT i FROM clone_b").await),
        vec![vec!["3".to_string()]]
    );
}

/// The same for views, and for a `COPY INTO` whose target is the second spelling.
#[tokio::test]
async fn two_views_differing_only_by_case_coexist() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE VIEW \"VwMixed\" AS SELECT 1 AS a")
        .await;
    harness.exec("CREATE VIEW VWMIXED AS SELECT 2 AS a").await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"VwMixed\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM VWMIXED").await),
        vec![vec!["2".to_string()]]
    );
    let shown = rows(&harness.exec("SHOW VIEWS").await)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    assert_eq!(shown, vec!["VWMIXED".to_string(), "VwMixed".to_string()]);

    // A `COPY INTO` writes to the table its target spells, through SQL the engine
    // generates from the resolved key.
    harness.exec("CREATE TABLE \"CopyT\" (i INTEGER)").await;
    harness.exec("CREATE TABLE COPYT (i INTEGER)").await;
    harness.exec("COPY INTO COPYT FROM (SELECT 7)").await;
    assert_eq!(
        rows(&harness.exec("SELECT i FROM COPYT").await),
        vec![vec!["7".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"CopyT\"").await),
        Vec::<Vec<String>>::new()
    );
}

/// A schema and a database still keep one object per folded name: the directory
/// name is the key and there is no spelling-derived key for a namespace.
#[tokio::test]
async fn namespaces_still_hold_one_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA \"Sch\"").await;
    assert_eq!(
        refusal(&mut harness, "CREATE SCHEMA SCH").await.0,
        "Schema 'EMULATOR_DB.sch' already exists."
    );
    harness.exec("CREATE DATABASE \"DbA\"").await;
    assert_eq!(
        refusal(&mut harness, "CREATE DATABASE DBA").await.0,
        "Database 'dba' already exists."
    );
}

/// A spelling that a `WITH` clause or a table alias declares reaches that binding,
/// not the object whose name folds to the same key.
///
/// The planner folds both to one name, so the resolution pass must leave a
/// declared spelling alone: rewriting `FROM MIXED` inside a CTE called `MIXED`
/// would read the table instead of the CTE.
#[tokio::test]
async fn a_declared_spelling_beats_a_colliding_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("CREATE TABLE MIXED (i INTEGER)").await;
    harness.exec("INSERT INTO MIXED VALUES (5)").await;

    // The CTE wins over the table, as it does for any shadowed name.
    assert_eq!(
        rows(
            &harness
                .exec("WITH MIXED AS (SELECT 3 AS i) SELECT i FROM MIXED")
                .await
        ),
        vec![vec!["3".to_string()]]
    );
    // An alias that folds onto the same spelling resolves to the derived table.
    assert_eq!(
        rows(
            &harness
                .exec("SELECT mixed.i FROM (SELECT 2 AS i) AS mixed")
                .await
        ),
        vec![vec!["2".to_string()]]
    );
    // The table itself still resolves when the statement does not shadow it.
    assert_eq!(
        rows(
            &harness
                .exec("SELECT MIXED.i, q.i FROM MIXED, (SELECT 4 AS i) q")
                .await
        ),
        vec![vec!["5".to_string(), "4".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT m.i FROM MIXED m").await),
        vec![vec!["5".to_string()]]
    );
}

/// A qualified reference reaches the table its own spelling names.
///
/// The rewrite that points a colliding reference at its storage key reads the
/// *last* part of a name: matching the first part would match `PUBLIC`, leave the
/// reference folded, and silently read the other object.
#[tokio::test]
async fn a_qualified_reference_reaches_its_own_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"MiXeD\" VALUES (1)").await;
    harness.exec("CREATE TABLE MIXED (i INTEGER)").await;
    harness.exec("INSERT INTO PUBLIC.MIXED VALUES (2)").await;

    assert_eq!(
        rows(&harness.exec("SELECT * FROM PUBLIC.MIXED").await),
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM EMULATOR_DB.PUBLIC.MIXED").await),
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(
            &harness
                .exec("SELECT * FROM EMULATOR_DB.PUBLIC.\"MiXeD\"")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
}

/// A `CREATE` into a colliding name allocates before it looks for an existing
/// object, so `IF NOT EXISTS`, `OR REPLACE` and `… AS SELECT` act on the object
/// the statement spells and not on the other spelling's.
#[tokio::test]
async fn a_create_into_a_colliding_name_acts_on_its_own_object() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE \"MiXeD\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"MiXeD\" VALUES (1)").await;

    // `IF NOT EXISTS` creates the second spelling instead of reporting success.
    harness
        .exec("CREATE TABLE IF NOT EXISTS MIXED (i INTEGER, j INTEGER)")
        .await;
    assert_eq!(
        rows(&harness.exec("SHOW COLUMNS IN TABLE MIXED").await).len(),
        2
    );
    assert_eq!(
        rows(&harness.exec("SHOW COLUMNS IN TABLE \"MiXeD\"").await).len(),
        1
    );

    // A CTAS writes into its own table, which is not the folded key's directory.
    harness.exec("CREATE TABLE \"LosA\" (i INTEGER)").await;
    harness.exec("INSERT INTO \"LosA\" VALUES (1)").await;
    harness.exec("CREATE TABLE LOSA AS SELECT 2 AS i").await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"LosA\"").await),
        vec![vec!["1".to_string()]],
        "the other spelling keeps its rows"
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM LOSA").await),
        vec![vec!["2".to_string()]]
    );

    // `OR REPLACE` replaces the spelled object and leaves the other alone.
    harness
        .exec("CREATE OR REPLACE TABLE MIXED (k INTEGER)")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM MIXED").await),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"MiXeD\"").await),
        vec![vec!["1".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// Columns
// ---------------------------------------------------------------------------

/// Measured on `sf-live`, scratch schema, `identifiers-syntax`: an unquoted
/// identifier is stored and resolved upper-cased, a quoted one keeps its
/// characters, and a reference that spells an existing column another way is
/// `000904 invalid identifier` rather than a resolution.
#[tokio::test]
async fn a_column_reference_carries_its_created_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE t (i INTEGER)").await;
    harness.exec("INSERT INTO t VALUES (1)").await;

    // `i` is stored as `I`, which is the spelling a reference has to carry.
    for sql in ["SELECT I FROM t", "SELECT i FROM t", "SELECT \"I\" FROM t"] {
        assert_eq!(
            rows(&harness.exec(sql).await),
            vec![vec!["1".to_string()]],
            "{sql}"
        );
    }
    for sql in [
        "SELECT \"i\" FROM t",
        "SELECT * FROM t WHERE \"i\" = 1",
        "SELECT * FROM t ORDER BY \"i\"",
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message, "SQL compilation error: invalid identifier '\"i\"'",
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
    // A qualified reference is echoed qualified, with the qualifier folded.
    assert_eq!(
        refusal(&mut harness, "SELECT t.\"i\" FROM t").await.0,
        "SQL compilation error: invalid identifier 'T.\"i\"'"
    );
}

/// A quoted column is a different column from an unquoted one: `q` has one
/// column, stored as `a`, which only `"a"` reaches.
#[tokio::test]
async fn a_quoted_column_is_a_different_column() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE q (\"a\" INTEGER)").await;
    harness.exec("INSERT INTO q VALUES (7)").await;

    assert_eq!(
        column_names(&harness.exec("SELECT * FROM q").await),
        vec!["a".to_string()]
    );
    assert_eq!(
        rows(&harness.exec("SELECT \"a\" FROM q").await),
        vec![vec!["7".to_string()]]
    );
    for sql in [
        "SELECT a FROM q",
        "SELECT A FROM q",
        "UPDATE q SET a = 8",
        "INSERT INTO q (a) VALUES (9)",
    ] {
        assert_eq!(
            refusal(&mut harness, sql).await.0,
            "SQL compilation error: invalid identifier 'A'",
            "{sql}"
        );
    }
    // A qualified reference is echoed with the parts the statement wrote.
    assert_eq!(
        refusal(&mut harness, "SELECT Q.A FROM q").await.0,
        "SQL compilation error: invalid identifier 'Q.A'"
    );
    harness.exec("UPDATE q SET \"a\" = 8").await;
    harness.exec("INSERT INTO q (\"a\") VALUES (9)").await;
    assert_eq!(
        rows(&harness.exec("SELECT \"a\" FROM q ORDER BY \"a\"").await),
        vec![vec!["8".to_string()], vec!["9".to_string()]]
    );
}

/// An assignment target is a column reference: it resolves by the spelling the
/// column was created under, and it reaches that column whether it is written
/// upper case, qualified, or qualified by an alias.
#[tokio::test]
async fn an_update_target_is_resolved_by_its_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE upd (c INTEGER, \"d\" INTEGER)")
        .await;
    harness.exec("INSERT INTO upd VALUES (1, 2)").await;

    // Each step leaves the pair it expects to read back, so a target that
    // missed its column shows up as the previous value.
    for (sql, c, d) in [
        ("UPDATE upd SET C = 3", "3", "2"),
        ("UPDATE upd SET upd.c = 4", "4", "2"),
        ("UPDATE upd SET UPD.C = 5", "5", "2"),
        ("UPDATE upd AS x SET X.C = 6", "6", "2"),
        ("UPDATE upd SET \"d\" = 7", "6", "7"),
        ("UPDATE upd SET UPD.\"d\" = 8", "6", "8"),
    ] {
        harness.exec(sql).await;
        assert_eq!(
            rows(&harness.exec("SELECT c, \"d\" FROM upd").await),
            vec![vec![c.to_string(), d.to_string()]],
            "{sql}"
        );
    }
    // The quoted column is reached by its own spelling only, so an unquoted
    // upper-case target is the near miss any other position refuses.
    assert_eq!(
        refusal(&mut harness, "UPDATE upd SET D = 9").await.0,
        "SQL compilation error: invalid identifier 'D'"
    );
}

/// `UPDATE … FROM` generates its own query, and the qualifier it writes beside
/// the old values has to carry the statement's quoting: an unquoted `UFQ_TGT`
/// or `T` folds onto the relation, while a quoted `"T"` keeps its case.
#[tokio::test]
async fn an_update_from_target_qualifier_keeps_its_quoting() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE ufq_tgt (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("CREATE TABLE ufq_src (id INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO ufq_tgt VALUES (1, 0), (2, 0)")
        .await;
    harness
        .exec("INSERT INTO ufq_src VALUES (1, 10), (2, 20)")
        .await;

    for sql in [
        // The target and its qualifier written upper case, with the assigned
        // column unqualified.
        "UPDATE UFQ_TGT SET v = s.v FROM ufq_src s WHERE UFQ_TGT.id = s.id",
        // ... and qualified in the assignment as well.
        "UPDATE UFQ_TGT SET UFQ_TGT.v = s.v FROM ufq_src s WHERE UFQ_TGT.id = s.id",
        // An upper-case alias, unquoted.
        "UPDATE ufq_tgt AS T SET T.v = s.v FROM ufq_src s WHERE T.id = s.id",
        // A quoted alias is exact and keeps its case.
        "UPDATE ufq_tgt AS \"T\" SET \"T\".v = s.v FROM ufq_src s WHERE \"T\".id = s.id",
    ] {
        harness.exec("UPDATE ufq_tgt SET v = 0").await;
        harness.exec(sql).await;
        assert_eq!(
            rows(&harness.exec("SELECT v FROM ufq_tgt ORDER BY id").await),
            vec![vec!["10".to_string()], vec!["20".to_string()]],
            "{sql}"
        );
    }
}

/// Two spellings that fold onto one key are two columns: `a` is stored as `A` and
/// `"a"` as `a`, and both are addressable at once.
#[tokio::test]
async fn two_column_spellings_of_one_key_coexist() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE duo (a INTEGER, \"a\" INTEGER)")
        .await;
    harness.exec("INSERT INTO duo VALUES (1, 2)").await;

    assert_eq!(
        column_names(&harness.exec("SELECT * FROM duo").await),
        vec!["A".to_string(), "a".to_string()]
    );
    assert_eq!(
        rows(&harness.exec("SELECT a, \"a\" FROM duo").await),
        vec![vec!["1".to_string(), "2".to_string()]]
    );
    // Each spelling reaches its own column, in a predicate and in a write.
    assert_eq!(
        rows(&harness.exec("SELECT \"a\" FROM duo WHERE a = 1").await),
        vec![vec!["2".to_string()]]
    );
    harness.exec("UPDATE duo SET \"a\" = 20 WHERE a = 1").await;
    harness
        .exec("INSERT INTO duo (\"a\", A) VALUES (5, 6)")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM duo ORDER BY A").await),
        vec![
            vec!["1".to_string(), "20".to_string()],
            vec!["6".to_string(), "5".to_string()],
        ]
    );

    // The same name twice is still one column twice.
    assert_eq!(
        refusal(&mut harness, "CREATE TABLE duo2 (a INTEGER, \"A\" INTEGER)")
            .await
            .0,
        "SQL compilation error: duplicate column name 'A'"
    );
}

/// An alias is not a column, so a reference that spells one another way is
/// refused as the column it would have to be.
#[tokio::test]
async fn a_projection_alias_is_resolved_by_its_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("SELECT 1 AS i ORDER BY i").await;
    harness.exec("SELECT 1 AS \"i\" ORDER BY \"i\"").await;
    assert_eq!(
        refusal(&mut harness, "SELECT 1 AS \"i\" ORDER BY i")
            .await
            .0,
        "SQL compilation error: invalid identifier 'I'"
    );
}

/// Reading a relation's columns to resolve a reference creates nothing: a
/// statement that names a namespace the session does not have is refused, and it
/// stays absent for the next one.
#[tokio::test]
async fn resolving_a_reference_creates_no_namespace() {
    let mut harness = Harness::new().await;
    for sql in [
        "CREATE TABLE no_such_db.no_such_schema.t (a INTEGER)",
        "SELECT a FROM no_such_db.no_such_schema.t",
        "INSERT INTO no_such_db.no_such_schema.t (a) VALUES (1)",
        "UPDATE no_such_db.no_such_schema.t SET a = 1",
    ] {
        assert!(
            harness.try_exec(sql).await.is_err(),
            "{sql} resolved against a namespace that does not exist"
        );
    }
}

/// A wildcard over an aliased table keeps the stored display spelling of every
/// column. The plan's qualifier is the alias, so the result layer has to reach
/// the scan to recover the declared column instead of folding its key.
#[tokio::test]
async fn a_qualified_wildcard_keeps_the_stored_column_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE wmixed (\"MiXeD\" INTEGER, plain INTEGER)")
        .await;
    harness.exec("INSERT INTO wmixed VALUES (9, 1)").await;

    let expected = vec!["MiXeD".to_string(), "PLAIN".to_string()];
    for sql in [
        "SELECT * FROM wmixed",
        "SELECT * FROM wmixed t",
        "SELECT t.* FROM wmixed t",
    ] {
        assert_eq!(column_names(&harness.exec(sql).await), expected, "{sql}");
    }

    harness
        .exec("CREATE TABLE wcoll (a INTEGER, \"a\" INTEGER)")
        .await;
    harness.exec("INSERT INTO wcoll VALUES (1, 2)").await;
    assert_eq!(
        column_names(&harness.exec("SELECT x.* FROM wcoll x").await),
        vec!["A".to_string(), "a".to_string()]
    );

    harness
        .exec("CREATE TABLE wctas AS SELECT t.* FROM wmixed t")
        .await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM wctas").await),
        expected
    );
}

/// A join's output schema keeps each side's qualifier, so a wildcard over an
/// aliased join still finds the declared display spelling on the right side.
#[tokio::test]
async fn a_join_keeps_the_stored_column_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE jleft (\"MiXeD\" INTEGER, plain INTEGER)")
        .await;
    harness
        .exec("CREATE TABLE jright (a INTEGER, \"a\" INTEGER)")
        .await;
    harness.exec("INSERT INTO jleft VALUES (9, 1)").await;
    harness.exec("INSERT INTO jright VALUES (1, 2)").await;

    for sql in [
        "SELECT t.* FROM jleft t, jright u",
        "SELECT t.* FROM jleft t JOIN jright u ON t.plain = u.a",
        "SELECT t.* FROM jleft t LEFT JOIN jright u ON t.plain = u.a",
    ] {
        assert_eq!(
            column_names(&harness.exec(sql).await),
            vec!["MiXeD".to_string(), "PLAIN".to_string()],
            "{sql}"
        );
    }
    assert_eq!(
        column_names(
            &harness
                .exec("SELECT x.* FROM jright x JOIN jleft t ON 1 = 1")
                .await,
        ),
        vec!["A".to_string(), "a".to_string()]
    );
    // Same output name on both sides: the qualifier picks the right declared
    // column, so the quoted `"a"` is not reported with the unquoted `a`'s name.
    harness.exec("CREATE TABLE jsame_left (a INTEGER)").await;
    harness
        .exec("CREATE TABLE jsame_right (\"a\" INTEGER)")
        .await;
    harness.exec("INSERT INTO jsame_left VALUES (1)").await;
    harness.exec("INSERT INTO jsame_right VALUES (2)").await;
    assert_eq!(
        column_names(
            &harness
                .exec("SELECT l.a, r.\"a\" FROM jsame_left l JOIN jsame_right r ON 1 = 1")
                .await,
        ),
        vec!["A".to_string(), "a".to_string()]
    );
}

/// A numeric set operation keeps the common type from the union schema but
/// reports the quoted column spelling from its leftmost branch.
#[tokio::test]
async fn a_set_operation_keeps_the_stored_column_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE union_src (\"MiXeD\" INTEGER, plain INTEGER)")
        .await;
    harness.exec("INSERT INTO union_src VALUES (9, 1)").await;

    let expected = vec!["MiXeD".to_string(), "PLAIN".to_string()];
    for sql in [
        "SELECT * FROM union_src UNION ALL SELECT * FROM union_src",
        "SELECT * FROM union_src UNION SELECT * FROM union_src",
        "SELECT \"MiXeD\" FROM union_src UNION ALL SELECT 1.5",
    ] {
        let names = column_names(&harness.exec(sql).await);
        if sql.ends_with("1.5") {
            assert_eq!(names, vec!["MiXeD".to_string()], "{sql}");
        } else {
            assert_eq!(names, expected, "{sql}");
        }
    }
}

/// References inside a derived table or CTE resolve against the output spelling
/// of that level, and a wrong spelling is refused instead of reaching the
/// planner.
#[tokio::test]
async fn column_references_resolve_through_derived_tables_and_ctes() {
    let mut harness = Harness::new().await;
    for sql in [
        "WITH mixed AS (SELECT 1 AS \"i\") SELECT \"i\" FROM mixed",
        "SELECT \"i\" FROM (SELECT 1 AS \"i\") mixed",
        "WITH mixed(\"i\") AS (SELECT 1) SELECT \"i\" FROM mixed",
        "WITH mixed(i) AS (SELECT 1) SELECT i FROM mixed",
        "SELECT i FROM (SELECT 1 AS \"x\") q(i)",
    ] {
        harness.exec(sql).await;
    }
    for (sql, echo) in [
        ("WITH mixed AS (SELECT 1 AS \"i\") SELECT i FROM mixed", "I"),
        ("SELECT i FROM (SELECT 1 AS \"i\") mixed", "I"),
        ("SELECT \"i\" FROM (SELECT 1 AS i) mixed", "\"i\""),
        ("WITH mixed(\"i\") AS (SELECT 1) SELECT i FROM mixed", "I"),
        ("SELECT i FROM (SELECT 1 AS \"x\") q(\"i\")", "I"),
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("SQL compilation error: invalid identifier '{echo}'"),
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
}

/// A view's own body resolves at creation and its output columns resolve in the
/// query that reads it.
#[tokio::test]
async fn column_references_resolve_through_views() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE vt (\"MiXeD\" INTEGER)").await;
    harness.exec("INSERT INTO vt VALUES (5)").await;
    harness
        .exec("CREATE VIEW v_mix AS SELECT \"MiXeD\" FROM vt")
        .await;
    harness.exec("CREATE VIEW v_i AS SELECT 1 AS \"i\"").await;
    harness
        .exec("CREATE VIEW v_list (\"MiXeD\") AS SELECT 1")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT \"MiXeD\" FROM v_mix").await),
        vec![vec!["5".to_string()]]
    );
    for (sql, echo) in [
        ("SELECT MiXeD FROM v_mix", "MIXED"),
        ("SELECT mixed FROM v_mix", "MIXED"),
        ("SELECT i FROM v_i", "I"),
        ("SELECT mixed FROM v_list", "MIXED"),
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("SQL compilation error: invalid identifier '{echo}'"),
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
}

/// `FLATTEN` and a `VALUES` derived table expose Snowflake's output names; a
/// wrong spelling of one is an invalid identifier.
#[tokio::test]
async fn column_references_resolve_table_functions_and_values() {
    let mut harness = Harness::new().await;
    for sql in [
        "SELECT seq FROM TABLE(FLATTEN(input => [1, 2]))",
        "SELECT SeQ FROM TABLE(FLATTEN(input => [1, 2]))",
        "SELECT \"SEQ\" FROM TABLE(FLATTEN(input => [1, 2]))",
        "SELECT column1 FROM (VALUES (1)) v",
        "SELECT \"COLUMN1\" FROM (VALUES (1)) v",
    ] {
        harness.exec(sql).await;
    }
    for (sql, echo) in [
        (
            "SELECT \"seq\" FROM TABLE(FLATTEN(input => [1, 2]))",
            "\"seq\"",
        ),
        ("SELECT \"column1\" FROM (VALUES (1)) v", "\"column1\""),
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("SQL compilation error: invalid identifier '{echo}'"),
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
}

/// A `MERGE`'s `ON` and `WHEN` clauses name the target and the source together,
/// so each reference resolves by the spelling its column was created under.
#[tokio::test]
async fn merge_clauses_resolve_by_column_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE mt (id INTEGER, \"MiXeD\" INTEGER)")
        .await;
    harness
        .exec("CREATE TABLE ms (id INTEGER, \"MiXeD\" INTEGER)")
        .await;
    harness.exec("INSERT INTO ms VALUES (1, 10)").await;

    for sql in [
        "MERGE INTO mt USING ms ON mt.id = ms.id \
         WHEN MATCHED THEN UPDATE SET \"MiXeD\" = ms.\"MiXeD\"",
        "MERGE INTO mt USING (SELECT 1 AS id, 2 AS \"MiXeD\") ms \
         ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET \"MiXeD\" = ms.\"MiXeD\"",
    ] {
        harness.exec(sql).await;
    }
    assert_eq!(
        refusal(
            &mut harness,
            "MERGE INTO mt USING ms ON mt.id = ms.id \
             WHEN MATCHED THEN UPDATE SET \"MiXeD\" = ms.mixed",
        )
        .await
        .0,
        "SQL compilation error: invalid identifier 'MS.MIXED'"
    );
    assert_eq!(
        refusal(
            &mut harness,
            "MERGE INTO mt USING (SELECT 1 AS id, 2 AS \"i\") ms \
             ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET \"MiXeD\" = ms.i",
        )
        .await
        .0,
        "SQL compilation error: invalid identifier 'MS.I'"
    );
}

/// `ALTER TABLE`'s column operations compare the spelling the statement wrote
/// with the stored display name, never the folded key.
#[tokio::test]
async fn alter_column_operations_match_the_stored_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE alt (id INTEGER, \"b\" INTEGER)")
        .await;
    let (message, code, state) =
        refusal(&mut harness, "ALTER TABLE alt RENAME COLUMN b TO c").await;
    assert_eq!(
        message,
        "SQL compilation error:\nObject 'B' does not exist or not authorized."
    );
    assert_eq!((code, state), ("002001", "02000"));
    harness
        .exec("ALTER TABLE alt RENAME COLUMN \"b\" TO \"c\"")
        .await;
    let described = rows(&harness.exec("DESCRIBE TABLE alt").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        vec!["ID", "c"]
    );

    harness
        .exec("CREATE TABLE alt2 (id INTEGER, \"b\" INTEGER)")
        .await;
    let (message, code, state) = refusal(&mut harness, "ALTER TABLE alt2 DROP COLUMN b").await;
    assert_eq!(message, "SQL compilation error:\ncolumn 'B' does not exist");
    assert_eq!((code, state), ("001431", "42601"));
    harness.exec("ALTER TABLE alt2 DROP COLUMN \"b\"").await;

    harness
        .exec("CREATE TABLE alt3 (id INTEGER, \"b\" INTEGER)")
        .await;
    for sql in [
        "ALTER TABLE alt3 ALTER COLUMN b SET DATA TYPE VARCHAR(10)",
        "ALTER TABLE alt3 ALTER COLUMN b DROP NOT NULL",
        "ALTER TABLE alt3 ALTER COLUMN b SET DEFAULT 1",
        "ALTER TABLE alt3 ALTER COLUMN b COMMENT 'x'",
        "ALTER TABLE alt3 ALTER COLUMN b UNSET COMMENT",
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message, "SQL compilation error: invalid identifier 'B'",
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
    harness
        .exec("ALTER TABLE alt3 ALTER COLUMN \"b\" COMMENT 'x'")
        .await;

    harness.exec("CREATE TABLE alt4 (a INTEGER)").await;
    let (message, code, state) =
        refusal(&mut harness, "ALTER TABLE alt4 ADD COLUMN A INTEGER").await;
    assert_eq!(message, "SQL compilation error:\ncolumn 'A' already exists");
    assert_eq!((code, state), ("001430", "42601"));
    harness
        .exec("ALTER TABLE alt4 ADD COLUMN \"a\" INTEGER")
        .await;
    // `"b"` exists; `ADD COLUMN IF NOT EXISTS b` asks for `B`, a new spelling.
    harness.exec("CREATE TABLE alt5 (\"b\" INTEGER)").await;
    harness
        .exec("ALTER TABLE alt5 ADD COLUMN IF NOT EXISTS b INTEGER")
        .await;
    let described = rows(&harness.exec("DESCRIBE TABLE alt5").await);
    assert_eq!(
        described
            .iter()
            .map(|row| row[0].as_str())
            .collect::<Vec<_>>(),
        vec!["b", "B"]
    );
}

/// A reference whose spelling reaches nothing in a fully readable level is
/// `000904 invalid identifier` with the same echo a near miss uses, while a
/// correlated reference still binds to its enclosing query.
#[tokio::test]
async fn an_unknown_column_reference_is_an_invalid_identifier() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE st (a INTEGER, \"MiXeD\" INTEGER)")
        .await;
    harness.exec("INSERT INTO st VALUES (1, 2)").await;
    for (sql, echo) in [
        ("SELECT no_such FROM st", "NO_SUCH"),
        ("SELECT st.no_such FROM st", "ST.NO_SUCH"),
        ("SELECT \"no_such\" FROM st", "\"no_such\""),
        ("SELECT 1 AS a ORDER BY b", "B"),
        ("SELECT a FROM st WHERE nope = 1", "NOPE"),
        ("SELECT missing", "MISSING"),
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("SQL compilation error: invalid identifier '{echo}'"),
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
    assert_eq!(
        rows(
            &harness
                .exec("SELECT a FROM st WHERE EXISTS (SELECT 1 FROM st s WHERE s.a = st.a)")
                .await
        ),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT 1 AS z FROM st WHERE z = 1").await),
        vec![vec!["1".to_string()]]
    );
}

/// A repeated bare column reports its declared display spelling, not the
/// rendered AST text of the reference (which carries quotes and folds case).
#[tokio::test]
async fn a_repeated_quoted_column_reports_the_stored_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE repq (\"a\" INTEGER, \"MiXeD\" INTEGER)")
        .await;
    harness.exec("INSERT INTO repq VALUES (7, 9)").await;
    assert_eq!(
        column_names(&harness.exec("SELECT \"a\", \"a\" FROM repq").await),
        vec!["a".to_string(), "a".to_string()]
    );
    assert_eq!(
        column_names(&harness.exec("SELECT \"MiXeD\", \"MiXeD\" FROM repq").await),
        vec!["MiXeD".to_string(), "MiXeD".to_string()]
    );
    assert_eq!(
        column_names(
            &harness
                .exec("SELECT repq.\"MiXeD\", \"MiXeD\" FROM repq")
                .await
        ),
        vec!["MiXeD".to_string(), "MiXeD".to_string()]
    );
}

/// `CREATE TABLE AS` and a view body keep the stored spelling through the
/// rewrite chain, and an expression over a quoted column reports Snowflake's
/// folded text (`MAX("MIXED")`), as a live account does.
#[tokio::test]
async fn ctas_and_view_bodies_keep_the_stored_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE cv (a INTEGER, \"MiXeD\" INTEGER)")
        .await;
    harness.exec("INSERT INTO cv VALUES (1, 5)").await;
    harness
        .exec("CREATE TABLE ctas1 AS SELECT \"MiXeD\", a FROM cv")
        .await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM ctas1").await),
        vec!["MiXeD".to_string(), "A".to_string()]
    );
    harness
        .exec("CREATE TABLE ctas2 AS SELECT \"MiXeD\" AS \"Out Col\" FROM cv")
        .await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM ctas2").await),
        vec!["Out Col".to_string()]
    );
    harness
        .exec("CREATE TABLE ctas3 AS SELECT * FROM (SELECT 1 AS \"MiXeD\") q")
        .await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM ctas3").await),
        vec!["MiXeD".to_string()]
    );
    harness.exec("CREATE TABLE dt (d VARCHAR(20))").await;
    harness.exec("INSERT INTO dt VALUES ('2020-01-02')").await;
    harness
        .exec(
            "CREATE VIEW vrew AS SELECT DATE_TRUNC('month', TO_DATE(d)) AS m, \
             IFF(1 = 1, 'a', 'b') AS f FROM dt",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM vrew").await),
        vec![vec!["2020-01-01".to_string(), "a".to_string()]]
    );
    assert_eq!(
        column_names(&harness.exec("SELECT MAX(\"MiXeD\") FROM cv").await),
        vec!["MAX(\"MIXED\")".to_string()]
    );
}

/// A column whose name is also a date-part keyword still resolves by its
/// spelling: only the part argument inside a date function is skipped.
#[tokio::test]
async fn a_date_part_keyword_as_a_column_still_resolves_by_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE kw (\"day\" INTEGER)").await;
    harness.exec("INSERT INTO kw VALUES (42)").await;
    harness.exec("CREATE TABLE kwplain (a INTEGER)").await;

    assert_eq!(
        rows(&harness.exec("SELECT \"day\" FROM kw").await),
        vec![vec!["42".to_string()]]
    );
    for (sql, echo) in [
        ("SELECT day FROM kw", "DAY"),
        ("SELECT DAY FROM kw", "DAY"),
        ("SELECT day FROM kwplain", "DAY"),
    ] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message,
            format!("SQL compilation error: invalid identifier '{echo}'"),
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
    harness
        .exec("SELECT DATEADD(day, 1, DATE '2024-01-01')")
        .await;
    harness
        .exec("SELECT DATE_PART(year, DATE '2024-02-15')")
        .await;
    harness
        .exec("SELECT DATE_PART(year FROM DATE '2024-02-15')")
        .await;
}

/// A view over a bare quoted lowercase column reports that lowercase spelling,
/// so the quoted reference works and the unquoted spelling is a near miss.
#[tokio::test]
async fn a_view_keeps_a_bare_quoted_lowercase_column_spelling() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE vql_src (\"a\" INTEGER)").await;
    harness.exec("INSERT INTO vql_src VALUES (7)").await;
    harness
        .exec("CREATE VIEW vql AS SELECT \"a\" FROM vql_src")
        .await;
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM vql").await),
        vec!["a".to_string()]
    );
    assert_eq!(
        rows(&harness.exec("SELECT \"a\" FROM vql").await),
        vec![vec!["7".to_string()]]
    );
    for sql in ["SELECT a FROM vql", "SELECT A FROM vql"] {
        let (message, code, state) = refusal(&mut harness, sql).await;
        assert_eq!(
            message, "SQL compilation error: invalid identifier 'A'",
            "{sql}"
        );
        assert_eq!((code, state), ("000904", "42000"), "{sql}");
    }
}

/// A quoted JSON bracket key is an object field, while an unquoted one is a
/// column reference and must refuse an unknown name.
#[tokio::test]
async fn json_bracket_keys_resolve_unquoted_identifiers() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE jb (v VARIANT)").await;
    harness
        .exec("INSERT INTO jb SELECT OBJECT_CONSTRUCT('a', 1)")
        .await;
    harness.exec("SELECT v[\"a b\"] FROM jb").await;
    harness.exec("SELECT v['a b'] FROM jb").await;
    let (message, code, state) = refusal(&mut harness, "SELECT v[a] FROM jb").await;
    assert_eq!(message, "SQL compilation error: invalid identifier 'A'");
    assert_eq!((code, state), ("000904", "42000"));
}

/// A quoted identifier holding two adjacent double quotes keeps both across
/// the planner's text boundary.
///
/// `Display` writes the pair once (`EscapeQuotedString` takes it for an
/// already-escaped quote), so `SELECT 1 AS "a""""b"` named the column `a"b`
/// here while a live account names it `a""b`.
#[tokio::test]
async fn a_projection_alias_holding_two_adjacent_quotes_survives_planning() {
    let mut harness = Harness::new().await;

    let result = harness.exec(r#"SELECT 1 AS "a""""b""#).await;
    assert_eq!(column_names(&result), vec!["a\"\"b".to_string()]);

    let result = harness
        .exec(r#"SELECT "q"."a""""b" FROM (SELECT 1 AS "a""""b") AS "q""#)
        .await;
    assert_eq!(column_names(&result), vec!["a\"\"b".to_string()]);
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);

    let result = harness
        .exec(r#"WITH "c""""t" AS (SELECT 1 AS "a""""b") SELECT * FROM "c""""t""#)
        .await;
    assert_eq!(column_names(&result), vec!["a\"\"b".to_string()]);
    assert_eq!(rows(&result), vec![vec!["1".to_string()]]);

    // An expression's own name carries the quoted identifier as text.
    let result = harness
        .exec(r#"SELECT "a""""b" + 1 FROM (SELECT 1 AS "a""""b")"#)
        .await;
    assert_eq!(column_names(&result), vec!["\"A\"\"\"\"B\" + 1".to_string()]);
    assert_eq!(rows(&result), vec![vec!["2".to_string()]]);
}

/// The same value as a table name, a column name, an `INSERT` column, an
/// `UPDATE` target and a `USING` column.
#[tokio::test]
async fn a_table_and_column_name_holding_two_adjacent_quotes_survive_planning() {
    let mut harness = Harness::new().await;
    harness
        .exec(r#"CREATE TABLE "t""""x" ("c""""y" INTEGER)"#)
        .await;
    harness
        .exec(r#"INSERT INTO "t""""x" ("c""""y") VALUES (7)"#)
        .await;
    harness.exec(r#"UPDATE "t""""x" SET "c""""y" = 8"#).await;
    let result = harness.exec(r#"SELECT "c""""y" FROM "t""""x""#).await;
    assert_eq!(column_names(&result), vec!["c\"\"y".to_string()]);
    assert_eq!(rows(&result), vec![vec!["8".to_string()]]);

    let result = harness
        .exec(r#"SELECT a."c""""y" FROM "t""""x" AS a JOIN "t""""x" AS b USING ("c""""y")"#)
        .await;
    assert_eq!(column_names(&result), vec!["c\"\"y".to_string()]);
    assert_eq!(rows(&result), vec![vec!["8".to_string()]]);
}

/// The same value through `CREATE TABLE AS` and a stored view body, both of
/// which render the statement to text before planning it again.
#[tokio::test]
async fn a_stored_column_holding_two_adjacent_quotes_survives_planning() {
    let mut harness = Harness::new().await;
    harness
        .exec(r#"CREATE TABLE ctas AS SELECT 1 AS "a""""b""#)
        .await;
    let result = harness.exec("SELECT * FROM ctas").await;
    assert_eq!(column_names(&result), vec!["a\"\"b".to_string()]);

    harness
        .exec(r#"CREATE VIEW vv AS SELECT 1 AS "a""""b""#)
        .await;
    let result = harness.exec("SELECT * FROM vv").await;
    assert_eq!(column_names(&result), vec!["a\"\"b".to_string()]);
}
