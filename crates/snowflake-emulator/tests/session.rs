//! Session-manager semantics: token validation, renewal, expiry, eviction, and
//! the per-session lifetime of temporary tables.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use snowflake_emulator::catalog::{CatalogStore, TEMP_ROOT};
use snowflake_emulator::config::SnowflakeConfig;
use snowflake_emulator::engine::session::Session;
use snowflake_emulator::engine::{Engine, ExecuteRequest};
use snowflake_emulator::error::EmulatorError;
use snowflake_emulator::model::result::QueryResult;
use snowflake_emulator::service::session::SessionManager;
use tempfile::TempDir;

struct Harness {
    _dir: TempDir,
    catalog: Arc<CatalogStore>,
    engine: Arc<Engine>,
    manager: Arc<SessionManager>,
}

async fn harness(
    max_sessions: usize,
    idle_timeout: Option<Duration>,
    max_lifetime: Option<Duration>,
) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(CatalogStore::open(dir.path().join("data")).await.unwrap());
    catalog.ensure_database("emulator_db").await.unwrap();
    catalog
        .ensure_schema("emulator_db", "public")
        .await
        .unwrap();
    let engine = Arc::new(Engine::new(Arc::clone(&catalog)));
    let manager = Arc::new(SessionManager::new(
        Arc::clone(&catalog),
        SnowflakeConfig::default(),
        max_sessions,
        idle_timeout,
        max_lifetime,
    ));
    Harness {
        _dir: dir,
        catalog,
        engine,
        manager,
    }
}

impl Harness {
    async fn exec(&self, session: &mut Session, sql: &str) -> Result<QueryResult, EmulatorError> {
        self.engine
            .execute(
                session,
                ExecuteRequest {
                    sql,
                    bindings: None,
                    describe_only: false,
                    multi_statement_count: None,
                    timezone: None,
                },
            )
            .await
    }

    fn temp_dirs(&self) -> Vec<PathBuf> {
        let root = self.catalog.root().join(TEMP_ROOT);
        std::fs::read_dir(root)
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[tokio::test]
async fn unknown_session_token_is_rejected() {
    let harness = harness(0, None, None).await;
    let error = match harness.manager.acquire("not-a-real-token").await {
        Ok(_) => panic!("unknown token must not create a session"),
        Err(error) => error,
    };
    assert!(matches!(error, EmulatorError::SessionExpired));
    assert_eq!(error.code(), "390112");
    assert_eq!(error.sql_state(), "08001");
}

#[tokio::test]
async fn close_drops_the_temp_tables_of_that_session() {
    let harness = harness(0, None, None).await;
    let mut session = harness.manager.create().await.unwrap();
    let token = session.token.clone();
    harness
        .exec(&mut session, "CREATE TEMPORARY TABLE t (a INT)")
        .await
        .unwrap();
    harness
        .exec(&mut session, "INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    assert_eq!(harness.temp_dirs().len(), 1);
    drop(session);

    assert!(harness.manager.close(&token).await);
    assert!(harness.temp_dirs().is_empty());
    assert!(harness.manager.acquire(&token).await.is_err());
}

#[tokio::test]
async fn renew_rotates_the_token_and_keeps_temporary_tables() {
    let harness = harness(0, None, None).await;
    let mut session = harness.manager.create().await.unwrap();
    let old_token = session.token.clone();
    let master_token = session.master_token.clone();
    harness
        .exec(&mut session, "CREATE TEMPORARY TABLE kept (a INT)")
        .await
        .unwrap();
    harness
        .exec(&mut session, "INSERT INTO kept VALUES (42)")
        .await
        .unwrap();
    drop(session);

    let (new_token, mut renewed) = harness
        .manager
        .renew(&master_token, Some(&old_token))
        .await
        .unwrap();
    assert_ne!(new_token, old_token);
    assert_eq!(renewed.master_token, master_token);
    assert!(harness.manager.acquire(&old_token).await.is_err());

    let result = harness
        .exec(&mut renewed, "SELECT a FROM kept")
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 1);
    drop(renewed);

    // The master token is stable, so a second renewal still works.
    let (second_token, second) = harness
        .manager
        .renew(&master_token, Some(&new_token))
        .await
        .unwrap();
    assert_ne!(second_token, new_token);
    drop(second);
}

#[tokio::test]
async fn idle_sessions_are_reaped_with_their_temp_tables() {
    let harness = harness(0, Some(Duration::from_millis(20)), None).await;
    let token = {
        let mut session = harness.manager.create().await.unwrap();
        let token = session.token.clone();
        harness
            .exec(&mut session, "CREATE TEMPORARY TABLE expired (a INT)")
            .await
            .unwrap();
        token
    };
    assert_eq!(harness.temp_dirs().len(), 1);

    tokio::time::sleep(Duration::from_millis(60)).await;
    harness.manager.reap_idle().await;

    assert!(harness.manager.acquire(&token).await.is_err());
    assert!(harness.temp_dirs().is_empty());
}

#[tokio::test]
async fn capacity_eviction_rejects_the_evicted_token() {
    let harness = harness(1, None, None).await;
    let mut first = harness.manager.create().await.unwrap();
    let first_token = first.token.clone();
    harness
        .exec(&mut first, "CREATE TEMPORARY TABLE evicted (a INT)")
        .await
        .unwrap();
    drop(first);
    assert_eq!(harness.temp_dirs().len(), 1);

    let second = harness.manager.create().await.unwrap();
    let second_token = second.token.clone();
    drop(second);

    assert!(harness.manager.acquire(&first_token).await.is_err());
    assert!(harness.manager.acquire(&second_token).await.is_ok());
    assert!(harness.temp_dirs().is_empty());
}

#[tokio::test]
async fn ephemeral_sessions_do_not_share_temporary_tables() {
    let harness = harness(0, None, None).await;
    let mut first = harness.manager.ephemeral().await.unwrap();
    harness
        .exec(&mut first, "CREATE TEMPORARY TABLE private (a INT)")
        .await
        .unwrap();
    let mut second = harness.manager.ephemeral().await.unwrap();
    let error = harness
        .exec(&mut second, "SELECT * FROM private")
        .await
        .unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("not found")
            || error.to_string().contains("private"),
        "unexpected error: {error}"
    );
    drop(first);
    drop(second);
    assert!(harness.temp_dirs().is_empty());
}

#[tokio::test]
async fn quoted_identifiers_cannot_escape_the_storage_root() {
    let harness = harness(0, None, None).await;
    let mut session = harness.manager.create().await.unwrap();
    for sql in [
        "CREATE OR REPLACE TABLE \"../../../escape_perm\" (a INT)",
        "CREATE TEMPORARY TABLE \"../../../../escape_temp\" (a INT)",
        "CREATE DATABASE \"../escape_db\"",
    ] {
        let error = harness.exec(&mut session, sql).await.unwrap_err();
        assert!(
            matches!(error, EmulatorError::InvalidIdentifier(_)),
            "{sql}: {error}"
        );
    }
    // The temp root must exist before a traversal drop can resolve; make one
    // in the same multi-statement so the old bug would have deleted the victim.
    let error = harness
        .exec(
            &mut session,
            "CREATE TEMPORARY TABLE seed (a INT); DROP DATABASE \"../../victim\"",
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, EmulatorError::InvalidIdentifier(_)),
        "{error}"
    );

    let storage = harness.catalog.root();
    let parent = storage.parent().unwrap();
    assert!(!parent.join("escape_perm").exists());
    assert!(!storage.join("escape_temp").exists());
    assert!(!storage.join("escape_db").exists());
    assert!(!storage.join("victim").exists());
}

#[tokio::test]
async fn absolute_lifetime_expires_even_after_renewal() {
    let harness = harness(0, None, Some(Duration::from_millis(30))).await;
    let mut session = harness.manager.create().await.unwrap();
    let master_token = session.master_token.clone();
    let token = session.token.clone();
    harness
        .exec(&mut session, "CREATE TEMPORARY TABLE cap (a INT)")
        .await
        .unwrap();
    drop(session);

    tokio::time::sleep(Duration::from_millis(60)).await;
    // Renewal cannot extend the absolute lifetime.
    assert!(
        harness
            .manager
            .renew(&master_token, Some(&token))
            .await
            .is_err()
    );
    assert!(harness.manager.acquire(&token).await.is_err());
    harness.manager.reap_idle().await;
    assert!(harness.temp_dirs().is_empty());
}

#[tokio::test]
async fn dropping_a_database_drops_other_idle_sessions_temp_tables() {
    let harness = harness(0, None, None).await;
    let mut owner = harness.manager.create().await.unwrap();
    let owner_token = owner.token.clone();
    let mut other = harness.manager.create().await.unwrap();
    harness
        .exec(&mut owner, "CREATE DATABASE drop_db")
        .await
        .unwrap();
    harness
        .exec(
            &mut owner,
            "CREATE TEMPORARY TABLE drop_db.PUBLIC.t (a INT)",
        )
        .await
        .unwrap();
    // The owner is idle (no lease) when the other session drops the database.
    drop(owner);
    harness
        .exec(&mut other, "DROP DATABASE drop_db")
        .await
        .unwrap();
    let mut owner = harness.manager.acquire(&owner_token).await.unwrap();
    let error = harness
        .exec(&mut owner, "SELECT * FROM drop_db.PUBLIC.t")
        .await
        .unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("not found")
            || error.to_string().contains("drop_db.public.t"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn dropping_a_database_does_not_delete_an_active_sessions_temp_tables() {
    let harness = harness(0, None, None).await;
    let mut owner = harness.manager.create().await.unwrap();
    let owner_token = owner.token.clone();
    harness
        .exec(&mut owner, "CREATE DATABASE drop_db")
        .await
        .unwrap();
    harness
        .exec(
            &mut owner,
            "CREATE TEMPORARY TABLE drop_db.PUBLIC.t (a INT)",
        )
        .await
        .unwrap();
    harness
        .exec(&mut owner, "INSERT INTO drop_db.PUBLIC.t VALUES (1)")
        .await
        .unwrap();
    let mut other = harness.manager.create().await.unwrap();
    // The owner still holds its lease, so the cascade must skip it rather than
    // unlink files under an in-flight session.
    harness
        .exec(&mut other, "DROP DATABASE drop_db")
        .await
        .unwrap();
    let result = harness
        .exec(&mut owner, "SELECT a FROM drop_db.PUBLIC.t")
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 1);
    drop(owner);
    assert!(harness.manager.close(&owner_token).await);
    assert!(harness.temp_dirs().is_empty());
}
