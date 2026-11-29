use std::sync::Arc;

use crate::catalog::CatalogStore;
use crate::config::AppConfig;
use crate::engine::Engine;
use crate::error::EmulatorError;
use crate::service::session::SessionManager;
use crate::service::statement_store::StatementStore;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub catalog: Arc<CatalogStore>,
    pub engine: Arc<Engine>,
    pub sessions: Arc<SessionManager>,
    pub statements: Arc<StatementStore>,
}

impl AppState {
    pub async fn new(config: AppConfig) -> Result<Self, EmulatorError> {
        let storage = config.storage.resolved_path()?;
        let catalog = Arc::new(CatalogStore::open(storage).await?);
        catalog.install_information_schema().await?;
        let _ = catalog
            .ensure_database(&config.snowflake.default_database)
            .await?;
        let _ = catalog
            .ensure_schema(
                &config.snowflake.default_database,
                &config.snowflake.default_schema,
            )
            .await?;
        let engine = Arc::new(Engine::new(Arc::clone(&catalog)));
        let idle_timeout = (config.sessions.idle_timeout_secs > 0)
            .then(|| std::time::Duration::from_secs(config.sessions.idle_timeout_secs));
        let max_lifetime = (config.sessions.max_lifetime_secs > 0)
            .then(|| std::time::Duration::from_secs(config.sessions.max_lifetime_secs));
        let sessions = Arc::new(SessionManager::new(
            Arc::clone(&catalog),
            config.snowflake.clone(),
            config.sessions.max_sessions,
            idle_timeout,
            max_lifetime,
        ));
        sessions.spawn_reaper();
        // Compaction runs on a timer rather than on the write path: sharing it with
        // a statement would make the statement that crossed the threshold pay for
        // the whole table. `spawn` is a no-op when `interval_secs` is 0.
        crate::maintenance::spawn(Arc::clone(&catalog), config.maintenance.clone());
        let statements = Arc::new(StatementStore::new(config.statements.max_cached_statements));
        Ok(Self {
            config: Arc::new(config),
            catalog,
            engine,
            sessions,
            statements,
        })
    }
}
