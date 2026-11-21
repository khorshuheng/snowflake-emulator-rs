use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::catalog::CatalogStore;
use crate::config::SnowflakeConfig;
use crate::engine::session::Session;

pub struct SessionManager {
    catalog: Arc<CatalogStore>,
    defaults: SnowflakeConfig,
    max_sessions: usize,
    sessions: RwLock<HashMap<String, Arc<Mutex<Session>>>>,
    anonymous: RwLock<Option<Arc<Mutex<Session>>>>,
}

impl SessionManager {
    pub fn new(catalog: Arc<CatalogStore>, defaults: SnowflakeConfig, max_sessions: usize) -> Self {
        Self {
            catalog,
            defaults,
            max_sessions,
            sessions: RwLock::new(HashMap::new()),
            anonymous: RwLock::new(None),
        }
    }

    pub async fn create(&self) -> Result<Arc<Mutex<Session>>, crate::error::EmulatorError> {
        let token = Uuid::new_v4().to_string();
        self.create_with_token(&token).await
    }

    pub async fn create_with_token(
        &self,
        token: &str,
    ) -> Result<Arc<Mutex<Session>>, crate::error::EmulatorError> {
        let session = Arc::new(Mutex::new(Session::new(
            token.to_string(),
            Arc::clone(&self.catalog),
            &self.defaults,
        )?));
        let mut sessions = self.sessions.write().await;
        sessions.insert(token.to_string(), Arc::clone(&session));
        self.evict_locked(&mut sessions).await;
        Ok(session)
    }

    pub async fn get_or_create(
        &self,
        token: Option<&str>,
    ) -> Result<Arc<Mutex<Session>>, crate::error::EmulatorError> {
        let Some(token) = token else {
            return self.anonymous().await;
        };
        if let Some(existing) = self.sessions.read().await.get(token) {
            let session = Arc::clone(existing);
            session.lock().await.last_used = Instant::now();
            return Ok(session);
        }
        self.create_with_token(token).await
    }

    pub async fn anonymous(&self) -> Result<Arc<Mutex<Session>>, crate::error::EmulatorError> {
        if let Some(existing) = self.anonymous.read().await.as_ref() {
            return Ok(Arc::clone(existing));
        }
        let mut anonymous = self.anonymous.write().await;
        if let Some(existing) = anonymous.as_ref() {
            return Ok(Arc::clone(existing));
        }
        let session = Arc::new(Mutex::new(Session::new(
            format!("anonymous-{}", Uuid::new_v4()),
            Arc::clone(&self.catalog),
            &self.defaults,
        )?));
        *anonymous = Some(Arc::clone(&session));
        Ok(session)
    }

    pub async fn close(&self, token: &str) -> bool {
        let removed = self.sessions.write().await.remove(token);
        match removed {
            Some(session) => {
                // Temporary tables do not outlive the session that created them.
                session.lock().await.drop_temp_tables();
                true
            }
            None => false,
        }
    }

    async fn evict_locked(&self, sessions: &mut HashMap<String, Arc<Mutex<Session>>>) {
        if self.max_sessions == 0 {
            return;
        }
        while sessions.len() > self.max_sessions {
            let oldest = {
                let mut candidate: Option<(String, Instant)> = None;
                for (token, session) in sessions.iter() {
                    let last_used = session.lock().await.last_used;
                    if candidate
                        .as_ref()
                        .map(|(_, value)| last_used < *value)
                        .unwrap_or(true)
                    {
                        candidate = Some((token.clone(), last_used));
                    }
                }
                candidate.map(|(token, _)| token)
            };
            let Some(token) = oldest else {
                break;
            };
            if let Some(session) = sessions.remove(&token) {
                session.lock().await.drop_temp_tables();
            }
        }
    }
}
