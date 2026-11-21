use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, OwnedMutexGuard, RwLock};
use uuid::Uuid;

use crate::catalog::CatalogStore;
use crate::config::SnowflakeConfig;
use crate::engine::session::Session;
use crate::error::EmulatorError;

/// One registered session, indexed by both its session token and its master
/// token. `in_use` is incremented while a request holds the session, so
/// eviction and idle expiry never pull a session out from under a running
/// statement.
#[derive(Clone)]
struct Entry {
    session: Arc<Mutex<Session>>,
    in_use: Arc<AtomicUsize>,
    master_token: String,
}

impl Entry {
    fn new(session: Arc<Mutex<Session>>, master_token: String) -> Self {
        Self {
            session,
            in_use: Arc::new(AtomicUsize::new(0)),
            master_token,
        }
    }
}

/// Lease on a session. Dropping it releases the session mutex and only then
/// marks the session idle again, so an eviction can never observe `in_use == 0`
/// while the mutex is still held.
pub struct SessionLease {
    guard: OwnedMutexGuard<Session>,
    _release: InUseGuard,
}

impl std::ops::Deref for SessionLease {
    type Target = Session;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl std::ops::DerefMut for SessionLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

struct InUseGuard(Arc<AtomicUsize>);

impl Drop for InUseGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct SessionManager {
    catalog: Arc<CatalogStore>,
    defaults: SnowflakeConfig,
    max_sessions: usize,
    idle_timeout: Option<Duration>,
    /// Session token -> entry.
    sessions: RwLock<HashMap<String, Entry>>,
    /// Master token -> entry. Stable across session-token renewal.
    masters: RwLock<HashMap<String, Entry>>,
}

impl SessionManager {
    pub fn new(
        catalog: Arc<CatalogStore>,
        defaults: SnowflakeConfig,
        max_sessions: usize,
        idle_timeout: Option<Duration>,
    ) -> Self {
        Self {
            catalog,
            defaults,
            max_sessions,
            idle_timeout,
            sessions: RwLock::new(HashMap::new()),
            masters: RwLock::new(HashMap::new()),
        }
    }

    /// Create a registered session and return a lease plus its tokens.
    pub async fn create(&self) -> Result<SessionLease, EmulatorError> {
        let token = Uuid::new_v4().to_string();
        let session = Arc::new(Mutex::new(Session::new(
            token.clone(),
            Arc::clone(&self.catalog),
            &self.defaults,
        )?));
        let master_token = session.lock().await.master_token.clone();
        let entry = Entry::new(Arc::clone(&session), master_token.clone());
        {
            let mut sessions = self.sessions.write().await;
            sessions.insert(token.clone(), entry.clone());
        }
        {
            let mut masters = self.masters.write().await;
            masters.insert(master_token, entry);
        }
        // Lease the new session before enforcing capacity so the session we are
        // about to return can never be the eviction victim.
        let lease = self.acquire(&token).await?;
        self.enforce_capacity().await;
        Ok(lease)
    }

    /// Create a throwaway session for one request. It is not registered, so it
    /// is unreachable from any token and its temporary tables die with the
    /// lease.
    pub async fn ephemeral(&self) -> Result<SessionLease, EmulatorError> {
        let token = Uuid::new_v4().to_string();
        let session = Arc::new(Mutex::new(Session::new(
            token,
            Arc::clone(&self.catalog),
            &self.defaults,
        )?));
        // Start at one so the release guard has something to decrement.
        let in_use = Arc::new(AtomicUsize::new(1));
        let guard = Arc::clone(&session).lock_owned().await;
        Ok(SessionLease {
            guard,
            _release: InUseGuard(in_use),
        })
    }

    /// Resolve a session token. Unknown tokens are rejected, never recreated.
    pub async fn acquire(&self, token: &str) -> Result<SessionLease, EmulatorError> {
        let (session, in_use) = {
            let sessions = self.sessions.read().await;
            let entry = sessions
                .get(token)
                .cloned()
                .ok_or(EmulatorError::SessionExpired)?;
            // Reserve the entry while the map is locked, so eviction can never
            // observe it as idle between the lookup and the mutex acquisition.
            entry.in_use.fetch_add(1, Ordering::AcqRel);
            (Arc::clone(&entry.session), Arc::clone(&entry.in_use))
        };
        Ok(self.lease(session, in_use).await)
    }

    async fn lease(&self, session: Arc<Mutex<Session>>, in_use: Arc<AtomicUsize>) -> SessionLease {
        let guard = session.lock_owned().await;
        let mut lease = SessionLease {
            guard,
            _release: InUseGuard(in_use),
        };
        lease.touch();
        lease
    }

    /// Reserve a renewable entry under the map lock. The in-use counter is
    /// bumped before the lock is released, so an eviction cannot remove the
    /// session while we are waiting for its mutex.
    async fn reserve(
        &self,
        presented: &str,
        old_session_token: Option<&str>,
    ) -> Result<Entry, EmulatorError> {
        {
            let masters = self.masters.read().await;
            if let Some(entry) = masters.get(presented) {
                entry.in_use.fetch_add(1, Ordering::AcqRel);
                return Ok(entry.clone());
            }
        }
        {
            let sessions = self.sessions.read().await;
            if let Some(entry) = sessions.get(presented) {
                entry.in_use.fetch_add(1, Ordering::AcqRel);
                return Ok(entry.clone());
            }
        }
        if let Some(old) = old_session_token {
            let sessions = self.sessions.read().await;
            if let Some(entry) = sessions.get(old) {
                entry.in_use.fetch_add(1, Ordering::AcqRel);
                return Ok(entry.clone());
            }
        }
        Err(EmulatorError::SessionExpired)
    }

    /// Renew a session token without touching session state or temporary
    /// tables. `presented` is normally the master token; the old session token
    /// is accepted as a fallback for clients that send it in the header.
    pub async fn renew(
        &self,
        presented: &str,
        old_session_token: Option<&str>,
    ) -> Result<(String, SessionLease), EmulatorError> {
        let entry = self.reserve(presented, old_session_token).await?;
        let lease = self
            .lease(Arc::clone(&entry.session), Arc::clone(&entry.in_use))
            .await;
        self.rotate(entry, lease).await
    }

    async fn rotate(
        &self,
        entry: Entry,
        mut lease: SessionLease,
    ) -> Result<(String, SessionLease), EmulatorError> {
        let old_token = lease.token.clone();
        let new_token = Uuid::new_v4().to_string();
        {
            let mut sessions = self.sessions.write().await;
            let masters = self.masters.read().await;
            // A concurrent logout may have removed the session while we were
            // waiting for its mutex; do not resurrect it.
            if !masters.contains_key(&entry.master_token) || !sessions.contains_key(&old_token) {
                return Err(EmulatorError::SessionExpired);
            }
            sessions.remove(&old_token);
            sessions.insert(new_token.clone(), entry);
        }
        lease.rotate_token(new_token.clone());
        lease.touch();
        Ok((new_token, lease))
    }

    /// Close a session by session token or master token.
    pub async fn close(&self, token: &str) -> bool {
        let entry = {
            let mut sessions = self.sessions.write().await;
            let mut masters = self.masters.write().await;
            let entry = sessions
                .get(token)
                .cloned()
                .or_else(|| masters.get(token).cloned());
            if let Some(entry) = &entry {
                sessions.retain(|_, candidate| !Arc::ptr_eq(&candidate.session, &entry.session));
                masters.retain(|_, candidate| !Arc::ptr_eq(&candidate.session, &entry.session));
            }
            entry
        };
        match entry {
            Some(entry) => {
                // Temporary tables do not outlive the session that created them.
                let session = entry.session.lock().await;
                session.drop_temp_tables();
                true
            }
            None => false,
        }
    }

    /// Drop sessions that have been idle for longer than the configured
    /// timeout. Called by the background reaper.
    pub async fn reap_idle(&self) {
        let Some(idle) = self.idle_timeout else {
            return;
        };
        let victims = {
            let mut sessions = self.sessions.write().await;
            let mut masters = self.masters.write().await;
            let mut victims = Vec::new();
            sessions.retain(|token, entry| {
                if entry.in_use.load(Ordering::Acquire) != 0 {
                    return true;
                }
                let Ok(guard) = entry.session.try_lock() else {
                    return true;
                };
                if guard.last_used.elapsed() < idle {
                    return true;
                }
                drop(guard);
                masters.remove(&entry.master_token);
                victims.push((token.clone(), Arc::clone(&entry.session)));
                false
            });
            victims
        };
        for (_, session) in victims {
            let session = session.lock().await;
            session.drop_temp_tables();
        }
    }

    /// Spawn the idle-session reaper. The tick is capped at one minute so short
    /// test timeouts still fire promptly.
    pub fn spawn_reaper(self: &Arc<Self>) {
        let Some(idle) = self.idle_timeout else {
            return;
        };
        let manager = Arc::clone(self);
        let tick = idle
            .min(Duration::from_secs(60))
            .max(Duration::from_secs(1));
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                interval.tick().await;
                manager.reap_idle().await;
            }
        });
    }

    async fn enforce_capacity(&self) {
        if self.max_sessions == 0 {
            return;
        }
        loop {
            let victim = {
                let mut sessions = self.sessions.write().await;
                if sessions.len() <= self.max_sessions {
                    break;
                }
                let mut candidate: Option<(String, Instant, String)> = None;
                for (token, entry) in sessions.iter() {
                    if entry.in_use.load(Ordering::Acquire) != 0 {
                        continue;
                    }
                    let Ok(guard) = entry.session.try_lock() else {
                        continue;
                    };
                    let last_used = guard.last_used;
                    drop(guard);
                    if candidate
                        .as_ref()
                        .map(|(_, value, _)| last_used < *value)
                        .unwrap_or(true)
                    {
                        candidate = Some((token.clone(), last_used, entry.master_token.clone()));
                    }
                }
                // Every session is busy: keep the extra one rather than
                // destroying an in-flight session.
                let Some((token, _, master_token)) = candidate else {
                    break;
                };
                let entry = sessions.remove(&token);
                if entry.is_some() {
                    let mut masters = self.masters.write().await;
                    masters.remove(&master_token);
                }
                entry
            };
            let Some(entry) = victim else {
                break;
            };
            let session = entry.session.lock().await;
            session.drop_temp_tables();
        }
    }
}
