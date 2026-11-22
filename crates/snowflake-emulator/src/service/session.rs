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
    created_at: Instant,
}

impl Entry {
    fn new(session: Arc<Mutex<Session>>, master_token: String, in_use: Arc<AtomicUsize>) -> Self {
        Self {
            session,
            in_use,
            master_token,
            created_at: Instant::now(),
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
    max_lifetime: Option<Duration>,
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
        max_lifetime: Option<Duration>,
    ) -> Self {
        Self {
            catalog,
            defaults,
            max_sessions,
            idle_timeout,
            max_lifetime,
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
        let (master_token, in_use) = {
            let session = session.lock().await;
            (session.master_token.clone(), session.temp().active())
        };
        let entry = Entry::new(Arc::clone(&session), master_token.clone(), in_use);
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
        let session = Session::new(token, Arc::clone(&self.catalog), &self.defaults)?;
        let active = session.temp().active();
        active.fetch_add(1, Ordering::AcqRel);
        let session = Arc::new(Mutex::new(session));
        // Create the guard before the await so cancellation cannot leak the
        // counter.
        let release = InUseGuard(active);
        Ok(self.lease(session, release).await)
    }

    /// Resolve a session token. Unknown tokens are rejected, never recreated.
    pub async fn acquire(&self, token: &str) -> Result<SessionLease, EmulatorError> {
        let (session, release, expired) = {
            let sessions = self.sessions.read().await;
            let entry = sessions
                .get(token)
                .cloned()
                .ok_or(EmulatorError::SessionExpired)?;
            let expired = self.expired(&entry);
            // Reserve the entry while the map is locked and create the release
            // guard before any await, so a dropped request cannot leak the
            // in-use counter.
            entry.in_use.fetch_add(1, Ordering::AcqRel);
            (
                Arc::clone(&entry.session),
                InUseGuard(Arc::clone(&entry.in_use)),
                expired,
            )
        };
        if expired {
            return Err(EmulatorError::SessionExpired);
        }
        Ok(self.lease(session, release).await)
    }

    fn expired(&self, entry: &Entry) -> bool {
        self.max_lifetime
            .is_some_and(|lifetime| entry.created_at.elapsed() >= lifetime)
    }

    /// Lease an entry whose in-use counter has already been incremented. The
    /// release guard is created by the caller *before* any await, so a dropped
    /// request cannot leak the counter while waiting for the session mutex.
    async fn lease(&self, session: Arc<Mutex<Session>>, release: InUseGuard) -> SessionLease {
        let guard = session.lock_owned().await;
        let mut lease = SessionLease {
            guard,
            _release: release,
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
    ) -> Result<(Entry, InUseGuard), EmulatorError> {
        {
            let masters = self.masters.read().await;
            if let Some(entry) = masters.get(presented) {
                return self.reserve_entry(entry);
            }
        }
        {
            let sessions = self.sessions.read().await;
            if let Some(entry) = sessions.get(presented) {
                return self.reserve_entry(entry);
            }
        }
        if let Some(old) = old_session_token {
            let sessions = self.sessions.read().await;
            if let Some(entry) = sessions.get(old) {
                return self.reserve_entry(entry);
            }
        }
        Err(EmulatorError::SessionExpired)
    }

    fn reserve_entry(&self, entry: &Entry) -> Result<(Entry, InUseGuard), EmulatorError> {
        if self.expired(entry) {
            return Err(EmulatorError::SessionExpired);
        }
        entry.in_use.fetch_add(1, Ordering::AcqRel);
        Ok((entry.clone(), InUseGuard(Arc::clone(&entry.in_use))))
    }

    /// Renew a session token without touching session state or temporary
    /// tables. `presented` is normally the master token; the old session token
    /// is accepted as a fallback for clients that send it in the header.
    pub async fn renew(
        &self,
        presented: &str,
        old_session_token: Option<&str>,
    ) -> Result<(String, SessionLease), EmulatorError> {
        let (entry, release) = self.reserve(presented, old_session_token).await?;
        let lease = self.lease(Arc::clone(&entry.session), release).await;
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
    /// How many sessions are registered.
    ///
    /// A login that fails after `create` must leave nothing behind; the test for
    /// that asserts this count instead of guessing from capacity behaviour.
    pub async fn count(&self) -> usize {
        self.sessions.read().await.len()
    }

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
                session.drop_temp_objects();
                true
            }
            None => false,
        }
    }

    /// Drop sessions that have been idle too long or outlived the absolute
    /// lifetime. Called by the background reaper.
    pub async fn reap_idle(&self) {
        if self.idle_timeout.is_none() && self.max_lifetime.is_none() {
            return;
        }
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
                let idle = self
                    .idle_timeout
                    .is_some_and(|idle| guard.last_used.elapsed() >= idle);
                if !self.expired(entry) && !idle {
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
            session.drop_temp_objects();
        }
    }

    /// Spawn the session reaper. The tick is capped at one minute so short test
    /// timeouts still fire promptly.
    pub fn spawn_reaper(self: &Arc<Self>) {
        let interval = match (self.idle_timeout, self.max_lifetime) {
            (Some(idle), Some(lifetime)) => Some(idle.min(lifetime)),
            (Some(idle), None) => Some(idle),
            (None, Some(lifetime)) => Some(lifetime),
            (None, None) => None,
        };
        let Some(interval) = interval else {
            return;
        };
        let manager = Arc::clone(self);
        let tick = interval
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
            session.drop_temp_objects();
        }
    }
}
