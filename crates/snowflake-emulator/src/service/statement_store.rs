use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use crate::model::result::QueryResult;

pub struct StatementStore {
    max: usize,
    state: Mutex<StoreState>,
}

#[derive(Default)]
struct StoreState {
    order: VecDeque<String>,
    entries: HashMap<String, StoredStatement>,
}

#[derive(Clone)]
struct StoredStatement {
    result: QueryResult,
    /// Stable master token of the session that created the result. `None` for
    /// the SQL API (which uses its own token) or a tokenless dev request.
    owner: Option<String>,
}

impl StatementStore {
    pub fn new(max: usize) -> Self {
        Self {
            max,
            state: Mutex::new(StoreState::default()),
        }
    }

    pub fn put(&self, result: QueryResult, owner: Option<String>) {
        let handle = result.handle.clone();
        let mut state = self.state.lock().expect("statement store lock");
        if state
            .entries
            .insert(handle.clone(), StoredStatement { result, owner })
            .is_none()
        {
            state.order.push_back(handle);
        }
        while self.max > 0 && state.entries.len() > self.max {
            if let Some(oldest) = state.order.pop_front() {
                state.entries.remove(&oldest);
            } else {
                break;
            }
        }
    }

    pub fn get(&self, handle: &str) -> Option<QueryResult> {
        self.state
            .lock()
            .expect("statement store lock")
            .entries
            .get(handle)
            .map(|entry| entry.result.clone())
    }

    /// `None` when the handle is unknown, `Some(None)` for a result with no
    /// owning session.
    pub fn owner(&self, handle: &str) -> Option<Option<String>> {
        self.state
            .lock()
            .expect("statement store lock")
            .entries
            .get(handle)
            .map(|entry| entry.owner.clone())
    }
}
