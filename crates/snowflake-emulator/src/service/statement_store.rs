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
    entries: HashMap<String, QueryResult>,
}

impl StatementStore {
    pub fn new(max: usize) -> Self {
        Self {
            max,
            state: Mutex::new(StoreState::default()),
        }
    }

    pub fn put(&self, result: QueryResult) {
        let handle = result.handle.clone();
        let mut state = self.state.lock().expect("statement store lock");
        if state.entries.insert(handle.clone(), result).is_none() {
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
            .cloned()
    }
}
