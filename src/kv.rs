//! The replicated state machine: a plain in-memory key-value map.
//!
//! Committed log entries are applied here in order. See `docs/state.md` §7.

use std::collections::HashMap;

use crate::raft::Command;

/// In-memory key-value store. Only the event-loop task touches it.
#[derive(Debug, Default)]
pub struct KvStore {
    map: HashMap<String, String>,
}

impl KvStore {
    pub fn new() -> Self {
        KvStore::default()
    }

    /// Apply a committed command to the state machine.
    pub fn apply(&mut self, command: &Command) {
        match command {
            Command::Put { key, value } => {
                self.map.insert(key.clone(), value.clone());
            }
            Command::Delete { key } => {
                self.map.remove(key);
            }
            // No-op entries (leader election marker) never mutate state.
            Command::Noop => {}
        }
    }

    /// Read the current value for a key (used by the read-index path).
    pub fn get(&self, key: &str) -> Option<String> {
        self.map.get(key).cloned()
    }
}
