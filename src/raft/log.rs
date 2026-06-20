//! Log entries and the log container.
//!
//! The log is 1-based with a sentinel at position 0, so the log index always
//! equals the `Vec` position (see `docs/state.md` §3).

use serde::{Deserialize, Serialize};

use super::{Index, Term};

/// A state-machine command. `Get` is never logged (reads do not mutate state).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Command {
    Put { key: String, value: String },
    Delete { key: String },
    /// Leader's no-op appended on election; required for the read-index path.
    Noop,
}

/// A single replicated log entry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub index: Index,
    pub command: Command,
}

/// The replicated log: `log[0]` is the sentinel, real entries start at 1.
#[derive(Debug)]
pub struct Log {
    entries: Vec<LogEntry>,
}

impl Default for Log {
    fn default() -> Self {
        Log::new()
    }
}

impl Log {
    pub fn new() -> Self {
        // Sentinel entry: term 0, index 0. Never applied, never shipped.
        Log {
            entries: vec![LogEntry {
                term: 0,
                index: 0,
                command: Command::Noop,
            }],
        }
    }

    /// Index of the last entry (0 when only the sentinel is present).
    pub fn last_index(&self) -> Index {
        self.entries.len() as Index - 1
    }

    /// Term of the last entry (0 for an empty log).
    pub fn last_term(&self) -> Term {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    /// Term of the entry at `index`, or `None` if out of range.
    pub fn term_at(&self, index: Index) -> Option<Term> {
        self.entries.get(index as usize).map(|e| e.term)
    }

    /// Borrow the entry at `index`, if present.
    pub fn get(&self, index: Index) -> Option<&LogEntry> {
        self.entries.get(index as usize)
    }

    /// Clone all real entries strictly after `index` (for AppendEntries).
    pub fn entries_after(&self, index: Index) -> Vec<LogEntry> {
        self.entries
            .iter()
            .skip(index as usize + 1)
            .cloned()
            .collect()
    }

    /// Append a brand-new entry built from `term`/`command`, returning its index.
    pub fn append_command(&mut self, term: Term, command: Command) -> Index {
        let index = self.last_index() + 1;
        self.entries.push(LogEntry {
            term,
            index,
            command,
        });
        index
    }

    /// Whether a candidate's `(last_term, last_index)` is at least as
    /// up-to-date as ours (Raft §5.4.1): compare term first, then index.
    pub fn is_up_to_date(&self, cand_last_term: Term, cand_last_index: Index) -> bool {
        let (my_term, my_index) = (self.last_term(), self.last_index());
        cand_last_term > my_term || (cand_last_term == my_term && cand_last_index >= my_index)
    }

    /// Conflict-aware merge of replicated `entries` that begin at
    /// `prev_index + 1`. Truncates only at the first real conflict, so delayed
    /// or duplicate AppendEntries never drop already-committed entries
    /// (see `docs/state.md` §5, step 3).
    pub fn merge_from(&mut self, prev_index: Index, entries: Vec<LogEntry>) {
        for (offset, entry) in entries.into_iter().enumerate() {
            let i = prev_index + 1 + offset as Index;
            match self.term_at(i) {
                Some(existing_term) if existing_term == entry.term => {
                    // Identical entry already present; idempotent, skip.
                }
                Some(_) => {
                    // Real conflict: drop this entry and everything after it.
                    self.entries.truncate(i as usize);
                    self.entries.push(entry);
                }
                None => {
                    self.entries.push(entry);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: Term, index: Index) -> LogEntry {
        LogEntry {
            term,
            index,
            command: Command::Noop,
        }
    }

    #[test]
    fn empty_log_has_sentinel() {
        let log = Log::new();
        assert_eq!(log.last_index(), 0);
        assert_eq!(log.last_term(), 0);
        assert_eq!(log.term_at(0), Some(0));
    }

    #[test]
    fn up_to_date_compares_term_then_index() {
        let mut log = Log::new();
        log.append_command(1, Command::Noop); // index 1, term 1
        log.append_command(1, Command::Noop); // index 2, term 1

        // Higher term wins even with a shorter log.
        assert!(log.is_up_to_date(2, 1));
        // Same term, equal or longer index is up-to-date.
        assert!(log.is_up_to_date(1, 2));
        assert!(log.is_up_to_date(1, 5));
        // Same term but shorter log is stale.
        assert!(!log.is_up_to_date(1, 1));
        // Lower term is stale regardless of index.
        assert!(!log.is_up_to_date(0, 9));
    }

    #[test]
    fn merge_appends_new_entries() {
        let mut log = Log::new();
        log.merge_from(0, vec![entry(1, 1), entry(1, 2)]);
        assert_eq!(log.last_index(), 2);
        assert_eq!(log.term_at(2), Some(1));
    }

    #[test]
    fn merge_is_idempotent_for_identical_entries() {
        let mut log = Log::new();
        log.merge_from(0, vec![entry(1, 1), entry(1, 2)]);
        // A delayed/duplicate AppendEntries covering already-present entries
        // must not truncate anything.
        log.merge_from(0, vec![entry(1, 1)]);
        assert_eq!(log.last_index(), 2);
    }

    #[test]
    fn merge_truncates_only_at_first_conflict() {
        let mut log = Log::new();
        log.merge_from(0, vec![entry(1, 1), entry(1, 2), entry(1, 3)]);
        // New leader (term 2) overwrites from index 2 onward.
        log.merge_from(1, vec![entry(2, 2)]);
        assert_eq!(log.last_index(), 2);
        assert_eq!(log.term_at(1), Some(1)); // preserved
        assert_eq!(log.term_at(2), Some(2)); // overwritten
    }
}
