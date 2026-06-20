//! Pure Raft state and the rules that operate on it alone (no I/O, no timers).
//! Orchestration (spawning RPCs, timers, applying to the KV) lives in `node.rs`.

use std::collections::{HashMap, HashSet};

use super::log::Log;
use super::{Index, NodeId, Term};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// All Raft state owned by the event-loop task.
#[derive(Debug)]
pub struct RaftState {
    pub id: NodeId,
    pub peers: Vec<NodeId>,

    // Persistent in the paper (in-memory only here).
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Log,

    // Volatile, all nodes.
    pub role: Role,
    pub commit_index: Index,
    pub last_applied: Index,
    pub leader_id: Option<NodeId>,

    // Volatile, leader only.
    pub next_index: HashMap<NodeId, Index>,
    pub match_index: HashMap<NodeId, Index>,

    // Candidate bookkeeping.
    pub votes_granted: HashSet<NodeId>,

    // Leader read-index bookkeeping: a monotonically increasing heartbeat round
    // and, per peer, the latest round they have acknowledged in this term.
    pub heartbeat_round: u64,
    pub acked_round: HashMap<NodeId, u64>,
}

impl RaftState {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        RaftState {
            id,
            peers,
            current_term: 0,
            voted_for: None,
            log: Log::new(),
            role: Role::Follower,
            commit_index: 0,
            last_applied: 0,
            leader_id: None,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            votes_granted: HashSet::new(),
            heartbeat_round: 0,
            acked_round: HashMap::new(),
        }
    }

    pub fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    /// Number of nodes that constitutes a majority.
    pub fn majority(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    /// Adopt a newer term and revert to follower (Figure 2 term rule).
    /// Returns `true` if the term actually advanced.
    pub fn maybe_step_down(&mut self, term: Term) -> bool {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
            self.role = Role::Follower;
            true
        } else {
            false
        }
    }

    /// Reinitialize leader volatile state on winning an election.
    pub fn init_leader_state(&mut self) {
        let next = self.log.last_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        self.acked_round.clear();
        self.heartbeat_round = 0;
        for &p in &self.peers {
            self.next_index.insert(p, next);
            self.match_index.insert(p, 0);
        }
    }

    /// Highest index N such that a majority of the cluster has `match_index >= N`
    /// (self always has the full log). Used to advance commit.
    pub fn majority_match(&self) -> Index {
        let mut values: Vec<Index> = self.peers.iter().map(|p| self.match_index[p]).collect();
        values.push(self.log.last_index()); // self
        values.sort_unstable_by(|a, b| b.cmp(a)); // descending
        values[self.majority() - 1]
    }

    /// Highest heartbeat round acknowledged by a majority (self always acks the
    /// current round). Used to confirm leadership for read-index reads.
    pub fn confirmed_round(&self) -> u64 {
        let mut values: Vec<u64> = self
            .peers
            .iter()
            .map(|p| self.acked_round.get(p).copied().unwrap_or(0))
            .collect();
        values.push(self.heartbeat_round); // self
        values.sort_unstable_by(|a, b| b.cmp(a));
        values[self.majority() - 1]
    }
}
