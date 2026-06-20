//! RPC wire types, client-facing errors, and the internal `Event` enum that
//! feeds the single Raft event loop (see `docs/events.md`).

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::log::LogEntry;
use super::{Index, NodeId, Term};

// ---------------------------------------------------------------------------
// RPC wire types (Raft paper, Figure 2)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteArgs {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: Index,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResult {
    pub term: Term,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesArgs {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: Index,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: Index,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResult {
    pub term: Term,
    pub success: bool,
}

// ---------------------------------------------------------------------------
// Client-facing errors
// ---------------------------------------------------------------------------

/// Why a client operation could not be served by this node.
#[derive(Debug)]
pub enum ClientError {
    /// This node is not the leader; redirect to `leader_id` if known.
    NotLeader { leader_id: Option<NodeId> },
    /// We were leader when the op was accepted but lost leadership before it
    /// committed; the client should retry against the new leader.
    LostLeadership,
}

/// Reply channels for client operations.
pub type GetReply = oneshot::Sender<Result<Option<String>, ClientError>>;
pub type WriteReply = oneshot::Sender<Result<(), ClientError>>;

// ---------------------------------------------------------------------------
// Internal events
// ---------------------------------------------------------------------------

/// Everything the event loop reacts to, except timers (those are `select!`
/// arms, not channel messages).
pub enum Event {
    // --- Inbound RPC requests from peers; reply drives the HTTP response ---
    RequestVote {
        args: RequestVoteArgs,
        reply: oneshot::Sender<RequestVoteResult>,
    },
    AppendEntries {
        args: AppendEntriesArgs,
        reply: oneshot::Sender<AppendEntriesResult>,
    },

    // --- Client operations; reply drives the client's HTTP response ---
    ClientGet {
        key: String,
        reply: GetReply,
    },
    ClientPut {
        key: String,
        value: String,
        reply: WriteReply,
    },
    ClientDelete {
        key: String,
        reply: WriteReply,
    },

    // --- Results of RPCs we initiated; no reply ---
    VoteResponse {
        from: NodeId,
        result: RequestVoteResult,
    },
    AppendResponse {
        from: NodeId,
        result: AppendEntriesResult,
        /// Context captured at send time so the loop holds no per-inflight
        /// state: on success, `match_index = sent_prev_log_index + sent_len`.
        sent_prev_log_index: Index,
        sent_len: usize,
        /// Heartbeat round this response answers, for read-index confirmation.
        round: u64,
    },
}
