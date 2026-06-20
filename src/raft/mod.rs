//! Raft consensus core. See `docs/` for the full design.

pub mod log;
pub mod message;
pub mod node;
pub mod state;

/// Node identity (from `--id`).
pub type NodeId = u64;
/// Raft term; monotonically increasing, 0 means "none".
pub type Term = u64;
/// Log position; 0 is the sentinel (see `docs/state.md` §3).
pub type Index = u64;

pub use log::Command;
pub use message::{
    AppendEntriesArgs, AppendEntriesResult, ClientError, Event, RequestVoteArgs, RequestVoteResult,
};
pub use node::Node;
pub use state::RaftState;
