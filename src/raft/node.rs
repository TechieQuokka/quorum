//! The single Raft event loop: owns all state, processes one event at a time.
//! See `docs/architecture.md` (actor model) and `docs/events.md` (dispatch).

use std::collections::HashMap;
use std::sync::Arc;

use rand::Rng;
use tokio::sync::mpsc;
use tokio::time::{sleep_until, Duration, Instant};
use tracing::{debug, info};

use crate::kv::KvStore;
use crate::rpc::client;

use super::log::Command;
use super::message::{
    AppendEntriesArgs, AppendEntriesResult, ClientError, Event, GetReply, RequestVoteArgs,
    RequestVoteResult, WriteReply,
};
use super::state::{RaftState, Role};
use super::{Index, NodeId};

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(50);
const ELECTION_TIMEOUT_MIN_MS: u64 = 150;
const ELECTION_TIMEOUT_MAX_MS: u64 = 300;

/// A client read parked until leadership is confirmed and the read index is
/// applied (read-index protocol, `docs/events.md` §6).
struct PendingRead {
    read_index: Index,
    confirm_round: u64,
    key: String,
    reply: GetReply,
}

/// Owns Raft state plus the I/O needed to drive it.
pub struct Node {
    raft: RaftState,
    kv: KvStore,
    /// Address book for every node (id -> "host:port"), for outbound RPC.
    addrs: Arc<HashMap<NodeId, String>>,
    /// Cloned into spawned RPC tasks so they can report results back.
    self_tx: mpsc::Sender<Event>,
    rx: mpsc::Receiver<Event>,
    /// Reused across all outbound RPCs (connection pooling); cloning is cheap.
    http: reqwest::Client,

    // Parked client replies awaiting commit/apply.
    pending_writes: HashMap<Index, WriteReply>,
    pending_reads: Vec<PendingRead>,

    // Timers (tokio clock).
    election_deadline: Instant,
    heartbeat_deadline: Instant,
}

impl Node {
    pub fn new(
        raft: RaftState,
        addrs: Arc<HashMap<NodeId, String>>,
        self_tx: mpsc::Sender<Event>,
        rx: mpsc::Receiver<Event>,
    ) -> Self {
        let now = Instant::now();
        Node {
            raft,
            kv: KvStore::new(),
            addrs,
            self_tx,
            rx,
            pending_writes: HashMap::new(),
            pending_reads: Vec::new(),
            http: reqwest::Client::new(),
            election_deadline: now,
            heartbeat_deadline: now,
        }
    }

    /// Run the event loop until the inbox closes.
    pub async fn run(mut self) {
        self.reset_election_timer();
        info!(id = self.raft.id, peers = ?self.raft.peers, "node started as follower");
        loop {
            let deadline = if self.raft.role == Role::Leader {
                self.heartbeat_deadline
            } else {
                self.election_deadline
            };
            tokio::select! {
                maybe = self.rx.recv() => match maybe {
                    Some(event) => self.handle_event(event),
                    None => break,
                },
                _ = sleep_until(deadline) => {
                    if self.raft.role == Role::Leader {
                        self.on_heartbeat();
                    } else {
                        self.on_election_timeout();
                    }
                }
            }
        }
    }

    // --- Timers ------------------------------------------------------------

    fn reset_election_timer(&mut self) {
        let ms = rand::thread_rng().gen_range(ELECTION_TIMEOUT_MIN_MS..=ELECTION_TIMEOUT_MAX_MS);
        self.election_deadline = Instant::now() + Duration::from_millis(ms);
    }

    fn on_heartbeat(&mut self) {
        self.broadcast_append();
        self.heartbeat_deadline = Instant::now() + HEARTBEAT_INTERVAL;
    }

    fn on_election_timeout(&mut self) {
        self.become_candidate();
    }

    // --- Event dispatch ----------------------------------------------------

    fn handle_event(&mut self, event: Event) {
        match event {
            Event::RequestVote { args, reply } => {
                let result = self.handle_request_vote(args);
                let _ = reply.send(result);
            }
            Event::AppendEntries { args, reply } => {
                let result = self.handle_append_entries(args);
                let _ = reply.send(result);
            }
            Event::ClientGet { key, reply } => self.handle_client_get(key, reply),
            Event::ClientPut { key, value, reply } => {
                self.handle_client_write(Command::Put { key, value }, reply)
            }
            Event::ClientDelete { key, reply } => {
                self.handle_client_write(Command::Delete { key }, reply)
            }
            Event::VoteResponse { from, result } => self.handle_vote_response(from, result),
            Event::AppendResponse {
                from,
                result,
                sent_prev_log_index,
                sent_len,
                round,
            } => self.handle_append_response(from, result, sent_prev_log_index, sent_len, round),
        }
    }

    // --- Role transitions --------------------------------------------------

    fn become_candidate(&mut self) {
        self.raft.role = Role::Candidate;
        self.raft.current_term += 1;
        self.raft.voted_for = Some(self.raft.id);
        self.raft.leader_id = None;
        self.raft.votes_granted.clear();
        self.raft.votes_granted.insert(self.raft.id);
        self.reset_election_timer();
        info!(id = self.raft.id, term = self.raft.current_term, "became candidate");

        // A single-node cluster wins immediately.
        if self.raft.votes_granted.len() >= self.raft.majority() {
            self.become_leader();
            return;
        }

        let args = RequestVoteArgs {
            term: self.raft.current_term,
            candidate_id: self.raft.id,
            last_log_index: self.raft.log.last_index(),
            last_log_term: self.raft.log.last_term(),
        };
        for peer in self.raft.peers.clone() {
            self.spawn_request_vote(peer, args.clone());
        }
    }

    fn become_leader(&mut self) {
        self.raft.role = Role::Leader;
        self.raft.leader_id = Some(self.raft.id);
        self.raft.init_leader_state();
        // No-op in the current term: lets the leader learn its real commit
        // index and makes read-index safe (docs/events.md §6.1).
        self.raft
            .log
            .append_command(self.raft.current_term, Command::Noop);
        info!(id = self.raft.id, term = self.raft.current_term, "became leader");
        self.broadcast_append();
        self.heartbeat_deadline = Instant::now() + HEARTBEAT_INTERVAL;
        // Single-node clusters commit the no-op right away.
        self.advance_commit();
    }

    /// Adopt a newer term, reverting to follower; drain parked replies if we
    /// were the leader.
    fn step_down_if_newer(&mut self, term: super::Term) {
        let was_leader = self.raft.role == Role::Leader;
        if self.raft.maybe_step_down(term) {
            info!(id = self.raft.id, term, "stepped down to follower (newer term)");
            if was_leader {
                self.drain_pending_lost_leadership();
            }
        }
    }

    fn drain_pending_lost_leadership(&mut self) {
        for (_, reply) in self.pending_writes.drain() {
            let _ = reply.send(Err(ClientError::LostLeadership));
        }
        for pending in self.pending_reads.drain(..) {
            let _ = pending.reply.send(Err(ClientError::LostLeadership));
        }
    }

    // --- Inbound RPC handlers ---------------------------------------------

    fn handle_request_vote(&mut self, args: RequestVoteArgs) -> RequestVoteResult {
        if args.term < self.raft.current_term {
            return RequestVoteResult {
                term: self.raft.current_term,
                vote_granted: false,
            };
        }
        self.step_down_if_newer(args.term);

        let up_to_date = self
            .raft
            .log
            .is_up_to_date(args.last_log_term, args.last_log_index);
        let can_vote = self.raft.voted_for.is_none()
            || self.raft.voted_for == Some(args.candidate_id);
        let granted = can_vote && up_to_date;

        if granted {
            self.raft.voted_for = Some(args.candidate_id);
            self.reset_election_timer();
            debug!(id = self.raft.id, candidate = args.candidate_id, term = args.term, "granted vote");
        }

        RequestVoteResult {
            term: self.raft.current_term,
            vote_granted: granted,
        }
    }

    fn handle_append_entries(&mut self, args: AppendEntriesArgs) -> AppendEntriesResult {
        if args.term < self.raft.current_term {
            return AppendEntriesResult {
                term: self.raft.current_term,
                success: false,
            };
        }
        // Valid leader for this (>=) term: adopt term and follow it.
        self.step_down_if_newer(args.term);
        self.raft.role = Role::Follower;
        self.raft.leader_id = Some(args.leader_id);
        self.reset_election_timer();

        // Log-matching: our entry at prev_log_index must match prev_log_term.
        let matches = self.raft.log.term_at(args.prev_log_index) == Some(args.prev_log_term);
        if !matches {
            return AppendEntriesResult {
                term: self.raft.current_term,
                success: false,
            };
        }

        let last_new_index = args.prev_log_index + args.entries.len() as Index;
        self.raft.log.merge_from(args.prev_log_index, args.entries);

        if args.leader_commit > self.raft.commit_index {
            self.raft.commit_index = args.leader_commit.min(last_new_index);
            self.apply_committed();
        }

        AppendEntriesResult {
            term: self.raft.current_term,
            success: true,
        }
    }

    // --- Outbound RPC result handlers -------------------------------------

    fn handle_vote_response(&mut self, from: NodeId, result: RequestVoteResult) {
        if result.term > self.raft.current_term {
            self.step_down_if_newer(result.term);
            return;
        }
        // Ignore stale responses from an old term or a role we have left.
        if self.raft.role != Role::Candidate || result.term != self.raft.current_term {
            return;
        }
        if result.vote_granted {
            self.raft.votes_granted.insert(from);
            if self.raft.votes_granted.len() >= self.raft.majority() {
                self.become_leader();
            }
        }
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        result: AppendEntriesResult,
        sent_prev_log_index: Index,
        sent_len: usize,
        round: u64,
    ) {
        if result.term > self.raft.current_term {
            self.step_down_if_newer(result.term);
            return;
        }
        if self.raft.role != Role::Leader || result.term != self.raft.current_term {
            return;
        }

        if result.success {
            let match_index = sent_prev_log_index + sent_len as Index;
            let m = self.raft.match_index.entry(from).or_insert(0);
            if match_index > *m {
                *m = match_index;
            }
            self.raft.next_index.insert(from, match_index + 1);
            let acked = self.raft.acked_round.entry(from).or_insert(0);
            if round > *acked {
                *acked = round;
            }
            self.advance_commit();
            self.try_fire_reads();
        } else {
            // Back up and retry this follower (baseline decrement).
            let n = self.raft.next_index.entry(from).or_insert(1);
            if *n > 1 {
                *n -= 1;
            }
            let round = self.raft.heartbeat_round;
            self.spawn_append_to(from, round);
        }
    }

    // --- Client operation handlers ----------------------------------------

    fn handle_client_write(&mut self, command: Command, reply: WriteReply) {
        if self.raft.role != Role::Leader {
            let _ = reply.send(Err(ClientError::NotLeader {
                leader_id: self.raft.leader_id,
            }));
            return;
        }
        let index = self.raft.log.append_command(self.raft.current_term, command);
        self.pending_writes.insert(index, reply);
        self.broadcast_append();
        // Single-node clusters can commit immediately.
        self.advance_commit();
    }

    fn handle_client_get(&mut self, key: String, reply: GetReply) {
        if self.raft.role != Role::Leader {
            let _ = reply.send(Err(ClientError::NotLeader {
                leader_id: self.raft.leader_id,
            }));
            return;
        }
        // Read-index: capture commit index, then confirm leadership with a fresh
        // heartbeat round before answering (docs/events.md §6.2).
        let read_index = self.raft.commit_index;
        let confirm_round = self.raft.heartbeat_round + 1;
        self.pending_reads.push(PendingRead {
            read_index,
            confirm_round,
            key,
            reply,
        });
        self.broadcast_append();
        self.try_fire_reads();
    }

    // --- Commit / apply / reads -------------------------------------------

    fn advance_commit(&mut self) {
        if self.raft.role != Role::Leader {
            return;
        }
        let n = self.raft.majority_match();
        // Only entries from the current term may be committed by counting
        // replicas (Figure 8); earlier terms commit indirectly.
        if n > self.raft.commit_index
            && self.raft.log.term_at(n) == Some(self.raft.current_term)
        {
            self.raft.commit_index = n;
            self.apply_committed();
        }
    }

    fn apply_committed(&mut self) {
        while self.raft.last_applied < self.raft.commit_index {
            self.raft.last_applied += 1;
            let idx = self.raft.last_applied;
            if let Some(command) = self.raft.log.get(idx).map(|e| e.command.clone()) {
                self.kv.apply(&command);
            }
            if let Some(reply) = self.pending_writes.remove(&idx) {
                let _ = reply.send(Ok(()));
            }
            debug!(id = self.raft.id, index = idx, "applied entry");
        }
        self.try_fire_reads();
    }

    fn try_fire_reads(&mut self) {
        let confirmed = self.raft.confirmed_round();
        let applied = self.raft.last_applied;
        let mut i = 0;
        while i < self.pending_reads.len() {
            let ready = self.pending_reads[i].confirm_round <= confirmed
                && self.pending_reads[i].read_index <= applied;
            if ready {
                let pending = self.pending_reads.remove(i);
                let value = self.kv.get(&pending.key);
                let _ = pending.reply.send(Ok(value));
            } else {
                i += 1;
            }
        }
    }

    // --- Outbound RPC senders ---------------------------------------------

    fn broadcast_append(&mut self) {
        if self.raft.role != Role::Leader {
            return;
        }
        self.raft.heartbeat_round += 1;
        let round = self.raft.heartbeat_round;
        for peer in self.raft.peers.clone() {
            self.spawn_append_to(peer, round);
        }
    }

    fn spawn_append_to(&self, peer: NodeId, round: u64) {
        let next = self.raft.next_index.get(&peer).copied().unwrap_or(1);
        let prev_log_index = next - 1;
        let prev_log_term = self.raft.log.term_at(prev_log_index).unwrap_or(0);
        let entries = self.raft.log.entries_after(prev_log_index);
        let sent_len = entries.len();

        let args = AppendEntriesArgs {
            term: self.raft.current_term,
            leader_id: self.raft.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.raft.commit_index,
        };

        let addr = self.addrs[&peer].clone();
        let tx = self.self_tx.clone();
        let http = self.http.clone();
        tokio::spawn(async move {
            if let Some(result) = client::send_append_entries(&http, &addr, args).await {
                let _ = tx
                    .send(Event::AppendResponse {
                        from: peer,
                        result,
                        sent_prev_log_index: prev_log_index,
                        sent_len,
                        round,
                    })
                    .await;
            }
        });
    }

    fn spawn_request_vote(&self, peer: NodeId, args: RequestVoteArgs) {
        let addr = self.addrs[&peer].clone();
        let tx = self.self_tx.clone();
        let http = self.http.clone();
        tokio::spawn(async move {
            if let Some(result) = client::send_request_vote(&http, &addr, args).await {
                let _ = tx.send(Event::VoteResponse { from: peer, result }).await;
            }
        });
    }
}
