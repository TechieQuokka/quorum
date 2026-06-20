# quorum — Architecture

A toy distributed key-value store in Rust, implementing the Raft consensus
algorithm faithfully (Raft paper, Figure 2). Built as a conceptual/learning
exercise. **Not for production.**

## 1. Goals & Non-Goals

### Goals
- Run a local cluster of 3–5 nodes, each as a separate process on its own port.
- Implement Raft canonically: leader election, log replication, safety rules.
- Expose a client HTTP API (`GET/PUT/DELETE /kv/:key`).
- Forward client writes from followers to the current leader.
- Make the mapping from Raft paper rules → code as direct and inspectable as
  possible (clarity over performance).

### Non-Goals (out of scope)
- Disk persistence / snapshots / log compaction.
- Dynamic membership changes (add/remove nodes).
- TLS, authentication.
- Multi-machine deployment (local-only).

## 2. System Context

```
                 client (curl)
                      |
        PUT /kv/foo   |   GET /kv/foo
                      v
   +------------------------------------------+
   |  local machine                           |
   |                                          |
   |  node 1        node 2        node 3      |
   |  :7001  <----> :7002  <----> :7003       |
   |    \___________  |  ___________/         |
   |                \ | /                      |
   |          Raft RPC over HTTP              |
   +------------------------------------------+
```

- Each node is one OS process: `cargo run -- --id N --port P --peers ...`.
- All inter-node traffic and all client traffic is HTTP/JSON over localhost.

## 3. Node Anatomy (layers)

A single node is composed of three layers around one owned state core:

```
   +-------------------------------------------------------------+
   |  HTTP layer  (axum server, one per node)                    |
   |                                                             |
   |   client routes            internal Raft routes             |
   |   GET/PUT/DELETE /kv/:key   POST /raft/request_vote          |
   |                            POST /raft/append_entries         |
   +----------------------------+--------------------------------+
                                |  (events in / responses out)
                                v
   +-------------------------------------------------------------+
   |  Raft core  (single event-loop task, owns all state)        |
   |                                                             |
   |   role (Follower/Candidate/Leader), currentTerm, votedFor,  |
   |   log[], commitIndex, lastApplied, (leader) nextIndex[],    |
   |   matchIndex[], election & heartbeat timers                 |
   +----------------------------+--------------------------------+
            |  apply committed entries        ^  peer RPC calls
            v                                 |  (reqwest client)
   +---------------------+         +-----------+-------------------+
   |  State machine      |         |  Peer RPC client            |
   |  (KV: HashMap)      |         |  reqwest -> other nodes      |
   +---------------------+         +------------------------------+
```

### Why a single owned state core (actor model)
Raft (Figure 2) is specified as: handle one event at a time, compare terms,
transition state, reply — atomically. We mirror that directly:

- **All Raft state is owned by exactly one tokio task** (the event loop).
  No `Mutex`, no shared mutable state, no torn updates.
- Every external stimulus (an incoming RPC, a client request, a timer firing,
  a peer's RPC response) is converted into a **message** and sent to the loop
  over an `mpsc` channel.
- The loop processes messages serially, so each Raft rule executes atomically
  by construction.

This keeps the core clear: handlers map `(state, event) -> (state, actions)`,
one Raft rule at a time.

## 4. Concurrency Model

### Task topology per node
- **1 × event-loop task** — owns Raft state; the only writer of that state.
- **1 × axum server task** — accepts client + Raft HTTP requests, translates
  each into a message + a `oneshot` reply channel, awaits the reply, responds.
- **N × outbound RPC tasks** — short-lived; spawned by the loop to call peers
  via `reqwest`; their results come back as messages to the loop.

### Event loop sketch
```text
loop {
    select! {
        msg = inbox.recv()        => handle_message(msg),     // RPCs, client ops, RPC results
        _   = election_timer       => start_election(),        // (Follower/Candidate)
        _   = heartbeat_tick        => broadcast_append(),      // (Leader only)
    }
}
```

### Message taxonomy (internal event enum)
See [events.md](events.md) for the authoritative definition. In brief:
- `RequestVote { args, reply }` / `AppendEntries { args, reply }` — inbound RPCs.
- `ClientGet/ClientPut/ClientDelete { ..., reply }` — client ops.
- `VoteResponse { from, result }` — outbound RequestVote responses.
- `AppendResponse { from, result, sent_prev_log_index, sent_entries_len }` —
  outbound AppendEntries responses (drives nextIndex/matchIndex bookkeeping).

`reply` is a `oneshot::Sender`, so HTTP handlers stay thin and synchronous-looking
while all decisions happen in the loop.

## 5. Timing Model

- **Election timeout**: randomized (e.g. 150–300 ms), reset on every *valid*
  AppendEntries from the current leader and on granting a vote.
- **Heartbeat interval**: fixed and shorter than the minimum election timeout
  (e.g. 50 ms); leader broadcasts empty AppendEntries to suppress elections.
- Uses **real `tokio::time` timers** inside the `select!`.

## 6. Key Flows

### 6.1 Write path (client PUT to leader)
```
client → leader: PUT /kv/foo "bar"
leader: append {term, foo=bar} to local log
leader → followers: AppendEntries(prevLog..., entries=[foo=bar])
followers: consistency check ok → append → ack
leader: once majority matchIndex covers the entry AND entry.term == currentTerm
        → advance commitIndex → apply to KV state machine
leader → client: 200 OK
```

### 6.2 Write path (client PUT to a follower)
```
client → follower: PUT /kv/foo
follower: not leader → forward/redirect to known leaderId
          (HTTP 307 or transparent proxy to leader's address)
```

### 6.3 Leader election
```
follower: election timeout elapses with no heartbeat
        → currentTerm++, role=Candidate, votedFor=self, reset timer
        → RequestVote to all peers (lastLogIndex/Term included)
peers: grant iff term ok AND votedFor in {null, candidate}
       AND candidate log is at least as up-to-date as theirs
candidate: on majority of grants → role=Leader
         → initialize nextIndex[]=lastLogIndex+1, matchIndex[]=0
         → append a Noop entry in current term (read-index prerequisite, events.md §6.1)
         → immediately broadcast heartbeats
```

## 7. Canonical Safety Rules (must-not-skip)

These are the learning core and are enforced verbatim from Figure 2:
1. **Term update on any RPC**: if `args.term > currentTerm`, set
   `currentTerm = args.term`, become Follower, clear `votedFor` — applies to
   both received requests and received responses.
2. **Vote granting**: only if `votedFor ∈ {null, candidateId}` *and* the
   candidate's log is at least as up-to-date (compare `lastLogTerm` first,
   then `lastLogIndex`).
3. **AppendEntries consistency**: reject if log doesn't contain a matching
   entry at `prevLogIndex`/`prevLogTerm`; leader decrements `nextIndex` and
   retries. Conflicting existing entries are truncated before appending.
4. **Commit advancement**: a leader may only advance `commitIndex` to an index
   replicated on a majority **whose entry has `term == currentTerm`**
   (Figure 8 hazard).
5. **State machine application**: while `commitIndex > lastApplied`, increment
   `lastApplied` and apply that log entry to the KV store, in order.

## 8. Module Structure (planned)

```
src/
  main.rs          // CLI parse, boot node: spawn event loop + axum server
  config.rs        // --id --port --peers parsing, cluster config
  raft/
    mod.rs
    state.rs       // RaftState: term, votedFor, log, role, indices
    role.rs        // Follower / Candidate / Leader
    message.rs     // RPC arg/result types + internal event enum
    node.rs        // event loop + Figure 2 rule handlers
    log.rs         // LogEntry, log-matching helpers
  rpc/
    server.rs      // axum routes (raft + kv), request -> message translation
    client.rs      // reqwest peer RPC client
  kv.rs            // state machine (HashMap), applies committed entries
```

## 9. Data Types (interface sketch)

```text
LogEntry        { term: u64, index: u64, command: Command }
Command         = Put { key, value } | Delete { key } | Noop  // Get does not enter the log; Noop = leader election no-op
Role            = Follower | Candidate | Leader

RaftState {
  // persistent-in-spec (in-memory only here)
  current_term: u64,
  voted_for: Option<NodeId>,
  log: Vec<LogEntry>,
  // volatile
  role: Role,
  commit_index: u64,
  last_applied: u64,
  leader_id: Option<NodeId>,
  // leader-only
  next_index: HashMap<NodeId, u64>,
  match_index: HashMap<NodeId, u64>,
}

RequestVoteArgs    { term, candidate_id, last_log_index, last_log_term }
RequestVoteResult  { term, vote_granted }
AppendEntriesArgs  { term, leader_id, prev_log_index, prev_log_term,
                     entries: Vec<LogEntry>, leader_commit }
AppendEntriesResult{ term, success }   // baseline: no conflict hint (events.md §7)
```

## 10. Persistence Caveat (consequence of no disk)

Raft requires `currentTerm`, `votedFor`, and `log[]` to survive restarts for
safety. Since persistence is out of scope, a killed node loses all state and,
if restarted, rejoins empty. The local demo therefore favors
"kill a node, observe re-election" over "restart a node and expect its old
state back."
```
```
