# quorum — Events & Messages

Specifies the message types flowing into the single Raft event loop, and how
each is handled. See [architecture.md](architecture.md) for the surrounding
actor model. All Raft state is owned by one task; everything below is how the
outside world talks to it.

## 1. Sources of stimuli

The event loop reacts to four kinds of stimuli:

| Source                | Origin              | Delivery                       |
|-----------------------|---------------------|--------------------------------|
| Inbound RPC requests  | peer nodes (HTTP)   | `inbox` channel (need reply)   |
| Client operations     | client (HTTP)       | `inbox` channel (need reply)   |
| Outbound RPC results  | our own peer calls  | `inbox` channel (no reply)     |
| Timers                | local time          | `select!` arms (no channel)    |

Only the first three travel over the `mpsc<Event>` inbox, because they
originate in *other* tasks (the axum server task, or spawned reqwest tasks).
Timers originate locally and are handled as dedicated `select!` arms — there is
nothing to receive from a channel.

```text
select! {
    Some(event) = inbox.recv()  => handle(event),
    _ = election_timer            => on_election_timeout(),   // Follower / Candidate
    _ = heartbeat_tick             => on_heartbeat_tick(),     // Leader
}
```

## 2. The `Event` enum

```text
enum Event {
    // --- Inbound RPC requests (from peers); reply drives the HTTP response ---
    RequestVote {
        args:  RequestVoteArgs,
        reply: oneshot::Sender<RequestVoteResult>,
    },
    AppendEntries {
        args:  AppendEntriesArgs,
        reply: oneshot::Sender<AppendEntriesResult>,
    },

    // --- Client operations; reply drives the client's HTTP response ---
    ClientGet {
        key:   String,
        reply: oneshot::Sender<Result<Option<String>, ClientError>>,
    },
    ClientPut {
        key:   String,
        value: String,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    ClientDelete {
        key:   String,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },

    // --- Outbound RPC results (responses to calls we initiated); no reply ---
    VoteResponse {
        from:   NodeId,
        result: RequestVoteResult,
    },
    AppendResponse {
        from:   NodeId,
        result: AppendEntriesResult,
        // context needed to update matchIndex/nextIndex on success,
        // captured at send time so the loop holds no per-inflight state:
        sent_prev_log_index: u64,
        sent_entries_len:    usize,
    },
}
```

### Why carry `sent_prev_log_index` / `sent_entries_len` on `AppendResponse`
On a successful AppendEntries, the leader must set
`matchIndex[peer] = prev_log_index + entries_len` and
`nextIndex[peer] = matchIndex[peer] + 1`. Carrying the sent context in the
response message lets the loop compute this without tracking in-flight requests
in its own state. On failure it just decrements `nextIndex[peer]` and retries.

## 3. `ClientError` and follower forwarding

```text
enum ClientError {
    NotLeader { leader_id: Option<NodeId> },  // we are not the leader
    LostLeadership,                            // stepped down before commit
}
```

- A client op reaching a non-leader is **not** rejected at the HTTP layer
  (which doesn't know the role). It goes to the loop, the loop sees it is not
  Leader, and replies `NotLeader { leader_id }`.
- The HTTP handler maps `ClientError` to a redirect/forward:
  - `NotLeader { leader_id: Some(id) }` → HTTP 307 to that node's address.
  - `NotLeader { leader_id: None }` (no leader yet) → HTTP 503 (retry).
  - `LostLeadership` → HTTP 503 (retry; client re-resolves the leader).

## 4. Handling each event (dispatch summary)

Every inbound RPC first applies the **term rule** (Figure 2): if
`args.term > current_term`, adopt the term, become Follower, clear `voted_for`.
Every RPC *response* applies the same rule on its `term`.

| Event            | Role check | Effect                                                        |
|------------------|------------|---------------------------------------------------------------|
| `RequestVote`    | any        | term rule; grant iff `voted_for ∈ {None, cand}` AND candidate log ≥ ours (up-to-date); reply `{term, vote_granted}`; reset election timer if granted |
| `AppendEntries`  | any        | term rule; if from current leader, set `leader_id`, reset election timer; consistency check at `prev_log_index/term`; truncate conflicts, append; advance `commit_index` from `leader_commit`; reply `{term, success}` |
| `ClientPut/Delete` | Leader   | append `LogEntry{term, command}` to log; **park `reply`** keyed by entry index; replicate. Non-leader → `NotLeader` |
| `ClientGet`      | Leader     | read-index protocol (see §6); **park `reply`** until confirmed+applied. Non-leader → `NotLeader` |
| `VoteResponse`   | Candidate  | term rule; count grant; on majority → become Leader, init `next_index`/`match_index`, **append no-op (current term)** (§6.1), broadcast heartbeat |
| `AppendResponse` | Leader     | term rule; success → update `match_index`/`next_index`, try advance commit; failure → decrement `next_index`, retry |

## 5. Parked client replies (write path)

A `ClientPut`/`ClientDelete` cannot be answered when received — the entry must
first be committed and applied. The leader keeps:

```text
pending: HashMap<u64 /* log index */, oneshot::Sender<Result<(), ClientError>>>
```

1. On the client op, append the entry at index `i`, insert `reply` into
   `pending[i]`, and replicate.
2. When `commit_index` advances and entries are applied to the state machine,
   for each newly applied index `i`, take `pending[i]` (if any) and send `Ok`.
3. If this node loses leadership before `i` commits, drain matching pending
   senders with `Err(LostLeadership)` so clients can retry elsewhere.

## 6. Read handling — read-index (canonical, Raft §6.4 / §8)

`ClientGet` does **not** enter the log. It is answered with the **read-index**
protocol so reads are linearizable.

### 6.1 Prerequisite: commit a no-op on becoming leader
A freshly elected leader does not yet know which entries from prior terms are
committed (the commit rule forbids committing prior-term entries directly —
see Figure 8). So on winning an election the leader appends a **no-op entry in
its current term** and replicates it. Once that no-op commits, the leader's
`commit_index` provably covers all entries from earlier terms, making
read-index safe. Until then, reads wait.

### 6.2 Serving a `ClientGet`
1. **Capture** `read_index = commit_index` at the moment the read arrives.
2. **Confirm leadership**: exchange one round of heartbeats (AppendEntries) and
   wait for acks from a **majority** in the current term. This guarantees no
   other leader has superseded us, so `read_index` is not stale.
3. **Wait for apply**: block the read until `last_applied >= read_index`.
4. **Answer** from the state machine and send the value back over `reply`.

### 6.3 Bookkeeping
The leader keeps parked reads, each remembering its `read_index` and reply:

```text
pending_reads: Vec<{ read_index: u64,
                     reply: oneshot::Sender<Result<Option<String>, ClientError>> }>
```

- A read is *leadership-confirmed* once a majority heartbeat round in the
  current term has completed at or after the read arrived.
- A confirmed read fires as soon as `last_applied >= read_index`.
- On losing leadership, drain `pending_reads` with `Err(LostLeadership)` (same
  as parked writes, §5) so the client retries against the new leader.

## 7. RPC arg/result types (recap from architecture)

```text
RequestVoteArgs     { term, candidate_id, last_log_index, last_log_term }
RequestVoteResult   { term, vote_granted }
AppendEntriesArgs   { term, leader_id, prev_log_index, prev_log_term,
                      entries: Vec<LogEntry>, leader_commit }
AppendEntriesResult { term, success }
```

Baseline uses Figure 2 semantics: on AppendEntries failure the leader
decrements `next_index` by one and retries (no conflict-hint optimization).
