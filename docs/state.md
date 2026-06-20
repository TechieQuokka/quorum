# quorum — Log & State Data Structures

Concrete data model for the Raft core and the KV state machine. Companion to
[architecture.md](architecture.md) and [events.md](events.md). Field semantics
follow the Raft paper, Figure 2.

## 1. Scalar types

```text
type NodeId = u64;   // node identity from --id
type Term   = u64;   // monotonically increasing; 0 means "none"
type Index  = u64;   // log position; 0 is the sentinel (see §3)
```

## 2. Command & LogEntry

```text
enum Command {
    Put    { key: String, value: String },
    Delete { key: String },
    Noop,                                   // leader's no-op on election (read-index)
}

struct LogEntry {
    term:    Term,      // term in which the entry was created by a leader
    index:   Index,     // position in the log (== Vec position; see §3)
    command: Command,
}
```

`Get` is never a command — reads do not enter the log (see events.md §6).
`index` is stored explicitly for clarity even though it equals the Vec position;
it makes RPC bookkeeping and logs/traces self-describing.

## 3. The log: 1-based with a sentinel at position 0

The Raft paper indexes the log from 1; index 0 means "before the first entry".
We reconcile this with Rust's 0-based `Vec` by storing a **sentinel entry** at
position 0:

```text
log[0] = LogEntry { term: 0, index: 0, command: Noop }   // never applied, never sent
log[i] = the i-th real entry, for i >= 1
```

Consequences (all clean, no off-by-one specials):
- `log_index == Vec position`. No translation anywhere.
- `last_log_index() = log.len() as Index - 1`  (0 when only the sentinel exists)
- `last_log_term()  = log[last_log_index()].term`  (0 for an empty log)
- `term_at(i)       = log[i].term`  (valid for i in 0..=last_log_index)
- `prev_log_index = 0` in an AppendEntries naturally resolves to the sentinel
  with `prev_log_term = 0`, so the very first replication matches trivially.

The sentinel is never applied to the state machine and never shipped in
`AppendEntriesArgs.entries`.

## 4. RaftState

```text
struct RaftState {
    id:    NodeId,
    peers: Vec<NodeId>,          // other nodes; cluster size = peers.len() + 1

    // --- "persistent" in the paper (in-memory only here; no disk) ---
    current_term: Term,          // latest term seen
    voted_for:    Option<NodeId>,// candidate voted for in current_term
    log:          Vec<LogEntry>, // index 0 = sentinel (§3)

    // --- volatile, all nodes ---
    role:         Role,          // Follower | Candidate | Leader
    commit_index: Index,         // highest known-committed index
    last_applied: Index,         // highest index applied to the state machine
    leader_id:    Option<NodeId>,// current leader, for client forwarding

    // --- volatile, leader only (reinitialized after election) ---
    next_index:  HashMap<NodeId, Index>, // per peer: next entry to send
    match_index: HashMap<NodeId, Index>, // per peer: highest known-replicated

    // --- election bookkeeping (candidate) ---
    votes_granted: HashSet<NodeId>,      // who granted us this term

    // --- parked client replies (events.md §5, §6) ---
    pending_writes: HashMap<Index, ClientReply>,
    pending_reads:  Vec<PendingRead>,
}
```

### Index invariants (must always hold)
```text
0 <= last_applied <= commit_index <= last_log_index()
voted_for is meaningful only within current_term (cleared when term advances)
leader-only: for each peer p,  match_index[p] <= last_log_index()
                               next_index[p]  >= 1
```

### Leader reinitialization (on becoming leader)
```text
for each peer p:
    next_index[p]  = last_log_index() + 1
    match_index[p] = 0
then append a Noop entry in current_term (read-index prerequisite)
```

## 5. AppendEntries receiver: consistency check & truncation

This is the easiest place to corrupt a committed log. The receiver follows
Figure 2 receiver rules **exactly**, including the subtlety in step 3.

Given `AppendEntriesArgs { prev_log_index, prev_log_term, entries, leader_commit }`:

1. **Term gate** — if `args.term < current_term`, reply `success=false`.
   Otherwise apply the term rule, become Follower, record `leader_id`, reset
   the election timer.
2. **Log-match check** — if `prev_log_index > last_log_index()`, or
   `term_at(prev_log_index) != prev_log_term`, reply `success=false`
   (leader will back up `next_index`).
3. **Conflict-aware append (do NOT blindly truncate):**
   ```text
   for (offset, entry) in entries.enumerate():
       i = prev_log_index + 1 + offset
       if i <= last_log_index():
           if term_at(i) != entry.term:        // real conflict
               log.truncate(i)                  // drop i and everything after
               log.push(entry)
           // else: identical entry already present -> skip (idempotent)
       else:
           log.push(entry)
   ```
   Why not `truncate(prev_log_index + 1)` then append all? Because a delayed or
   duplicate AppendEntries could otherwise truncate entries that were already
   appended and **committed** by a later RPC. Truncating only at the *first
   real conflict* keeps the receiver idempotent and safe.
4. **Advance commit** — if `leader_commit > commit_index`, set
   `commit_index = min(leader_commit, index of last new entry)`, then apply
   (§7). Reply `success=true`.

## 6. Leader commit advancement

After updating `match_index` from a successful `AppendResponse`:
```text
for N in (commit_index+1 ..= last_log_index()).rev():
    if term_at(N) == current_term                        // Figure 8 rule
       and majority of { match_index[p] : peers } >= N    // self counts implicitly
    then commit_index = N; break
apply(§7)
```
Only entries from the **current term** may be committed by counting replicas;
earlier-term entries become committed indirectly once a current-term entry
above them commits.

## 7. State machine (KV)

```text
struct KvStore { map: HashMap<String, String> }

apply(entry):
    match entry.command:
        Put    { key, value } => map.insert(key, value)
        Delete { key }         => map.remove(key)
        Noop                   => ()        // no state change
```

Application loop (run whenever `commit_index` moves):
```text
while last_applied < commit_index:
    last_applied += 1
    kv.apply(log[last_applied])
    // resolve pending_writes[last_applied] -> Ok  (events.md §5)
    // fire any pending_reads whose read_index <= last_applied & leadership-confirmed
```

`Get` reads `map.get(key)` directly at step 4 of the read-index protocol; it
never touches `last_applied`/`log`.

## 8. Snapshot of who-owns-what

- Only the event-loop task ever reads or writes `RaftState` and `KvStore`.
- `Vec<LogEntry>` grows unboundedly (no compaction — out of scope); fine for a
  local toy.
