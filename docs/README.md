# quorum — Design Docs

A toy distributed key-value store in Rust implementing Raft canonically
(Raft paper, Figure 2). Conceptual/learning exercise, local-only, no production
use. The design is split across three documents plus this index.

## Documents

| Doc                            | Scope                                                        |
|--------------------------------|-------------------------------------------------------------|
| [architecture.md](architecture.md) | System context, node layers, actor concurrency model, task topology, timing, module layout, high-level flows |
| [events.md](events.md)         | The `Event` enum into the loop, per-event dispatch, parked client replies, follower forwarding, read-index reads |
| [state.md](state.md)           | `LogEntry`/`Command`, 1-based-with-sentinel log, `RaftState` fields & invariants, AppendEntries truncation, commit advancement, KV state machine |

Read order: **architecture → events → state**.

## Settled decisions

- **Concurrency:** single event-loop task owns all Raft state; no locks.
  Everything external arrives as a message on an `mpsc` inbox; timers are
  `select!` arms.
- **Transport:** one axum server per node serving both client routes
  (`/kv/:key`) and Raft routes (`/raft/*`); peer calls via `reqwest`. All
  HTTP/JSON over localhost.
- **Timing:** real `tokio::time` timers; randomized election timeout
  (150–300 ms), fixed heartbeat (~50 ms).
- **Reads:** linearizable via **read-index** (Raft §6.4/§8), including the
  no-op-on-election prerequisite.
- **Log indexing:** 1-based with a sentinel at position 0 (log index == Vec
  position).
- **AppendEntries failure recovery:** baseline `next_index` decrement-by-one,
  no conflict-hint optimization.
- **Forwarding:** non-leader returns `NotLeader { leader_id }`; HTTP maps to
  307 (known leader) / 503 (unknown or lost leadership).

## Canonical safety checklist (must hold in implementation)

- [ ] Term rule applied on every RPC **request and response** (adopt higher
      term, step down to Follower, clear `voted_for`).
- [ ] Vote granted only if `voted_for ∈ {None, candidate}` AND candidate log is
      at least as up-to-date (compare `last_log_term`, then `last_log_index`).
- [ ] AppendEntries rejects on `prev_log_index`/`prev_log_term` mismatch.
- [ ] Truncate only at the **first real conflict**, never blindly — preserves
      committed entries against delayed/duplicate RPCs (state.md §5).
- [ ] Leader commits by majority only for **current-term** entries (Figure 8);
      earlier-term entries commit indirectly (state.md §6).
- [ ] State machine applies entries in order while
      `last_applied < commit_index`; sentinel and Noop never mutate KV.
- [ ] New leader appends a current-term Noop before serving read-index reads.
- [ ] Invariant `0 ≤ last_applied ≤ commit_index ≤ last_log_index` preserved.

## Out of scope (fixed)

Disk persistence/snapshots, log compaction, dynamic membership, TLS, auth,
multi-machine deployment. A killed node loses all state and rejoins empty.

## Coverage / boundaries of this design

Covered to the level needed to start implementing: data model, concurrency
model, message flow, RPC semantics, safety rules, client API behavior. Details
left to implementation (not gaps): exact timer reset call sites, concrete axum
route handlers, serde wire shapes, CLI parsing specifics.
