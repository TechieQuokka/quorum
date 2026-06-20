# quorum

A toy distributed key-value store in Rust implementing the **Raft** consensus
algorithm (leader election + log replication) faithfully to the paper's
Figure 2. Built as a conceptual/learning exercise.

> **Not for production.** No disk persistence, no snapshots, no dynamic
> membership, no TLS/auth. Local-only. Use etcd or TiKV for real work.

## What it does

- A local cluster of 3–5 nodes, each a separate process on its own port.
- Raft leader election (randomized election timeout, terms, votes).
- Log replication (AppendEntries, commit index, state-machine apply).
- Client HTTP API: `GET /kv/:key`, `PUT /kv/:key`, `DELETE /kv/:key`.
- Linearizable reads via the read-index protocol (Raft §6.4/§8).
- Non-leader nodes redirect client writes/reads to the current leader (HTTP 307).

The design is documented in [`docs/`](docs/README.md)
(architecture, events, state).

## Build

```bash
cargo build
cargo test        # unit tests for the log/up-to-date/truncation rules
```

## Run a local 3-node cluster

Each node needs its `--id`, `--port`, and the `--peers` address book
(`id=host:port`, comma-separated):

```bash
cargo run -- --id 1 --port 7001 --peers 2=localhost:7002,3=localhost:7003
cargo run -- --id 2 --port 7002 --peers 1=localhost:7001,3=localhost:7003
cargo run -- --id 3 --port 7003 --peers 1=localhost:7001,2=localhost:7002
```

Set `RUST_LOG=quorum=info` (or `=debug`) to watch elections and replication.

## Use it

```bash
# Write (any node; followers redirect to the leader, so use -L)
curl -L -X PUT localhost:7002/kv/foo -d 'bar'

# Read
curl -L localhost:7003/kv/foo        # -> bar

# Delete
curl -L -X DELETE localhost:7001/kv/foo
```

A request to a follower without `-L` returns `307 Temporary Redirect` with a
`Location` header pointing at the leader.

## Failover demo

Kill the leader and watch a survivor take over while committed data persists:

```bash
# find the leader in the logs ("became leader"), kill it, then:
curl -L localhost:7002/kv/foo        # still served after re-election
```

## Status

- [x] Node state machine (Follower / Candidate / Leader)
- [x] RequestVote RPC
- [x] AppendEntries RPC + heartbeat
- [x] Client HTTP API
- [x] Leader forwarding
- [x] Local 3-node cluster demo

## References

- [Raft paper — In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- [raft.github.io visualization](https://raft.github.io/)
