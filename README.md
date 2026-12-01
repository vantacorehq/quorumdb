![quorumdb](banner.svg)

# quorumdb

In-process **3-node Raft** key-value store. Pure Rust. Zero external dependencies.

An educational, in-process Raft protocol model with leader election, log replication, and majority commit. The standalone WAL helper is not wired into `Cluster` or `RaftNode` persistence.

## What it is

- Fixed 3-node cluster running inside one process
- Raft: RequestVote + AppendEntries, term safety, log matching
- In-memory state machine (`Put` / `Delete`)
- Standalone on-disk WAL helper: append, torn-tail repair, replay, and atomic truncation (not integrated with consensus state)
- No TCP — the network is replaced by direct method calls

## Quick start

```rust
use quorumdb::cluster::Cluster;

let mut cluster = Cluster::new();
assert!(cluster.elect(1));
cluster.put(1, "alpha", b"one").unwrap();
assert_eq!(cluster.get(2, "alpha").unwrap(), b"one");
assert_eq!(cluster.leader_id(), Some(1));
```

## WAL helper

This utility is independently usable; it does **not** make the in-memory cluster crash-recoverable. The current cluster has no persistent term/vote/log storage and is not a production distributed database.


```rust
use quorumdb::storage::Wal;
use quorumdb::raft::LogEntry;

let mut wal = Wal::open("log.dat")?;
wal.append(&LogEntry { term: 1, index: 1, command: b"cmd".to_vec() })?;
let entries = Wal::read_all("log.dat")?;
Wal::truncate_from("log.dat", 1)?;
```

## Build

```sh
cargo test
cargo run
```

## License

MIT
