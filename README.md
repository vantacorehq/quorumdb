![quorumdb](banner.svg)

# quorumdb

In-process **3-node Raft** key-value store. Pure Rust. Zero external dependencies.

An educational, in-process Raft protocol model with leader election, log replication, and majority commit. The standalone WAL helper is not wired into `Cluster` or `RaftNode` persistence.

## What it is

- Fixed 3-node cluster running inside one process
- Raft: RequestVote + AppendEntries, term safety, log matching
- In-memory state machine (`Put` / `Delete`)
- Standalone on-disk WAL helper: append, torn-tail repair, replay, and atomic truncation (not integrated with consensus state)
- Deterministic in-process cluster driver for protocol tests
- Real TCP RPC transport with versioned, length-prefixed RequestVote and AppendEntries frames
- Bounded frame and entry counts, read/write timeouts, malformed-frame rejection
- The TCP transport is an embeddable RPC layer; the demo Cluster does not yet run a full multi-process event loop

## Quick start

```rust
use quorumdb::cluster::Cluster;

let mut cluster = Cluster::new();
assert!(cluster.elect(1));
cluster.put(1, "alpha", b"one").unwrap();
assert_eq!(cluster.get(2, "alpha").unwrap(), b"one");
assert_eq!(cluster.leader_id(), Some(1));
```

## TCP transport

The transport layer can send Raft RPCs to a peer and serve one incoming request
against a mutable node:

```rust
use std::collections::HashMap;
use quorumdb::network::{RpcRequest, TcpTransport, Transport, TransportError};
use quorumdb::raft::RequestVoteArgs;

fn send_vote() -> Result<(), TransportError> {
    let transport = TcpTransport::new(HashMap::from([
        (2, "127.0.0.1:7002".to_owned()),
    ]));
    let _reply = transport.send(2, RpcRequest::RequestVote(RequestVoteArgs {
        term: 1,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    }))?;
    Ok(())
}
```

On the receiving node, bind a `TcpListener` and call
`TcpTransport::serve_once(&listener, &mut raft_node)` from its event loop.
The wire protocol has a 16 MiB frame ceiling and a three-second socket timeout.
It is unauthenticated plaintext TCP: use only on a trusted private network or
place it behind an authenticated encrypted transport.

The current demo cluster remains an in-process protocol harness. TCP RPC is
implemented, but durable Raft term/vote/log persistence and a production
multi-process scheduler are not yet integrated.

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
