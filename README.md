```text
                                            _  _
  ___   ___   _ __    ___   ___   _ __   __| |(_)  __ _
 / __| / _ \ | '_ \  / __| / _ \ | '__| / _` || | / _` |
| (__ | (_) || | | || (__ | (_) || |   | (_| || || (_| |
 \___| \___/ |_| |_| \___| \___/ |_|    \__,_||_| \__,_|
```

A Raft consensus library for Rust, built as a pure, deterministic state machine.

> **Status:** complete and tested by simulation, but not used in production yet.
> The API may still change.

## Install

```sh
cargo add concordia
```

It is on [crates.io](https://crates.io/crates/concordia), and the API docs are on
[docs.rs](https://docs.rs/concordia).

## Design

The core does no I/O: no async runtime, no sockets, no timers, no disk. You feed
it messages and clock ticks, and it gives back a `Ready` that says what to do:

- **save** the snapshot, the new log entries and the hard state,
- **send** the messages, only after saving,
- **apply** the committed entries to your state machine,
- **answer** the reads that are safe now.

The network, the disk and the state machine are yours. Without I/O every run can
be repeated exactly, and that is what makes it possible to test the library by
simulation. The shape follows etcd/raft and raft-rs.

## Features

- Leader election with pre-vote
- Log replication, commit rules and restart safety
- Snapshots and log compaction
- Single-server membership changes with learners
- ReadIndex for linearizable reads
- Client sessions, so a retried command is applied only once

## Example

Three nodes in one process, with a loop in place of the network:

```rust
use concordia::node::{RaftNode, Role};
use concordia::types::{EntryPayload, NodeId};

fn main() {
    let ids = [0, 1, 2].map(NodeId);
    let mut nodes = ids.map(|id| {
        let peers = ids.into_iter().filter(|peer| *peer != id).collect();
        let election_timeout = 10 + id.0 * 3; // different for every node
        let heartbeat_timeout = 2;
        let leader_silence_limit = 10;
        RaftNode::new(
            id,
            peers,
            election_timeout,
            heartbeat_timeout,
            leader_silence_limit,
        )
    });
    let mut command_sent = false;

    for _ in 0..50 {
        let mut messages = Vec::new();

        for node in &mut nodes {
            node.tick();

            if node.role() == Role::Leader && !command_sent {
                node.accept_client_command(1, 1, b"x=1".to_vec());
                command_sent = true;
            }

            let ready = node.ready();
            // save ready.snapshot, then ready.entries, then ready.hard_state here
            messages.extend(ready.messages);

            for entry in ready.committed {
                if let EntryPayload::Normal { command, .. } = entry.payload {
                    println!(
                        "node {} applies {}",
                        node.id().0,
                        String::from_utf8_lossy(&command)
                    );
                }
            }
        }

        for message in messages {
            nodes[message.to.0 as usize].react_on(message);
        }
    }
}
```

## What your app has to do

The library can't check these, and breaking one of them can lose data or stop the
cluster.

**Timeouts**

- Give every node a different election timeout. Two nodes with the same one can
  split the votes forever.
- Use the same `leader_silence_limit` on every node, longer than
  `heartbeat_timeout`.

**Saving**

- Handle every `Ready` completely and in order.
- Save the snapshot first, then the entries, and the hard state last. One write
  that can't be cut in half is fine too.
- Send the messages and apply the committed entries only after everything is saved.
- After saving a snapshot, delete the entries it covers. If your entry at its last
  index has a different term, delete the whole log.
- Before adding new entries, delete your own from the index of the first new one on.

**Restarting**

- Give `restart` the config list the node was first started with, or an empty one
  if it came with `join`. With a wrong one, a node can make itself leader.

**Applying**

- Load a snapshot from a `Ready` only if it is ahead of your state machine.
- After a restart, start your state machine from the saved snapshot, or empty if
  there is none. The committed entries after it are given out again.

**Clients**

- Send commands and reads to the leader. `accept_client_command` and
  `request_read` return `false` if the node refuses.
- A client waits for the answer to one command before it sends the next, with a
  higher idempotency number. A retry uses the same number.
- A repeated command is given out only once. If a client retries a command that is
  already applied, answer it from your own memory.
- Answer a read after applying the committed entries of the same `Ready`. If the
  leader changes, a read may never come back, so clients need a timeout.

**Members**

- Start a new node with `join`, add it with `add_learner`, and promote it only when
  it has caught up.
- Shut a node down after its removal is committed, and never use its id again.

## Testing

A deterministic simulator runs a whole cluster in one process, with random:

- crashes, also in the middle of a save, and restarts from what was on disk
- nodes that never come back
- lost, late, reordered and duplicated messages, and network partitions
- snapshots and membership changes

Raft's safety rules are checked while it runs: election safety, log matching,
leader completeness and state machine safety. Every answer the clients got is
checked for linearizability. CI runs 20,000 new seeds on every push.

Every failure can be replayed from its seed:

```sh
SEEDS=20000 cargo test --release --test sim random_faults
SEED=171 cargo test --test sim random_faults -- --nocapture
```

## Known limits

- A leader that can still send but no longer hears anyone stays leader, and the
  cluster stops until the network is repaired. No data is lost.
- A disk that loses or damages data after it said the data is saved is not handled.

## References

- Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf)
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
