```
                                            _  _
  ___   ___   _ __    ___   ___   _ __   __| |(_)  __ _
 / __| / _ \ | '_ \  / __| / _ \ | '__| / _` || | / _` |
| (__ | (_) || | | || (__ | (_) || |   | (_| || || (_| |
 \___| \___/ |_| |_| \___| \___/ |_|    \__,_||_| \__,_|
```

A Raft consensus library for Rust, built as a pure, deterministic state machine.

> **Status:** early development. The API is not stable and the crate is not yet
> published. Not for production use until the simulation suite is in place.

## Design

Concordia's core does no I/O. No async runtime, no sockets, no timers, no disk.
The caller feeds it inbound messages and logical clock ticks, and it answers with
a `Ready` describing exactly what must happen next:

- **persist** the hard state and new log entries,
- **send** outbound messages, only after persisting,
- **apply** committed entries to the state machine.

Storage and transport are traits the consumer implements. Keeping the core free
of I/O makes every execution reproducible, which is what allows it to be tested
by deterministic simulation.

```rust
impl RaftNode {
    fn react_on(&mut self, msg: Message);
    fn tick(&mut self);
    fn ready(&mut self) -> Ready;
    fn advance(&mut self, ready: Ready);
}
```

The shape follows etcd/raft and raft-rs. The exact API is still settling.

## Features

- Leader election with pre-vote
- Log replication, commit rules and restart safety
- Snapshots and log compaction
- Single-server membership changes with learner catch-up
- ReadIndex for linearizable reads
- Client sessions for exactly-once semantics

## Testing

Correctness is established by a deterministic simulator that runs a whole
cluster in one process:

- seeded RNG and virtual clock, so every failure replays from its seed
- network faults: drop, delay, reorder, duplicate, partition
- crash-restart that discards all non-persisted state
- storage faults: torn writes, lost fsync, truncated log tail
- Raft safety invariants checked after every step: election safety, log
  matching, leader completeness, state machine safety
- linearizability checking over client histories
- a seed sweep in CI

## References

- Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf)
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
