use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Term(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogIndex(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub voters: BTreeSet<NodeId>,
    pub learners: BTreeSet<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryPayload {
    // a client that gets no answer sends the same command again with the same idempotency number
    Normal {
        client_id: u64,
        idempotency_number: u64,
        command: Vec<u8>,
    },
    NoOp,
    Config(ClusterConfig),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub index: LogIndex,
    pub payload: EntryPayload,
}

// picture of our saved data at a point in time in the past, which let us delete the log before it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    // index of the last log entry whose changes are included in this snapshot
    pub last_index: LogIndex,

    // term of that same last entry
    pub last_term: Term,

    // last config list (voters and learners) till last_index, its log entry gets deleted so it is kept here
    pub config: ClusterConfig,

    // last idempotency number applied for each client till last_index, kept for the same reason
    pub last_applied_number: BTreeMap<u64, u64>,

    // just raw bytes of data
    pub data: Vec<u8>,
}
