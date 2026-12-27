use std::collections::BTreeSet;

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
    Normal(Vec<u8>),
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

    // just raw bytes of data
    pub data: Vec<u8>,
}
