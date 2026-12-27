use crate::message::Message;
use crate::types::{Entry, LogIndex, NodeId, Snapshot, Term};

#[derive(Debug, Clone, PartialEq)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub commit_index: LogIndex,
}

#[derive(Debug)]
pub struct Ready {
    // save this last, its commit index counts on the snapshot and entries being on disk already
    pub hard_state: Option<HardState>,

    // entries that are in log but not persistent in disk
    pub entries: Vec<Entry>,

    // new snapshot to save to disk, the entries it covers can be deleted from there after that
    pub snapshot: Option<Snapshot>,

    // send these only after hard_state and entries are saved to disk, like a transaction writing to the WAL first
    pub messages: Vec<Message>,

    // entries that became committed since the last ready, to be applied to the state machine
    pub committed: Vec<Entry>,

    // ids of the reads that are safe now, answer them after applying committed, nothing to save
    pub reads: Vec<u64>,
}
