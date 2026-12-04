use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Term(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogIndex(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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

#[derive(Debug, Clone, PartialEq)]
pub enum MessageKind {
    RequestVote {
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResponse {
        vote_granted: bool,
    },
    AppendEntries {
        // the entry just before the new ones, follower must have it with this term
        // e.g. sending 6 and 7 with prev 5 term 3, if follower has it append, else reject
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit_index: LogIndex, // raise my commit_index to this, capped at my last new entry
    },
    AppendEntriesResponse {
        accepted: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term, // sender's current term
    pub kind: MessageKind,
}
