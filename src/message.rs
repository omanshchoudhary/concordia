use crate::types::{Entry, LogIndex, NodeId, Snapshot, Term};

#[derive(Debug, Clone, PartialEq)]
pub enum MessageKind {
    RequestVote {
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResponse {
        vote_granted: bool,
    },

    PreVoteRequest {
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    PreVoteResponse {
        vote_granted: bool,
    },

    AppendEntries {
        // the entry just before the new ones, follower must have it with this term
        // e.g. sending 6 and 7 with prev 5 term 3, if follower has it append, else reject
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit_index: LogIndex, // raise my commit_index to this, capped at my last new entry
        heartbeat_number: u64, // goes up every time the leader sends, the reply brings it back
    },
    AppendEntriesResponse {
        accepted: bool,
        last_matching_index: LogIndex, // on accept, how far my log matches the leader's, on reject my last index
        heartbeat_number: u64,         // same number as in the message this replies to
    },
    InstallSnapshot {
        snapshot: Snapshot,
        heartbeat_number: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term, // sender's current term
    pub kind: MessageKind,
}
