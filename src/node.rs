use crate::types::{Entry, LogIndex, NodeId, Term};

#[derive(Debug)]
enum Role {
    Leader,
    Candidate,
    PreCandidate,
    Follower,
}

// equivalent to one server running in the cluster according to raft
#[derive(Debug)]
pub struct RaftNode {
    id: NodeId,
    role: Role,

    // node's own term
    current_term: Term,

    // who this node voted for in current_term
    voted_for: Option<NodeId>,

    // highest entry that the leader has confirmed as committed
    commit_index: LogIndex,

    // last committed entry that is applied to the state machine
    last_applied: LogIndex,

    // log consisting of entries
    log: Vec<Entry>,

    // ticks passed since this node last heard from the leader
    election_elapsed: u64,

    // max ticks to wait without a leader heartbeat before becoming a candidate
    election_timeout: u64,
}
