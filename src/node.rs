use crate::types::{Entry, LogIndex, Message, NodeId, Term};

#[derive(Debug, PartialEq)]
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

    // other nodes in the cluster
    peers: Vec<NodeId>,

    // messages waiting to be sent, a central controller delivers them to other nodes
    outbox: Vec<Message>,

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

impl RaftNode {
    pub fn new(id: NodeId, peers: Vec<NodeId>, election_timeout: u64) -> Self {
        Self {
            id,
            role: Role::Follower,
            peers,
            outbox: Vec::new(),
            current_term: Term(0),
            voted_for: None,
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            log: Vec::new(),
            election_elapsed: 0,
            election_timeout,
        }
    }

    pub fn tick(&mut self) {
        if self.role == Role::Leader {
            return;
        }

        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_timeout {
            self.election_elapsed = 0;
            self.role = Role::Candidate;
            self.current_term = Term(self.current_term.0 + 1);
            self.voted_for = Some(self.id);
        }
    }

    pub fn last_log_index(&self) -> LogIndex {
        if let Some(entry) = self.log.last() {
            entry.index
        } else {
            LogIndex(0)
        }
    }

    pub fn last_log_term(&self) -> Term {
        if let Some(entry) = self.log.last() {
            entry.term
        } else {
            Term(0)
        }
    }
}
