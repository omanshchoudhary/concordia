use std::collections::BTreeSet;

use crate::message::{Message, MessageKind};
use crate::node::Role::{Candidate, Follower};
use crate::types::{Entry, LogIndex, NodeId, Term};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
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

    // peers that granted this node's vote in the current election
    votes_received: BTreeSet<NodeId>,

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

    // ticks since this leader last sent a heartbeat
    heartbeat_elapsed: u64,

    // ticks between heartbeats while leader
    heartbeat_timeout: u64,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        election_timeout: u64,
        heartbeat_timeout: u64,
    ) -> Self {
        Self {
            id,
            role: Role::Follower,
            peers,
            votes_received: BTreeSet::new(),
            outbox: Vec::new(),
            current_term: Term(0),
            voted_for: None,
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            log: Vec::new(),
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            heartbeat_timeout,
        }
    }

    pub fn tick(&mut self) {
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.heartbeat_timeout {
                self.heartbeat_elapsed = 0;
                self.append_entries_empty();
            }
            return;
        }

        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_timeout {
            self.start_election();
        }
    }

    // node runs it when no heartbeat from leader for election_timeout ticks
    pub fn start_election(&mut self) {
        self.election_elapsed = 0;
        self.role = Role::Candidate;
        self.current_term = Term(self.current_term.0 + 1);
        self.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);

        // A single-node cluster wins with its own vote.
        if self.votes_received.len() >= self.quorum_size() {
            self.become_leader();
            return;
        }

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();

        // for every peer, create a separate RequestVote RPC and push it into outbox
        for peer in self.peers.iter().copied() {
            if peer == self.id {
                continue;
            }

            self.outbox.push(Message {
                from: self.id,
                to: peer,
                term: self.current_term,
                kind: MessageKind::RequestVote {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    // leader runs it to let nodes know it's alive
    pub fn append_entries_empty(&mut self) {
        let prev_log_index = self.last_log_index();
        let prev_log_term = self.last_log_term();
        let leader_commit_index = self.commit_index;

        // for every peer, create a separate append entries message with an empty list
        for peer in self.peers.iter().copied() {
            if peer == self.id {
                continue;
            }
            self.outbox.push(Message {
                from: self.id,
                to: peer,
                term: self.current_term,
                kind: MessageKind::AppendEntries {
                    prev_log_index,
                    prev_log_term,
                    entries: Vec::new(),
                    leader_commit_index,
                },
            });
        }
    }

    fn step_down_with_term_update(&mut self, term: Term) {
        self.current_term = term;
        self.role = Role::Follower;
        self.voted_for = None;
        self.votes_received.clear();
        self.election_elapsed = 0;
    }

    pub fn react_on(&mut self, message: Message) {
        // any message from a newer term makes me a follower in that term first
        if message.term > self.current_term {
            self.step_down_with_term_update(message.term);
        }

        match message.kind {
            MessageKind::RequestVote {
                last_log_index,
                last_log_term,
            } => {
                // this msg is from an older term, reply no and stop
                if message.term < self.current_term {
                    self.outbox.push(Message {
                        from: self.id,
                        to: message.from,
                        term: self.current_term,
                        kind: MessageKind::RequestVoteResponse {
                            vote_granted: false,
                        },
                    });
                    return;
                }

                // haven't voted this term or already voted for this same candidate
                let can_vote = self.voted_for.is_none() || self.voted_for == Some(message.from);

                // candidate log at least as fresh as mine: higher last term wins, same term needs index >= mine
                let log_ok = last_log_term > self.last_log_term()
                    || (last_log_term == self.last_log_term()
                        && last_log_index >= self.last_log_index());

                // both conditions must be met for the vote to be granted
                let grant = can_vote && log_ok;

                if grant {
                    self.voted_for = Some(message.from);
                    self.election_elapsed = 0;
                }

                self.outbox.push(Message {
                    from: self.id,
                    to: message.from,
                    term: self.current_term,
                    kind: MessageKind::RequestVoteResponse {
                        vote_granted: grant,
                    },
                });
            }
            MessageKind::RequestVoteResponse { vote_granted } => {
                // ignore if election already over, reply from an older election, or sender isn't in the cluster
                if self.role != Role::Candidate
                    || message.term < self.current_term
                    || !self.peers.contains(&message.from)
                {
                    return;
                }

                // count the yes, majority including my own vote makes me leader
                if vote_granted {
                    self.votes_received.insert(message.from);
                    if self.votes_received.len() >= self.quorum_size() {
                        self.become_leader();
                    }
                }
            }
            MessageKind::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit_index,
            } => {
                // leader is from the past and has to be declined
                if message.term < self.current_term {
                    self.outbox.push(Message {
                        from: self.id,
                        to: message.from,
                        term: self.current_term,
                        kind: MessageKind::AppendEntriesResponse { accepted: false },
                    });
                    return;
                }

                // a real leader exists in my term, reset the timer and give up any candidacy
                self.election_elapsed = 0;
                if self.role == Role::Candidate {
                    self.role = Role::Follower;
                }

                self.outbox.push(Message {
                    from: self.id,
                    to: message.from,
                    term: self.current_term,
                    kind: MessageKind::AppendEntriesResponse { accepted: true },
                });
            }
            MessageKind::AppendEntriesResponse { .. } => {}
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.heartbeat_elapsed = 0;
        self.append_entries_empty();
    }

    fn quorum_size(&self) -> usize {
        (self.peers.len() + 1) / 2 + 1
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

    pub fn take_messages(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.outbox) // returns all the messages of this node and empties its outbox
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> Term {
        self.current_term
    }
}
