use crate::message::{Message, MessageKind};
use crate::node::{RaftNode, Role};
use crate::types::{Entry, EntryPayload, LogIndex, NodeId, Term};

impl RaftNode {
    // node runs it when no heartbeat from leader for election_timeout ticks
    pub(super) fn start_election(&mut self) {
        self.election_elapsed = 0;
        self.role = Role::Candidate;
        self.current_term = Term(self.current_term.0 + 1);
        self.voted_for = Some(self.id);
        self.votes_received.clear();

        // i may be removed already, then i can still ask for votes but my own vote doesn't count
        if self.config.voters.contains(&self.id) {
            self.votes_received.insert(self.id);
        }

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

    pub(super) fn step_down_with_term_update(&mut self, term: Term) {
        self.current_term = term;
        self.role = Role::Follower;
        self.voted_for = None;
        self.votes_received.clear();
        self.pre_votes_received.clear();
        self.election_elapsed = 0;
    }

    pub(super) fn handle_request_vote(
        &mut self,
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        // this msg is from an older term, reply no and stop
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.id,
                to: from,
                term: self.current_term,
                kind: MessageKind::RequestVoteResponse {
                    vote_granted: false,
                },
            });
            return;
        }

        // haven't voted this term or already voted for this same candidate
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(from);

        // candidate log at least as fresh as mine: higher last term wins, same term needs index >= mine
        let log_ok = last_log_term > self.last_log_term()
            || (last_log_term == self.last_log_term() && last_log_index >= self.last_log_index());

        // both conditions must be met for the vote to be granted
        let grant = can_vote && log_ok;

        if grant {
            self.voted_for = Some(from);
            self.election_elapsed = 0;
        }

        self.outbox.push(Message {
            from: self.id,
            to: from,
            term: self.current_term,
            kind: MessageKind::RequestVoteResponse {
                vote_granted: grant,
            },
        });
    }

    pub(super) fn handle_request_vote_response(
        &mut self,
        from: NodeId,
        term: Term,
        vote_granted: bool,
    ) {
        // ignore if election already over, reply from an older election, or sender isn't a voter
        if self.role != Role::Candidate
            || term < self.current_term
            || !self.config.voters.contains(&from)
        {
            return;
        }

        // count the yes, majority including my own vote makes me leader
        if vote_granted {
            self.votes_received.insert(from);
            if self.votes_received.len() >= self.quorum_size() {
                self.become_leader();
            }
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.heartbeat_elapsed = 0;

        // reads left from an earlier time as a leader, their clients are gone by now
        self.pending_reads.clear();
        self.last_replied_heartbeat.clear();

        // assume every peer has my whole log, nothing is confirmed yet
        self.next_index.clear();
        self.last_matching_index.clear();
        let next = LogIndex(self.last_log_index().0 + 1);
        for peer in self.peers.iter().copied() {
            if peer == self.id {
                continue;
            }
            self.next_index.insert(peer, next);
            self.last_matching_index.insert(peer, LogIndex(0));
        }

        // an entry from an earlier term is never committed just because a majority holds a copy
        // a node with a newer-term entry can still win an election and overwrite it
        // a client command in my term would fix that, committing it commits everything before it
        // but no command may come for a while, and the old entries would sit uncommitted until one does
        // so add an empty entry (no-op) in my term right after winning
        // once a majority has it, it commits and takes everything before it along
        self.log.push(Entry {
            term: self.current_term,
            index: LogIndex(self.last_log_index().0 + 1),
            payload: EntryPayload::NoOp,
        });

        self.replicate_to_followers();
    }

    pub(super) fn quorum_size(&self) -> usize {
        // why not peers? because it contains learners also, which have no vote
        self.config.voters.len() / 2 + 1
    }

    // asks everyone "would you vote for me?" before a real election, changes no term or vote
    pub(super) fn start_pre_vote(&mut self) {
        self.election_elapsed = 0;
        self.role = Role::PreCandidate;
        self.pre_votes_received.clear();

        // same as in start_election, my own vote counts only if i am a voter
        if self.config.voters.contains(&self.id) {
            self.pre_votes_received.insert(self.id);
        }

        // A single-node cluster already has its majority.
        if self.pre_votes_received.len() >= self.quorum_size() {
            self.start_election();
            return;
        }

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();

        // for every peer, create a separate PreVoteRequest RPC and push it into outbox
        for peer in self.peers.iter().copied() {
            if peer == self.id {
                continue;
            }

            self.outbox.push(Message {
                from: self.id,
                to: peer,
                // only a proposal, my own term stays the same until a majority says yes and a real election starts
                term: Term(self.current_term.0 + 1),
                kind: MessageKind::PreVoteRequest {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    pub(super) fn handle_pre_vote_request(
        &mut self,
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        // proposed term must be newer than mine, otherwise the candidate is behind, reply no and stop
        if term <= self.current_term {
            self.outbox.push(Message {
                from: self.id,
                to: from,
                term: self.current_term,
                kind: MessageKind::PreVoteResponse {
                    vote_granted: false,
                },
            });
            return;
        }

        // candidate log at least as fresh as mine: higher last term wins, same term needs index >= mine
        let log_ok = last_log_term > self.last_log_term()
            || (last_log_term == self.last_log_term() && last_log_index >= self.last_log_index());

        // heard a heartbeat within the silence limit, so i believe the leader is alive
        // if i am asking for votes myself, my timer only says when i started asking
        let leader_alive = self.election_elapsed < self.leader_silence_limit
            && !matches!(self.role, Role::PreCandidate | Role::Candidate);

        let grant = log_ok && !leader_alive;

        self.outbox.push(Message {
            from: self.id,
            to: from,
            term: self.current_term,
            kind: MessageKind::PreVoteResponse {
                vote_granted: grant,
            },
        });
    }

    pub(super) fn handle_pre_vote_response(
        &mut self,
        from: NodeId,
        _term: Term,
        vote_granted: bool,
    ) {
        // ignore if pre-vote already over or sender isn't a voter, voter's term can be lower so it is not checked
        if self.role != Role::PreCandidate || !self.config.voters.contains(&from) {
            return;
        }

        // count the yes, majority including my own vote makes me start real election
        if vote_granted {
            self.pre_votes_received.insert(from);
            if self.pre_votes_received.len() >= self.quorum_size() {
                self.start_election();
            }
        }
    }
}
