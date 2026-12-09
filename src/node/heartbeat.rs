use crate::message::{Message, MessageKind};
use crate::node::{RaftNode, Role};
use crate::types::{Entry, LogIndex, NodeId, Term};

impl RaftNode {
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

    pub(super) fn handle_append_entries(
        &mut self,
        from: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit_index: LogIndex,
    ) {
        // leader is from the past and has to be declined
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.id,
                to: from,
                term: self.current_term,
                kind: MessageKind::AppendEntriesResponse { accepted: false },
            });
            return;
        }

        // a real leader exists in my term, reset the timer and give up any candidacy
        self.election_elapsed = 0;
        if matches!(self.role, Role::Candidate | Role::PreCandidate) {
            self.role = Role::Follower;
        }

        self.outbox.push(Message {
            from: self.id,
            to: from,
            term: self.current_term,
            kind: MessageKind::AppendEntriesResponse { accepted: true },
        });
    }
}
