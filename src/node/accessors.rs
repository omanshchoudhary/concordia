use crate::message::Message;
use crate::node::{RaftNode, Role};
use crate::types::{Entry, LogIndex, NodeId, Term};

impl RaftNode {
    pub fn log(&self) -> &[Entry] {
        &self.log
    }

    pub fn last_log_index(&self) -> LogIndex {
        if let Some(entry) = self.log.last() {
            entry.index
        } else if let Some(snapshot) = &self.snapshot {
            snapshot.last_index
        } else {
            LogIndex(0)
        }
    }

    pub fn last_log_term(&self) -> Term {
        if let Some(entry) = self.log.last() {
            entry.term
        } else if let Some(snapshot) = &self.snapshot {
            snapshot.last_term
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

    // if the last committed entry is not from my term, then i have not committed anything as a leader yet
    pub(super) fn has_committed_in_my_term(&self) -> bool {
        self.log
            .iter()
            .any(|entry| entry.index == self.commit_index && entry.term == self.current_term)
            || self.snapshot.as_ref().is_some_and(|snapshot| {
                snapshot.last_index == self.commit_index && snapshot.last_term == self.current_term
            })
    }
}
