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
}
