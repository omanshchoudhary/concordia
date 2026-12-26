use crate::node::RaftNode;
use crate::types::{LogIndex, Snapshot};

impl RaftNode {
    // the app gives its data up to index, the node keeps it and deletes the log entries it covers
    pub fn take_snapshot(&mut self, index: LogIndex, data: Vec<u8>) {
        // the app can't have entries it was never given
        if index > self.last_applied {
            return;
        }

        // not in the log means an earlier snapshot already covers it
        let Some(entry) = self.log.iter().find(|entry| entry.index == index) else {
            return;
        };

        self.snapshot = Some(Snapshot {
            last_index: index,
            last_term: entry.term,
            data,
        });

        self.log.retain(|entry| entry.index > index);
    }
}
