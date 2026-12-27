use crate::node::{RaftNode, Role};

impl RaftNode {
    // app asks this before answering a client's read, id is the app's own number for that read
    pub fn request_read(&mut self, id: u64) -> bool {
        if self.role != Role::Leader {
            return false;
        }

        // a new leader may not know yet everything that is committed, so its data can be old
        if !self.has_committed_in_my_term() {
            return false;
        }

        // can't say yes now, first a majority has to confirm that i am still the leader
        // only replies to my next heartbeat count, an older one was sent before this read came
        self.pending_reads.push((id, self.heartbeat_number + 1));

        true
    }

    // leader runs it when a peer replies, reads whose heartbeat a majority has replied to are safe now
    pub(super) fn confirm_reads(&mut self) {
        // last heartbeat every voter replied to, for me it is the one i sent last, highest first
        let mut replied: Vec<u64> = self
            .config
            .voters
            .iter()
            .map(|id| {
                if *id == self.id {
                    self.heartbeat_number
                } else {
                    self.last_replied_heartbeat.get(id).copied().unwrap_or(0)
                }
            })
            .collect();

        replied.sort();
        replied.reverse();

        // at the majority position, that many voters replied to this heartbeat or a later one
        let majority_heartbeat = replied[self.quorum_size() - 1];

        for (id, heartbeat) in std::mem::take(&mut self.pending_reads) {
            if heartbeat <= majority_heartbeat {
                self.safe_reads.push(id);
            } else {
                self.pending_reads.push((id, heartbeat));
            }
        }
    }
}
