use crate::node::{RaftNode, Role};
use crate::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId};

impl RaftNode {
    // new node that gets the log but can't vote yet
    // called by cluster app on leader node
    pub fn add_learner(&mut self, id: NodeId) -> bool {
        if self.config.voters.contains(&id) || self.config.learners.contains(&id) {
            return false;
        }

        let mut config = self.config.clone();
        config.learners.insert(id);

        self.change_members(config)
    }

    // learner has caught up, make it a real voter
    pub fn promote_learner(&mut self, id: NodeId) -> bool {
        if !self.config.learners.contains(&id) {
            return false;
        }

        let mut config = self.config.clone();
        config.learners.remove(&id);
        config.voters.insert(id);

        self.change_members(config)
    }

    pub fn remove_node(&mut self, id: NodeId) -> bool {
        if !self.config.voters.contains(&id) && !self.config.learners.contains(&id) {
            return false;
        }

        let mut config = self.config.clone();
        config.voters.remove(&id);
        config.learners.remove(&id);

        // the last voter can't go, nobody would be left to commit anything
        if config.voters.is_empty() {
            return false;
        }

        self.change_members(config)
    }

    // leader puts the new config list in its log and sends it, only one change at a time
    fn change_members(&mut self, config: ClusterConfig) -> bool {
        if self.role != Role::Leader {
            return false;
        }

        // if the last committed entry is not from my term, then i have not committed anything as a leader yet
        let committed_in_my_term = self
            .log
            .iter()
            .any(|entry| entry.index == self.commit_index && entry.term == self.current_term)
            || self.snapshot.as_ref().is_some_and(|snapshot| {
                snapshot.last_index == self.commit_index && snapshot.last_term == self.current_term
            });

        if !committed_in_my_term {
            return false;
        }

        // newest config list in my log has to be committed before the next change
        for entry in self.log.iter().rev() {
            if matches!(entry.payload, EntryPayload::Config(_)) {
                if entry.index > self.commit_index {
                    return false;
                }
                break;
            }
        }

        self.log.push(Entry {
            term: self.current_term,
            index: LogIndex(self.last_log_index().0 + 1),
            payload: EntryPayload::Config(config),
        });

        // start using the new config list myself, then send it to followers
        self.update_members();
        self.replicate_to_followers();

        true
    }

    // use the newest config list in my log, committed or not
    pub(super) fn update_members(&mut self) {
        // by default use the snapshot's config list, or the starting one if there is no snapshot
        // the loop replaces it if my log has a newer one
        self.config = match &self.snapshot {
            Some(snapshot) => snapshot.config.clone(),
            None => self.starting_config.clone(),
        };

        // iterate on reverse on self.log
        // first config got is the latest ones so no need to do serachfor others
        for entry in self.log.iter().rev() {
            match &entry.payload {
                EntryPayload::Config(config) => {
                    self.config = config.clone();
                    break;
                }
                _ => {}
            }
        }

        // everyone in the config list except me
        self.peers = self
            .config
            .voters
            .iter()
            .chain(&self.config.learners)
            .copied()
            .filter(|id| *id != self.id)
            .collect();

        // become_leader fills these values only for the nodes that were there when i won
        // a node added after that has none, so if i am the leader i add its starting values here
        if self.role == Role::Leader {
            let next = LogIndex(self.last_log_index().0 + 1);
            for peer in self.peers.iter().copied() {
                self.next_index.entry(peer).or_insert(next);
                self.last_matching_index.entry(peer).or_insert(LogIndex(0));
            }
        }
    }
}
