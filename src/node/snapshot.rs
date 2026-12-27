use std::collections::BTreeMap;

use crate::message::{Message, MessageKind};
use crate::node::{RaftNode, Role};
use crate::types::{EntryPayload, LogIndex, NodeId, Snapshot, Term};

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

        // last config list till index, not self.config because that one can be newer than this snapshot
        // if nothing changed in this part of the log, the old snapshot's config list or the starting one is still right
        let config = self
            .log
            .iter()
            .rev()
            .filter(|entry| entry.index <= index)
            .find_map(|entry| match &entry.payload {
                EntryPayload::Config(config) => Some(config.clone()),
                _ => None,
            })
            .or_else(|| self.snapshot.as_ref().map(|old| old.config.clone()))
            .unwrap_or_else(|| self.starting_config.clone());

        // i came with join and the first config list is after index, so i don't know who was in the cluster then
        if config.voters.is_empty() {
            return;
        }

        // same here, self.last_applied_number can be newer than this snapshot
        // so start from the old snapshot's and add only the commands till index
        let mut last_applied_number = self
            .snapshot
            .as_ref()
            .map_or(BTreeMap::new(), |old| old.last_applied_number.clone());

        for entry in self.log.iter().filter(|entry| entry.index <= index) {
            if let EntryPayload::Normal {
                client_id,
                idempotency_number,
                ..
            } = &entry.payload
            {
                let last = last_applied_number.entry(*client_id).or_insert(0);
                *last = (*last).max(*idempotency_number);
            }
        }

        self.snapshot = Some(Snapshot {
            last_index: index,
            last_term: entry.term,
            config,
            last_applied_number,
            data,
        });

        self.log.retain(|entry| entry.index > index);
    }

    pub(super) fn handle_install_snapshot(
        &mut self,
        from: NodeId,
        term: Term,
        snapshot: Snapshot,
        heartbeat_number: u64,
    ) {
        // leader is from the past and has to be declined
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.id,
                to: from,
                term: self.current_term,
                kind: MessageKind::AppendEntriesResponse {
                    accepted: false,
                    last_matching_index: self.last_log_index(),
                    heartbeat_number,
                },
            });
            return;
        }

        // a real leader exists in my term, reset the timer and give up any candidacy
        self.election_elapsed = 0;
        if matches!(self.role, Role::Candidate | Role::PreCandidate) {
            self.role = Role::Follower;
        }

        let last_index = snapshot.last_index;

        // everything in a snapshot is committed, so compare it with what i have committed
        // my last log index can be higher only because of wrong entries, then i would skip a snapshot i need
        if last_index > self.commit_index {
            let same_entry = self
                .log
                .iter()
                .any(|entry| entry.index == last_index && entry.term == snapshot.last_term);

            // if my entry there is a different one, then whatever i have after it is wrong too
            if same_entry {
                self.log.retain(|entry| entry.index > last_index);
                self.persistent_index = self.persistent_index.max(last_index);
            } else {
                self.log.clear();
                self.persistent_index = last_index;
            }

            self.last_applied_number = snapshot.last_applied_number.clone();
            self.snapshot = Some(snapshot);
            self.commit_index = last_index;
            self.last_applied = last_index;

            // the snapshot brought its own config list, and my log may have changed too
            self.update_members();
        }

        // even if i skipped it, i have everything till there
        self.outbox.push(Message {
            from: self.id,
            to: from,
            term: self.current_term,
            kind: MessageKind::AppendEntriesResponse {
                accepted: true,
                last_matching_index: last_index,
                heartbeat_number,
            },
        });
    }
}
