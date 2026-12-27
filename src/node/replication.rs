use crate::message::{Message, MessageKind};
use crate::node::{RaftNode, Role};
use crate::types::{Entry, EntryPayload, LogIndex, NodeId, Term};

impl RaftNode {
    // only the leader takes commands, it adds one to the end of its own log
    pub fn accept_client_command(
        &mut self,
        client_id: u64,
        idempotency_number: u64,
        command: Vec<u8>,
    ) -> bool {
        if self.role != Role::Leader {
            return false;
        }

        self.log.push(Entry {
            term: self.current_term,
            index: LogIndex(self.last_log_index().0 + 1),
            payload: EntryPayload::Normal {
                client_id,
                idempotency_number,
                command,
            },
        });

        self.replicate_to_followers();

        true
    }

    // leader runs it to send each follower what it is missing, with nothing new it works as the heartbeat
    pub fn replicate_to_followers(&mut self) {
        self.heartbeat_number += 1;

        for peer in self.peers.clone() {
            if peer == self.id {
                continue;
            }

            self.replicate_to(peer);
        }

        // mostly runs on a follower's reply, but a leader that is alone never gets one, so check here too
        self.update_commit_index();
        self.confirm_reads();
    }

    // creates one append entries message for this peer with everything from its next index
    fn replicate_to(&mut self, peer: NodeId) {
        let leader_commit_index = self.commit_index;
        let next = self.next_index[&peer];

        // the entries this peer needs are deleted already, so send it the snapshot instead
        if let Some(snapshot) = &self.snapshot
            && next <= snapshot.last_index
        {
            self.outbox.push(Message {
                from: self.id,
                to: peer,
                term: self.current_term,
                kind: MessageKind::InstallSnapshot {
                    snapshot: snapshot.clone(),
                    heartbeat_number: self.heartbeat_number,
                },
            });
            return;
        }

        let prev_log_index = LogIndex(next.0 - 1);

        // the previous entry may be deleted already, then the snapshot still has its term
        let prev_log_term = match &self.snapshot {
            Some(snapshot) if snapshot.last_index == prev_log_index => snapshot.last_term,
            _ => self
                .log
                .iter()
                .find(|entry| entry.index == prev_log_index)
                .map_or(Term(0), |entry| entry.term),
        };

        let entries: Vec<Entry> = self
            .log
            .iter()
            .filter(|entry| entry.index >= next)
            .cloned()
            .collect();

        self.outbox.push(Message {
            from: self.id,
            to: peer,
            term: self.current_term,
            kind: MessageKind::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit_index,
                heartbeat_number: self.heartbeat_number,
            },
        });
    }

    pub(super) fn handle_append_entries(
        &mut self,
        from: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit_index: LogIndex,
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

        // the entry before the new ones must exist here with the same term
        let log_too_short = self.last_log_index() < prev_log_index;

        // i have an entry at the prev index but its term is not the one the leader says
        let term_differs = self
            .log
            .iter()
            .any(|entry| entry.index == prev_log_index && entry.term != prev_log_term)
            || self.snapshot.as_ref().is_some_and(|snapshot| {
                snapshot.last_index == prev_log_index && snapshot.last_term != prev_log_term
            });

        // both need to be false to accept the new entries from leader
        if log_too_short || term_differs {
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

        // last index the leader's message covers, my log matches it up to there
        let last_matching_index = LogIndex(prev_log_index.0 + entries.len() as u64);

        // a heartbeat has no entries, so it can't change the config list
        let log_may_change = !entries.is_empty();

        // go through the leader's entries one by one and compare with what i hold at the same index
        // same term: i already have it, leave it, a repeated or late message changes nothing
        // different term: a wrong entry from an old leader, cut it and everything after it, then take the leader's
        // nothing there: just add it
        for entry in entries {
            let my_term = self
                .log
                .iter()
                .find(|mine| mine.index == entry.index)
                .map(|mine| mine.term);

            match my_term {
                Some(existing) if existing == entry.term => continue,
                Some(_) => {
                    self.log.retain(|mine| mine.index < entry.index);

                    // the disk still has the wrong entries from here on, so send the new ones again
                    self.persistent_index = self.persistent_index.min(LogIndex(entry.index.0 - 1));
                }
                // not in my log but not past its end either, so the snapshot already covers it
                // e.g. snapshot till 4, log is 5 6, a late message brings 3, adding it would make 5 6 3
                None if entry.index <= self.last_log_index() => continue,
                None => {}
            }

            self.log.push(entry);
        }

        if log_may_change {
            self.update_members();
        }

        // follow the leader's commit, but not past the last entry this message covered
        let new_commit_index = leader_commit_index.min(last_matching_index);
        if new_commit_index > self.commit_index {
            self.commit_index = new_commit_index;
        }

        self.outbox.push(Message {
            from: self.id,
            to: from,
            term: self.current_term,
            kind: MessageKind::AppendEntriesResponse {
                accepted: true,
                last_matching_index,
                heartbeat_number,
            },
        });
    }

    pub(super) fn handle_append_entries_response(
        &mut self,
        from: NodeId,
        term: Term,
        accepted: bool,
        last_matching_index: LogIndex,
        heartbeat_number: u64,
    ) {
        // not a leader anymore, or a late reply from an older term of mine
        if self.role != Role::Leader || term < self.current_term {
            return;
        }

        let Some(next) = self.next_index.get(&from).copied() else {
            return;
        };
        let known_matching = self.last_matching_index[&from];

        if accepted {
            // only accepted ones count, a reject can be for a heartbeat from an older term of mine
            // a late reply must not move it backwards
            let replied = self.last_replied_heartbeat.entry(from).or_insert(0);
            *replied = (*replied).max(heartbeat_number);
            self.confirm_reads();

            // a late reply must not move the match backwards
            let matching = known_matching.max(last_matching_index);
            self.last_matching_index.insert(from, matching);
            self.next_index.insert(from, LogIndex(matching.0 + 1));
            self.update_commit_index();
            return;
        }

        // follower rejected the previous entry, so retry one index earlier, never at or below what already matches
        // if its log is shorter than that, go right to its end
        let retry = LogIndex(next.0.saturating_sub(1))
            .min(LogIndex(last_matching_index.0 + 1))
            .max(LogIndex(known_matching.0 + 1));
        self.next_index.insert(from, retry);

        // only this follower needs a new message, the others didn't reject anything
        self.heartbeat_number += 1;
        self.replicate_to(from);
    }

    // leader runs it after a peer's matching index moved, commits the highest index a majority has
    fn update_commit_index(&mut self) {
        // every voter's matching index, for me it is my own last index, highest first
        // learners also have a matching index but no vote, so they are not counted
        let mut indexes: Vec<LogIndex> = self
            .config
            .voters
            .iter()
            .map(|id| {
                if *id == self.id {
                    self.last_log_index()
                } else {
                    self.last_matching_index[id]
                }
            })
            .collect();

        indexes.sort();
        indexes.reverse();

        // at the majority position, that many nodes have this index or more
        let majority_index = indexes[self.quorum_size() - 1];

        // only an entry of my own term can be committed by counting
        let is_my_term = self
            .log
            .iter()
            .any(|entry| entry.index == majority_index && entry.term == self.current_term);

        if majority_index > self.commit_index && is_my_term {
            self.commit_index = majority_index;
        }

        for entry in self.log.iter().rev() {
            match &entry.payload {
                EntryPayload::Config(config) => {
                    if entry.index <= self.commit_index {
                        for voter in config.voters.iter() {
                            if *voter == self.id {
                                return;
                            }
                        }
                        self.role = Role::Follower;
                    }
                    break;
                }
                _ => {}
            }
        }
    }
}
