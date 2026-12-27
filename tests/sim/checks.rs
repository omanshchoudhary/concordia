use std::collections::{BTreeMap, BTreeSet};

use concordia::message::{Message, MessageKind};
use concordia::node::{RaftNode, Role};
use concordia::ready::{HardState, Ready};
use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Snapshot, Term};

use crate::storage::MemStorage;
use crate::world::{Power, Server};

#[derive(Debug)]
pub struct Committed {
    pub entry: Entry,

    // a client's repeat, the apps never get it
    pub is_repeat: bool,

    // how many entries every app has after this one
    applied_count: usize,

    // term of the node that knew it first, leaders of later terms must have the entry
    known_in: Term,

    // voters it may have been committed with, more than one if the config list just changed
    voters: Vec<BTreeSet<NodeId>>,
}

// what a disk had before a save
#[derive(Debug)]
pub struct BeforeSave {
    hard_state: HardState,
    config: ClusterConfig,
    committed_entries: Vec<Entry>,
}

#[derive(Debug)]
pub struct Checks {
    starting_config: ClusterConfig,
    leader_of_term: BTreeMap<Term, NodeId>,
    votes: BTreeMap<(NodeId, Term), NodeId>,

    // every entry that was ever saved, with the term of the entry before it
    // if each pair is the same on all disks, then everything before it is the same too
    saved_entries: BTreeMap<(LogIndex, Term), (EntryPayload, Term)>,

    // index 1 is at position 0
    pub committed: Vec<Committed>,

    // what every app must have, in this order
    pub applied: Vec<Entry>,

    last_applied_number: BTreeMap<u64, u64>,

    reads: BTreeMap<u64, Read>,

    // (leader, follower): term and time of the last leader's message that follower took
    // the time goes up by one for every such message
    heard: BTreeMap<(NodeId, NodeId), (Term, u64)>,
    time: u64,
}

#[derive(Debug)]
struct Read {
    // how many applied entries its answer has to include
    applied_count: usize,
    term: Term,
    started: u64,
}

impl Checks {
    pub fn new(starting_config: ClusterConfig) -> Self {
        Self {
            starting_config,
            leader_of_term: BTreeMap::new(),
            votes: BTreeMap::new(),
            saved_entries: BTreeMap::new(),
            committed: Vec::new(),
            applied: Vec::new(),
            last_applied_number: BTreeMap::new(),
            reads: BTreeMap::new(),
            heard: BTreeMap::new(),
            time: 0,
        }
    }

    pub fn new_leader(&mut self, node: &RaftNode) {
        let (id, term) = (node.id(), node.current_term());

        let first = *self.leader_of_term.entry(term).or_insert(id);
        assert_eq!(first, id, "election safety: two leaders in term {}", term.0);

        for committed in self.committed.iter().filter(|c| c.known_in < term) {
            check_leader_has(node, &committed.entry);
        }
    }

    // a single voter wins before its new term is saved, after a crash it can vote for someone else in that term
    // that is fine, whatever it did as a leader was in the ready that nobody got
    pub fn crashed(&mut self, server: &Server) {
        let (id, term) = (server.node.id(), server.node.current_term());
        let saved_term = server.disk.hard_state.current_term;
        if term > saved_term && self.leader_of_term.get(&term) == Some(&id) {
            self.leader_of_term.remove(&term);
            self.saved_entries
                .retain(|(_, entry_term), _| *entry_term != term);
        }
    }

    pub fn message_sent(&mut self, message: &Message, disk: &MemStorage) {
        match message.kind {
            // its term is only a proposal
            MessageKind::PreVoteRequest { .. } => return,
            MessageKind::RequestVote { .. } => self.voted(message.from, message.term, message.from),
            MessageKind::RequestVoteResponse { vote_granted: true } => {
                self.voted(message.from, message.term, message.to)
            }
            _ => {}
        }

        let saved = &disk.hard_state;
        assert!(
            message.term <= saved.current_term,
            "saved term: node {} sent term {} but it is not on its disk",
            message.from.0,
            message.term.0
        );
        if let Some(candidate) = self.votes.get(&(message.from, saved.current_term)) {
            assert_eq!(
                saved.voted_for,
                Some(*candidate),
                "saved vote: node {} sent a vote but it is not on its disk",
                message.from.0
            );
        }
    }

    fn voted(&mut self, voter: NodeId, term: Term, candidate: NodeId) {
        let first = *self.votes.entry((voter, term)).or_insert(candidate);
        assert_eq!(
            first, candidate,
            "one vote per term: node {} voted twice in term {}",
            voter.0, term.0
        );
    }

    pub fn before_save(&self, server: &Server, ready: &Ready) -> BeforeSave {
        let disk = &server.disk;

        let deletes_entries = ready.snapshot.is_some()
            || ready.entries.first().is_some_and(|first| {
                disk.log
                    .last()
                    .is_some_and(|last| first.index <= last.index)
            });
        let committed_entries = if deletes_entries {
            disk.log
                .iter()
                .filter(|entry| self.is_committed(entry))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        BeforeSave {
            hard_state: disk.hard_state.clone(),
            config: newest_config(server).clone(),
            committed_entries,
        }
    }

    pub fn after_save(
        &mut self,
        servers: &[Server],
        id: NodeId,
        before: BeforeSave,
        ready: &Ready,
    ) {
        let node = &servers[id.0 as usize].node;
        let disk = &servers[id.0 as usize].disk;
        let term = disk.hard_state.current_term;

        assert!(
            term >= before.hard_state.current_term,
            "term goes down: node {} went from {} to {}",
            id.0,
            before.hard_state.current_term.0,
            term.0
        );
        if let Some(candidate) = disk.hard_state.voted_for {
            self.voted(id, term, candidate);
        }

        self.check_new_entries(id, disk, &ready.entries);
        if ready.entries.is_empty() && ready.snapshot.is_none() {
            let same_end = node.log().last() == disk.log.last();
            let same_len = node.log().len() == disk.log.len();
            assert!(same_end && same_len, "saved log: node {}", id.0);
        } else {
            assert_eq!(node.log(), disk.log, "saved log: node {}", id.0);
        }

        self.check_new_commits(servers, id, &before, ready);
        if let Some(snapshot) = &ready.snapshot {
            self.check_snapshot(id, snapshot);
        }

        self.check_nothing_lost(servers, id, &before);
    }

    // the node died in the middle of a save, only a part of it is on the disk
    pub fn after_partial_save(
        &mut self,
        servers: &[Server],
        id: NodeId,
        before: BeforeSave,
        ready: &Ready,
    ) {
        let disk = &servers[id.0 as usize].disk;
        let mut entries = ready.entries.clone();
        entries.retain(|entry| disk.log.contains(entry));

        self.check_new_entries(id, disk, &entries);
        self.check_nothing_lost(servers, id, &before);
    }

    fn check_nothing_lost(&self, servers: &[Server], id: NodeId, before: &BeforeSave) {
        let disk = &servers[id.0 as usize].disk;
        for entry in &before.committed_entries {
            let voters = &self.committed[entry.index.0 as usize - 1].voters;
            let majority_has_it = voters.iter().any(|v| majority_holds(servers, v, entry));
            assert!(
                holds(disk, entry) || voters.is_empty() || majority_has_it,
                "committed entry lost: node {} deleted {}, no majority has it any more",
                id.0,
                entry.index.0
            );
        }
    }

    // log matching, only the new entries have to be compared
    fn check_new_entries(&mut self, id: NodeId, disk: &MemStorage, entries: &[Entry]) {
        for entry in entries {
            let index = entry.index;
            let previous = LogIndex(index.0 - 1);

            let previous_term = match (entry_at(&disk.log, previous), &disk.snapshot) {
                (Some(entry), _) => entry.term,
                (None, Some(snapshot)) if snapshot.last_index == previous => snapshot.last_term,
                (None, _) => {
                    assert_eq!(previous.0, 0, "log matching: gap on node {}", id.0);
                    Term(0)
                }
            };

            let (payload, first_previous_term) = self
                .saved_entries
                .entry((index, entry.term))
                .or_insert_with(|| (entry.payload.clone(), previous_term));
            assert!(
                *payload == entry.payload && *first_previous_term == previous_term,
                "log matching: node {} has a different entry {} of term {}",
                id.0,
                index.0,
                entry.term.0
            );
        }
    }

    fn check_new_commits(
        &mut self,
        servers: &[Server],
        id: NodeId,
        before: &BeforeSave,
        ready: &Ready,
    ) {
        let disk = &servers[id.0 as usize].disk;
        let commit_index = disk.hard_state.commit_index;
        assert!(
            commit_index >= before.hard_state.commit_index,
            "commit goes down: node {}",
            id.0
        );

        for index in before.hard_state.commit_index.0 + 1..=commit_index.0 {
            let Some(entry) = entry_at(&disk.log, LogIndex(index)) else {
                let snapshot_end = disk.snapshot.as_ref().map_or(0, |s| s.last_index.0);
                assert!(
                    index <= snapshot_end,
                    "state machine safety: node {} committed {index} without having it",
                    id.0
                );
                continue;
            };

            match self.committed.get(index as usize - 1) {
                Some(known) => assert_eq!(
                    known.entry, *entry,
                    "state machine safety: node {} committed a different entry {index}",
                    id.0
                ),
                None => self.add_commit(servers, id, entry, before, ready),
            }
        }
    }

    fn add_commit(
        &mut self,
        servers: &[Server],
        id: NodeId,
        entry: &Entry,
        before: &BeforeSave,
        ready: &Ready,
    ) {
        let node = &servers[id.0 as usize].node;
        let known_in = node.current_term();

        // the config list may have changed since the last save, any of these can be the one it was committed with
        let new_configs = ready.entries.iter().filter_map(config_of);
        let voters: Vec<BTreeSet<NodeId>> = std::iter::once(&before.config)
            .chain(new_configs)
            .map(|config| config.voters.clone())
            .filter(|voters| majority_holds(servers, voters, entry))
            .collect();
        assert!(
            !voters.is_empty() || node.role() != Role::Leader,
            "commit without a majority: leader {} committed {}",
            id.0,
            entry.index.0
        );

        // a leader of a later term may be there already
        for server in servers.iter().filter(|server| server.power == Power::Up) {
            if server.node.role() == Role::Leader && server.node.current_term() > known_in {
                check_leader_has(&server.node, entry);
            }
        }

        let mut is_repeat = false;
        if let EntryPayload::Normal {
            client_id,
            idempotency_number,
            ..
        } = &entry.payload
        {
            let last = self.last_applied_number.entry(*client_id).or_insert(0);
            is_repeat = *idempotency_number <= *last;
            *last = (*last).max(*idempotency_number);
        }
        if !is_repeat {
            self.applied.push(entry.clone());
        }

        self.committed.push(Committed {
            entry: entry.clone(),
            is_repeat,
            applied_count: self.applied.len(),
            known_in,
            voters,
        });
    }

    fn check_snapshot(&self, id: NodeId, snapshot: &Snapshot) {
        let covered = self.committed.get(..snapshot.last_index.0 as usize);
        let covered = covered.expect("snapshot: it has entries that are not committed");
        let last = &covered.last().expect("snapshot: it is empty").entry;
        assert_eq!(
            last.term, snapshot.last_term,
            "snapshot: wrong term on node {}",
            id.0
        );

        let mut last_applied_number = BTreeMap::new();
        for committed in covered.iter().filter(|c| !c.is_repeat) {
            if let EntryPayload::Normal {
                client_id,
                idempotency_number,
                ..
            } = committed.entry.payload
            {
                last_applied_number.insert(client_id, idempotency_number);
            }
        }
        assert_eq!(
            snapshot.last_applied_number, last_applied_number,
            "snapshot: wrong idempotency numbers on node {}",
            id.0
        );

        let config = covered.iter().rev().find_map(|c| config_of(&c.entry));
        assert_eq!(
            snapshot.config,
            *config.unwrap_or(&self.starting_config),
            "snapshot: wrong config list on node {}",
            id.0
        );
    }

    // entries before `from` were compared earlier
    pub fn check_app(&self, id: NodeId, applied: &[Entry], from: usize, till: LogIndex) {
        let expected = match till.0 {
            0 => 0,
            index => self.committed[index as usize - 1].applied_count,
        };
        assert!(
            applied.len() == expected && applied[from..] == self.applied[from..expected],
            "state machine safety: app of node {} has wrong data at {}",
            id.0,
            till.0
        );
    }

    pub fn heard_leader(&mut self, leader: NodeId, follower: NodeId, term: Term) {
        self.time += 1;
        self.heard.insert((leader, follower), (term, self.time));
    }

    pub fn read_started(&mut self, id: u64, leader: &RaftNode) {
        let read = Read {
            applied_count: self.applied.len(),
            term: leader.current_term(),
            started: self.time,
        };
        self.reads.insert(id, read);
    }

    pub fn read_answered(&self, id: u64, server: &Server) {
        let read = &self.reads[&id];
        assert!(
            server.app.applied.len() >= read.applied_count,
            "old read: {id} misses entries that were committed before it started"
        );

        // without a majority there can be a newer leader already, also when this answer is still right
        let leader = server.node.id();
        let took_a_message = |voter: &NodeId| {
            *voter == leader
                || self
                    .heard
                    .get(&(leader, *voter))
                    .is_some_and(|(term, time)| *term == read.term && *time > read.started)
        };
        let before_log = server.disk.snapshot.as_ref().map(|s| &s.config);
        let confirmed = std::iter::once(before_log.unwrap_or(&server.starting_config))
            .chain(server.disk.log.iter().filter_map(config_of))
            .any(|config| {
                let count = config.voters.iter().filter(|id| took_a_message(id)).count();
                count > config.voters.len() / 2
            });
        assert!(
            confirmed,
            "unconfirmed read: no majority heard node {} after read {id} came",
            leader.0
        );
    }

    fn is_committed(&self, entry: &Entry) -> bool {
        self.committed
            .get(entry.index.0 as usize - 1)
            .is_some_and(|committed| committed.entry.term == entry.term)
    }
}

fn check_leader_has(node: &RaftNode, entry: &Entry) {
    let has = match node.log().first() {
        // entries before the log are in the snapshot
        Some(first) if first.index <= entry.index => {
            entry_at(node.log(), entry.index) == Some(entry)
        }
        Some(_) => true,
        None => entry.index <= node.last_log_index(),
    };
    assert!(
        has,
        "leader completeness: leader {} of term {} misses committed entry {}",
        node.id().0,
        node.current_term().0,
        entry.index.0
    );
}

fn majority_holds(servers: &[Server], voters: &BTreeSet<NodeId>, entry: &Entry) -> bool {
    let holding = voters
        .iter()
        .filter(|id| holds(&servers[id.0 as usize].disk, entry))
        .count();
    holding > voters.len() / 2
}

fn holds(disk: &MemStorage, entry: &Entry) -> bool {
    let snapshot_end = disk.snapshot.as_ref().map_or(0, |s| s.last_index.0);
    entry.index.0 <= snapshot_end
        || entry_at(&disk.log, entry.index).is_some_and(|mine| mine.term == entry.term)
}

fn entry_at(log: &[Entry], index: LogIndex) -> Option<&Entry> {
    let first = log.first()?.index.0;
    let entry = log.get(index.0.checked_sub(first)? as usize)?;
    assert_eq!(entry.index, index, "log matching: indexes have a gap");
    Some(entry)
}

pub fn config_of(entry: &Entry) -> Option<&ClusterConfig> {
    match &entry.payload {
        EntryPayload::Config(config) => Some(config),
        _ => None,
    }
}

// a crash can leave entries on the disk that the snapshot covers, those are older than its config list
fn newest_config(server: &Server) -> &ClusterConfig {
    let snapshot = server.disk.snapshot.as_ref();
    let snapshot_end = snapshot.map_or(LogIndex(0), |snapshot| snapshot.last_index);
    server
        .disk
        .log
        .iter()
        .rev()
        .filter(|entry| entry.index > snapshot_end)
        .find_map(config_of)
        .or(snapshot.map(|snapshot| &snapshot.config))
        .unwrap_or(&server.starting_config)
}
