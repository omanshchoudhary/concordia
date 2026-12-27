mod accessors;
mod election;
mod membership;
mod read;
mod replication;
mod snapshot;

use std::collections::{BTreeMap, BTreeSet};

use crate::message::{Message, MessageKind};
use crate::ready::{HardState, Ready};
use crate::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Snapshot, Term};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Leader,
    Candidate,
    PreCandidate,
    Follower,
}

// equivalent to one server running in the cluster according to raft
#[derive(Debug)]
pub struct RaftNode {
    id: NodeId,
    role: Role,

    // other nodes in the cluster
    peers: Vec<NodeId>,

    // voters and learners i am using right now, includes me
    config: ClusterConfig,

    // config list i was started with, used when there is no config list in my log or snapshot
    starting_config: ClusterConfig,

    // peers that granted this node's vote in the current election
    votes_received: BTreeSet<NodeId>,

    // peers that said they would vote for this node in the current pre-vote
    pre_votes_received: BTreeSet<NodeId>,

    // next log index the leader will send to each peer
    next_index: BTreeMap<NodeId, LogIndex>,

    // highest log index known to match between my log and each peer's
    last_matching_index: BTreeMap<NodeId, LogIndex>,

    // goes up every time i send to my followers as a leader
    heartbeat_number: u64,

    // highest heartbeat number each peer has replied to
    last_replied_heartbeat: BTreeMap<NodeId, u64>,

    // reads waiting until a majority confirms that i am still the leader
    // (read id, first heartbeat number sent after the read came)
    pending_reads: Vec<(u64, u64)>,

    // reads that are confirmed, given out in the next ready
    safe_reads: Vec<u64>,

    // messages waiting to be sent, a central controller delivers them to other nodes
    outbox: Vec<Message>,

    // node's own term
    current_term: Term,

    // who this node voted for in current_term
    voted_for: Option<NodeId>,

    // highest entry that the leader has confirmed as committed
    commit_index: LogIndex,

    // last committed entry that is applied to the state machine
    last_applied: LogIndex,

    // last idempotency number applied for each client, a repeated command is not higher than this
    last_applied_number: BTreeMap<u64, u64>,

    // log consisting of entries
    log: Vec<Entry>,

    // latest snapshot, none until the first one is taken
    snapshot: Option<Snapshot>,

    // ticks passed since this node last heard from the leader
    election_elapsed: u64,

    // max ticks to wait without a leader heartbeat before becoming a candidate
    // different for every node, two nodes with the same one can split the votes forever
    election_timeout: u64,

    // ticks without a heartbeat after which this node agrees the leader is gone, same for every node
    leader_silence_limit: u64,

    // ticks since this leader last sent a heartbeat
    heartbeat_elapsed: u64,

    // ticks between heartbeats while leader
    heartbeat_timeout: u64,

    // last hard state given out in a ready
    prev_hard_state: HardState,

    // index of the last entry given out in a ready
    persistent_index: LogIndex,

    // last index of the snapshot which is in disk
    persistent_snapshot_index: LogIndex,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        election_timeout: u64,
        heartbeat_timeout: u64,
        leader_silence_limit: u64,
    ) -> Self {
        let config = ClusterConfig {
            voters: peers.iter().copied().chain([id]).collect(),
            learners: BTreeSet::new(),
        };

        Self {
            id,
            role: Role::Follower,
            peers,
            starting_config: config.clone(),
            config,
            votes_received: BTreeSet::new(),
            pre_votes_received: BTreeSet::new(),
            next_index: BTreeMap::new(),
            last_matching_index: BTreeMap::new(),
            heartbeat_number: 0,
            last_replied_heartbeat: BTreeMap::new(),
            pending_reads: Vec::new(),
            safe_reads: Vec::new(),
            outbox: Vec::new(),
            current_term: Term(0),
            voted_for: None,
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            last_applied_number: BTreeMap::new(),
            log: Vec::new(),
            snapshot: None,
            election_elapsed: 0,
            election_timeout,
            leader_silence_limit,
            heartbeat_elapsed: 0,
            heartbeat_timeout,
            prev_hard_state: HardState {
                current_term: Term(0),
                voted_for: None,
                commit_index: LogIndex(0),
            },
            persistent_index: LogIndex(0),
            persistent_snapshot_index: LogIndex(0),
        }
    }

    // builds a new node for a cluster that is already running, the leader adds it with add_learner
    // its config list is empty, so it only waits till the leader's log tells it who is in the cluster
    pub fn join(
        id: NodeId,
        election_timeout: u64,
        heartbeat_timeout: u64,
        leader_silence_limit: u64,
    ) -> Self {
        let mut node = Self::new(
            id,
            Vec::new(),
            election_timeout,
            heartbeat_timeout,
            leader_silence_limit,
        );

        // new always adds the node itself as a voter, but this one is not a voter yet
        node.config.voters.clear();
        node.starting_config.voters.clear();

        node
    }

    // builds a node that crashed, from what its disk still has
    // starting_config is what it was started with the first time, empty if it came with join
    pub fn restart(
        id: NodeId,
        starting_config: ClusterConfig,
        election_timeout: u64,
        heartbeat_timeout: u64,
        leader_silence_limit: u64,
        hard_state: HardState,
        log: Vec<Entry>,
        snapshot: Option<Snapshot>,
    ) -> Self {
        let mut node = Self::new(
            id,
            Vec::new(),
            election_timeout,
            heartbeat_timeout,
            leader_silence_limit,
        );
        node.starting_config = starting_config;

        // last state of this node that was saved on disk
        node.current_term = hard_state.current_term;
        node.voted_for = hard_state.voted_for;
        node.commit_index = hard_state.commit_index;
        node.log = log;

        // the app already has everything till the snapshot, so apply only what comes after it
        if let Some(snapshot) = snapshot {
            // the crash may have come after the snapshot was saved but before the hard state
            node.commit_index = node.commit_index.max(snapshot.last_index);
            node.last_applied = snapshot.last_index;
            node.last_applied_number = snapshot.last_applied_number.clone();
            node.persistent_snapshot_index = snapshot.last_index;

            // the crash may have come before the entries it covers were deleted, so delete them now
            let first_index = node.log.first().map(|entry| entry.index);
            if first_index.is_some_and(|index| index <= snapshot.last_index) {
                // same rule as handle_install_snapshot, a different entry there means the rest is wrong too
                let entry_differs = node.log.iter().any(|entry| {
                    entry.index == snapshot.last_index && entry.term != snapshot.last_term
                });
                if entry_differs {
                    node.log.clear();
                }
                node.log.retain(|entry| entry.index > snapshot.last_index);

                // give the snapshot out once more, so the disk deletes them too
                node.persistent_snapshot_index = LogIndex(0);
            }

            node.snapshot = Some(snapshot);
        }

        // nodes may have been added or removed before the crash, so use the config list from my log or snapshot
        node.update_members();

        // the crash may have come after entries of a newer term were saved but before the hard state
        // with the old term i would start an election in a term that already has a leader
        if node.last_log_term() > node.current_term {
            node.current_term = node.last_log_term();
            node.voted_for = None;
        }

        // the log came from disk, so all of it is already persistent
        node.persistent_index = node.last_log_index();
        node.prev_hard_state = hard_state;

        node
    }

    pub fn tick(&mut self) {
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.heartbeat_timeout {
                self.heartbeat_elapsed = 0;
                self.replicate_to_followers();
            }
            return;
        }

        self.election_elapsed += 1;
        // on timeout ask for pre-votes first, start_election is called automatically once a majority says yes
        // a learner has no vote, so it never tries to become a leader
        if self.election_elapsed >= self.election_timeout
            && !self.config.learners.contains(&self.id)
            // removed node may try only till its removal is committed
            && (self.config.voters.contains(&self.id)
                || self.log.iter().any(|entry| {
                    entry.index > self.commit_index
                        && matches!(entry.payload, EntryPayload::Config(_))
                }))
        {
            self.start_pre_vote();
        }
    }

    pub fn react_on(&mut self, message: Message) {
        // a pre-vote request only proposes its term, the sender itself is still in the one before it
        let sender_term = match message.kind {
            MessageKind::PreVoteRequest { .. } => Term(message.term.0.saturating_sub(1)),
            _ => message.term,
        };

        // a newer term makes me a follower in that term first
        if sender_term > self.current_term {
            self.step_down_with_term_update(sender_term);
        }

        match message.kind {
            MessageKind::RequestVote {
                last_log_index,
                last_log_term,
            } => {
                self.handle_request_vote(message.from, message.term, last_log_index, last_log_term)
            }
            MessageKind::RequestVoteResponse { vote_granted } => {
                self.handle_request_vote_response(message.from, message.term, vote_granted)
            }
            MessageKind::PreVoteRequest {
                last_log_index,
                last_log_term,
            } => self.handle_pre_vote_request(
                message.from,
                message.term,
                last_log_index,
                last_log_term,
            ),
            MessageKind::PreVoteResponse { vote_granted } => {
                self.handle_pre_vote_response(message.from, message.term, vote_granted)
            }
            MessageKind::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit_index,
                heartbeat_number,
            } => self.handle_append_entries(
                message.from,
                message.term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit_index,
                heartbeat_number,
            ),
            MessageKind::AppendEntriesResponse {
                accepted,
                last_matching_index,
                heartbeat_number,
            } => self.handle_append_entries_response(
                message.from,
                message.term,
                accepted,
                last_matching_index,
                heartbeat_number,
            ),
            MessageKind::InstallSnapshot {
                snapshot,
                heartbeat_number,
            } => {
                self.handle_install_snapshot(message.from, message.term, snapshot, heartbeat_number)
            }
        }
    }

    pub fn ready(&mut self) -> Ready {
        let current = HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.commit_index,
        };
        let hard_state = if current != self.prev_hard_state {
            self.prev_hard_state = current.clone();
            Some(current)
        } else {
            None
        };

        let entries: Vec<Entry> = self
            .log
            .iter()
            .filter(|entry| entry.index > self.persistent_index)
            .cloned()
            .collect();
        self.persistent_index = self.last_log_index();

        // if current snapshot last index is greater than the persistent snapshot index then only we send it, otherwise not
        let snapshot = match &self.snapshot {
            Some(snapshot) if snapshot.last_index > self.persistent_snapshot_index => {
                self.persistent_snapshot_index = snapshot.last_index;
                Some(snapshot.clone())
            }
            _ => None,
        };

        // these are recent committed entries going to be applied in state machine
        let mut committed: Vec<Entry> = self
            .log
            .iter()
            .filter(|entry| entry.index > self.last_applied && entry.index <= self.commit_index)
            .cloned()
            .collect();
        self.last_applied = self.commit_index;

        // a client's repeated command can be in the log twice, but the app must get it only once
        committed.retain(|entry| match &entry.payload {
            EntryPayload::Normal {
                client_id,
                idempotency_number,
                ..
            } => {
                let last = self.last_applied_number.get(client_id);
                if last.is_some_and(|last| idempotency_number <= last) {
                    return false;
                }
                self.last_applied_number
                    .insert(*client_id, *idempotency_number);
                true
            }
            _ => true,
        });

        Ready {
            hard_state,
            entries,
            snapshot,
            messages: std::mem::take(&mut self.outbox),
            committed,
            reads: std::mem::take(&mut self.safe_reads),
        }
    }
}
