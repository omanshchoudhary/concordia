use std::collections::{BTreeMap, BTreeSet};

use concordia::message::Message;
use concordia::node::{RaftNode, Role};
use concordia::storage::Storage;
use concordia::types::{ClusterConfig, Entry, LogIndex, NodeId, Term};

use crate::app;
use crate::storage::MemStorage;

// the only client in most tests
pub const CLIENT: u64 = 1;

const HEARTBEAT_TIMEOUT: u64 = 2;
const LEADER_SILENCE_LIMIT: u64 = 10;

// different for every node, so they don't all start an election together
fn election_timeout(id: NodeId) -> u64 {
    LEADER_SILENCE_LIMIT + id.0 * 3
}

#[derive(Debug)]
pub struct Cluster {
    pub nodes: Vec<RaftNode>,

    // one disk per node, same order as nodes
    pub storages: Vec<MemStorage>,

    // config list each node was started with, same order as nodes
    starting_configs: Vec<ClusterConfig>,

    // what each node applied to its pretend state machine, same order as nodes
    pub applied: Vec<Vec<Entry>>,

    // reads each node said are safe to answer, same order as nodes
    pub safe_reads: Vec<Vec<u64>>,

    pub in_flight_messages: Vec<Message>,

    // idempotency number of the last client command, every new one gets the next one
    last_idempotency_number: u64,

    // nodes that are crashed, they don't tick and every message to them is lost
    down: BTreeSet<NodeId>,

    // nodes cut off from the network, they keep ticking but nothing gets in or out
    isolated: BTreeSet<NodeId>,

    // first leader ever seen in each term, a second different one breaks election safety
    leader_of_term: BTreeMap<Term, NodeId>,
}

impl Cluster {
    // builds n nodes with ids 0..n, each knowing its peers, and an empty message queue
    pub fn new(n: u64) -> Self {
        let mut nodes: Vec<RaftNode> = Vec::new();

        let ids: Vec<NodeId> = (0..n).map(NodeId).collect();

        for id in ids.iter().copied() {
            let peers: Vec<NodeId> = ids.iter().copied().filter(|peer| *peer != id).collect();
            nodes.push(RaftNode::new(
                id,
                peers,
                election_timeout(id),
                HEARTBEAT_TIMEOUT,
                LEADER_SILENCE_LIMIT,
            ));
        }

        let starting_config = ClusterConfig {
            voters: ids.into_iter().collect(),
            learners: BTreeSet::new(),
        };

        Self {
            nodes,
            storages: (0..n).map(|_| MemStorage::new()).collect(),
            starting_configs: vec![starting_config; n as usize],
            applied: (0..n).map(|_| Vec::new()).collect(),
            safe_reads: (0..n).map(|_| Vec::new()).collect(),
            in_flight_messages: Vec::new(),
            last_idempotency_number: 0,
            down: BTreeSet::new(),
            isolated: BTreeSet::new(),
            leader_of_term: BTreeMap::new(),
        }
    }

    // start a new node while the others are running, it waits until the leader adds it
    pub fn join(&mut self) -> NodeId {
        let id = NodeId(self.nodes.len() as u64);

        self.nodes.push(RaftNode::join(
            id,
            election_timeout(id),
            HEARTBEAT_TIMEOUT,
            LEADER_SILENCE_LIMIT,
        ));
        self.storages.push(MemStorage::new());
        self.starting_configs.push(ClusterConfig {
            voters: BTreeSet::new(),
            learners: BTreeSet::new(),
        });
        self.applied.push(Vec::new());
        self.safe_reads.push(Vec::new());

        id
    }

    pub fn tick_all(&mut self) {
        for node in self.nodes.iter_mut() {
            if !self.down.contains(&node.id()) {
                node.tick();
            }
        }
    }

    // takes each node's ready in id order, saves it to disk, then queues its messages
    pub fn collect(&mut self) {
        for (((node, storage), applied), safe_reads) in self
            .nodes
            .iter_mut()
            .zip(self.storages.iter_mut())
            .zip(self.applied.iter_mut())
            .zip(self.safe_reads.iter_mut())
        {
            // if down just leave it, otherwise save whatever is there, but if not in the network don't send its msgs
            if self.down.contains(&node.id()) {
                continue;
            }
            let ready = node.ready();
            storage.save(&ready);

            // a snapshot ahead of the app came from the leader, load it, my own is never ahead
            if let Some(snapshot) = &ready.snapshot {
                let app_index = applied.last().map_or(LogIndex(0), |entry| entry.index);
                if snapshot.last_index > app_index {
                    *applied = app::from_bytes(&snapshot.data);
                }
            }

            // apply only after the save, the pretend state machine is just a list
            applied.extend(ready.committed.iter().cloned());
            safe_reads.extend(ready.reads.iter().copied());

            if self.isolated.contains(&node.id()) {
                continue;
            }
            self.in_flight_messages.extend(ready.messages);
        }
    }

    // send all messages from in_flight_messages to their destination nodes
    pub fn deliver_all(&mut self) {
        let messages = std::mem::take(&mut self.in_flight_messages); // take all in-flight messages, leaving the list empty
        for msg in messages {
            if self.down.contains(&msg.to) || self.isolated.contains(&msg.to) {
                continue;
            }
            self.nodes[msg.to.0 as usize].react_on(msg);
        }
    }

    // one round of the network: time passes, outboxes are drained, messages arrive, safety is checked
    fn play_one_round(&mut self) {
        self.tick_all();
        self.collect();
        self.deliver_all();
        self.check_election_safety();
    }

    pub fn run(&mut self, steps: u32) {
        for _ in 0..steps {
            self.play_one_round();
        }
    }

    // crash a node, whatever it had queued to send is lost with it
    pub fn kill(&mut self, id: NodeId) {
        self.down.insert(id);
        self.nodes[id.0 as usize].take_messages();
    }

    // the node's app snapshots everything it has applied so far
    pub fn take_snapshot(&mut self, id: NodeId) {
        let i = id.0 as usize;
        let last = self.applied[i].last().expect("nothing applied yet");
        self.nodes[i].take_snapshot(last.index, app::to_bytes(&self.applied[i]));
    }

    // bring a crashed node back with only what its disk has, its app starts from the saved snapshot
    pub fn restart(&mut self, id: NodeId) {
        assert!(self.down.remove(&id), "node {} is not down", id.0);

        let i = id.0 as usize;
        self.nodes[i] = RaftNode::restart(
            id,
            self.starting_configs[i].clone(),
            election_timeout(id),
            HEARTBEAT_TIMEOUT,
            LEADER_SILENCE_LIMIT,
            self.storages[i].hard_state.clone(),
            self.storages[i].log.clone(),
            self.storages[i].snapshot.clone(),
        );
        self.applied[i] = match &self.storages[i].snapshot {
            Some(snapshot) => app::from_bytes(&snapshot.data),
            None => Vec::new(),
        };
    }

    pub fn isolate(&mut self, id: NodeId) {
        self.isolated.insert(id);
    }

    pub fn reconnect(&mut self, id: NodeId) {
        self.isolated.remove(&id);
    }

    // acts like a client, gives the command to whoever is leader now
    pub fn client_command(&mut self, command: Vec<u8>) {
        let (leader, _) = *self
            .leaders()
            .first()
            .expect("no leader to take the command");

        self.last_idempotency_number += 1;
        self.nodes[leader.0 as usize].accept_client_command(
            CLIENT,
            self.last_idempotency_number,
            command,
        );
    }

    pub fn node(&self, id: NodeId) -> &RaftNode {
        &self.nodes[id.0 as usize]
    }

    // live nodes that currently believe they are leader
    pub fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .iter()
            .filter(|n| !self.down.contains(&n.id()) && n.role() == Role::Leader)
            .map(|n| (n.id(), n.current_term()))
            .collect()
    }

    // election safety: at most one leader per term, across the whole run
    fn check_election_safety(&mut self) {
        for (id, term) in self.leaders() {
            let first = *self.leader_of_term.entry(term).or_insert(id);
            assert_eq!(
                first,
                id,
                "two leaders in term {}: node {} and node {}\n{}",
                term.0,
                first.0,
                id.0,
                self.snapshot()
            );
        }
    }

    pub fn snapshot(&self) -> String {
        self.nodes
            .iter()
            .map(|n| {
                let r = match n.role() {
                    Role::Leader => 'L',
                    Role::Candidate => 'C',
                    Role::PreCandidate => 'P',
                    Role::Follower => 'F',
                };
                format!("{}:{}{}", n.id().0, r, n.current_term().0)
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}
