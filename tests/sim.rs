use std::collections::{BTreeMap, BTreeSet};

use concordia::message::Message;
use concordia::node::{RaftNode, Role};
use concordia::types::{NodeId, Term};

#[derive(Debug)]
struct Cluster {
    nodes: Vec<RaftNode>,
    in_flight_messages: Vec<Message>,
    // nodes that are crashed, they don't tick and every message to them is lost
    down: BTreeSet<NodeId>,
    // nodes cut off from the network, they keep ticking but nothing gets in or out
    isolated: BTreeSet<NodeId>,
    // first leader ever seen in each term, a second different one breaks election safety
    leader_of_term: BTreeMap<Term, NodeId>,
}

impl Cluster {
    // builds n nodes with ids 0..n, each knowing its peers, and an empty message queue
    fn new(n: u64) -> Self {
        let mut nodes: Vec<RaftNode> = Vec::new();

        let ids: Vec<NodeId> = (0..n).map(NodeId).collect();
        let heartbeat_timeout = 2;
        let leader_silence_limit = 10;

        for id in ids.iter().copied() {
            let peers: Vec<NodeId> = ids.iter().copied().filter(|peer| *peer != id).collect();
            let election_timeout = leader_silence_limit + id.0 * 3;
            nodes.push(RaftNode::new(
                id,
                peers,
                election_timeout,
                heartbeat_timeout,
                leader_silence_limit,
            ));
        }
        Self {
            nodes,
            in_flight_messages: Vec::new(),
            down: BTreeSet::new(),
            isolated: BTreeSet::new(),
            leader_of_term: BTreeMap::new(),
        }
    }

    fn tick_all(&mut self) {
        for node in self.nodes.iter_mut() {
            if !self.down.contains(&node.id()) {
                node.tick();
            }
        }
    }

    // drains each node's outbox in id order and appends those messages
    fn collect(&mut self) {
        for node in self.nodes.iter_mut() {
            let outgoing = node.take_messages();
            if self.isolated.contains(&node.id()) {
                continue;
            }
            self.in_flight_messages.extend(outgoing);
        }
    }

    // send all messages from in_flight_messages to their destination nodes
    fn deliver_all(&mut self) {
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

    fn run(&mut self, steps: u32) {
        for _ in 0..steps {
            self.play_one_round();
        }
    }

    // crash a node, whatever it had queued to send is lost with it
    fn kill(&mut self, id: NodeId) {
        self.down.insert(id);
        self.nodes[id.0 as usize].take_messages();
    }

    fn isolate(&mut self, id: NodeId) {
        self.isolated.insert(id);
    }

    fn reconnect(&mut self, id: NodeId) {
        self.isolated.remove(&id);
    }

    fn node(&self, id: NodeId) -> &RaftNode {
        &self.nodes[id.0 as usize]
    }

    // live nodes that currently believe they are leader
    fn leaders(&self) -> Vec<(NodeId, Term)> {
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

    fn snapshot(&self) -> String {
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

#[test]
fn first_run() {
    let mut cluster = Cluster::new(5);
    for tick in 1..=50 {
        cluster.tick_all();
        cluster.collect();
        let in_flight = cluster.in_flight_messages.len();
        cluster.deliver_all();
        println!("tick {tick:>2} | {} | msgs {in_flight}", cluster.snapshot());
    }
}

#[test]
fn one_stable_leader() {
    let mut cluster = Cluster::new(5);
    cluster.run(100);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert_eq!(
        leaders[0].1,
        Term(1),
        "leader changed term, heartbeats failed: {}",
        cluster.snapshot()
    );
}

#[test]
fn new_leader_after_leader_dies() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (old_leader, old_term) = cluster.leaders()[0];
    cluster.kill(old_leader);
    cluster.run(60);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert_ne!(leaders[0].0, old_leader);
    assert!(leaders[0].1 > old_term, "{}", cluster.snapshot());
}

#[test]
fn cut_off_node_does_not_disturb_leader() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, term) = cluster.leaders()[0];
    let cut_off = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != leader)
        .unwrap();

    cluster.isolate(cut_off);
    cluster.run(100);
    assert_eq!(
        cluster.node(cut_off).current_term(),
        term,
        "cut off node bumped its term: {}",
        cluster.snapshot()
    );
    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );

    cluster.reconnect(cut_off);
    cluster.run(30);
    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );
    assert_eq!(
        cluster.node(cut_off).role(),
        Role::Follower,
        "{}",
        cluster.snapshot()
    );
}
