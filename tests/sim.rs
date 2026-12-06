use concordia::message::Message;
use concordia::node::{RaftNode, Role};
use concordia::types::NodeId;

#[derive(Debug)]
struct Cluster {
    nodes: Vec<RaftNode>,
    in_flight_messages: Vec<Message>,
}

impl Cluster {
    // builds n nodes with ids 0..n, each knowing its peers, and an empty message queue
    fn new(n: u64) -> Self {
        let mut nodes: Vec<RaftNode> = Vec::new();

        let ids: Vec<NodeId> = (0..n).map(NodeId).collect();
        let heartbeat_timeout = 5; // just chosen explicitly

        for id in ids.iter().copied() {
            let peers: Vec<NodeId> = ids.iter().copied().filter(|peer| *peer != id).collect();
            let election_timeout = 10 + id.0;
            nodes.push(RaftNode::new(
                id,
                peers,
                election_timeout,
                heartbeat_timeout,
            ));
        }
        Self {
            nodes,
            in_flight_messages: Vec::new(),
        }
    }

    fn tick_all(&mut self) {
        for node in self.nodes.iter_mut() {
            node.tick();
        }
    }

    // drains each node's outbox in id order and appends those messages
    fn collect(&mut self) {
        for node in self.nodes.iter_mut() {
            self.in_flight_messages.extend(node.take_messages());
        }
    }

    // send all messages from in_flight_messages to their destination nodes
    fn deliver_all(&mut self) {
        let messages = std::mem::take(&mut self.in_flight_messages); // take all in-flight messages, leaving the list empty
        for msg in messages {
            self.nodes[msg.to.0 as usize].react_on(msg);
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
