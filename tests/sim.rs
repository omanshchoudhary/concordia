use concordia::message::Message;
use concordia::node::RaftNode;
use concordia::types::NodeId;

#[derive(Debug)]
struct Cluster {
    nodes: Vec<RaftNode>,
    in_flight_messages: Vec<Message>,
}

impl Cluster {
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
}
