use concordia::message::Message;
use concordia::node::RaftNode;

#[derive(Debug)]
struct Cluster {
    nodes: Vec<RaftNode>,
    in_flight_messages: Vec<Message>,
}
