use concordia::message::{Message, MessageKind};
use concordia::types::{LogIndex, NodeId};

use crate::cluster::{CLIENT, Cluster};

fn cluster_with_leader(n: u64) -> (Cluster, NodeId) {
    let mut cluster = Cluster::new(n);
    cluster.run(30);
    let (leader, _) = cluster.leaders()[0];
    (cluster, leader)
}

#[test]
fn leader_confirms_a_read() {
    let (mut cluster, leader) = cluster_with_leader(3);
    let l = leader.0 as usize;
    assert!(cluster.nodes[l].request_read(1));
    assert!(cluster.nodes[l].request_read(2));
    assert!(cluster.nodes[l].ready().reads.is_empty(), "too early");

    cluster.run(10);
    assert_eq!(cluster.safe_reads[l], [1, 2]);
}

#[test]
fn follower_refuses_a_read() {
    let (mut cluster, leader) = cluster_with_leader(3);
    let follower = (leader.0 as usize + 1) % 3;
    assert!(!cluster.nodes[follower].request_read(1));
}

#[test]
fn cut_off_leader_never_confirms_a_read() {
    let (mut cluster, old_leader) = cluster_with_leader(3);
    let old = old_leader.0 as usize;
    cluster.isolate(old_leader);
    cluster.run(60);

    // the others have a new leader and a newer value, but the old one still thinks it leads
    let new_leader = cluster
        .leaders()
        .iter()
        .map(|(id, _)| *id)
        .find(|id| *id != old_leader)
        .unwrap();
    let new = new_leader.0 as usize;
    cluster.nodes[new].accept_client_command(CLIENT, 1, b"x=2".to_vec());
    cluster.run(10);

    assert!(cluster.nodes[old].request_read(1));
    assert!(cluster.nodes[new].request_read(2));
    cluster.run(30);
    assert!(cluster.safe_reads[old].is_empty());
    assert_eq!(cluster.safe_reads[new], [2]);

    // back in the network it becomes a follower, and that read stays unanswered
    cluster.reconnect(old_leader);
    cluster.run(60);
    assert!(cluster.safe_reads[old].is_empty());
}

#[test]
fn late_reply_does_not_confirm_a_read() {
    let (mut cluster, leader) = cluster_with_leader(3);
    let l = leader.0 as usize;
    let term = cluster.node(leader).current_term();
    let last = cluster.node(leader).last_log_index();

    let sent = |cluster: &mut Cluster| {
        cluster.nodes[l].replicate_to_followers();
        let messages = cluster.nodes[l].ready().messages;
        match messages[0].kind {
            MessageKind::AppendEntries {
                heartbeat_number, ..
            } => heartbeat_number,
            _ => panic!("not a heartbeat"),
        }
    };
    let reply = |heartbeat_number: u64, last: LogIndex| Message {
        from: NodeId((leader.0 + 1) % 3),
        to: leader,
        term,
        kind: MessageKind::AppendEntriesResponse {
            accepted: true,
            last_matching_index: last,
            heartbeat_number,
        },
    };

    let before = sent(&mut cluster);
    assert!(cluster.nodes[l].request_read(1));
    let after = sent(&mut cluster);

    cluster.nodes[l].react_on(reply(before, last));
    assert!(cluster.nodes[l].ready().reads.is_empty());

    cluster.nodes[l].react_on(reply(after, last));
    assert_eq!(cluster.nodes[l].ready().reads, [1]);
}

#[test]
fn new_leader_refuses_reads_until_it_commits() {
    let (mut cluster, old_leader) = cluster_with_leader(3);
    cluster.kill(old_leader);
    while cluster.leaders().is_empty() {
        cluster.run(1);
    }
    let new = cluster.leaders()[0].0.0 as usize;
    assert!(!cluster.nodes[new].request_read(1));

    cluster.run(10);
    assert!(cluster.nodes[new].request_read(1));
    cluster.run(10);
    assert_eq!(cluster.safe_reads[new], [1]);
}

#[test]
fn learner_reply_does_not_confirm_a_read() {
    let (mut cluster, leader) = cluster_with_leader(3);
    let l = leader.0 as usize;
    let learner = cluster.join();
    assert!(cluster.nodes[l].add_learner(learner));
    cluster.run(20);

    for id in (0..3).map(NodeId).filter(|id| *id != leader) {
        cluster.kill(id);
    }
    assert!(cluster.nodes[l].request_read(1));
    cluster.run(30);
    assert!(cluster.safe_reads[l].is_empty());
}

#[test]
fn single_node_confirms_its_own_read() {
    let (mut cluster, _) = cluster_with_leader(1);
    assert!(cluster.nodes[0].request_read(1));
    cluster.run(5);
    assert_eq!(cluster.safe_reads[0], [1]);
}
