use std::collections::BTreeSet;

use concordia::message::{Message, MessageKind};
use concordia::node::{RaftNode, Role};
use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Term};

use crate::cluster::Cluster;

const A: NodeId = NodeId(0);
const B: NodeId = NodeId(1);
const C: NodeId = NodeId(2);

#[test]
fn old_reject_does_not_confirm_a_read() {
    let mut cluster = Cluster::new(3);
    cluster.run(100);
    assert_eq!(cluster.leaders(), [(A, Term(1))]);

    // one heartbeat to B is very late
    cluster.nodes[0].replicate_to_followers();
    let late = cluster.nodes[0].ready().messages.remove(0);
    assert_eq!(late.to, B);

    // A crashes and wins again, its heartbeat numbers start from 1
    cluster.kill(A);
    cluster.restart(A);
    cluster.run(20);
    assert_eq!(cluster.leaders(), [(A, Term(2))]);

    // B rejects the late one, its term is old
    cluster.nodes[1].react_on(late);
    cluster.run(2);

    cluster.isolate(A);
    cluster.run(60);
    let (new_leader, _) = *cluster.leaders().iter().find(|(id, _)| *id != A).unwrap();
    cluster.nodes[new_leader.0 as usize].accept_client_command(5, 1, b"x=2".to_vec());
    cluster.run(10);

    // A has never heard of x=2, so it must not answer
    assert!(cluster.nodes[0].request_read(1));
    cluster.run(10);
    assert!(cluster.applied[0].len() < cluster.applied[new_leader.0 as usize].len());
    assert!(cluster.safe_reads[0].is_empty(), "A answers with old data");
}

#[test]
fn node_with_the_older_log_does_not_block_elections() {
    let mut cluster = Cluster::new(3);
    cluster.run(30);
    assert_eq!(cluster.leaders(), [(A, Term(1))]);

    // A misses an entry that B and C have
    cluster.kill(A);
    cluster.run(50);
    assert_eq!(cluster.leaders(), [(B, Term(2))]);
    cluster.kill(B);
    cluster.restart(A);

    // only C can win, but A asks more often than C
    cluster.run(1000);
    let leader = cluster.leaders().first().map(|(id, _)| *id);
    assert_eq!(leader, Some(C), "{}", cluster.snapshot());
}

#[test]
fn joined_node_takes_no_snapshot_without_a_config_list() {
    let config = ClusterConfig {
        voters: BTreeSet::from([A]),
        learners: BTreeSet::from([B]),
    };
    let payloads = [
        EntryPayload::NoOp,
        EntryPayload::NoOp,
        EntryPayload::Config(config.clone()),
    ];
    let entries = (1..)
        .zip(payloads)
        .map(|(index, payload)| Entry {
            term: Term(1),
            index: LogIndex(index),
            payload,
        })
        .collect();

    // the entry that adds B is number 3
    let mut node = RaftNode::join(B, 13, 2, 10);
    node.react_on(Message {
        from: A,
        to: B,
        term: Term(1),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries,
            leader_commit_index: LogIndex(3),
            heartbeat_number: 1,
        },
    });
    assert_eq!(node.ready().committed.len(), 3);

    node.take_snapshot(LogIndex(2), b"data".to_vec());
    assert_eq!(node.ready().snapshot, None);

    node.take_snapshot(LogIndex(3), b"data".to_vec());
    assert_eq!(node.ready().snapshot.unwrap().config, config);
}

#[test]
fn catching_up_needs_few_messages() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    assert_eq!(cluster.leaders(), [(A, Term(1))]);

    // two nodes miss 100 entries, then a new leader thinks they have everything
    cluster.kill(NodeId(3));
    cluster.kill(NodeId(4));
    for _ in 0..100 {
        cluster.client_command(b"x=1".to_vec());
    }
    cluster.run(10);
    cluster.kill(A);
    cluster.restart(NodeId(3));
    cluster.restart(NodeId(4));

    let mut sent = 0;
    while cluster.applied[3].len() < 100 || cluster.applied[4].len() < 100 {
        cluster.tick_all();
        cluster.collect();
        sent += cluster.in_flight_messages.len();
        cluster.deliver_all();
        assert!(sent < 200, "{sent} messages and still not caught up");
    }
}

#[test]
#[ignore = "the library never changes the timeout, so every node has to get a different one"]
fn nodes_with_the_same_timeout_can_elect_a_leader() {
    let mut nodes = [(A, B), (B, A)].map(|(id, peer)| RaftNode::new(id, vec![peer], 13, 2, 10));

    for _ in 0..1000 {
        nodes.iter_mut().for_each(|node| node.tick());
        let messages: Vec<Message> = nodes.iter_mut().flat_map(|n| n.ready().messages).collect();
        for message in messages {
            nodes[message.to.0 as usize].react_on(message);
        }
    }
    let terms = nodes.each_ref().map(|node| node.current_term().0);
    assert!(
        nodes.iter().any(|node| node.role() == Role::Leader),
        "no leader in 1000 ticks, terms {terms:?}"
    );
}
