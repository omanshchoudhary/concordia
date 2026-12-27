use std::collections::BTreeSet;

use concordia::message::{Message, MessageKind};
use concordia::node::{RaftNode, Role};
use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Term};

use crate::cluster::Cluster;
use crate::storage::Piece;

const A: NodeId = NodeId(0);
const B: NodeId = NodeId(1);
const C: NodeId = NodeId(2);
const D: NodeId = NodeId(3);

// one round, only the messages that `arrives` likes get through
fn play_round(cluster: &mut Cluster, arrives: impl Fn(&Message) -> bool) {
    cluster.tick_all();
    cluster.collect();
    cluster.in_flight_messages.retain(arrives);
    cluster.deliver_all();
}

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
fn old_leader_does_not_block_the_node_it_wanted_to_remove() {
    let mut cluster = Cluster::new(3);
    cluster.run(30);
    assert_eq!(cluster.leaders(), [(A, Term(1))]);

    // nobody else gets the removal, but A sends nothing to C from now on
    cluster.isolate(A);
    assert!(cluster.nodes[0].remove_node(C));
    cluster.run(60);
    assert!(cluster.leaders().contains(&(B, Term(2))));

    // A and C are 2 of 3, and the network is fine
    cluster.kill(B);
    cluster.reconnect(A);
    cluster.run(1000);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert!(leaders[0].1 > Term(2), "{}", cluster.snapshot());
}

#[test]
fn crash_in_a_save_does_not_give_two_leaders_in_one_term() {
    let mut cluster = Cluster::new(3);
    let c_is_cut_off = |message: &Message| message.from != C && message.to != C;

    // C asks for a pre-vote in term 0, the yes from A is very late
    let mut late_yes = None;
    while late_yes.is_none() {
        cluster.tick_all();
        cluster.collect();
        for message in std::mem::take(&mut cluster.in_flight_messages) {
            match message.kind {
                MessageKind::PreVoteRequest { .. } if (message.from, message.to) == (C, A) => {
                    cluster.nodes[0].react_on(message);
                }
                MessageKind::PreVoteResponse { vote_granted: true } => late_yes = Some(message),
                _ => {}
            }
        }
    }

    // A wins term 1 with B, adds D and removes B
    while cluster.leaders().is_empty() {
        play_round(&mut cluster, c_is_cut_off);
    }
    assert_eq!(cluster.leaders(), [(A, Term(1))]);
    assert_eq!(cluster.join(), D);
    for change in [RaftNode::add_learner, RaftNode::promote_learner] {
        (0..10).for_each(|_| play_round(&mut cluster, c_is_cut_off));
        assert!(change(&mut cluster.nodes[0], D));
    }
    (0..10).for_each(|_| play_round(&mut cluster, c_is_cut_off));
    assert!(cluster.nodes[0].remove_node(B));
    (0..10).for_each(|_| play_round(&mut cluster, c_is_cut_off));

    // B is not needed any more
    cluster.kill(B);

    // C gets all of it at once and crashes before the hard state with term 1 is saved
    while cluster.node(C).log().is_empty() {
        play_round(&mut cluster, |_| true);
    }
    let ready = cluster.nodes[2].ready();
    let mut pieces = cluster.storages[2].pieces(&ready);
    assert_eq!(pieces.pop(), Some(Piece::HardState));
    cluster.storages[2].save_partly(&ready, &pieces);
    cluster.kill(C);
    cluster.restart(C);

    // A is cut off, and the late yes comes when C asks again
    let a_is_cut_off = |message: &Message| message.from != A && message.to != A;
    for _ in 0..40 {
        play_round(&mut cluster, a_is_cut_off);
        if cluster.node(C).role() == Role::PreCandidate
            && let Some(message) = late_yes.take()
        {
            cluster.nodes[2].react_on(message);
        }
    }

    // each leader gets a command, then the network is fine again
    for (id, _) in cluster.leaders() {
        cluster.nodes[id.0 as usize].accept_client_command(id.0, 1, b"x".to_vec());
    }
    (0..10).for_each(|_| play_round(&mut cluster, a_is_cut_off));
    cluster.run(60);
    let len = cluster.applied[0].len().min(cluster.applied[3].len());
    assert_eq!(cluster.applied[0][..len], cluster.applied[3][..len]);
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
