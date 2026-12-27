use concordia::node::Role;
use concordia::types::{EntryPayload, LogIndex, NodeId, Term};

use crate::cluster::Cluster;

// 3 voters with a stable leader, returns the leader and the other two
fn three_nodes() -> (Cluster, NodeId, NodeId, NodeId) {
    let mut cluster = Cluster::new(3);
    cluster.run(30);
    let (leader, _) = cluster.leaders()[0];
    let others: Vec<NodeId> = (0..3).map(NodeId).filter(|id| *id != leader).collect();
    (cluster, leader, others[0], others[1])
}

fn add_learner(cluster: &mut Cluster, leader: NodeId) -> NodeId {
    let new = cluster.join();
    assert!(cluster.nodes[leader.0 as usize].add_learner(new));
    cluster.run(20);
    new
}

fn add_voter(cluster: &mut Cluster, leader: NodeId) -> NodeId {
    let new = add_learner(cluster, leader);
    assert!(cluster.nodes[leader.0 as usize].promote_learner(new));
    cluster.run(20);
    new
}

fn has_applied(cluster: &Cluster, id: NodeId, command: &[u8]) -> bool {
    cluster.applied[id.0 as usize].iter().any(
        |entry| matches!(&entry.payload, EntryPayload::Normal { command: c, .. } if c == command),
    )
}

#[test]
fn joined_node_waits_until_it_is_added() {
    let (mut cluster, leader, _, _) = three_nodes();
    let new = cluster.join();
    cluster.run(100);
    assert_eq!(cluster.node(new).role(), Role::Follower);
    assert_eq!(cluster.node(new).current_term(), Term(0));

    // its disk is still empty, so only what it was started with can tell it to wait
    cluster.kill(new);
    cluster.restart(new);
    cluster.run(100);
    assert_eq!(cluster.node(new).role(), Role::Follower);
    assert_eq!(cluster.leaders()[0].0, leader);
}

#[test]
fn learner_catches_up_from_the_log() {
    let (mut cluster, leader, _, _) = three_nodes();
    cluster.client_command(b"a".to_vec());
    cluster.run(10);

    let new = add_learner(&mut cluster, leader);
    assert!(has_applied(&cluster, new, b"a"));
    assert_eq!(
        cluster.applied[new.0 as usize],
        cluster.applied[leader.0 as usize]
    );
}

#[test]
fn learner_catches_up_from_a_snapshot() {
    let (mut cluster, leader, _, _) = three_nodes();
    cluster.client_command(b"a".to_vec());
    cluster.run(10);
    cluster.take_snapshot(leader);

    let new = add_learner(&mut cluster, leader);
    assert!(cluster.storages[new.0 as usize].snapshot.is_some());
    assert_eq!(
        cluster.applied[new.0 as usize],
        cluster.applied[leader.0 as usize]
    );
}

#[test]
fn learner_does_not_count_for_commit() {
    let (mut cluster, leader, a, b) = three_nodes();
    let new = add_learner(&mut cluster, leader);

    cluster.kill(a);
    cluster.kill(b);
    cluster.client_command(b"x".to_vec());
    cluster.run(30);

    // the learner has the entry, but the leader is still the only voter with it
    assert_eq!(
        cluster.node(new).last_log_index(),
        cluster.node(leader).last_log_index()
    );
    assert!(!has_applied(&cluster, leader, b"x"));

    cluster.restart(a);
    cluster.run(30);
    assert!(has_applied(&cluster, leader, b"x"));
}

#[test]
fn learner_does_not_count_for_election() {
    let (mut cluster, leader, a, b) = three_nodes();
    let new = add_learner(&mut cluster, leader);

    cluster.kill(leader);
    cluster.kill(a);
    cluster.run(200);
    assert!(cluster.leaders().is_empty(), "{}", cluster.snapshot());
    assert_eq!(cluster.node(new).role(), Role::Follower);

    cluster.restart(a);
    cluster.run(100);
    assert!([a, b].contains(&cluster.leaders()[0].0));
}

#[test]
fn promoted_learner_counts() {
    let (mut cluster, leader, a, b) = three_nodes();
    add_voter(&mut cluster, leader);

    // 4 voters need 3, so without the new one this could not commit
    cluster.kill(a);
    cluster.client_command(b"x".to_vec());
    cluster.run(20);
    assert!(has_applied(&cluster, leader, b"x"));

    // 2 of 4 is not a majority any more
    cluster.kill(b);
    cluster.client_command(b"y".to_vec());
    cluster.run(20);
    assert!(!has_applied(&cluster, leader, b"y"));
}

#[test]
fn only_one_change_at_a_time() {
    let (mut cluster, leader, a, _) = three_nodes();
    let new = cluster.join();
    let l = leader.0 as usize;

    assert!(cluster.nodes[l].add_learner(new));
    assert!(!cluster.nodes[l].remove_node(a));
    assert!(
        !cluster.nodes[a.0 as usize].remove_node(new),
        "not a leader"
    );

    cluster.run(20);
    assert!(cluster.nodes[l].remove_node(a));
}

#[test]
fn removed_follower_does_not_count_or_disturb() {
    let (mut cluster, leader, a, b) = three_nodes();
    let term = cluster.node(leader).current_term();
    assert!(cluster.nodes[leader.0 as usize].remove_node(a));

    // it is still running and may ask for votes, but nobody should care
    cluster.run(200);
    assert_eq!(cluster.leaders(), vec![(leader, term)]);

    cluster.kill(b);
    cluster.client_command(b"x".to_vec());
    cluster.run(30);
    assert!(!has_applied(&cluster, leader, b"x"));
}

#[test]
fn removed_leader_hands_over() {
    let (mut cluster, leader, a, b) = three_nodes();
    assert!(cluster.nodes[leader.0 as usize].remove_node(leader));
    assert_eq!(cluster.node(leader).role(), Role::Leader);

    cluster.run(100);
    assert_eq!(cluster.node(leader).role(), Role::Follower);
    let (new_leader, term) = cluster.leaders()[0];
    assert!([a, b].contains(&new_leader));

    cluster.client_command(b"x".to_vec());
    cluster.run(200);
    assert!(has_applied(&cluster, new_leader, b"x"));
    assert!(!has_applied(&cluster, leader, b"x"));
    assert_eq!(cluster.leaders(), vec![(new_leader, term)]);
}

#[test]
fn config_list_survives_snapshot_and_crash() {
    let (mut cluster, leader, a, b) = three_nodes();
    let new = add_voter(&mut cluster, leader);
    let all = [leader, a, b, new];

    // the config entries are deleted, only the snapshots still have the list
    for id in all {
        cluster.take_snapshot(id);
        assert!(cluster.node(id).log().is_empty());
    }
    cluster.run(5);
    for id in all {
        cluster.kill(id);
    }

    // 2 of the first 3 would be enough if they had forgotten the fourth
    cluster.restart(a);
    cluster.restart(b);
    cluster.run(200);
    assert!(cluster.leaders().is_empty(), "{}", cluster.snapshot());

    cluster.restart(new);
    cluster.run(200);
    assert_eq!(cluster.leaders().len(), 1, "{}", cluster.snapshot());
}

#[test]
fn overwritten_change_is_forgotten() {
    let (mut cluster, leader, a, b) = three_nodes();

    // only the old leader ever has this entry
    cluster.isolate(leader);
    assert!(cluster.nodes[leader.0 as usize].remove_node(a));
    cluster.run(100);

    cluster.reconnect(leader);
    cluster.run(100);
    let new_leader = cluster
        .leaders()
        .iter()
        .map(|(id, _)| *id)
        .find(|id| *id != leader)
        .unwrap();
    assert_eq!(cluster.node(leader).role(), Role::Follower);
    assert_eq!(cluster.node(leader).log(), cluster.node(new_leader).log());

    // a is a voter for the old leader again, so these two are a majority
    cluster.kill(b);
    cluster.run(200);
    cluster.client_command(b"x".to_vec());
    cluster.run(30);
    assert!(has_applied(&cluster, leader, b"x"));
    assert!(has_applied(&cluster, a, b"x"));
}

#[test]
fn removed_leader_finishes_its_removal_after_a_crash() {
    let mut cluster = Cluster::new(2);
    cluster.run(30);
    let (leader, _) = cluster.leaders()[0];
    let other = NodeId(1 - leader.0);

    // the removal reaches only the old leader's own disk before it crashes
    cluster.isolate(other);
    assert!(cluster.nodes[leader.0 as usize].remove_node(leader));
    cluster.run(1);
    cluster.kill(leader);
    cluster.restart(leader);

    // its own vote does not count any more, so it can't win alone
    cluster.run(100);
    assert!(cluster.leaders().is_empty(), "{}", cluster.snapshot());

    // the other one needs this entry, so the removed node has to win once and then leave
    cluster.reconnect(other);
    cluster.run(200);
    assert_eq!(cluster.leaders().len(), 1, "{}", cluster.snapshot());
    assert_eq!(cluster.leaders()[0].0, other);
}

#[test]
fn config_list_comes_with_an_installed_snapshot() {
    let (mut cluster, leader, a, b) = three_nodes();
    cluster.kill(a);
    let new = add_voter(&mut cluster, leader);
    cluster.take_snapshot(leader);

    // a gets only the snapshot, no entry after it
    cluster.restart(a);
    cluster.run(20);
    assert!(cluster.node(a).log().is_empty());

    // 2 of 4 is not a majority, but it would be if a still knew only the first 3
    cluster.kill(leader);
    cluster.kill(new);
    cluster.isolate(b);
    cluster.run(30);
    cluster.reconnect(b);
    cluster.run(200);
    assert!(cluster.leaders().is_empty(), "{}", cluster.snapshot());
}

#[test]
fn new_leader_commits_before_changing_members() {
    let (mut cluster, leader, _, _) = three_nodes();
    let new = cluster.join();
    cluster.kill(leader);
    while cluster.leaders().is_empty() {
        cluster.run(1);
    }

    let new_leader = cluster.leaders()[0].0.0 as usize;
    assert!(!cluster.nodes[new_leader].add_learner(new));

    cluster.run(20);
    assert!(cluster.nodes[new_leader].add_learner(new));
}

#[test]
fn single_node_commits() {
    let mut cluster = Cluster::new(1);
    cluster.run(30);
    cluster.client_command(b"x".to_vec());
    cluster.run(10);
    assert_eq!(cluster.applied[0].len(), 2, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[0][1].index, LogIndex(2));
}

#[test]
fn cluster_can_shrink_to_one_node() {
    let (mut cluster, leader, a, b) = three_nodes();
    let l = leader.0 as usize;
    assert!(cluster.nodes[l].remove_node(a));
    cluster.run(20);
    assert!(cluster.nodes[l].remove_node(b));
    cluster.run(20);
    assert!(!cluster.nodes[l].remove_node(leader), "last voter");

    cluster.client_command(b"x".to_vec());
    cluster.run(20);
    assert!(has_applied(&cluster, leader, b"x"));
}
