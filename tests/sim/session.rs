use concordia::types::{EntryPayload, NodeId};

use crate::app;
use crate::cluster::Cluster;

fn three_nodes() -> Cluster {
    let mut cluster = Cluster::new(3);
    cluster.run(30);
    cluster
}

fn send(cluster: &mut Cluster, client_id: u64, idempotency_number: u64) {
    let (leader, _) = cluster.leaders()[0];
    cluster.nodes[leader.0 as usize].accept_client_command(
        client_id,
        idempotency_number,
        b"x=x+1".to_vec(),
    );
}

fn crash_and_restart_all(cluster: &mut Cluster) {
    for id in (0..3).map(NodeId) {
        cluster.kill(id);
    }
    for id in (0..3).map(NodeId) {
        cluster.restart(id);
    }
    cluster.run(60);
}

// (client id, idempotency number) of every command the node's app got
fn applied(cluster: &Cluster, node: usize) -> Vec<(u64, u64)> {
    cluster.applied[node]
        .iter()
        .filter_map(|entry| match &entry.payload {
            EntryPayload::Normal {
                client_id,
                idempotency_number,
                ..
            } => Some((*client_id, *idempotency_number)),
            _ => None,
        })
        .collect()
}

fn assert_all_applied(cluster: &Cluster, expected: &[(u64, u64)]) {
    for node in 0..cluster.nodes.len() {
        assert_eq!(applied(cluster, node), expected, "node {node}");
    }
}

#[test]
fn repeated_command_is_applied_once() {
    let mut cluster = three_nodes();
    send(&mut cluster, 5, 1);
    send(&mut cluster, 5, 1);
    cluster.run(10);
    send(&mut cluster, 5, 1);
    send(&mut cluster, 6, 1);
    send(&mut cluster, 5, 2);
    cluster.run(10);
    assert_all_applied(&cluster, &[(5, 1), (6, 1), (5, 2)]);
}

#[test]
fn late_copy_of_an_older_command_is_applied_once() {
    let mut cluster = three_nodes();
    send(&mut cluster, 5, 1);
    cluster.run(10);
    send(&mut cluster, 5, 2);
    cluster.run(10);
    send(&mut cluster, 5, 1);
    cluster.run(10);
    assert_all_applied(&cluster, &[(5, 1), (5, 2)]);
}

#[test]
fn retry_on_a_new_leader_is_applied_once() {
    let mut cluster = three_nodes();
    let (old_leader, _) = cluster.leaders()[0];

    // the followers have the command, but the leader dies before it can commit it
    send(&mut cluster, 5, 1);
    cluster.collect();
    cluster.deliver_all();
    cluster.kill(old_leader);
    while cluster.leaders().is_empty() {
        cluster.run(1);
    }

    send(&mut cluster, 5, 1);
    cluster.run(10);
    cluster.restart(old_leader);
    cluster.run(20);
    let (leader, _) = cluster.leaders()[0];
    let copies = cluster
        .node(leader)
        .log()
        .iter()
        .filter(|entry| matches!(entry.payload, EntryPayload::Normal { .. }))
        .count();
    assert_eq!(copies, 2, "the retry should be in the log twice");
    assert_all_applied(&cluster, &[(5, 1)]);
}

#[test]
fn repeat_after_a_crash_is_applied_once() {
    let mut cluster = three_nodes();
    send(&mut cluster, 5, 1);
    cluster.run(10);
    crash_and_restart_all(&mut cluster);

    send(&mut cluster, 5, 1);
    cluster.run(10);
    assert_all_applied(&cluster, &[(5, 1)]);
}

#[test]
fn repeat_after_a_snapshot_and_crash_is_applied_once() {
    let mut cluster = three_nodes();
    send(&mut cluster, 5, 1);
    cluster.run(10);

    // the second snapshot has no command after the first one, so it must keep the old numbers
    for _ in 0..2 {
        for id in (0..3).map(NodeId) {
            cluster.take_snapshot(id);
        }
        cluster.run(5);
        crash_and_restart_all(&mut cluster);
    }

    send(&mut cluster, 5, 1);
    cluster.run(10);
    assert_all_applied(&cluster, &[(5, 1)]);
}

#[test]
fn command_after_the_snapshot_is_not_taken_for_a_repeat() {
    let mut cluster = three_nodes();
    send(&mut cluster, 5, 1);
    send(&mut cluster, 5, 2);
    cluster.run(10);

    // both are applied, but the snapshot ends before number 2
    for node in 0..3 {
        let end = cluster.applied[node].len() - 1;
        let part = &cluster.applied[node][..end];
        let (index, data) = (part.last().unwrap().index, app::to_bytes(part));
        cluster.nodes[node].take_snapshot(index, data);
    }
    cluster.run(5);
    crash_and_restart_all(&mut cluster);
    assert_all_applied(&cluster, &[(5, 1), (5, 2)]);
}

#[test]
fn repeat_after_an_installed_snapshot_is_applied_once() {
    let mut cluster = three_nodes();
    let (leader, _) = cluster.leaders()[0];
    let follower = NodeId((leader.0 + 1) % 3);
    cluster.kill(follower);
    send(&mut cluster, 5, 1);
    cluster.run(10);
    cluster.take_snapshot(leader);

    cluster.restart(follower);
    cluster.run(20);
    assert!(cluster.storages[follower.0 as usize].snapshot.is_some());

    send(&mut cluster, 5, 1);
    cluster.run(10);
    assert_all_applied(&cluster, &[(5, 1)]);
}
