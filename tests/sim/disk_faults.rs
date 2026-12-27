use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use concordia::message::{Message, MessageKind};
use concordia::node::RaftNode;
use concordia::ready::HardState;
use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Snapshot, Term};

use crate::cluster::Cluster;
use crate::storage::Piece;

// every scenario stops when one node has something to save, and returns that node
type Scenario = fn() -> (Cluster, NodeId);

const SCENARIOS: [(&str, Scenario); 10] = [
    ("follower catching up", follower_catching_up),
    ("wrong entries replaced", wrong_entries_replaced),
    ("only a vote", only_a_vote),
    ("leader with new commands", leader_with_new_commands),
    ("leader that is alone", leader_that_is_alone),
    ("first election alone", first_election_alone),
    ("own snapshot", own_snapshot),
    ("snapshot from the leader", snapshot_from_the_leader),
    ("snapshot over wrong entries", snapshot_over_wrong_entries),
    (
        "snapshot and the entries after it",
        snapshot_and_entries_after,
    ),
];

fn started(nodes: u64) -> (Cluster, NodeId) {
    let mut cluster = Cluster::new(nodes);
    cluster.run(30);
    let (leader, _) = cluster.leaders()[0];
    (cluster, leader)
}

fn send(cluster: &mut Cluster, leader: NodeId, client_id: u64, numbers: RangeInclusive<u64>) {
    for number in numbers {
        let command = format!("client {client_id} number {number}").into_bytes();
        cluster.nodes[leader.0 as usize].accept_client_command(client_id, number, command);
    }
}

// runs until a message like this reached the node, but the node has not saved anything because of it
fn run_until_it_gets(cluster: &mut Cluster, id: NodeId, wanted: fn(&MessageKind) -> bool) {
    for _ in 0..200 {
        cluster.tick_all();
        cluster.collect();
        let sent = cluster
            .in_flight_messages
            .iter()
            .any(|message| message.to == id && wanted(&message.kind));
        cluster.deliver_all();
        if sent {
            return;
        }
    }
    panic!("the message never came: {}", cluster.snapshot());
}

fn has_entries(kind: &MessageKind) -> bool {
    matches!(kind, MessageKind::AppendEntries { entries, .. } if !entries.is_empty())
}

fn is_snapshot(kind: &MessageKind) -> bool {
    matches!(kind, MessageKind::InstallSnapshot { .. })
}

// the follower has 1 and 2, then it gets 3 to 5 and hears that all of them are committed
fn follower_catching_up() -> (Cluster, NodeId) {
    let (mut cluster, leader) = started(3);
    let follower = NodeId((leader.0 + 1) % 3);
    send(&mut cluster, leader, 5, 1..=1);
    cluster.run(10);
    cluster.isolate(follower);
    send(&mut cluster, leader, 5, 2..=4);
    cluster.run(6);
    cluster.reconnect(follower);
    run_until_it_gets(&mut cluster, follower, has_entries);
    (cluster, follower)
}

// the old leader has 3 to 6 that nobody else got, the others went on with a new leader
fn old_leader_with_wrong_entries() -> (Cluster, NodeId, NodeId) {
    let (mut cluster, old_leader) = started(3);
    send(&mut cluster, old_leader, 5, 1..=1);
    cluster.run(10);
    cluster.isolate(old_leader);
    send(&mut cluster, old_leader, 6, 1..=4);
    cluster.run(60);
    let new_leader = cluster
        .leaders()
        .into_iter()
        .map(|(id, _)| id)
        .find(|id| *id != old_leader)
        .expect("no new leader");
    send(&mut cluster, new_leader, 5, 2..=4);
    cluster.run(10);
    (cluster, old_leader, new_leader)
}

fn wrong_entries_replaced() -> (Cluster, NodeId) {
    let (mut cluster, old_leader, _) = old_leader_with_wrong_entries();
    cluster.reconnect(old_leader);
    run_until_it_gets(&mut cluster, old_leader, has_entries);
    (cluster, old_leader)
}

fn only_a_vote() -> (Cluster, NodeId) {
    let (mut cluster, leader) = started(3);
    send(&mut cluster, leader, 5, 1..=2);
    cluster.run(10);
    cluster.kill(leader);
    let voter = NodeId((0..3).rev().find(|id| *id != leader.0).unwrap());
    run_until_it_gets(&mut cluster, voter, |kind| {
        matches!(kind, MessageKind::RequestVote { .. })
    });
    (cluster, voter)
}

fn leader_with_new_commands() -> (Cluster, NodeId) {
    let (mut cluster, leader) = started(3);
    send(&mut cluster, leader, 5, 1..=2);
    cluster.run(10);
    send(&mut cluster, leader, 5, 3..=5);
    (cluster, leader)
}

// alone it commits its commands at once, so they are in the same save as the commit index
fn leader_that_is_alone() -> (Cluster, NodeId) {
    let (mut cluster, leader) = started(1);
    send(&mut cluster, leader, 5, 1..=2);
    cluster.run(10);
    send(&mut cluster, leader, 5, 3..=5);
    (cluster, leader)
}

fn first_election_alone() -> (Cluster, NodeId) {
    let mut cluster = Cluster::new(1);
    for _ in 0..50 {
        if cluster.leaders().is_empty() {
            cluster.tick_all();
        }
    }
    (cluster, NodeId(0))
}

// the follower snapshots what it has, and at the same time new entries came
fn own_snapshot() -> (Cluster, NodeId) {
    let (mut cluster, follower) = follower_catching_up();
    cluster.take_snapshot(follower);
    (cluster, follower)
}

// the follower has 1 and 2, the leader deleted 1 to 5
fn snapshot_from_the_leader() -> (Cluster, NodeId) {
    let (mut cluster, leader) = started(3);
    let follower = NodeId((leader.0 + 1) % 3);
    send(&mut cluster, leader, 5, 1..=1);
    cluster.run(10);
    cluster.isolate(follower);
    send(&mut cluster, leader, 5, 2..=4);
    cluster.run(6);
    cluster.take_snapshot(leader);
    cluster.reconnect(follower);
    run_until_it_gets(&mut cluster, follower, is_snapshot);
    (cluster, follower)
}

fn snapshot_over_wrong_entries() -> (Cluster, NodeId) {
    let (mut cluster, old_leader, new_leader) = old_leader_with_wrong_entries();
    cluster.take_snapshot(new_leader);
    cluster.reconnect(old_leader);
    run_until_it_gets(&mut cluster, old_leader, is_snapshot);
    (cluster, old_leader)
}

// the entries after the snapshot come before the snapshot is saved
fn snapshot_and_entries_after() -> (Cluster, NodeId) {
    let (mut cluster, old_leader, new_leader) = old_leader_with_wrong_entries();
    cluster.take_snapshot(new_leader);
    let last = cluster.applied[new_leader.0 as usize]
        .last()
        .unwrap()
        .clone();
    send(&mut cluster, new_leader, 5, 5..=6);
    cluster.run(10);
    cluster.reconnect(old_leader);
    run_until_it_gets(&mut cluster, old_leader, is_snapshot);

    let leader = cluster.node(new_leader);
    let append = Message {
        from: new_leader,
        to: old_leader,
        term: leader.current_term(),
        kind: MessageKind::AppendEntries {
            prev_log_index: last.index,
            prev_log_term: last.term,
            entries: leader.log().to_vec(),
            leader_commit_index: leader.last_log_index(),
            heartbeat_number: 1,
        },
    };
    cluster.nodes[old_leader.0 as usize].react_on(append);
    (cluster, old_leader)
}

// the node crashes in the middle of its save and comes back, says what is wrong with it after that
fn crash_while_saving(
    scenario: Scenario,
    survivors: &[Piece],
    clean_disk: bool,
    leader_dies: bool,
) -> Result<(), String> {
    let (mut cluster, id) = scenario();
    let i = id.0 as usize;

    let ready = cluster.nodes[i].ready();
    cluster.storages[i].save_partly(&ready, survivors);
    cluster.kill(id);

    let mut dead = None;
    if leader_dies && let Some((leader, _)) = cluster.leaders().first().copied() {
        cluster.kill(leader);
        dead = Some(leader);
    }

    // whoever opens the disk finishes the deletion before the node starts
    if clean_disk {
        cluster.storages[i].delete_covered();
    }
    cluster.restart(id);
    cluster.run(60);
    if let Some(dead) = dead {
        cluster.restart(dead);
        cluster.run(60);
    }

    works_and_applied_everything(&mut cluster, id)
}

fn works_and_applied_everything(cluster: &mut Cluster, id: NodeId) -> Result<(), String> {
    let (leader, _) = *cluster.leaders().first().ok_or("no leader")?;
    send(cluster, leader, 7, 1..=1);
    cluster.run(20);

    // all payloads are different, so every entry has to be there exactly once
    let applied = &cluster.applied[id.0 as usize];
    let indexes: Vec<u64> = applied.iter().map(|entry| entry.index.0).collect();
    let last_index = cluster.node(leader).last_log_index().0;
    if indexes != (1..=last_index).collect::<Vec<u64>>() {
        return Err(format!("applied {indexes:?} instead of 1 to {last_index}"));
    }
    for (other, others) in cluster.applied.iter().enumerate() {
        if applied
            .iter()
            .zip(others)
            .any(|(mine, theirs)| mine != theirs)
        {
            return Err(format!("applied not the same as node {other}"));
        }
    }
    if !matches!(
        applied.last().unwrap().payload,
        EntryPayload::Normal { client_id: 7, .. }
    ) {
        return Err("a new command was never applied".to_string());
    }
    Ok(())
}

// every scenario with every choice of surviving pieces, the old leader stays or dies too
fn assert_nothing_lost(clean_disk: bool, choices: fn(&[Piece]) -> Vec<Vec<Piece>>) {
    let (mut crashes, mut problems) = (0, Vec::new());

    for (name, scenario) in SCENARIOS {
        let (mut cluster, id) = scenario();
        let ready = cluster.nodes[id.0 as usize].ready();
        let pieces = cluster.storages[id.0 as usize].pieces(&ready);

        for survivors in choices(&pieces) {
            for leader_dies in [false, true] {
                crashes += 1;
                if let Err(problem) =
                    crash_while_saving(scenario, &survivors, clean_disk, leader_dies)
                {
                    problems.push(format!(
                        "{name}, leader dies {leader_dies}, on disk {survivors:?}: {problem}"
                    ));
                }
            }
        }
    }

    println!("{} of {crashes} crashes went wrong", problems.len());
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// torn write or truncated tail
fn first_pieces(pieces: &[Piece]) -> Vec<Vec<Piece>> {
    (0..=pieces.len()).map(|n| pieces[..n].to_vec()).collect()
}

// lost fsync, but the hard state is written only after an fsync of everything else
fn any_pieces_then_hard_state(pieces: &[Piece]) -> Vec<Vec<Piece>> {
    let others: Vec<Piece> = pieces
        .iter()
        .copied()
        .filter(|piece| *piece != Piece::HardState)
        .collect();

    let mut choices = vec![pieces.to_vec()];
    for choice in 0..1 << others.len() {
        let survives = |i: &usize| choice >> i & 1 == 1;
        choices.push(
            (0..others.len())
                .filter(survives)
                .map(|i| others[i])
                .collect(),
        );
    }
    choices
}

#[test]
fn hard_state_saved_last_loses_nothing() {
    assert_nothing_lost(true, any_pieces_then_hard_state);
}

#[test]
fn save_order_loses_nothing() {
    assert_nothing_lost(true, first_pieces);
}

#[test]
#[ignore = "shows why the hard state has to be saved last, its commit index covers entries not on disk"]
fn hard_state_saved_first_loses_nothing() {
    assert_nothing_lost(true, |pieces| {
        let mut pieces = pieces.to_vec();
        pieces.sort_by_key(|piece| *piece != Piece::HardState);
        first_pieces(&pieces)
    });
}

#[test]
fn old_entries_beside_the_snapshot_are_not_applied_again() {
    assert_nothing_lost(false, any_pieces_then_hard_state);
}

#[test]
fn old_entries_beside_the_snapshot_do_not_block_the_node() {
    for scenario in [snapshot_from_the_leader, snapshot_over_wrong_entries] {
        let survivors = [Piece::HardState, Piece::Snapshot];
        crash_while_saving(scenario, &survivors, false, false).unwrap();
    }
}

#[test]
fn entries_after_a_wrong_one_are_dropped_at_the_restart() {
    let voters = BTreeSet::from([0, 1, 2].map(NodeId));
    let config = ClusterConfig {
        voters,
        learners: BTreeSet::new(),
    };
    let entries_left = |snapshot_term| {
        let log = (1..=8).map(|index| Entry {
            term: Term(1),
            index: LogIndex(index),
            payload: EntryPayload::NoOp,
        });
        let snapshot = Snapshot {
            last_index: LogIndex(5),
            last_term: Term(snapshot_term),
            config: config.clone(),
            last_applied_number: BTreeMap::new(),
            data: Vec::new(),
        };
        let hard_state = HardState {
            current_term: Term(2),
            voted_for: None,
            commit_index: LogIndex(2),
        };
        let node = RaftNode::restart(
            NodeId(0),
            config.clone(),
            10,
            2,
            10,
            hard_state,
            log.collect(),
            Some(snapshot),
        );
        node.log().len()
    };

    // entry 5 is the same in the snapshot, so 6 to 8 may be right
    assert_eq!(entries_left(1), 3);

    // entry 5 is a different one, so 6 to 8 are wrong too
    assert_eq!(entries_left(2), 0);
}

#[test]
fn older_snapshot_does_not_replace_a_newer_one_after_a_crash() {
    let (mut cluster, leader) = started(3);
    let follower = NodeId((leader.0 + 1) % 3);
    let next_leader = NodeId((leader.0 + 2) % 3);
    send(&mut cluster, leader, 5, 1..=1);
    cluster.run(10);

    // the follower misses 3 to 11, the next leader has a snapshot till 3 and this one till 5
    cluster.isolate(follower);
    send(&mut cluster, leader, 5, 2..=2);
    cluster.run(10);
    cluster.take_snapshot(next_leader);
    send(&mut cluster, leader, 5, 3..=4);
    cluster.run(10);
    cluster.take_snapshot(leader);
    send(&mut cluster, leader, 5, 5..=10);
    cluster.run(6);
    cluster.reconnect(follower);
    run_until_it_gets(&mut cluster, follower, is_snapshot);

    // the crash comes before the hard state is saved
    let f = follower.0 as usize;
    let ready = cluster.nodes[f].ready();
    cluster.storages[f].save_partly(&ready, &[Piece::Snapshot, Piece::DeleteCovered]);
    cluster.kill(follower);
    cluster.kill(leader);
    cluster.restart(follower);

    // every message comes twice, so every reject moves the new leader two steps back
    // the appends the follower would accept get lost, then the leader ends up at its older snapshot
    let would_be_accepted = |message: &Message| match message.kind {
        MessageKind::AppendEntries { prev_log_index, .. } => {
            message.to == follower && prev_log_index.0 <= 5
        }
        _ => false,
    };
    for _ in 0..100 {
        cluster.tick_all();
        cluster.collect();
        let mut messages = std::mem::take(&mut cluster.in_flight_messages);
        messages.retain(|message| !would_be_accepted(message));
        let got_snapshot = messages
            .iter()
            .any(|message| message.to == follower && is_snapshot(&message.kind));
        cluster.in_flight_messages = [messages.clone(), messages].concat();
        cluster.deliver_all();
        if got_snapshot {
            break;
        }
    }
    cluster.run(20);
    assert_eq!(cluster.leaders()[0].0, next_leader);
    works_and_applied_everything(&mut cluster, follower).unwrap();
}
