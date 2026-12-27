mod app;
mod chaos;
mod checks;
mod clients;
mod cluster;
mod disk_faults;
mod found_bugs;
mod history;
mod history_tests;
mod kv;
mod membership;
mod random;
mod read;
mod session;
mod stats;
mod storage;
mod world;

use std::collections::{BTreeMap, BTreeSet};

use concordia::message::{Message, MessageKind};
use concordia::node::{RaftNode, Role};
use concordia::ready::HardState;
use concordia::storage::Storage;
use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Snapshot, Term};

use cluster::{CLIENT, Cluster};
use storage::MemStorage;

fn command(idempotency_number: u64, command: &[u8]) -> EntryPayload {
    EntryPayload::Normal {
        client_id: CLIENT,
        idempotency_number,
        command: command.to_vec(),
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

#[test]
fn ready_does_not_repeat_itself() {
    let mut node = RaftNode::new(NodeId(0), vec![NodeId(1), NodeId(2)], 13, 2, 10);
    node.react_on(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::RequestVote {
            last_log_index: LogIndex(0),
            last_log_term: Term(0),
        },
    });

    let first = node.ready();
    let hard_state = first.hard_state.expect("term and vote changed");
    assert_eq!(hard_state.current_term, Term(1));
    assert_eq!(hard_state.voted_for, Some(NodeId(1)));
    assert_eq!(first.messages.len(), 1);

    let second = node.ready();
    assert_eq!(second.hard_state, None);
    assert!(second.entries.is_empty());
    assert!(second.messages.is_empty());
}

#[test]
fn disk_matches_node() {
    let mut cluster = Cluster::new(5);
    cluster.run(100);
    cluster.collect();
    let (leader, term) = cluster.leaders()[0];

    for (node, storage) in cluster.nodes.iter().zip(cluster.storages.iter()) {
        assert_eq!(storage.hard_state.current_term, node.current_term());
    }
    let votes_on_disk = cluster
        .storages
        .iter()
        .filter(|s| s.hard_state.voted_for == Some(leader))
        .count();
    assert_eq!(term, Term(1));
    assert!(votes_on_disk >= 3, "only {votes_on_disk} votes saved");
}

#[test]
fn command_reaches_every_node() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (_, term) = cluster.leaders()[0];

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);

    for (i, storage) in cluster.storages.iter().enumerate() {
        assert_eq!(
            storage.log.len(),
            2,
            "node {i} has {} entries on disk: {}",
            storage.log.len(),
            cluster.snapshot()
        );

        assert_eq!(storage.log[0].payload, EntryPayload::NoOp, "node {i}");

        let entry = &storage.log[1];

        assert_eq!(entry.index, LogIndex(2), "node {i}");

        assert_eq!(entry.term, term, "node {i}");

        assert_eq!(entry.payload, command(1, b"x=1"), "node {i}");
    }
}

#[test]
fn lagging_node_catches_up_after_leader_change() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (old_leader, _) = cluster.leaders()[0];
    let lagging = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != old_leader)
        .unwrap();

    let before = cluster.storages[lagging.0 as usize].log.len();

    cluster.isolate(lagging);
    cluster.client_command(b"x=1".to_vec());
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);
    assert_eq!(
        cluster.storages[lagging.0 as usize].log.len(),
        before,
        "isolated node got entries: {}",
        cluster.snapshot()
    );

    cluster.kill(old_leader);
    cluster.run(60);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert_ne!(leaders[0].0, old_leader);

    cluster.reconnect(lagging);
    cluster.run(40);

    let disk = &cluster.storages[lagging.0 as usize].log;
    assert_eq!(disk.len(), 4, "{}", cluster.snapshot());
    assert_eq!(disk[1].index, LogIndex(2));
    assert_eq!(disk[1].payload, command(1, b"x=1"));
    assert_eq!(disk[2].index, LogIndex(3));
    assert_eq!(disk[2].payload, command(2, b"y=2"));
    assert_eq!(disk[3].payload, EntryPayload::NoOp);
}

#[test]
fn commit_reaches_every_node() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, _) = cluster.leaders()[0];

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);

    let leader_commit = cluster.storages[leader.0 as usize].hard_state.commit_index;

    assert_eq!(leader_commit, LogIndex(2), "{}", cluster.snapshot());

    for (i, storage) in cluster.storages.iter().enumerate() {
        assert_eq!(
            storage.hard_state.commit_index,
            LogIndex(2),
            "node {i}: {}",
            cluster.snapshot()
        );
    }
}

#[test]
fn old_leader_wrong_tail_is_replaced() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (old_leader, _) = cluster.leaders()[0];

    cluster.isolate(old_leader);
    cluster.client_command(b"x=1".to_vec());
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    let disk = &cluster.storages[old_leader.0 as usize].log;
    assert_eq!(disk.len(), 3, "old leader should hold its own tail on disk");

    cluster.run(60);
    let new_leader = cluster
        .leaders()
        .into_iter()
        .map(|(id, _)| id)
        .find(|id| *id != old_leader)
        .expect("no new leader elected");

    cluster.reconnect(old_leader);
    cluster.run(40);

    let new_disk = &cluster.storages[new_leader.0 as usize].log;
    let old_disk = &cluster.storages[old_leader.0 as usize].log;

    assert_eq!(old_disk.len(), new_disk.len(), "{}", cluster.snapshot());
    for (old, new) in old_disk.iter().zip(new_disk.iter()) {
        assert_eq!(old.index, new.index, "{}", cluster.snapshot());
        assert_eq!(old.term, new.term, "{}", cluster.snapshot());
        assert_eq!(old.payload, new.payload, "{}", cluster.snapshot());
    }
}

#[test]
fn every_node_applies_the_same_entries() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);

    cluster.client_command(b"x=1".to_vec());
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    for (i, applied) in cluster.applied.iter().enumerate() {
        assert_eq!(applied.len(), 3, "node {i}: {}", cluster.snapshot());
        assert_eq!(applied[0].payload, EntryPayload::NoOp, "node {i}");
        assert_eq!(applied[0].index, LogIndex(1), "node {i}");
        assert_eq!(applied[1].payload, command(1, b"x=1"), "node {i}");
        assert_eq!(applied[1].index, LogIndex(2), "node {i}");
        assert_eq!(applied[2].payload, command(2, b"y=2"), "node {i}");
        assert_eq!(applied[2].index, LogIndex(3), "node {i}");
    }
}

#[test]
fn restarted_follower_catches_up() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, term) = cluster.leaders()[0];
    let follower = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != leader)
        .unwrap();
    let f = follower.0 as usize;

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);

    cluster.kill(follower);
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);
    assert_eq!(
        cluster.storages[f].log.len(),
        2,
        "dead node saved something"
    );

    cluster.restart(follower);
    assert_eq!(cluster.node(follower).current_term(), term);
    assert_eq!(cluster.node(follower).last_log_index(), LogIndex(2));
    assert!(cluster.applied[f].is_empty());

    cluster.run(20);
    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );
    assert_eq!(cluster.applied[f].len(), 3, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[f], cluster.applied[leader.0 as usize]);
    assert_eq!(
        cluster.storages[f].log,
        cluster.storages[leader.0 as usize].log
    );
}

#[test]
fn restarted_old_leader_follows_the_new_one() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (old_leader, _) = cluster.leaders()[0];
    let old = old_leader.0 as usize;

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);

    cluster.kill(old_leader);
    cluster.run(60);
    let (new_leader, new_term) = cluster.leaders()[0];
    assert_ne!(new_leader, old_leader);
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    cluster.restart(old_leader);
    cluster.run(40);

    assert_eq!(
        cluster.leaders(),
        vec![(new_leader, new_term)],
        "{}",
        cluster.snapshot()
    );
    assert_eq!(cluster.node(old_leader).role(), Role::Follower);

    // noop, x=1, the new leader's noop, y=2
    assert_eq!(cluster.applied[old].len(), 4, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[old], cluster.applied[new_leader.0 as usize]);
}

#[test]
fn committed_entries_survive_a_full_restart() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (_, old_term) = cluster.leaders()[0];

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);
    let before = cluster.applied[0].clone();
    assert_eq!(before.len(), 2);

    let ids: Vec<NodeId> = cluster.nodes.iter().map(|n| n.id()).collect();
    for id in ids.iter().copied() {
        cluster.kill(id);
    }
    for id in ids.iter().copied() {
        cluster.restart(id);
    }
    assert!(cluster.leaders().is_empty());

    cluster.run(60);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert!(leaders[0].1 > old_term, "{}", cluster.snapshot());

    // the two old entries come back unchanged, then the new leader's noop
    for (i, applied) in cluster.applied.iter().enumerate() {
        assert_eq!(applied.len(), 3, "node {i}: {}", cluster.snapshot());
        assert_eq!(applied[..2], before[..], "node {i}");
        assert_eq!(applied[2].payload, EntryPayload::NoOp, "node {i}");
    }
}

#[test]
fn restarted_node_does_not_vote_twice() {
    let mut node = RaftNode::new(NodeId(0), vec![NodeId(1), NodeId(2)], 13, 2, 10);
    let mut disk = MemStorage::new();

    // node 1 gets the vote in term 1, wins and sends two entries, only the first is committed
    node.react_on(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::RequestVote {
            last_log_index: LogIndex(0),
            last_log_term: Term(0),
        },
    });
    let entries = vec![
        Entry {
            term: Term(1),
            index: LogIndex(1),
            payload: EntryPayload::NoOp,
        },
        Entry {
            term: Term(1),
            index: LogIndex(2),
            payload: command(1, b"x=1"),
        },
    ];
    node.react_on(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries: entries.clone(),
            leader_commit_index: LogIndex(1),
            heartbeat_number: 1,
        },
    });
    disk.save(&node.ready());
    assert_eq!(disk.hard_state.voted_for, Some(NodeId(1)));

    // crash, only the disk is left
    let mut node = RaftNode::restart(
        NodeId(0),
        three_voters(),
        13,
        2,
        10,
        disk.hard_state.clone(),
        disk.log.clone(),
        disk.snapshot.clone(),
    );

    // nothing new to save, but the committed entry has to be applied again
    let first = node.ready();
    assert_eq!(first.hard_state, None);
    assert!(first.entries.is_empty());
    assert!(first.messages.is_empty());
    assert_eq!(first.committed, entries[..1]);

    // node 2 asks in the same term, its log is fine so only the saved vote can stop it
    node.react_on(Message {
        from: NodeId(2),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::RequestVote {
            last_log_index: LogIndex(2),
            last_log_term: Term(1),
        },
    });
    let reply = node.ready().messages;
    assert_eq!(reply.len(), 1);
    assert_eq!(
        reply[0].kind,
        MessageKind::RequestVoteResponse {
            vote_granted: false
        },
        "voted twice in term 1"
    );
}

#[test]
fn cluster_keeps_working_after_snapshots() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, term) = cluster.leaders()[0];

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);

    // everything is applied, so every node's log becomes empty
    for node in cluster.nodes.iter_mut() {
        node.take_snapshot(LogIndex(2), b"x=1".to_vec());
        assert_eq!(node.last_log_index(), LogIndex(2));
        assert_eq!(node.last_log_term(), term);
    }

    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );
    for (i, applied) in cluster.applied.iter().enumerate() {
        assert_eq!(applied.len(), 3, "node {i}: {}", cluster.snapshot());
        assert_eq!(applied[2].index, LogIndex(3), "node {i}");
        assert_eq!(applied[2].payload, command(2, b"y=2"), "node {i}");
    }
}

#[test]
fn late_message_does_not_bring_back_deleted_entries() {
    let mut node = RaftNode::new(NodeId(0), vec![NodeId(1), NodeId(2)], 13, 2, 10);
    let entries: Vec<Entry> = (1..=6)
        .map(|i| Entry {
            term: Term(1),
            index: LogIndex(i),
            payload: EntryPayload::NoOp,
        })
        .collect();
    let append = |prev: u64, prev_term: u64, entries: Vec<Entry>| Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(prev),
            prev_log_term: Term(prev_term),
            entries,
            leader_commit_index: LogIndex(5),
            heartbeat_number: 1,
        },
    };

    // log is 1 to 6, applied till 5
    node.react_on(append(0, 0, entries.clone()));
    assert_eq!(node.ready().committed.len(), 5);

    // snapshot till 4 leaves 5 and 6, and 6 is refused because it isn't applied
    node.take_snapshot(LogIndex(4), b"data".to_vec());
    node.take_snapshot(LogIndex(6), b"wrong".to_vec());
    assert_eq!(node.log(), &entries[4..]);

    // a late message brings 3 again
    node.react_on(append(2, 1, entries[2..3].to_vec()));
    assert_eq!(node.last_log_index(), LogIndex(6), "3 was added after 6");
    assert!(node.ready().entries.is_empty());

    // previous entry is 4, only the snapshot still knows its term
    node.react_on(append(4, 9, Vec::new()));
    node.react_on(append(4, 1, Vec::new()));
    let accepted: Vec<bool> = node
        .ready()
        .messages
        .into_iter()
        .map(|message| {
            matches!(
                message.kind,
                MessageKind::AppendEntriesResponse { accepted: true, .. }
            )
        })
        .collect();
    assert_eq!(accepted, vec![false, true]);
}

#[test]
fn snapshot_is_saved_once_and_loaded_on_restart() {
    let mut node = RaftNode::new(NodeId(0), vec![NodeId(1), NodeId(2)], 13, 2, 10);
    let mut disk = MemStorage::new();
    let entries: Vec<Entry> = (1..=6)
        .map(|i| Entry {
            term: Term(1),
            index: LogIndex(i),
            payload: EntryPayload::NoOp,
        })
        .collect();

    // log is 1 to 6, applied till 5
    node.react_on(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries: entries.clone(),
            leader_commit_index: LogIndex(5),
            heartbeat_number: 1,
        },
    });
    disk.save(&node.ready());
    assert_eq!(disk.log, entries);

    node.take_snapshot(LogIndex(4), b"data".to_vec());
    disk.save(&node.ready());
    let saved = disk.snapshot.clone().expect("snapshot not on disk");
    assert_eq!(saved.last_index, LogIndex(4));
    assert_eq!(saved.last_term, Term(1));
    assert_eq!(saved.data, b"data");
    assert_eq!(disk.log, entries[4..]);
    assert_eq!(node.ready().snapshot, None, "handed out twice");

    let mut node = RaftNode::restart(
        NodeId(0),
        three_voters(),
        13,
        2,
        10,
        disk.hard_state.clone(),
        disk.log.clone(),
        disk.snapshot.clone(),
    );

    // only 5 is left to apply, and nothing has to be saved again
    let first = node.ready();
    assert_eq!(first.committed, entries[4..5]);
    assert_eq!(first.snapshot, None);
    assert_eq!(first.hard_state, None);
    assert!(first.entries.is_empty());
}

#[test]
fn restarted_follower_continues_from_its_snapshot() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, term) = cluster.leaders()[0];
    let follower = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != leader)
        .unwrap();
    let f = follower.0 as usize;

    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);
    cluster.take_snapshot(follower);
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    // noop and x=1 are in the snapshot, only y=2 is still in the log on disk
    assert_eq!(cluster.storages[f].log.len(), 1);
    assert_eq!(cluster.storages[f].log[0].index, LogIndex(3));

    cluster.kill(follower);
    cluster.client_command(b"z=3".to_vec());
    cluster.run(10);
    cluster.restart(follower);
    assert_eq!(cluster.applied[f].len(), 2, "app didn't load the snapshot");

    cluster.run(20);
    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );
    assert_eq!(cluster.applied[f].len(), 4, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[f], cluster.applied[leader.0 as usize]);
}

#[test]
fn full_restart_with_only_snapshots_on_disk() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (_, old_term) = cluster.leaders()[0];
    cluster.client_command(b"x=1".to_vec());
    cluster.run(10);
    let before = cluster.applied[0].clone();

    let ids: Vec<NodeId> = cluster.nodes.iter().map(|n| n.id()).collect();
    for id in ids.iter().copied() {
        cluster.take_snapshot(id);
    }
    cluster.run(1);
    for id in ids.iter().copied() {
        assert!(cluster.storages[id.0 as usize].log.is_empty());
        cluster.kill(id);
    }
    for id in ids.iter().copied() {
        cluster.restart(id);
    }

    cluster.run(60);
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "{}", cluster.snapshot());
    assert!(leaders[0].1 > old_term, "{}", cluster.snapshot());
    cluster.client_command(b"y=2".to_vec());
    cluster.run(10);

    // noop and x=1 from the snapshot, then the new leader's noop and y=2
    for (i, applied) in cluster.applied.iter().enumerate() {
        assert_eq!(applied.len(), 4, "node {i}: {}", cluster.snapshot());
        assert_eq!(applied[..2], before[..], "node {i}");
        assert_eq!(applied[2].index, LogIndex(3), "node {i}");
        assert_eq!(applied[3].payload, command(2, b"y=2"), "node {i}");
    }
}

fn three_voters() -> ClusterConfig {
    ClusterConfig {
        voters: (0..3).map(NodeId).collect(),
        learners: BTreeSet::new(),
    }
}

#[test]
fn crash_before_deleting_old_entries_does_not_apply_twice() {
    let entries: Vec<Entry> = (1..=6)
        .map(|i| Entry {
            term: Term(1),
            index: LogIndex(i),
            payload: EntryPayload::NoOp,
        })
        .collect();

    // the snapshot till 4 was saved, but the disk still has 1 to 6
    let mut node = RaftNode::restart(
        NodeId(0),
        three_voters(),
        13,
        2,
        10,
        HardState {
            current_term: Term(1),
            voted_for: None,
            commit_index: LogIndex(5),
        },
        entries.clone(),
        Some(Snapshot {
            last_index: LogIndex(4),
            last_term: Term(1),
            config: three_voters(),
            last_applied_number: BTreeMap::new(),
            data: b"data".to_vec(),
        }),
    );

    assert_eq!(node.ready().committed, entries[4..5]);
}

#[test]
fn far_behind_follower_gets_a_snapshot() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (leader, term) = cluster.leaders()[0];
    let follower = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != leader)
        .unwrap();
    let f = follower.0 as usize;

    cluster.client_command(b"a".to_vec());
    cluster.run(10);
    cluster.kill(follower);

    // the follower has 1 and 2, the leader deletes 1 to 4 and keeps only 5
    cluster.client_command(b"b".to_vec());
    cluster.client_command(b"c".to_vec());
    cluster.run(10);
    cluster.take_snapshot(leader);
    cluster.client_command(b"d".to_vec());
    cluster.run(10);

    cluster.restart(follower);
    cluster.run(20);

    assert_eq!(
        cluster.leaders(),
        vec![(leader, term)],
        "{}",
        cluster.snapshot()
    );
    let snapshot = cluster.storages[f].snapshot.as_ref().expect("no snapshot");
    assert_eq!(snapshot.last_index, LogIndex(4));
    assert_eq!(cluster.storages[f].log.len(), 1);
    assert_eq!(cluster.applied[f].len(), 5, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[f], cluster.applied[leader.0 as usize]);
}

#[test]
fn new_leader_steps_back_until_it_has_to_send_a_snapshot() {
    let mut cluster = Cluster::new(5);
    cluster.run(30);
    let (old_leader, _) = cluster.leaders()[0];
    let follower = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .find(|id| *id != old_leader)
        .unwrap();
    let f = follower.0 as usize;
    cluster.kill(follower);

    cluster.client_command(b"a".to_vec());
    cluster.client_command(b"b".to_vec());
    cluster.run(10);
    let live: Vec<NodeId> = cluster
        .nodes
        .iter()
        .map(|n| n.id())
        .filter(|id| *id != follower)
        .collect();
    for id in live {
        cluster.take_snapshot(id);
    }
    cluster.client_command(b"c".to_vec());
    cluster.run(10);

    // the new leader assumes the follower has everything and has to find out
    cluster.kill(old_leader);
    cluster.run(60);
    let (new_leader, _) = cluster.leaders()[0];
    assert_ne!(new_leader, old_leader);

    cluster.restart(follower);
    cluster.run(40);

    assert!(cluster.storages[f].snapshot.is_some());
    // noop, a, b, c, the new leader's noop
    assert_eq!(cluster.applied[f].len(), 5, "{}", cluster.snapshot());
    assert_eq!(cluster.applied[f], cluster.applied[new_leader.0 as usize]);
}

// node 0 with entries 1 to 6 from term 1, committed till 2, everything saved
fn follower_with_six_entries() -> (RaftNode, MemStorage) {
    let mut node = RaftNode::new(NodeId(0), vec![NodeId(1), NodeId(2)], 13, 2, 10);
    let mut disk = MemStorage::new();
    let entries: Vec<Entry> = (1..=6)
        .map(|i| Entry {
            term: Term(1),
            index: LogIndex(i),
            payload: EntryPayload::NoOp,
        })
        .collect();
    node.react_on(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: Term(1),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries,
            leader_commit_index: LogIndex(2),
            heartbeat_number: 1,
        },
    });
    disk.save(&node.ready());
    (node, disk)
}

fn install_snapshot(term: u64, last_index: u64, last_term: u64) -> Message {
    Message {
        from: NodeId(2),
        to: NodeId(0),
        term: Term(term),
        kind: MessageKind::InstallSnapshot {
            snapshot: Snapshot {
                last_index: LogIndex(last_index),
                last_term: Term(last_term),
                config: three_voters(),
                last_applied_number: BTreeMap::new(),
                data: b"data".to_vec(),
            },
            heartbeat_number: 1,
        },
    }
}

fn reply(accepted: bool, last_matching_index: u64) -> MessageKind {
    MessageKind::AppendEntriesResponse {
        accepted,
        last_matching_index: LogIndex(last_matching_index),
        heartbeat_number: 1,
    }
}

#[test]
fn snapshot_removes_wrong_entries_after_it() {
    let (mut node, mut disk) = follower_with_six_entries();

    // entry 4 was from term 2 for everyone else, so my 3 to 6 are wrong
    node.react_on(install_snapshot(3, 4, 2));
    assert!(node.log().is_empty());
    assert_eq!(node.last_log_index(), LogIndex(4));
    assert_eq!(node.last_log_term(), Term(2));

    let ready = node.ready();
    assert_eq!(ready.messages[0].kind, reply(true, 4));
    assert!(ready.committed.is_empty());
    disk.save(&ready);
    assert!(disk.log.is_empty(), "wrong entries stayed on disk");
    assert_eq!(disk.hard_state.commit_index, LogIndex(4));

    // the leader's own entry 5 has to reach the disk
    node.react_on(Message {
        from: NodeId(2),
        to: NodeId(0),
        term: Term(3),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(4),
            prev_log_term: Term(2),
            entries: vec![Entry {
                term: Term(3),
                index: LogIndex(5),
                payload: EntryPayload::NoOp,
            }],
            leader_commit_index: LogIndex(4),
            heartbeat_number: 1,
        },
    });
    disk.save(&node.ready());
    assert_eq!(disk.log, node.log());
    assert_eq!(disk.log.len(), 1);

    // a late older snapshot changes nothing
    node.react_on(install_snapshot(3, 3, 2));
    let ready = node.ready();
    assert_eq!(ready.messages[0].kind, reply(true, 3));
    assert_eq!(ready.snapshot, None);
    assert_eq!(node.last_log_index(), LogIndex(5));

    // and an old leader is declined
    node.react_on(install_snapshot(2, 9, 2));
    let ready = node.ready();
    assert_eq!(ready.messages[0].kind, reply(false, 5));
    assert_eq!(ready.snapshot, None);
}

#[test]
fn snapshot_keeps_right_entries_after_it() {
    let (mut node, mut disk) = follower_with_six_entries();

    node.react_on(install_snapshot(1, 4, 1));
    disk.save(&node.ready());

    let kept: Vec<LogIndex> = node.log().iter().map(|entry| entry.index).collect();
    assert_eq!(kept, vec![LogIndex(5), LogIndex(6)]);
    assert_eq!(disk.log, node.log());
}

#[test]
fn entry_right_after_a_snapshot_is_saved_too() {
    let (mut node, mut disk) = follower_with_six_entries();

    // both arrive before the next ready
    node.react_on(install_snapshot(3, 4, 2));
    node.react_on(Message {
        from: NodeId(2),
        to: NodeId(0),
        term: Term(3),
        kind: MessageKind::AppendEntries {
            prev_log_index: LogIndex(4),
            prev_log_term: Term(2),
            entries: vec![Entry {
                term: Term(3),
                index: LogIndex(5),
                payload: EntryPayload::NoOp,
            }],
            leader_commit_index: LogIndex(4),
            heartbeat_number: 1,
        },
    });
    disk.save(&node.ready());

    assert_eq!(node.log().len(), 1);
    assert_eq!(disk.log, node.log(), "entry 5 never reached the disk");
}

#[test]
fn snapshot_counts_as_hearing_from_the_leader() {
    let (mut node, _) = follower_with_six_entries();

    // one tick before the timeout of 13 a snapshot arrives, so the wait starts again
    for _ in 0..12 {
        node.tick();
    }
    node.react_on(install_snapshot(1, 4, 1));
    for _ in 0..12 {
        node.tick();
    }
    assert_eq!(node.role(), Role::Follower);

    // now it times out, and a snapshot from a real leader ends its try
    node.tick();
    assert_eq!(node.role(), Role::PreCandidate);
    node.react_on(install_snapshot(1, 4, 1));
    assert_eq!(node.role(), Role::Follower);
}

#[test]
fn node_that_misses_the_heartbeats_does_not_replace_the_leader() {
    let mut cluster = Cluster::new(3);
    cluster.run(30);
    let before = cluster.leaders();
    let (leader, _) = before[0];
    let deaf = NodeId((leader.0 + 1) % 3);

    // it can still send, so it asks for pre-votes again and again
    for _ in 0..200 {
        cluster.tick_all();
        cluster.collect();
        cluster
            .in_flight_messages
            .retain(|message| (message.from, message.to) != (leader, deaf));
        cluster.deliver_all();
    }
    assert_eq!(cluster.leaders(), before);
}
