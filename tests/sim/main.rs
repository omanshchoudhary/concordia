mod cluster;
mod storage;

use concordia::node::Role;
use concordia::types::Term;

use cluster::Cluster;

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
