use std::collections::{BTreeMap, BTreeSet};

use concordia::message::{Message, MessageKind};
use concordia::node::{RaftNode, Role};
use concordia::ready::Ready;
use concordia::storage::Storage;
use concordia::types::{ClusterConfig, Entry, LogIndex, NodeId, Term};

use crate::app;
use crate::checks::{Checks, config_of, newest_config};
use crate::clients::{Clients, Request};
use crate::history;
use crate::kv::{Answer, KvStore};
use crate::random::Random;
use crate::stats::Stats;
use crate::storage::{MemStorage, Piece};

const MAX_SERVERS: usize = 10;
const MAX_RECOVERY_TICKS: u64 = 3000;
const LATEST_COMMAND: u64 = 80;

// far more than a working cluster ever has, without a limit a storm fills the memory
const MAX_IN_FLIGHT: usize = 20_000;

// text is only built when the run is recorded, a sweep would be too slow otherwise
macro_rules! note {
    ($world:ident, $($text:tt)*) => {
        if $world.record {
            $world.events.push(format!("tick {:>4} | {}", $world.stats.ticks, format!($($text)*)));
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Power {
    Up,
    Down,

    // removed from the cluster and shut down for good
    Gone,
}

#[derive(Debug)]
pub struct Server {
    pub node: RaftNode,
    pub disk: MemStorage,
    pub power: Power,
    pub starting_config: ClusterConfig,
    election_timeout: u64,

    // only in memory
    pub app: KvStore,

    // last role and term seen by the world, to notice a change
    seen: (Role, Term),

    // tick of the shut down, set when its removal is committed
    stops_at: Option<u64>,
}

// chances per thousand, all zero means a perfect network without crashes
#[derive(Debug, Default)]
struct Rates {
    // for every message, the ones from clients can only get lost or copied, their answers only lost
    lose: u64,
    copy: u64,
    delay: u64,
    longest_delay: u64,
    ready_at_once: u64,

    // for every tick
    cut: u64,
    heal: u64,
    crash: u64,
    crash_all: u64,
    change_members: u64,

    // for every node in every tick
    restart: u64,
    snapshot: u64,
    skip_ready: u64,

    // for every ready that has something to save
    crash_in_ready: u64,

    // for every config change, so that it stays half done
    cut_after_change: u64,

    // for every client request
    ask_any_node: u64,
}

impl Rates {
    fn random(random: &mut Random) -> Self {
        let mut one_of = |choices: &[u64]| random.pick(choices).unwrap();
        Self {
            lose: one_of(&[0, 0, 20, 100, 250]),
            copy: one_of(&[0, 20, 200]),
            delay: one_of(&[0, 50, 300]),
            longest_delay: one_of(&[3, 15, 60, 200]),
            ready_at_once: one_of(&[0, 300, 1000]),
            cut: one_of(&[0, 10, 30]),
            heal: one_of(&[10, 40]),
            crash: one_of(&[0, 5, 20]),
            crash_all: one_of(&[0, 0, 3]),
            change_members: one_of(&[0, 20, 80]),
            restart: one_of(&[15, 50, 150]),
            snapshot: one_of(&[0, 5, 40]),
            skip_ready: one_of(&[0, 0, 300]),
            crash_in_ready: one_of(&[0, 10, 60]),
            cut_after_change: one_of(&[0, 0, 300]),
            ask_any_node: one_of(&[50, 200]),
        }
    }
}

#[derive(Debug)]
pub struct World {
    random: Random,
    rates: Rates,
    pub servers: Vec<Server>,
    clients: Clients,
    checks: Checks,

    // key is the tick it arrives in, then a random number to mix the order
    in_flight: BTreeMap<(u64, u64), Message>,

    // (from, to) pairs that can't talk
    cuts: BTreeSet<(NodeId, NodeId)>,

    // second copies of client commands, key as in in_flight
    late_commands: BTreeMap<(u64, u64), Request>,

    // crashed and never coming back
    dead: BTreeSet<NodeId>,

    // newest committed config list
    members: ClusterConfig,

    // different for every node, with equal ones two nodes can split the votes forever
    free_election_timeouts: Vec<u64>,
    heartbeat_timeout: u64,
    leader_silence_limit: u64,

    pub stats: Stats,
    pub events: Vec<String>,
    record: bool,
}

impl World {
    pub fn new(seed: u64, record: bool) -> Self {
        let mut random = Random::new(seed);

        let voters: BTreeSet<NodeId> = (0..random.between(1, 5)).map(NodeId).collect();
        let members = ClusterConfig {
            voters: voters.clone(),
            learners: BTreeSet::new(),
        };
        let leader_silence_limit = random.between(7, 12);

        let mut world = Self {
            rates: Rates::random(&mut random),
            servers: Vec::new(),
            clients: Clients::new(&mut random),
            checks: Checks::new(members.clone()),
            in_flight: BTreeMap::new(),
            cuts: BTreeSet::new(),
            late_commands: BTreeMap::new(),
            dead: BTreeSet::new(),
            members: members.clone(),
            free_election_timeouts: (leader_silence_limit + 1..=leader_silence_limit + 20)
                .collect(),
            heartbeat_timeout: random.between(1, 3),
            leader_silence_limit,
            stats: Stats::default(),
            events: Vec::new(),
            record,
            random,
        };
        for _ in &voters {
            world.start_server(members.clone());
        }
        note!(
            world,
            "{} first voters, {:?}",
            world.servers.len(),
            world.rates
        );
        world
    }

    pub fn run(&mut self) {
        for _ in 0..self.random.between(200, 600) {
            self.random_faults();
            self.random_member_change();
            self.random_snapshots();
            self.play_one_tick();
        }
        self.recover();
        self.check_history();
    }

    // only lost messages and no other faults
    pub fn run_with_loss(&mut self, lose: u64, ticks: u64) {
        self.rates = Rates {
            lose,
            ..Rates::default()
        };
        for _ in 0..ticks {
            self.play_one_tick();
        }
        self.check_history();
    }

    fn check_history(&mut self) {
        let history = &self.clients.history;
        self.stats.operations = history.len() as u64;
        self.stats.operations_answered = history.iter().filter(|o| o.end.is_some()).count() as u64;
        if let Err(problem) = history::check(history) {
            panic!("history: {problem}");
        }
    }

    // no more faults, now the cluster has to come back and finish everything
    fn recover(&mut self) {
        note!(self, "faults are over");
        self.rates = Rates::default();
        self.cuts.clear();
        for id in self.servers_that_are(Power::Down) {
            self.restart(id);
        }
        self.clients.finish();

        // after this tick every node has saved all it knows
        self.play_one_tick();
        if self.random.happens(300) {
            self.crash_some_for_good();
        }

        while !self.has_recovered() {
            assert!(
                self.stats.recovery_ticks < MAX_RECOVERY_TICKS,
                "liveness: no recovery in {MAX_RECOVERY_TICKS} ticks without faults"
            );
            self.stats.recovery_ticks += 1;
            self.shut_down_removed_servers();
            self.play_one_tick();
        }
    }

    // the others have to go on without them, so somebody must still be able to win
    fn crash_some_for_good(&mut self) {
        for _ in 0..2 {
            let Some(id) = self.random.pick(&self.servers_that_are(Power::Up)) else {
                return;
            };
            self.dead.insert(id);
            if self.somebody_can_win() {
                self.crash(id);
                self.stats.crashes_for_good += 1;
            } else {
                self.dead.remove(&id);
            }
        }
        let dead = &self.dead;
        self.in_flight
            .retain(|_, message| !dead.contains(&message.from));
    }

    // a node wins if a majority of the voters it knows has no newer log than its own
    fn somebody_can_win(&self) -> bool {
        let alive: Vec<&Server> = self
            .servers
            .iter()
            .filter(|server| server.power == Power::Up && !self.dead.contains(&server.node.id()))
            .collect();
        let log_end = |server: &Server| (server.node.last_log_term(), server.node.last_log_index());

        alive.iter().any(|server| {
            let voters = &newest_config(server).voters;
            let votes = alive
                .iter()
                .filter(|voter| voters.contains(&voter.node.id()))
                .filter(|voter| log_end(voter) <= log_end(server))
                .count();
            voters.contains(&server.node.id()) && votes > voters.len() / 2
        })
    }

    fn has_recovered(&self) -> bool {
        let members_have_everything = self
            .members
            .voters
            .iter()
            .chain(&self.members.learners)
            .filter(|id| !self.dead.contains(id))
            .all(|id| self.server(*id).app.applied.len() == self.checks.applied.len());
        let removed_are_gone = self
            .servers
            .iter()
            .all(|server| server.stops_at.is_none() || server.power == Power::Gone);

        self.leaders().len() == 1
            && self.clients.are_done()
            && members_have_everything
            && removed_are_gone
    }

    fn play_one_tick(&mut self) {
        self.stats.ticks += 1;
        self.client_requests();

        for id in self.servers_that_are(Power::Up) {
            self.server_mut(id).node.tick();
            self.after_event(id);
        }

        self.deliver_messages();

        for id in self.servers_that_are(Power::Up) {
            if !self.random.happens(self.rates.skip_ready) {
                self.handle_ready(id);
            }
        }
    }

    fn random_faults(&mut self) {
        if self.random.happens(self.rates.crash) {
            let mut targets = self.leaders();
            if targets.is_empty() || self.random.happens(600) {
                targets = self.servers_that_are(Power::Up);
            }
            if let Some(id) = self.random.pick(&targets) {
                self.crash(id);
            }
        }
        if self.random.happens(self.rates.crash_all) {
            self.stats.crashes_of_all_nodes += 1;
            for id in self.servers_that_are(Power::Up) {
                self.crash(id);
            }
        }
        for id in self.servers_that_are(Power::Down) {
            if self.random.happens(self.rates.restart) {
                self.restart(id);
            }
        }
        self.shut_down_removed_servers();

        if self.random.happens(self.rates.cut) {
            self.cut_network();
        } else if !self.cuts.is_empty() && self.random.happens(self.rates.heal) {
            self.cuts.clear();
            note!(self, "network healed");
        }
    }

    // one node (often the leader) against all others, or two random groups, sometimes only one direction is cut
    fn cut_network(&mut self) {
        let ids: Vec<NodeId> = self.servers.iter().map(|server| server.node.id()).collect();
        let leader = self.random.pick(&self.leaders());
        let mut group: BTreeSet<NodeId> = if leader.is_some() && self.random.happens(300) {
            leader.into_iter().collect()
        } else if self.random.happens(400) {
            self.random.pick(&ids).into_iter().collect()
        } else {
            ids.iter()
                .copied()
                .filter(|_| self.random.happens(500))
                .collect()
        };
        if self.random.happens(500) {
            group = ids
                .iter()
                .copied()
                .filter(|id| !group.contains(id))
                .collect();
        }
        let one_way = self.random.happens(300);

        self.cuts.clear();
        for a in ids.iter().filter(|id| group.contains(id)) {
            for b in ids.iter().filter(|id| !group.contains(id)) {
                self.cuts.insert((*a, *b));
                if !one_way {
                    self.cuts.insert((*b, *a));
                }
            }
        }
        self.stats.network_cuts += 1;
        note!(
            self,
            "network cut, group {}, one way {one_way}",
            list(&group)
        );
    }

    fn random_snapshots(&mut self) {
        for id in self.servers_that_are(Power::Up) {
            if !self.random.happens(self.rates.snapshot) || self.server(id).app.applied.is_empty() {
                continue;
            }

            let mut len = self.server(id).app.applied.len();
            if self.random.happens(500) {
                len = self.random.between(1, len as u64) as usize;
            }
            let server = self.server_mut(id);
            let part = &server.app.applied[..len];
            let last_index = part[len - 1].index;
            server.node.take_snapshot(last_index, app::to_bytes(part));
            note!(self, "node {} snapshots till {}", id.0, last_index.0);
        }
    }

    // done by the app on a node that thinks it leads, which may be wrong
    fn random_member_change(&mut self) {
        if !self.random.happens(self.rates.change_members) {
            return;
        }
        let Some(leader) = self.random.pick(&self.leaders()) else {
            return;
        };

        let (what, id) = match self.random.between(0, 9) {
            0..=3 => {
                let waiting: Vec<NodeId> = self
                    .servers
                    .iter()
                    .filter(|server| server.stops_at.is_none())
                    .map(|server| server.node.id())
                    .filter(|id| !is_member(&self.members, *id))
                    .collect();
                let id = match self.random.pick(&waiting) {
                    Some(id) => id,
                    None if self.servers.len() < MAX_SERVERS => self.start_server(ClusterConfig {
                        voters: BTreeSet::new(),
                        learners: BTreeSet::new(),
                    }),
                    None => return,
                };
                ("add", id)
            }
            4..=6 => {
                // the app promotes only a learner that is up and has almost everything
                let enough = self.server(leader).app.applied.len().saturating_sub(5);
                let ready: Vec<NodeId> = self
                    .members
                    .learners
                    .iter()
                    .copied()
                    .filter(|id| self.server(*id).power == Power::Up)
                    .filter(|id| self.server(*id).app.applied.len() >= enough)
                    .collect();
                match self.random.pick(&ready) {
                    Some(id) => ("promote", id),
                    None => return,
                }
            }
            7..=8 => {
                let others: Vec<NodeId> = self
                    .members
                    .voters
                    .iter()
                    .chain(&self.members.learners)
                    .copied()
                    .filter(|id| *id != leader)
                    .collect();
                match self.random.pick(&others) {
                    Some(id) => ("remove", id),
                    None => return,
                }
            }
            _ => ("remove", leader),
        };

        let node = &mut self.server_mut(leader).node;
        let accepted = match what {
            "add" => node.add_learner(id),
            "promote" => node.promote_learner(id),
            _ => node.remove_node(id),
        };
        if accepted {
            note!(self, "leader {} starts to {what} node {}", leader.0, id.0);
            if self.random.happens(self.rates.cut_after_change) {
                self.cut_network();
            }
        }
        self.after_event(leader);
    }

    fn start_server(&mut self, starting_config: ClusterConfig) -> NodeId {
        let id = NodeId(self.servers.len() as u64);
        let position = self
            .random
            .between(0, self.free_election_timeouts.len() as u64 - 1);
        let election_timeout = self.free_election_timeouts.remove(position as usize);

        let node = if starting_config.voters.is_empty() {
            RaftNode::join(
                id,
                election_timeout,
                self.heartbeat_timeout,
                self.leader_silence_limit,
            )
        } else {
            let peers = starting_config
                .voters
                .iter()
                .copied()
                .filter(|peer| *peer != id)
                .collect();
            RaftNode::new(
                id,
                peers,
                election_timeout,
                self.heartbeat_timeout,
                self.leader_silence_limit,
            )
        };

        self.servers.push(Server {
            node,
            disk: MemStorage::new(),
            power: Power::Up,
            starting_config,
            election_timeout,
            app: KvStore::default(),
            seen: (Role::Follower, Term(0)),
            stops_at: None,
        });
        note!(self, "node {} starts", id.0);
        id
    }

    fn crash(&mut self, id: NodeId) {
        let server = &mut self.servers[id.0 as usize];
        server.power = Power::Down;
        self.checks.crashed(server);
        let unsaved = server.node.current_term() != server.disk.hard_state.current_term
            || server.node.log() != server.disk.log;

        self.stats.crashes += 1;
        self.stats.crashes_with_unsaved_data += unsaved as u64;
        note!(self, "node {} crashes", id.0);
    }

    // only the disk is left, the app starts from the saved snapshot
    fn restart(&mut self, id: NodeId) {
        let (heartbeat_timeout, leader_silence_limit) =
            (self.heartbeat_timeout, self.leader_silence_limit);
        let server = self.server_mut(id);
        server.node = RaftNode::restart(
            id,
            server.starting_config.clone(),
            server.election_timeout,
            heartbeat_timeout,
            leader_silence_limit,
            server.disk.hard_state.clone(),
            server.disk.log.clone(),
            server.disk.snapshot.clone(),
        );
        server.power = Power::Up;
        server.seen = (server.node.role(), server.node.current_term());
        server.app = KvStore::default();

        note!(self, "node {} restarts", id.0);
        self.load_snapshot(id);
    }

    fn load_snapshot(&mut self, id: NodeId) {
        let server = &mut self.servers[id.0 as usize];
        if let Some(snapshot) = &server.disk.snapshot {
            server.app = KvStore::from_snapshot(&snapshot.data);
            self.checks
                .check_app(id, &server.app.applied, 0, snapshot.last_index);
        }
    }

    fn shut_down_removed_servers(&mut self) {
        for i in 0..self.servers.len() {
            let server = &mut self.servers[i];
            let time_is_over = server.stops_at.is_some_and(|t| t <= self.stats.ticks);
            if time_is_over && server.power != Power::Gone {
                server.power = Power::Gone;
                note!(self, "node {i} is shut down");
            }
        }
    }

    fn client_requests(&mut self) {
        let mut requests = self.clients.requests(self.stats.ticks, &mut self.random);
        while let Some(next) = self.late_commands.first_entry()
            && next.key().0 <= self.stats.ticks
        {
            requests.push(next.remove());
            self.stats.late_commands += 1;
        }

        for request in requests {
            // the copy may come when the client is already at a higher number
            if matches!(request, Request::Command { .. }) && self.random.happens(self.rates.copy) {
                let arrives = self.stats.ticks + self.random.between(1, LATEST_COMMAND);
                self.late_commands
                    .insert((arrives, self.random.number()), request.clone());
            }

            // mostly a node that thinks it leads, also one that is cut off, sometimes just any node
            let mut targets = self.leaders();
            if targets.is_empty() || self.random.happens(self.rates.ask_any_node) {
                targets = self.servers_that_are(Power::Up);
            }
            let Some(to) = self.random.pick(&targets) else {
                continue;
            };
            if self.random.happens(self.rates.lose) {
                note!(self, "lost: {request:?} to node {}", to.0);
                continue;
            }
            note!(self, "node {} gets {request:?}", to.0);

            match request {
                Request::Command {
                    client_id,
                    idempotency_number,
                    command,
                } => {
                    // it never comes out of the node again, so the app answers from memory
                    let app = &self.server(to).app;
                    if let Some(value) = app.answer_again(client_id, idempotency_number) {
                        self.answer_command(to, client_id, idempotency_number, value);
                        continue;
                    }
                    self.server_mut(to).node.accept_client_command(
                        client_id,
                        idempotency_number,
                        command,
                    );
                    self.after_event(to);
                }
                Request::Read { id } => {
                    let node = &mut self.servers[to.0 as usize].node;
                    if node.request_read(id) {
                        self.checks.read_started(id, node);
                    }
                }
            }
        }
    }

    fn answer_command(&mut self, from: NodeId, client_id: u64, number: u64, value: u64) {
        if !self.random.happens(self.rates.lose)
            && self.clients.command_answered(client_id, number, value)
        {
            note!(
                self,
                "node {} answers client {client_id} number {number}: {value}",
                from.0
            );
        }
    }

    fn answer_read(&mut self, from: NodeId, id: u64) {
        let server = &self.servers[from.0 as usize];
        self.checks.read_answered(id, server);
        self.stats.reads_answered += 1;

        let value = server.app.read(self.clients.history[id as usize].key);
        if !self.random.happens(self.rates.lose) && self.clients.read_answered(id, value) {
            note!(self, "node {} answers read {id}: {value}", from.0);
        }
    }

    fn send(&mut self, message: Message) {
        self.stats.messages_sent += 1;
        assert!(
            self.in_flight.len() < MAX_IN_FLIGHT,
            "message storm: {MAX_IN_FLIGHT} messages in flight"
        );
        let disk = &self.servers[message.from.0 as usize].disk;
        self.checks.message_sent(&message, disk);

        let mut copies = 1;
        if self.random.happens(self.rates.copy) {
            self.stats.messages_copied += 1;
            copies = 2;
        }

        for _ in 0..copies {
            if self.cuts.contains(&(message.from, message.to))
                || self.random.happens(self.rates.lose)
            {
                self.stats.messages_lost += 1;
                note!(self, "lost: {}", describe(&message));
                continue;
            }

            let mut arrives = self.stats.ticks + 1;
            if self.random.happens(self.rates.delay) {
                self.stats.messages_delayed += 1;
                arrives += self.random.between(1, self.rates.longest_delay);
            }
            self.in_flight
                .insert((arrives, self.random.number()), message.clone());
        }
    }

    fn deliver_messages(&mut self) {
        while let Some(next) = self.in_flight.first_entry() {
            if next.key().0 > self.stats.ticks {
                break;
            }
            let message = next.remove();
            let to = message.to;

            if self.server(to).power != Power::Up {
                self.stats.messages_lost += 1;
                continue;
            }
            note!(self, "{}", describe(&message));
            let from_leader = matches!(
                message.kind,
                MessageKind::AppendEntries { .. } | MessageKind::InstallSnapshot { .. }
            );
            let (from, term) = (message.from, message.term);
            self.server_mut(to).node.react_on(message);
            self.after_event(to);
            if from_leader && self.server(to).node.current_term() == term {
                self.checks.heard_leader(from, to, term);
            }

            if self.random.happens(self.rates.ready_at_once) {
                self.handle_ready(to);
            }
        }
    }

    // save, send, apply, answer reads, and a crash can come between any two of them
    fn handle_ready(&mut self, id: NodeId) {
        let i = id.0 as usize;
        let ready = self.servers[i].node.ready();

        let must_save =
            ready.hard_state.is_some() || !ready.entries.is_empty() || ready.snapshot.is_some();
        let crash_before = if must_save && self.random.happens(self.rates.crash_in_ready) {
            self.random.pick(&["save", "save", "send", "apply"])
        } else {
            None
        };
        if crash_before == Some("save") {
            self.save_partly(id, &ready);
            self.crash(id);
            return;
        }

        let before = self.checks.before_save(&self.servers[i], &ready);
        if let (Some(new), Some(old)) = (ready.entries.first(), self.servers[i].disk.log.last()) {
            self.stats.wrong_entries_replaced += (new.index <= old.index) as u64;
        }
        self.servers[i].disk.save(&ready);
        let commits_before = self.checks.committed.len();
        self.checks.after_save(&self.servers, id, before, &ready);
        self.handle_new_commits(commits_before);
        if crash_before == Some("send") {
            self.crash(id);
            return;
        }

        for message in ready.messages {
            // some messages are out already, the rest is lost
            if crash_before == Some("apply") && self.random.happens(300) {
                break;
            }
            self.send(message);
        }
        if crash_before == Some("apply") {
            self.crash(id);
            return;
        }

        // a snapshot ahead of the app came from the leader
        if let Some(snapshot) = &ready.snapshot {
            let applied = &self.servers[i].app.applied;
            if snapshot.last_index > applied.last().map_or(LogIndex(0), |entry| entry.index) {
                self.stats.snapshots_installed += 1;
                self.load_snapshot(id);
            } else {
                self.stats.snapshots_taken += 1;
            }
        }

        let server = &mut self.servers[i];
        let applied_before = server.app.applied.len();
        let answers: Vec<Answer> = ready
            .committed
            .into_iter()
            .filter_map(|entry| server.app.apply(entry))
            .collect();

        // after a crash in a save the snapshot can be newer than the saved commit index
        let snapshot_end = server.disk.snapshot.as_ref().map(|s| s.last_index);
        let till = snapshot_end.max(Some(server.disk.hard_state.commit_index));
        self.checks
            .check_app(id, &server.app.applied, applied_before, till.unwrap());

        if server.node.role() == Role::Leader {
            for answer in answers {
                self.answer_command(
                    id,
                    answer.client_id,
                    answer.idempotency_number,
                    answer.value,
                );
            }
        }
        for read in ready.reads {
            self.answer_read(id, read);
        }
    }

    // torn write or lost fsync, but the hard state is written only after all the rest is safe
    fn save_partly(&mut self, id: NodeId, ready: &Ready) {
        let i = id.0 as usize;
        let mut survivors = self.servers[i].disk.pieces(ready);
        if self.random.happens(500) {
            let count = self.random.between(0, survivors.len() as u64 - 1);
            survivors.truncate(count as usize);
        } else {
            survivors.retain(|piece| *piece != Piece::HardState && self.random.happens(500));
        }
        self.stats.crashes_while_saving += !survivors.is_empty() as u64;
        note!(self, "node {} saves only {survivors:?}", id.0);

        let before = self.checks.before_save(&self.servers[i], ready);
        self.servers[i].disk.save_partly(ready, &survivors);
        self.checks
            .after_partial_save(&self.servers, id, before, ready);
    }

    fn handle_new_commits(&mut self, commits_before: usize) {
        for i in commits_before..self.checks.committed.len() {
            let committed = &self.checks.committed[i];
            self.stats.commits += 1;
            self.stats.repeats_skipped += committed.is_repeat as u64;
            note!(self, "committed {:?}", committed.entry);

            if let Some(config) = config_of(&committed.entry) {
                self.stats.config_changes += 1;
                for server in self.servers.iter_mut() {
                    let id = server.node.id();
                    if is_member(&self.members, id) && !is_member(config, id) {
                        server.stops_at = Some(self.stats.ticks + self.random.between(20, 200));
                    }
                }
                self.members = config.clone();
            }
        }
    }

    fn after_event(&mut self, id: NodeId) {
        let server = &mut self.servers[id.0 as usize];
        let (role, term) = (server.node.role(), server.node.current_term());
        let (old_role, old_term) = std::mem::replace(&mut server.seen, (role, term));
        if (role, term) == (old_role, old_term) {
            return;
        }
        assert!(term >= old_term, "term goes down: node {}", id.0);
        note!(self, "node {} is {role:?} in term {}", id.0, term.0);

        // a single voter goes straight to leader
        if role == Role::Candidate || (role == Role::Leader && old_role != Role::Candidate) {
            self.stats.elections_started += 1;
        }
        // only a leader that removed itself steps down without a new term
        if old_role == Role::Leader && term == old_term {
            self.stats.leaders_removed += 1;
        }
        if role == Role::Leader {
            self.stats.leader_changes += 1;
            self.checks.new_leader(&self.servers[id.0 as usize].node);
        }
    }

    fn server(&self, id: NodeId) -> &Server {
        &self.servers[id.0 as usize]
    }

    fn server_mut(&mut self, id: NodeId) -> &mut Server {
        &mut self.servers[id.0 as usize]
    }

    fn servers_that_are(&self, power: Power) -> Vec<NodeId> {
        self.servers
            .iter()
            .filter(|server| server.power == power)
            .map(|server| server.node.id())
            .collect()
    }

    // running nodes that think they lead
    fn leaders(&self) -> Vec<NodeId> {
        self.servers
            .iter()
            .filter(|server| server.power == Power::Up && server.node.role() == Role::Leader)
            .map(|server| server.node.id())
            .collect()
    }

    pub fn describe_servers(&self) -> String {
        let mut text = format!(
            "members: voters {} learners {}, {} entries committed\n",
            list(&self.members.voters),
            list(&self.members.learners),
            self.checks.committed.len()
        );
        for server in &self.servers {
            let disk = &server.disk;
            text += &format!(
                "node {} {:?} {:?} term {} | disk: term {} vote {:?} commit {} snapshot {} log [{}] | {} applied\n",
                server.node.id().0,
                server.power,
                server.node.role(),
                server.node.current_term().0,
                disk.hard_state.current_term.0,
                disk.hard_state.voted_for.map(|id| id.0),
                disk.hard_state.commit_index.0,
                disk.snapshot.as_ref().map_or(0, |s| s.last_index.0),
                describe_log(&disk.log),
                server.app.applied.len(),
            );
        }
        text
    }
}

fn is_member(config: &ClusterConfig, id: NodeId) -> bool {
    config.voters.contains(&id) || config.learners.contains(&id)
}

fn list(ids: &BTreeSet<NodeId>) -> String {
    let ids: Vec<String> = ids.iter().map(|id| id.0.to_string()).collect();
    format!("[{}]", ids.join(" "))
}

// one part per term, like "3-9 term 1, 10-12 term 4"
fn describe_log(log: &[Entry]) -> String {
    let parts: Vec<String> = log
        .chunk_by(|a, b| a.term == b.term)
        .map(|part| {
            let (first, last) = (&part[0], &part[part.len() - 1]);
            format!("{}-{} term {}", first.index.0, last.index.0, first.term.0)
        })
        .collect();
    parts.join(", ")
}

fn describe(message: &Message) -> String {
    let kind = match &message.kind {
        MessageKind::AppendEntries {
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit_index,
            heartbeat_number,
        } => format!(
            "AppendEntries prev {} term {}, {} entries, commit {}, heartbeat {heartbeat_number}",
            prev_log_index.0,
            prev_log_term.0,
            entries.len(),
            leader_commit_index.0
        ),
        MessageKind::InstallSnapshot {
            snapshot,
            heartbeat_number,
        } => format!(
            "InstallSnapshot till {}, heartbeat {heartbeat_number}",
            snapshot.last_index.0
        ),
        MessageKind::AppendEntriesResponse {
            accepted,
            last_matching_index,
            heartbeat_number,
        } => format!(
            "AppendEntriesResponse accepted {accepted}, matching till {}, heartbeat {heartbeat_number}",
            last_matching_index.0
        ),
        MessageKind::PreVoteRequest {
            last_log_index,
            last_log_term,
        } => format!(
            "PreVoteRequest last entry {} term {}",
            last_log_index.0, last_log_term.0
        ),
        MessageKind::RequestVote {
            last_log_index,
            last_log_term,
        } => format!(
            "RequestVote last entry {} term {}",
            last_log_index.0, last_log_term.0
        ),
        MessageKind::PreVoteResponse { vote_granted } => {
            format!("PreVoteResponse granted {vote_granted}")
        }
        MessageKind::RequestVoteResponse { vote_granted } => {
            format!("RequestVoteResponse granted {vote_granted}")
        }
    };
    format!(
        "{} -> {} term {} {kind}",
        message.from.0, message.to.0, message.term.0
    )
}
