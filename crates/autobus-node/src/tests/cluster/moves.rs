//! Shards leave a node that drains or whose disk is full, a few at a time,
//! while everybody goes on to publish and to read.

use std::sync::Mutex;

use autobus_core::id::{ClientKey, NodeKey, ShardId};
use autobus_core::ingress::AdminError;
use autobus_core::registry::{Concern, NodeChange, Rejected, SettingsChange};
use autobus_core::store::{Select, StoreOp};

use super::*;
use crate::host::{Dial, Reached, reach_all_but};

// A queue in each shard.
pub(super) fn one_queue_per_shard() -> Vec<String> {
    let in_shard = |shard| {
        let names = (0..).map(|number| format!("queue-{number}"));
        let mut names = names.filter(|name| shard_of(&queue(name), SHARDS) == ShardId(shard));
        names.next().expect("every shard has queues")
    };
    (0..SHARDS).map(in_shard).collect()
}

// Has nodes look at each other every `every` ms, and give up after the times
// that go with it. For a second they are the default.
fn timers(every: u64) -> SettingsChange {
    SettingsChange {
        liveness_interval_ms: Some(every),
        node_timeout_ms: Some(5 * every),
        store_timeout_ms: Some(3 * every),
        ..SettingsChange::default()
    }
}

impl Cluster {
    pub(super) fn configure(&mut self, change: SettingsChange) {
        let command = Command::SetConfig {
            by: ADMIN,
            expect: self.view().cluster.configured,
            change: Box::new(change),
            force: true,
        };
        assert!(matches!(self.ask(1, command, false), Ok(Ok(_))));
    }

    // Asks `node` as an admin and returns what it says.
    pub(super) fn ask(
        &mut self,
        node: u64,
        command: Command,
        dry: bool,
    ) -> Result<Outcome, AdminError> {
        let core = self.core(node);
        match dry {
            true => core.rehearse(52, ADMIN, command),
            false => core.admin(52, ADMIN, command),
        }
        self.settle();
        match self.core(node).take_answers().pop() {
            Some((52, Answer::Outcome(outcome))) => outcome,
            other => panic!("{other:?}"),
        }
    }

    pub(super) fn drain_of(&self, node: u64, force: bool) -> Command {
        Command::Drain {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
            force,
        }
    }

    pub(super) fn block_of(&self, node: u64) -> Command {
        Command::Block {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
            force: true,
        }
    }

    fn undrain_of(&self, node: u64) -> Command {
        Command::Undrain {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
        }
    }

    pub(super) fn unblock_of(&self, node: u64) -> Command {
        Command::Unblock {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
        }
    }

    pub(super) fn update_of(&self, node: u64, change: NodeChange) -> Command {
        Command::UpdateNode {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
            change: Box::new(change),
            force: true,
        }
    }

    fn remove_of(&self, node: u64) -> Command {
        Command::Remove {
            by: ADMIN,
            node: NodeId(node),
            expect: self.view().nodes[&NodeId(node)].changed,
            force: false,
        }
    }

    // A node that may be removed: it votes no more or never did, takes no
    // seats, and enough others are left.
    fn removable(&self) -> Option<u64> {
        let left = self.in_service();
        let view = self.view();
        let takes_none = |node: &u64| {
            let state = view.nodes[&NodeId(*node)].state;
            matches!(state, NodeState::Draining | NodeState::Blocked)
        };
        let mut others = left.iter().copied().filter(|node| *node > VOTERS as u64);
        others.find(takes_none).filter(|_| left.len() > VOTERS + 1)
    }

    fn rebalance(&self) -> Command {
        let last = self.view().cluster.rebalance;
        Command::Rebalance {
            by: ADMIN,
            expect: last.map_or(Slot(0), |last| last.started),
        }
    }

    // How many open epochs have a seat on `node`.
    fn seats(&self, node: u64) -> usize {
        let view = self.view();
        let open = view.shards.iter().filter_map(|shard| shard.current());
        open.filter(|epoch| {
            let mut stores = epoch.replicas.iter();
            epoch.sequencer.node.0 == node || stores.any(|member| member.node.0 == node)
        })
        .count()
    }

    // An operator changes something, or takes something back. Returns
    // whether the registry took it, as far as the node that was asked knows.
    pub(super) fn operate(&mut self, dice: &mut Dice) -> bool {
        let running = self.running_nodes();
        let through = running[dice.roll(running.len() as u64) as usize];
        let node = 1 + dice.roll(self.members.len() as u64);
        let view = self.view();
        let blocked = self.blocked();
        let command = match dice.roll(24) {
            0..=3 => self.drain_of(node, dice.roll(4) == 0),
            4..=6 => self.undrain_of(node),
            12 | 13 => self.block_of(node),
            14 | 15 if !blocked.is_empty() => {
                self.unblock_of(blocked[dice.roll(blocked.len() as u64) as usize])
            }
            16..=18 => {
                let mut change = NodeChange::default();
                match dice.roll(3) {
                    0 => change.weight = Some([0, 1, 3][dice.roll(3) as usize]),
                    1 => {
                        let roles = [Roles::ALL, Roles::STORAGE, Roles::SEQUENCER];
                        change.roles = Some(roles[dice.roll(3) as usize]);
                    }
                    _ => change.zone = Some((dice.roll(2) == 0).then(|| "east".to_owned())),
                }
                self.update_of(node, change)
            }
            19 | 20 => self.rebalance(),
            21.. if let Some(node) = self.removable() => {
                let mut log = self.log.borrow_mut();
                log.registry.set_voters_hold_all(NodeId(through), true);
                drop(log);
                self.remove_of(node)
            }
            kind => {
                let change = match kind {
                    7 => SettingsChange {
                        replication: Some(1 + 2 * dice.roll(2) as u8),
                        ..SettingsChange::default()
                    },
                    10.. => {
                        let every = [300, 1_000, 2_000][dice.roll(3) as usize];
                        timers(every)
                    }
                    _ => SettingsChange {
                        max_planned_moves: Some(dice.roll(4) as u32),
                        max_stalled_moves: Some(dice.roll(3) as u32),
                        ..SettingsChange::default()
                    },
                };
                Command::SetConfig {
                    by: ADMIN,
                    expect: view.cluster.configured,
                    change: Box::new(change),
                    force: true,
                }
            }
        };
        self.core(through).admin(900, ADMIN, command);
        self.settle();
        let answers = self.core(through).take_answers();
        let taken = |(_, answer): &(u64, Answer)| matches!(answer, Answer::Outcome(Ok(Ok(_))));
        answers.iter().any(taken)
    }

    fn blocked(&self) -> Vec<u64> {
        let view = self.view();
        let blocked = |node: &u64| view.nodes[&NodeId(*node)].state == NodeState::Blocked;
        self.nodes().filter(blocked).collect()
    }

    // Has an operator ask for the same until it is done, through a node that
    // is in.
    pub(super) fn insist(&mut self, command: impl Fn(&Self) -> Command) {
        let blocked = self.blocked();
        let mut running = self.running_nodes().into_iter();
        let through = running.find(|node| !blocked.contains(node));
        let through = through.expect("a majority of the voters is in");
        let mut told = Vec::new();
        for _ in 0..10 {
            self.core(through).take_answers();
            let command = command(self);
            self.core(through).admin(901, ADMIN, command);
            self.pass(1_000);
            let answers = self.core(through).take_answers();
            if matches!(answers[..], [(901, Answer::Outcome(Ok(Ok(_))))]) {
                return;
            }
            told.push(answers);
        }
        panic!("node {through} says {told:?}");
    }

    // The operator goes home: nobody is shut out, moves may start, and there
    // are nodes to go to.
    pub(super) fn end_of_shift(&mut self) {
        // What was asked through a node that was shut out itself can still
        // be done once that one is in again. So this looks more than once.
        let mut turns = 0..10;
        while let Some(node) = self.blocked().first().copied() {
            assert!(turns.next().is_some(), "node {node} stays blocked");
            self.insist(|cluster| cluster.unblock_of(node));
            self.pass(1_000);
        }
        self.insist(|cluster| {
            let change = SettingsChange {
                max_planned_moves: Some(2),
                max_stalled_moves: Some(2),
                ..timers(1_000)
            };
            Command::SetConfig {
                by: ADMIN,
                expect: cluster.view().cluster.configured,
                change: Box::new(change),
                force: true,
            }
        });
        for node in self.nodes() {
            self.members[node as usize - 1].disk.set_full(false);
        }
        self.pass(1_000);
        for node in self.in_service() {
            self.insist(|cluster| {
                let change = NodeChange {
                    weight: Some(1),
                    roles: Some(Roles::ALL),
                    ..NodeChange::default()
                };
                cluster.update_of(node, change)
            });
        }
        for node in self.in_service() {
            if self.view().has_place() {
                break;
            }
            self.insist(|cluster| cluster.undrain_of(node));
        }
        assert!(self.view().has_place());
    }

    // At rest nothing has to move any more.
    pub(super) fn check_moved(&self, seed: u64) {
        let view = self.view();
        assert_eq!(view.moves(), Default::default(), "seed {seed}");
        let runs = view.cluster.rebalance.and_then(|last| last.next);
        assert_eq!(runs, None, "seed {seed}: a rebalance still runs");
        for shard in &view.shards {
            let epoch = shard.current().expect("an epoch");
            let copies = usize::from(view.cluster.settings.replication);
            assert_eq!(epoch.replicas.len(), copies, "seed {seed}");
        }
        for (id, node) in view.nodes.iter() {
            assert!(!node.full, "seed {seed}: node {id:?}");
            let left = self.seats(id.0);
            let takes_none = matches!(node.state, NodeState::Draining | NodeState::Removed);
            assert!(
                !takes_none || left == 0,
                "seed {seed}: {left} on node {id:?}"
            );
        }
    }
}

#[test]
fn a_node_drains_while_everybody_publishes() {
    let mut cluster = Cluster::strict(4);
    let names = one_queue_per_shard();
    let node = cluster.sequencer("orders").expect("an epoch");
    let through = 1 + node % 4;
    let mut acked: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut last: BTreeMap<&str, u64> = BTreeMap::new();
    let (mut refused, mut longest) = (0, 0);
    assert!(cluster.seats(node) > 0);
    for round in 0..200 {
        if round == 20 {
            let drain = cluster.drain_of(node, false);
            assert!(matches!(cluster.ask(through, drain, false), Ok(Ok(_))));
        }
        for name in &names {
            // Every node publishes, the one that drains as well.
            let from = 1 + round % 4;
            match cluster.publish(from, name, None) {
                Ok((epoch, offset, duplicate)) => {
                    assert!(!duplicate);
                    let place = format!("{epoch}:{offset}");
                    acked.entry(name).or_default().push(place);
                    let now = cluster.clock.0.0.get();
                    let before = last.insert(name, now).unwrap_or(now);
                    longest = longest.max(now - before);
                }
                Err(_) => refused += 1,
            }
        }
        cluster.pass(10);
    }
    println!("{refused} publishes refused, at most {longest} ms without one");
    assert_eq!(cluster.seats(node), 0);
    assert_eq!(cluster.view().moves(), Default::default());
    // An orderly handoff: the sequencer that leaves says where it ends, and
    // nothing has to be found out, compared or copied.
    assert!(cluster.proposed().contains(&"SealClean"));
    assert!(!cluster.proposed().contains(&"Decided"));
    let kinds: BTreeSet<_> = cluster.carried.iter().copied().collect();
    assert!(!kinds.contains("Verify") && !kinds.contains("Repair"));
    // Nothing is lost, and nothing is there twice. The node that drained
    // still serves what it has, and what it has not.
    cluster.pass(1_000);
    for name in &names {
        for node in 1..=4 {
            assert_eq!(cluster.read(node, name), acked[name.as_str()], "{name}");
        }
    }
    // It comes back empty, and new epochs may go there.
    let back = cluster.undrain_of(node);
    assert!(matches!(cluster.ask(through, back, false), Ok(Ok(_))));
    assert_eq!(cluster.view().nodes[&NodeId(node)].state, NodeState::Active);
}

#[test]
fn shards_come_back_by_themselves_and_no_publish_waits_for_it() {
    let mut cluster = Cluster::with(4, Settings::default());
    cluster.strict = true;
    let names = one_queue_per_shard();
    let before: Vec<usize> = (1..=4).map(|node| cluster.seats(node)).collect();
    let node = (1..=4)
        .max_by_key(|node| cluster.seats(*node))
        .expect("one");
    let through = 1 + node % 4;
    let drain = cluster.drain_of(node, false);
    assert!(matches!(cluster.ask(through, drain, false), Ok(Ok(_))));
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.seats(node), 0);
    let back = cluster.undrain_of(node);
    assert!(matches!(cluster.ask(through, back, false), Ok(Ok(_))));
    // One shard a minute, at most. Every publish is made at the moment in
    // which something moves, or half a second after.
    let mut longest = 0;
    let mut waiting: BTreeMap<&str, u64> = BTreeMap::new();
    for half in 0..2 * 60 * (1 + before.iter().sum::<usize>()) {
        for name in &names {
            let now = cluster.clock.0.0.get();
            let id = format!("{name}-{half}");
            match cluster.publish(1 + half as u64 % 4, name, Some(&id)) {
                Ok(_) => longest = longest.max(now - waiting.remove(&**name).unwrap_or(now)),
                Err(_) => _ = waiting.entry(name).or_insert(now),
            }
        }
        cluster.pass(500);
        let seats = |node| cluster.seats(node);
        if (1..=4).map(seats).eq(before.iter().copied()) {
            break;
        }
    }
    let after: Vec<usize> = (1..=4).map(|node| cluster.seats(node)).collect();
    assert_eq!(after, before);
    assert!(longest <= 500, "{longest} ms");
}

/// All nodes were stopped in order, and one comes back long after the others.
/// These had every shard in the end, so they have them again as soon as they
/// run. Nobody waits for the late one.
#[test]
fn after_a_stop_of_all_nodes_shards_are_back_at_once_and_go_to_a_late_one_unnoticed() {
    let mut cluster = Cluster::with(4, Settings::default());
    cluster.strict = true;
    let names = one_queue_per_shard();
    let seats = |cluster: &Cluster| Vec::from_iter((1..=4).map(|node| cluster.seats(node)));
    let mut acked: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut publish = |cluster: &mut Cluster, from: u64| {
        let mut errors = Vec::new();
        for name in &names {
            match cluster.publish(from, name, None) {
                Ok((epoch, offset, _)) => {
                    let place = format!("{epoch}:{offset}");
                    acked.entry(name).or_default().push(place);
                }
                Err(error) => errors.push(error),
            }
        }
        (errors, acked.clone())
    };
    assert_eq!(publish(&mut cluster, 1).0, []);
    let before = seats(&cluster);
    for node in (1..=4).rev() {
        cluster.core(node).stop();
        // The last voters have no majority to tell of it. They end when their
        // time for that is up.
        for _ in 0..6 {
            cluster.pass(1_000);
        }
        cluster.stop(node);
    }

    for node in 1..=3 {
        cluster.start(node);
    }
    let all = SHARDS as usize;
    assert_eq!(seats(&cluster), [all, all, all, 0]);
    cluster.pass(1_000);

    // From here on nobody is turned away, whatever moves.
    for _ in 0..60 {
        assert_eq!(publish(&mut cluster, 2).0, []);
        cluster.pass(1_000);
    }
    cluster.start(4);
    let mut moved = 0;
    for half in 0..2 * 60 * (1 + before[3]) as u64 {
        assert_eq!(publish(&mut cluster, 1 + half % 4).0, [], "{half}");
        cluster.pass(500);
        let now = cluster.seats(4);
        assert!(now == moved || now == moved + 1, "one at a time");
        moved = now;
    }
    assert_eq!(seats(&cluster), before);
    let (_, acked) = publish(&mut cluster, 4);
    cluster.pass(1_000);
    for name in &names {
        for node in 1..=4 {
            assert_eq!(cluster.read(node, name), acked[name.as_str()], "{name}");
        }
    }
}

/// One node is dead for good, so whoever of the others stops takes every shard
/// with it. A record arrives when its store is closed already and nobody knows
/// yet that it stops. The sequencer reseats because of it, and that must not
/// keep the shard waiting once the node is there again.
#[test]
fn a_record_during_the_stop_of_a_node_does_not_keep_its_shard_closed() {
    let mut cluster = Cluster::with(4, Settings::default());
    cluster.strict = true;
    let names = one_queue_per_shard();
    let all_open = |cluster: &Cluster| names.iter().all(|name| cluster.current(name).is_some());
    cluster.crash(4);
    let is_missed = |cluster: &Cluster| !cluster.view().nodes[&NodeId(4)].up;
    cluster.pass_until(1_000, 60_000, "a word of the dead node", is_missed);
    cluster.pass(1_000);
    assert!(all_open(&cluster));
    for node in 1..=3 {
        let elsewhere = |name: &&String| cluster.sequencer(name) != Some(node);
        let name = names.iter().find(elsewhere).expect("three sequence");
        let sequencer = cluster.sequencer(name).expect("an epoch");
        let epoch = cluster.current(name);

        // What the node proposes is on its way for a moment.
        cluster.strict = false;
        let others = (1..=3).filter(|other| *other != node).map(NodeId);
        cluster.log.borrow_mut().served = Some(others.collect());
        cluster.core(node).stop();
        cluster.submit(sequencer, name, None);
        cluster.settle();
        assert!(cluster.view().nodes[&NodeId(node)].up);
        assert!(cluster.current(name) > epoch, "it was not reseated");
        cluster.strict = true;
        // It waits for the seals of what it had, but not for ever.
        for _ in 0..6 {
            cluster.pass(1_000);
        }
        cluster.stop(node);
        assert!(names.iter().all(|name| cluster.current(name).is_none()));

        cluster.pass(1_000);
        cluster.start(node);
        assert!(all_open(&cluster), "after a restart of {node}");
        // The next one follows before the reseat is forgotten.
        for _ in 0..10 {
            cluster.pass(1_000);
        }
        for name in &names {
            assert!(cluster.publish(node, name, None).is_ok(), "{name}");
        }
    }
}

#[test]
fn shards_come_back_by_a_rebalance_and_leave_a_node_that_stores_no_more() {
    let mut cluster = Cluster::strict(4);
    let names = one_queue_per_shard();
    let mut acked: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut publish = |cluster: &mut Cluster, rounds: u64| {
        for round in 0..rounds {
            for name in &names {
                if let Ok((epoch, offset, _)) = cluster.publish(1 + round % 4, name, None) {
                    let place = format!("{epoch}:{offset}");
                    acked.entry(name).or_default().push(place);
                }
            }
            cluster.pass(100);
        }
        acked.clone()
    };
    let before: Vec<usize> = (1..=4).map(|node| cluster.seats(node)).collect();
    let node = (1..=4)
        .max_by_key(|node| cluster.seats(*node))
        .expect("one");
    let through = 1 + node % 4;
    let drain = cluster.drain_of(node, false);
    assert!(matches!(cluster.ask(through, drain, false), Ok(Ok(_))));
    publish(&mut cluster, 20);
    assert_eq!(cluster.seats(node), 0);
    let back = cluster.undrain_of(node);
    assert!(matches!(cluster.ask(through, back, false), Ok(Ok(_))));
    // By itself it would get its shards back one a minute.
    publish(&mut cluster, 20);
    let few = cluster.seats(node);
    assert!(few < before[node as usize - 1]);
    let rebalance = cluster.rebalance();
    assert!(matches!(cluster.ask(through, rebalance, false), Ok(Ok(_))));
    let mut turns = 0..20;
    while cluster
        .view()
        .cluster
        .rebalance
        .is_some_and(|last| last.next.is_some())
    {
        publish(&mut cluster, 10);
        assert!(turns.next().is_some(), "it does not end");
    }
    let after: Vec<usize> = (1..=4).map(|node| cluster.seats(node)).collect();
    assert_eq!(after, before);

    // Now it is to store nothing any more. What it has it still serves.
    let change = NodeChange {
        roles: Some(Roles::SEQUENCER),
        ..NodeChange::default()
    };
    let update = cluster.update_of(node, change);
    assert!(matches!(cluster.ask(through, update, false), Ok(Ok(_))));
    let acked = publish(&mut cluster, 20);
    let view = cluster.view();
    let open = view.shards.iter().filter_map(|shard| shard.current());
    for epoch in open {
        assert!(epoch.replica(NodeId(node)).is_none());
    }
    cluster.pass(1_000);
    for name in &names {
        for node in 1..=4 {
            assert_eq!(cluster.read(node, name), acked[name.as_str()], "{name}");
        }
    }
}

// The places of a queue, whose three holders then drain. The shard is on the
// three other nodes in the end, none of which has a copy of what came before.
fn move_to_strangers(cluster: &mut Cluster) -> Vec<u64> {
    for (id, offset) in [("a", 1), ("b", 2), ("c", 3)] {
        assert_eq!(
            cluster.publish(1, "orders", Some(id)),
            Ok((1, offset, false))
        );
    }
    let shard = shard_of(&queue("orders"), SHARDS);
    let view = cluster.view();
    let epoch = view.shard(shard).and_then(|shard| shard.current());
    let members = &epoch.expect("an epoch").replicas;
    let holders: Vec<u64> = members.iter().map(|member| member.node.0).collect();
    for holder in &holders {
        let drain = cluster.drain_of(*holder, false);
        assert!(matches!(
            cluster.ask(1 + holder % 6, drain, false),
            Ok(Ok(_))
        ));
        for _ in 0..50 {
            cluster.pass(20);
        }
        assert_eq!(cluster.seats(*holder), 0);
    }
    holders
}

#[test]
fn a_sequencer_without_a_copy_gets_the_message_ids_from_others() {
    let mut cluster = Cluster::strict(6);
    let holders = move_to_strangers(&mut cluster);
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    assert!(!holders.contains(&sequencer));
    // Three seconds are over, and no window. An ID from before the move is
    // known where the shard is now, and a new one is taken.
    for (id, offset) in [("a", 1), ("b", 2), ("c", 3)] {
        let again = cluster.publish(holders[0], "orders", Some(id));
        assert_eq!(again, Ok((1, offset, true)));
    }
    let new = cluster.publish(holders[0], "orders", Some("d"));
    assert!(matches!(new, Ok((2.., 1, false))), "{new:?}");
}

#[test]
fn a_scan_for_message_ids_waits_for_holders_that_come_back() {
    let mut cluster = Cluster::strict(7);
    let holders = move_to_strangers(&mut cluster);
    let first = cluster.sequencer("orders").expect("an epoch");
    let others: Vec<u64> = cluster
        .nodes()
        .filter(|node| !holders.contains(node))
        .collect();
    for (holder, other) in holders
        .iter()
        .flat_map(|h| others.iter().map(move |o| (*h, *o)))
    {
        cluster.cut(holder, other);
    }
    // The next sequencer reaches no holder. It takes no IDs, and does not
    // give the scan up either.
    cluster.leave(first, &mut BTreeMap::new());
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    assert!(sequencer != first && !holders.contains(&sequencer));
    let taken = cluster.publish(sequencer, "orders", Some("a"));
    assert_eq!(taken, Err(PublishError::IdNotReady));
    // One of them is enough, and it need not be the first in the order.
    cluster.heal(holders[2], sequencer);
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    for (id, offset) in [("a", 1), ("b", 2), ("c", 3)] {
        let again = cluster.publish(sequencer, "orders", Some(id));
        assert_eq!(again, Ok((1, offset, true)));
    }
}

#[test]
fn a_scan_for_message_ids_goes_elsewhere_when_a_disk_is_slow() {
    let mut cluster = Cluster::strict(4);
    let first = cluster.publish(1, "orders", Some("a"));
    assert_eq!(first, Ok((1, 1, false)));
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    let view = cluster.view();
    let epoch = view.shard(shard_of(&queue("orders"), SHARDS));
    let members = &epoch
        .and_then(|shard| shard.current())
        .expect("one")
        .replicas;
    let others: Vec<u64> = members.iter().map(|member| member.node.0).collect();
    let old = cluster.sequencer("orders").expect("an epoch");
    // Whoever is next begins with what is on its own disk.
    let next: Vec<u64> = others.into_iter().filter(|node| *node != old).collect();
    cluster.core(next[0]).store_mut().keep_back =
        Some(|op| matches!(op, StoreOp::Read(read) if read.select == Select::Ids));
    cluster.leave(old, &mut BTreeMap::new());
    for _ in 0..100 {
        if cluster.sequencer("orders") != Some(old) {
            break;
        }
        cluster.pass(100);
    }
    assert_eq!(cluster.sequencer("orders"), Some(next[0]));
    let again = |cluster: &mut Cluster| cluster.publish(next[0], "orders", Some("a"));
    for _ in 0..19 {
        cluster.pass(100);
        assert_eq!(again(&mut cluster), Err(PublishError::IdNotReady));
    }
    cluster.pass(200);
    assert_eq!(again(&mut cluster), Ok((1, 1, true)));
    // What its own disk had to say comes now, and changes nothing.
    cluster.core(next[0]).store_mut().keep_back = None;
    cluster.pass(100);
    assert_eq!(again(&mut cluster), Ok((1, 1, true)));
}

#[test]
fn a_blocked_node_takes_nobody_until_it_is_let_in_again() {
    let mut cluster = Cluster::strict(5);
    cluster.publish(1, "orders", Some("a")).expect("taken");
    let old = cluster.sequencer("orders").expect("an epoch");
    let publisher = 1 + old % 5;
    assert!(cluster.core(old).is_ready());
    let block = cluster.block_of(old);
    assert!(matches!(
        cluster.ask(publisher, block, false),
        Ok(Ok(Applied::Block { .. }))
    ));
    // It has heard of it, and does not wait until its contact runs out.
    assert!(!cluster.core(old).is_ready());
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    // The others go on without it, with all that it acknowledged.
    assert_ne!(cluster.sequencer("orders"), Some(old));
    assert_eq!(
        cluster.publish(publisher, "orders", Some("a")),
        Ok((1, 1, true))
    );
    assert_eq!(cluster.seats(old), 0);
    let unblock = cluster.unblock_of(old);
    assert!(matches!(
        cluster.ask(publisher, unblock, false),
        Ok(Ok(Applied::Unblock { .. }))
    ));
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    assert!(cluster.core(old).is_ready());
    assert_eq!(cluster.publish(old, "orders", Some("a")), Ok((1, 1, true)));
}

#[test]
fn a_blocked_node_that_starts_again_waits_until_it_is_let_in() {
    let mut cluster = Cluster::strict(5);
    let block = cluster.block_of(5);
    assert!(matches!(cluster.ask(1, block, false), Ok(Ok(_))));
    cluster.crash(5);
    cluster.start(5);
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    // It has no boot, takes nobody, and did not give up.
    assert_eq!(cluster.core(5).boot(), None);
    assert!(!cluster.core(5).status().is_over());
    let unblock = cluster.unblock_of(5);
    assert!(matches!(cluster.ask(1, unblock, false), Ok(Ok(_))));
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    assert!(cluster.core(5).boot().is_some());
    assert!(cluster.core(5).is_ready());
}

#[test]
fn a_node_is_removed_only_once_the_voters_hold_everything_and_then_stops() {
    let mut cluster = Cluster::strict(5);
    // Nothing was published, so it has no copy of anything.
    let drain = cluster.drain_of(5, false);
    assert!(matches!(cluster.ask(1, drain, false), Ok(Ok(_))));
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    let remove = Command::Remove {
        by: ADMIN,
        node: NodeId(5),
        expect: cluster.view().nodes[&NodeId(5)].changed,
        force: false,
    };
    // It could be a voter from before that is still needed.
    assert_eq!(
        cluster.ask(1, remove.clone(), false),
        Err(AdminError::NotReady)
    );
    let log = Rc::clone(&cluster.log);
    let set_hold_all = |hold_all| {
        let registry = &mut log.borrow_mut().registry;
        registry.set_voters_hold_all(NodeId(1), hold_all);
    };
    set_hold_all(true);
    cluster.settle();
    // That can be about voters that are in force no more. A node that hears
    // no majority waits until it knows, and goes by what is true then.
    for other in 2..=5 {
        cluster.cut(1, other);
    }
    cluster.core(1).admin(52, ADMIN, remove.clone());
    cluster.pass(100);
    set_hold_all(false);
    for other in 2..=5 {
        cluster.heal(1, other);
    }
    cluster.pass(1_000);
    let answers = cluster.core(1).take_answers();
    assert!(
        matches!(
            answers[..],
            [(52, Answer::Outcome(Err(AdminError::NotReady)))]
        ),
        "{answers:?}"
    );
    set_hold_all(true);
    cluster.settle();
    let removed = cluster.ask(1, remove, false);
    assert!(
        matches!(removed, Ok(Ok(Applied::Remove { .. }))),
        "{removed:?}"
    );
    assert_eq!(
        cluster.core(5).status(),
        Status::Halted(HaltReason::Removed)
    );
}

#[test]
fn the_removal_of_a_voter_is_not_even_proposed() {
    let mut cluster = Cluster::strict(5);
    let voter = cluster.view().cluster.voters[0];
    let nodes = cluster.view().nodes.clone();
    let (node, _) = nodes
        .iter()
        .find(|(_, known)| known.replica == voter)
        .expect("one");
    let drain = cluster.drain_of(node.0, false);
    assert!(matches!(cluster.ask(2, drain, false), Ok(Ok(_))));
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    let log = Rc::clone(&cluster.log);
    let all = |hold_all| {
        let registry = &mut log.borrow_mut().registry;
        registry.set_voters_hold_all(NodeId(2), hold_all);
    };
    let remove = Command::Remove {
        by: ADMIN,
        node: *node,
        expect: cluster.view().nodes[node].changed,
        force: true,
    };
    // It is told the same whether the others hold all or not.
    for hold_all in [false, true] {
        all(hold_all);
        cluster.settle();
        let before = cluster.view().applied;
        let refused = cluster.ask(2, remove.clone(), false);
        assert_eq!(refused, Ok(Err(Rejected::StillVotes)));
        assert_eq!(cluster.view().applied, before);
    }
    // Somebody who may not ask learns nothing of either.
    let other = ClientKey([8; 32]);
    let Command::Remove {
        node,
        expect,
        force,
        ..
    } = remove
    else {
        unreachable!("it is one");
    };
    let theirs = Command::Remove {
        by: other,
        node,
        expect,
        force,
    };
    for hold_all in [false, true] {
        all(hold_all);
        cluster.settle();
        // Also a command that the registry refuses is in its log.
        let before = cluster.log.borrow().applied.len();
        cluster.core(2).admin(53, other, theirs.clone());
        cluster.settle();
        assert_eq!(cluster.log.borrow().applied.len(), before);
        let answers = cluster.core(2).take_answers();
        let [(53, Answer::Outcome(refused))] = &answers[..] else {
            panic!("{answers:?}");
        };
        assert_eq!(*refused, Ok(Err(Rejected::NotPermitted)));
    }
}

#[test]
fn clients_are_sent_to_no_node_that_takes_none() {
    let mut view = (*Cluster::of(4).view()).clone();
    let states = [
        NodeState::Active,
        NodeState::Draining,
        NodeState::Blocked,
        NodeState::Removed,
    ];
    for (node, state) in Arc::make_mut(&mut view.nodes).values_mut().zip(states) {
        node.url = node.url.replace("https", "wss");
        node.state = state;
    }
    let urls = crate::daemon::connect_urls(&view);
    assert_eq!(urls, ["node-1.test:443", "node-2.test:443"]);
}

#[test]
fn a_node_that_nobody_talks_to_any_more_stops_when_it_is_told_that_it_was_removed() {
    for starts_again in [false, true] {
        let mut cluster = Cluster::strict(5);
        let drain = cluster.drain_of(5, false);
        assert!(matches!(cluster.ask(1, drain, false), Ok(Ok(_))));
        for _ in 0..5 {
            cluster.pass(1_000);
        }
        let log = Rc::clone(&cluster.log);
        log.borrow_mut()
            .registry
            .set_voters_hold_all(NodeId(1), true);
        for other in 1..=4 {
            cluster.cut(5, other);
        }
        cluster.pass(1_000);
        if starts_again {
            // Its boot waits for voters that do not answer.
            cluster.crash(5);
            cluster.start(5);
        }
        let remove = Command::Remove {
            by: ADMIN,
            node: NodeId(5),
            expect: cluster.view().nodes[&NodeId(5)].changed,
            force: false,
        };
        let removed = cluster.ask(1, remove, false);
        assert!(
            matches!(removed, Ok(Ok(Applied::Remove { .. }))),
            "{removed:?}"
        );
        for _ in 0..10 {
            cluster.pass(1_000);
        }
        // It knows nothing of it, and takes nobody.
        let node = cluster.core(5);
        assert_eq!(node.boot().is_none(), starts_again);
        assert!(!matches!(node.status(), Status::Halted(_)));
        assert!(!node.is_ready());
        node.removed();
        assert_eq!(node.status(), Status::Halted(HaltReason::Removed));
    }
}

#[test]
fn a_node_that_is_turned_away_as_blocked_takes_nobody_unless_it_has_contact() {
    let mut cluster = Cluster::strict(4);
    cluster.pass(1_000);
    // Whoever says so is behind: nobody notices.
    for _ in 0..30 {
        cluster.pass(100);
        cluster.core(4).turned_away();
        cluster.settle();
        assert!(cluster.core(4).is_ready());
    }
    for other in 1..=3 {
        cluster.cut(4, other);
    }
    cluster.pass(100);
    let told = cluster.clock.0.0.get();
    cluster.core(4).turned_away();
    // Every link that it dials is refused, and that does not give it more time.
    for _ in 0..4 {
        cluster.pass(100);
        cluster.core(4).turned_away();
        assert!(cluster.core(4).is_ready());
    }
    let ends = Some(MonoTime::from_millis(told + 500));
    assert_eq!(cluster.core(4).ready_until(), ends);
    assert!(cluster.core(4).next_deadline() <= ends);
    cluster.pass(100);
    assert!(!cluster.core(4).is_ready());

    for other in 1..=3 {
        cluster.heal(4, other);
    }
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    assert!(cluster.core(4).is_ready());
}

// Reaches all but one node, and notes whom it was asked for.
struct Dialer {
    dead: String,
    asked: Mutex<Vec<String>>,
}

impl Dial for Dialer {
    fn reach(&self, url: String, _: NodeKey) -> Reached {
        let answers = url != self.dead;
        self.asked.lock().expect("no panic").push(url);
        Box::pin(async move { answers })
    }
}

#[test]
fn a_removal_by_force_counts_on_nobody_who_does_not_answer() {
    let mut cluster = Cluster::strict(5);
    cluster.crash(4);
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    let view = cluster.view();
    let url = |node: u64| view.nodes[&NodeId(node)].url.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let reach = |dead: String| {
        let asked = Mutex::new(Vec::new());
        let dialer = Dialer { dead, asked };
        let reached = runtime.block_on(reach_all_but(&view, NodeId(5), Some(&dialer)));
        let mut asked = dialer.asked.into_inner().expect("no panic");
        asked.sort();
        (reached, asked)
    };
    // Neither the one that goes nor one that is known to be down is needed.
    let needed = vec![url(1), url(2), url(3)];
    assert_eq!(reach(url(5)), (Ok(()), needed.clone()));
    assert_eq!(reach(url(4)), (Ok(()), needed.clone()));
    // One has died, and the voters have not noticed yet.
    let node = NodeId(3);
    assert_eq!(
        reach(url(3)),
        (Err(AdminError::NotReached { node }), needed)
    );
    // Without a way to ask nobody is taken for alive.
    let blind = runtime.block_on(reach_all_but(&view, NodeId(5), None));
    assert!(matches!(blind, Err(AdminError::NotReached { .. })));
}

#[test]
fn a_node_with_a_full_disk_gets_no_seats_until_it_has_room() {
    let mut cluster = Cluster::strict(5);
    let is_full = |cluster: &Cluster, node| cluster.view().nodes[&NodeId(node)].full;
    let node = cluster.sequencer("orders").expect("an epoch");
    // It cannot tell anybody at first.
    for other in cluster.nodes().filter(|other| *other != node) {
        cluster.cut(node, other);
    }
    cluster.members[node as usize - 1].disk.set_full(true);
    cluster.pass(2_000);
    assert!(!is_full(&cluster, node));
    for other in cluster.nodes().filter(|other| *other != node) {
        cluster.heal(node, other);
    }
    for _ in 0..20 {
        cluster.pass(1_000);
    }
    assert!(is_full(&cluster, node));
    // It keeps the seats of epochs that nobody writes to. The others go to
    // nodes that have room, with the first publish that it cannot store.
    assert!(cluster.view().nodes[&NodeId(node)].up);
    for name in one_queue_per_shard() {
        let mut tries = 0..100;
        while cluster.publish(1 + node % 5, &name, None).is_err() {
            cluster.pass(100);
            assert!(tries.next().is_some(), "{name} takes nothing");
        }
    }
    assert_eq!(cluster.seats(node), 0);
    // Whatever ends the epochs now, none begins there.
    let next = cluster.sequencer("orders").expect("an epoch");
    cluster.leave(next, &mut BTreeMap::new());
    cluster.pass(5_000);
    assert_eq!(cluster.seats(node), 0);
    cluster.start(next);
    cluster.pass(5_000);

    cluster.members[node as usize - 1].disk.set_full(false);
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    assert!(!is_full(&cluster, node));
}

#[test]
fn a_shard_leaves_a_full_disk_only_for_one_with_room() {
    let mut cluster = Cluster::strict(4);
    let told = |cluster: &Cluster, full| {
        let view = cluster.view();
        view.nodes.values().filter(|node| node.full == full).count()
    };
    assert_eq!(cluster.publish(1, "orders", None), Ok((1, 1, false)));
    let node = cluster.sequencer("orders").expect("an epoch");
    let through = 1 + node % 4;
    for member in &cluster.members {
        member.disk.set_full(true);
    }
    cluster.pass(1_000);
    assert_eq!(told(&cluster, true), 4);
    // There is nowhere to go. The publisher is told why, and the epoch stays.
    let taken = cluster.publish(through, "orders", None);
    assert_eq!(taken, Err(PublishError::CapacityExhausted));
    cluster.pass(1_000);
    assert_eq!(cluster.current("orders"), Some(1));
    for member in &cluster.members {
        member.disk.set_full(false);
    }
    cluster.pass(1_000);
    assert_eq!(told(&cluster, false), 4);
    assert_eq!(cluster.publish(through, "orders", None), Ok((1, 2, false)));
    // Now it alone is full. Nothing of the publish is stored anywhere, so
    // the publisher may send it again without a doubt.
    cluster.members[node as usize - 1].disk.set_full(true);
    cluster.pass(1_000);
    let taken = cluster.publish(through, "orders", None);
    assert_eq!(taken, Err(PublishError::ShardUnavailable));
    cluster.pass(1_000);
    assert_ne!(cluster.sequencer("orders"), Some(node));
    assert_eq!(cluster.publish(node, "orders", None), Ok((2, 1, false)));
}

#[test]
fn a_shard_stays_where_it_is_if_all_disks_but_that_of_its_sequencer_are_full() {
    let mut cluster = Cluster::strict(4);
    assert_eq!(cluster.publish(1, "orders", None), Ok((1, 1, false)));
    let node = cluster.sequencer("orders").expect("an epoch");
    let set_full = |cluster: &Cluster, full| {
        for other in cluster.nodes().filter(|other| *other != node) {
            cluster.members[other as usize - 1].disk.set_full(full);
        }
    };
    set_full(&cluster, true);
    for _ in 0..3 {
        cluster.pass(1_000);
        let taken = cluster.publish(node, "orders", None);
        assert_eq!(taken, Err(PublishError::CapacityExhausted));
    }
    assert_eq!(cluster.current("orders"), Some(1));
    set_full(&cluster, false);
    cluster.pass(1_000);
    assert_eq!(cluster.publish(node, "orders", None), Ok((1, 2, false)));
}

#[test]
fn a_record_that_is_on_its_way_when_a_disk_fills_up_waits_for_room() {
    let mut cluster = Cluster::strict(4);
    let has_seat = |cluster: &Cluster, name: &str, node| {
        let view = cluster.view();
        let epoch = view.shard(shard_of(&queue(name), SHARDS));
        let epoch = epoch.and_then(|shard| shard.current()).expect("an epoch");
        epoch.replica(NodeId(node)).is_some()
    };
    let mut names = one_queue_per_shard().into_iter();
    let name = names.find(|name| has_seat(&cluster, name, 4));
    let name = name.expect("node 4 has a seat");
    let sequencer = cluster.sequencer(&name).expect("an epoch");
    assert_eq!(cluster.publish(1, &name, None), Ok((1, 1, false)));
    let mut others = cluster.nodes().filter(|node| *node != sequencer).rev();
    let member = others.find(|node| has_seat(&cluster, &name, *node));
    let member = member.expect("three members");
    let mut others = cluster.nodes();
    let other = others.find(|node| !has_seat(&cluster, &name, *node));
    let other = other.expect("a fourth node");

    // The fourth node has no room, so there is nowhere to go. The member gets
    // the record only once its own disk is full.
    let set_full = |cluster: &Cluster, node: u64, full| {
        cluster.members[node as usize - 1].disk.set_full(full);
    };
    set_full(&cluster, other, true);
    cluster.cut(sequencer, member);
    let token = cluster.submit(sequencer, &name, None);
    set_full(&cluster, member, true);
    cluster.pass(1_000);
    for node in [other, member] {
        assert!(cluster.view().nodes[&NodeId(node)].full);
    }
    cluster.heal(sequencer, member);
    for _ in 0..10 {
        cluster.pass(1_000);
        assert_eq!(cluster.acked(sequencer, token), None);
        let taken = cluster.publish(sequencer, &name, None);
        assert_eq!(taken, Err(PublishError::CapacityExhausted));
    }
    assert_eq!(cluster.current(&name), Some(1));

    // The store may see that there is room only after it refused once more.
    set_full(&cluster, member, false);
    cluster.pass(1_000);
    cluster.pass(1_000);
    assert_eq!(cluster.acked(sequencer, token), Some(Ok((1, 2, false))));
    assert_eq!(cluster.publish(1, &name, None), Ok((1, 3, false)));
}

#[test]
fn nodes_stay_ready_when_the_time_for_a_proof_of_contact_gets_shorter() {
    // The last proof is so old, and the next one far away. With the timeout
    // to come it holds for a while, or just not until the next one would be
    // due, or it has long been too old.
    for age in [1_000, 4_500, 40_000] {
        let mut cluster = Cluster::strict(3);
        cluster.configure(timers(60_000));
        for _ in 0..3 {
            cluster.pass(60_000);
        }
        cluster.pass(age);
        cluster.configure(timers(1_000));
        for step in 0..700 {
            for node in cluster.nodes() {
                let is_ready = cluster.core(node).is_ready();
                assert!(is_ready, "{age} ms: node {node}, step {step}");
            }
            cluster.pass(100);
        }
    }
}

#[test]
fn a_publish_that_another_node_has_waits_for_no_longer_than_the_timeout_in_force() {
    let mut cluster = Cluster::strict(3);
    cluster.configure(timers(60_000));
    let (sequencer, ingress, _) = others(&cluster, "orders");
    let first = cluster.publish(ingress, "orders", None);
    first.expect("acknowledged");
    // At a time of its own, at which nothing else is due.
    cluster.pass(7);
    let ends = MonoTime::from_millis(cluster.clock.0.0.get() + 5_000);
    let token = cluster.submit(ingress, "orders", None);
    let link = link_of(&cluster, ingress, sequencer, LinkClass::Data, true);
    for outbound in cluster.core(ingress).take_outbound() {
        let Outbound::To { message, .. } = &outbound else {
            continue;
        };
        // It leaves, and then nothing is heard of it.
        if matches!(message, PeerMessage::Forward(_)) {
            cluster.core(ingress).sent(&outbound, link);
        }
    }
    cluster.configure(timers(1_000));
    cluster.pass(4_999);
    assert_eq!(cluster.acked(ingress, token), None);
    assert_eq!(cluster.core(ingress).next_deadline(), Some(ends));
    cluster.pass(1);
    let unknown = Some(Err(PublishError::UnknownOutcome));
    assert_eq!(cluster.acked(ingress, token), unknown);
}

#[test]
fn a_dry_run_says_what_would_be_and_changes_nothing() {
    let mut cluster = Cluster::strict(3);
    let steps = |cluster: &Cluster| cluster.log.borrow().applied.len();
    let before = steps(&cluster);
    let drain = cluster.drain_of(2, false);
    let concerns = vec![Concern::TooFewStores { left: 2, need: 3 }];
    let unsafe_ = Ok(Err(Rejected::Unsafe { concerns }));
    assert_eq!(cluster.ask(3, drain.clone(), true), unsafe_);
    let forced = cluster.drain_of(2, true);
    let would = cluster.ask(3, forced.clone(), true);
    assert!(matches!(would, Ok(Ok(Applied::Drain { .. }))), "{would:?}");
    assert_eq!(cluster.view().nodes[&NodeId(2)].state, NodeState::Active);
    let drains = |cluster: &Cluster| {
        let log = cluster.log.borrow();
        let mut since = log.applied[before..].iter();
        since.any(|(command, _)| matches!(command, Command::Drain { .. }))
    };
    assert!(!drains(&cluster));
    // Only for the admin who would ask it for real.
    let other = ClientKey([8; 32]);
    cluster.core(3).rehearse(53, other, forced.clone());
    let answers = cluster.core(3).take_answers();
    let [(53, Answer::Outcome(Err(AdminError::NotAdmin)))] = &answers[..] else {
        panic!("{answers:?}");
    };
    // The real one does what was foretold, and the same question now finds
    // it done.
    assert_eq!(cluster.ask(3, drain, false), unsafe_);
    assert!(matches!(cluster.ask(3, forced.clone(), false), Ok(Ok(_))));
    assert!(drains(&cluster));
    assert_eq!(cluster.view().nodes[&NodeId(2)].state, NodeState::Draining);
    // Its shards wait: there is nowhere to go for them.
    assert!(!cluster.view().has_place());
    // A node that cannot prove its state fresh says nothing about it.
    cluster.cut(3, 1);
    cluster.cut(3, 2);
    cluster.core(3).rehearse(54, ADMIN, forced);
    for _ in 0..30 {
        cluster.pass(1_000);
    }
    let answers = cluster.core(3).take_answers();
    let [(54, Answer::Outcome(Err(AdminError::NotReady)))] = &answers[..] else {
        panic!("{answers:?}");
    };
}

#[test]
fn after_a_block_publishes_with_an_id_go_on_within_a_moment() {
    let mut cluster = Cluster::strict(4);
    let names = one_queue_per_shard();
    let node = cluster.sequencer("orders").expect("an epoch");
    let through = 1 + node % 4;
    let mut last: BTreeMap<&str, u64> = BTreeMap::new();
    let mut longest = 0;
    for round in 0..100 {
        if round == 20 {
            let block = cluster.block_of(node);
            assert!(matches!(cluster.ask(through, block, false), Ok(Ok(_))));
        }
        for name in &names {
            // The new sequencer has to know the IDs of the epoch before, and
            // takes none until that is recovered.
            let id = format!("{name}-{round}");
            if cluster.publish(through, name, Some(&id)).is_ok() {
                let now = cluster.clock.0.0.get();
                let before = last.insert(name, now).unwrap_or(now);
                longest = longest.max(now - before);
            }
        }
        cluster.pass(10);
    }
    assert_eq!(cluster.seats(node), 0);
    // A node that has yet to hear of the decision is asked again soon.
    assert!(longest <= 100, "{longest} ms");
}
