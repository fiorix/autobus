//! Who gets a shard while a cold start waits for more nodes.

use std::collections::BTreeMap;

use autobus_core::registry::SettingsChange;

use super::canonical::Random;
use super::cluster::cluster_of;
use super::leaving::go_on;
use super::moves::replicas;
use super::nodes::{roles, update, weight};
use super::*;
use crate::placement::Cause;

/// The node that sequences a shard, and those that store it.
type Seats = (u64, Vec<u64>);

const HOLDDOWN_MS: u64 = 30_000;
/// For how long a process that timed out on a shard counts as slow.
const COOLDOWN_MS: u64 = 30_000;

fn seats_of(epoch: &EpochView) -> Seats {
    let replicas = epoch.replicas.iter().map(|member| member.node.0);
    (epoch.sequencer.node.0, replicas.collect())
}

/// Where each shard is.
fn open(view: &RegistryView) -> Vec<Option<Seats>> {
    let shards = view.shards.iter();
    shards.map(|shard| shard.current().map(seats_of)).collect()
}

/// Where each shard is or was last.
fn last(rig: &Rig) -> Vec<Seats> {
    let view = rig.view();
    let last = view.shards.iter().map(|shard| shard.epochs.last());
    last.map(|epoch| seats_of(epoch.expect("it had one")))
        .collect()
}

/// Whether everybody in `seats` is one of `nodes`.
fn are_all_in(seats: &Seats, nodes: &[u64]) -> bool {
    let (sequencer, stores) = seats;
    stores
        .iter()
        .chain([sequencer])
        .all(|node| nodes.contains(node))
}

/// Those of `seats` that are open again with only `nodes` there.
fn back(seats: &[Seats], nodes: &[u64]) -> Vec<Option<Seats>> {
    let is_back = |seats: &&Seats| are_all_in(seats, nodes);
    let seats = seats.iter();
    seats
        .map(|seats| Some(seats).filter(is_back).cloned())
        .collect()
}

impl Rig {
    /// Stops every node. Their stores are full before that, so no shard goes to
    /// one that stops only later.
    fn stop_all(&mut self) {
        let view = self.view();
        let up = view.nodes.iter().filter(|(_, node)| node.up);
        let up: Vec<u64> = up.map(|(id, _)| id.0).collect();
        for node in &up {
            self.capacity(*node, true).expect("full");
        }
        for node in up {
            self.down(node).expect("down");
        }
        assert!(open(&self.view()).iter().all(Option::is_none));
    }

    fn waits(&self) -> bool {
        self.registry
            .state()
            .expect("a cluster")
            .placement_is_held()
    }
}

/// Node 4 is gone for good and nobody has told the cluster. All of the others
/// are needed then, so whichever of them restarts leaves no shard where it was.
#[test]
fn a_shard_does_not_wait_for_a_node_that_it_was_not_on() {
    let mut rig = Rig::new(3, 8, 4);
    rig.down(4).expect("down");
    let seats: Vec<_> = last(&rig).into_iter().map(Some).collect();
    assert_eq!(open(&rig.view()), seats);
    for node in [2, 1, 3] {
        rig.down(node).expect("down");
        rig.tick(5_000).expect("tick");
        assert!(open(&rig.view()).iter().all(Option::is_none));
        rig.boot(node);
        assert_eq!(open(&rig.view()), seats);
        assert!(!rig.waits(), "nobody is left who waits");
    }
}

/// The same with processes that talk to each other.
#[test]
fn a_restart_beside_a_dead_node_does_not_stop_all_writes_for_long() {
    let mut network = cluster_of(bootstrap(3, 4), 3, 1, 80);
    network.boot_all();
    go_on(&mut network, 5);
    let [first, second, fourth] = [1, 2, 4].map(NodeId);
    let is_everywhere = |view: &RegistryView| open(view).iter().all(Option::is_some);
    let is_nowhere = |view: &RegistryView| open(view).iter().all(Option::is_none);
    network.crash(fourth);
    go_on(&mut network, 10);
    let view = network.view(first);
    assert!(is_everywhere(&view) && !view.nodes[&fourth].up);

    network.crash(second);
    go_on(&mut network, 10);
    assert!(is_nowhere(&network.view(first)));
    network.restart(second).expect("opens");
    network.boot(second, 90);
    let view = network.view(second);
    assert!(is_everywhere(&view), "{:?}", open(&view));
}

/// Nodes 5 and 6 stay away. What had a seat there waits for them, and the first
/// nodes back do not take it.
#[test]
fn the_other_shards_are_placed_when_the_wait_is_over() {
    let mut rig = Rig::new(3, 64, 6);
    rig.stop_all();
    let seats = last(&rig);
    for node in 1..=4 {
        rig.boot(node);
    }
    let expected = back(&seats, &[1, 2, 3, 4]);
    assert!(expected.iter().any(Option::is_some) && expected.iter().any(Option::is_none));
    assert_eq!(open(&rig.view()), expected);

    // Nor does another one take what a node had that falls once more.
    rig.tick(10_000).expect("tick");
    rig.down(3).expect("down");
    let fewer = back(&seats, &[1, 2, 4]);
    assert!(fewer != expected && fewer.iter().any(Option::is_some));
    assert_eq!(open(&rig.view()), fewer);
    rig.boot(3);
    assert_eq!(open(&rig.view()), expected);

    // The wait goes on from the first boot, whatever was placed since.
    rig.tick(HOLDDOWN_MS - 10_001).expect("tick");
    assert!(rig.waits());
    assert_eq!(open(&rig.view()), expected);
    rig.tick(1).expect("tick");
    assert!(!rig.waits());
    let open = open(&rig.view());
    let same = |(open, was): (&Option<Seats>, &Option<Seats>)| was.is_none() || open == was;
    assert!(open.iter().all(Option::is_some));
    assert!(open.iter().zip(&expected).all(same));
}

/// A shard that is back could be moved. It would go to one of the few nodes that
/// are there, and there is time for it when the others are.
#[test]
fn nothing_moves_while_other_shards_wait() {
    let mut rig = Rig::new(3, 64, 6);
    rig.stop_all();
    for node in 1..=4 {
        rig.boot(node);
    }
    rig.finish_all();
    let before = open(&rig.view());
    assert!(!rig.held_by(1).is_empty());
    rig.drain(1, false).expect("drained");
    rig.tick(HOLDDOWN_MS - 1).expect("tick");
    assert_eq!(open(&rig.view()), before);
    for _ in 0..100 {
        rig.tick(1_000).expect("tick");
        rig.finish_all();
    }
    assert_eq!(rig.held_by(1), []);
}

/// The time of the wait passes while the stores that are there have no room for
/// what is left. Then nothing waits any more, and the next start does so anew.
#[test]
fn a_wait_that_ran_out_does_not_count_for_the_next_cold_start() {
    let mut rig = Rig::new(3, 64, 6);
    rig.stop_all();
    for node in 1..=4 {
        rig.boot(node);
    }
    for node in 1..=4 {
        rig.capacity(node, true).expect("full");
    }
    let some = open(&rig.view());
    rig.tick(HOLDDOWN_MS).expect("tick");
    assert_eq!(open(&rig.view()), some);
    assert!(some.iter().any(Option::is_some) && some.iter().any(Option::is_none));

    rig.stop_all();
    let seats = last(&rig);
    for node in 1..=3 {
        rig.boot(node);
    }
    assert!(rig.waits());
    assert_eq!(open(&rig.view()), back(&seats, &[1, 2, 3]));
}

/// Whoever may not be given a seat is not given one that it had either.
#[test]
fn a_node_that_may_have_no_seat_does_not_get_back_what_it_had() {
    type Change = fn(&mut Rig);
    let changes: [(&str, Change); 5] = [
        ("draining", |rig| _ = rig.drain(1, true).expect("drained")),
        ("blocked", |rig| _ = rig.block(1, true).expect("blocked")),
        ("full", |rig| _ = rig.capacity(1, true).expect("full")),
        ("without weight", |rig| {
            let command = update(1, rig.changed(1), weight(0), true);
            rig.run(command).expect("changed");
        }),
        ("no store", |rig| {
            let command = update(1, rig.changed(1), roles(Roles::SEQUENCER), true);
            rig.run(command).expect("changed");
        }),
    ];
    for (name, change) in changes {
        let mut rig = Rig::new(3, 64, 6);
        rig.hand_votes(&[2]);
        rig.stop_all();
        let seats = last(&rig);
        rig.boot(1);
        change(&mut rig);
        for node in 2..=4 {
            rig.boot(node);
        }
        assert!(rig.waits(), "{name}");
        let stores_none = |(_, stores): &Seats| !stores.contains(&1);
        let may = |seats: &Seats| match name {
            "no store" => stores_none(seats),
            _ => stores_none(seats) && seats.0 != 1,
        };
        let expected = back(&seats, &[1, 2, 3, 4]).into_iter();
        let expected: Vec<_> = expected.map(|seats| seats.filter(may)).collect();
        assert!(expected.iter().any(Option::is_some), "{name}");
        assert_eq!(open(&rig.view()), expected, "{name}");
    }
}

/// There is a seat more to give or one less, and the wait shows to whom.
#[test]
fn a_shard_waits_if_it_gets_another_number_of_copies() {
    for (before, now) in [(1, 1), (1, 3), (3, 1), (3, 3)] {
        let mut rig = Rig::new(before, 32, 4);
        rig.stop_all();
        let seats = last(&rig);
        rig.configure(replicas(now), true).expect("changed");
        for node in 1..=3 {
            rig.boot(node);
        }
        let expected = if now == before {
            back(&seats, &[1, 2, 3])
        } else {
            vec![None; seats.len()]
        };
        assert_eq!(open(&rig.view()), expected, "{before} and {now}");
        assert!(rig.waits());
    }
}

/// The first node back that sequences would get every shard of those that are
/// not.
#[test]
fn a_shard_waits_for_the_node_that_sequenced_it() {
    let mut first = bootstrap(1, 16);
    first.roles = Roles::STORAGE;
    let sequencer = TestNode {
        roles: Roles::SEQUENCER,
        ..plain_node()
    };
    let mut rig = Rig::cold(first, vec![sequencer.clone(), sequencer]);
    for node in 1..=3 {
        rig.boot(node);
    }
    rig.stop_all();
    let seats = last(&rig);
    rig.boot(1);
    rig.boot(2);
    let expected = back(&seats, &[1, 2]);
    assert!(expected.iter().any(Option::is_some) && expected.iter().any(Option::is_none));
    assert_eq!(open(&rig.view()), expected);
}

/// It keeps its seat only as long as nobody else is there, and who is there
/// shows at the end of the wait.
#[test]
fn a_shard_waits_if_one_of_its_nodes_was_too_slow_for_it() {
    let mut rig = Rig::new(3, 2, 4);
    let settings = SettingsChange {
        reseat_cooldown_ms: Some(10 * HOLDDOWN_MS),
        ..SettingsChange::default()
    };
    rig.configure(settings, true).expect("changed");
    rig.down(4).expect("down");
    let slow = rig.shard().current().expect("open").replicas[0].node.0;
    rig.reseat(&[slow], 0).expect("reseat");
    let seats = last(&rig);
    let node = (1..=3).find(|node| *node != slow).expect("another one");
    rig.down(node).expect("down");
    rig.boot(node);
    assert_eq!(open(&rig.view()), [None, Some(seats[1].clone())]);
    let mut other = rig.clone();
    rig.elapse(HOLDDOWN_MS);
    assert_eq!(open(&rig.view())[0], Some(seats[0].clone()), "nobody came");
    other.boot(4);
    let open = open(&other.view())[0].clone().expect("the wait is over");
    assert!(!open.1.contains(&slow) && open.1.contains(&4), "{open:?}");
}

/// Four nodes, of which the last one is gone for good, and nobody has told the
/// cluster. So every shard is on the other three.
fn beside_a_dead_node() -> Rig {
    let mut rig = Rig::new(3, 8, 4);
    rig.down(4).expect("down");
    rig.finish_all();
    rig
}

/// Has `node` stop while records still arrive. Its store takes none of them any
/// more, and the sequencer of the first shard notices that before the others
/// know why.
fn stop_under_load(rig: &mut Rig, node: u64) {
    rig.reseat(&[node], 0).expect("reseat");
    rig.down(node).expect("down");
    assert!(open(&rig.view()).iter().all(Option::is_none));
}

/// What timed out is gone, and says nothing of the process that is there now.
#[test]
fn a_shard_does_not_wait_because_of_a_process_that_is_gone() {
    let mut rig = beside_a_dead_node();
    // Each one follows before the time of the mark before it is over.
    for node in [1, 2, 3, 1] {
        stop_under_load(&mut rig, node);
        let seats: Vec<_> = last(&rig).into_iter().map(Some).collect();
        rig.tick(1_000).expect("tick");
        rig.boot(node);
        assert_eq!(open(&rig.view()), seats, "after a restart of {node}");
        assert!(!rig.waits());
        rig.elapse(COOLDOWN_MS / 2);
        rig.finish_all();
    }
}

/// The nodes that are there already do not get its seat, though a placement
/// from nothing would prefer them to one that was too slow.
#[test]
fn a_shard_goes_back_to_a_node_that_was_too_slow_before_its_start() {
    let mut rig = Rig::new(3, 64, 6);
    let stores = last(&rig)[0].1.clone();
    let others: Vec<u64> = (1..=6).filter(|node| !stores.contains(node)).collect();
    for node in &others {
        rig.down(*node).expect("down");
    }
    let slow = stores[0];
    rig.reseat(&[slow], 0).expect("reseat");
    rig.stop_all();
    let seats = last(&rig);
    for node in stores[1..].iter().chain(&others[1..]) {
        rig.boot(*node);
        assert_eq!(open(&rig.view())[0], None);
    }
    assert!(rig.waits(), "{} is not there", others[0]);
    rig.boot(slow);
    assert_eq!(open(&rig.view())[0], Some(seats[0].clone()));
}

/// The process that was too slow is still there, so its mark counts as ever,
/// also if it was started in the same wait.
#[test]
fn a_shard_waits_because_of_a_process_that_runs() {
    let mut rig = beside_a_dead_node();
    let seats: Vec<_> = last(&rig).into_iter().map(Some).collect();
    rig.down(1).expect("down");
    rig.boot(1);
    assert_eq!(open(&rig.view()), seats);
    rig.reseat(&[1], 0).expect("reseat");
    rig.down(2).expect("down");
    rig.boot(2);
    let mut expected = seats.clone();
    expected[0] = None;
    assert_eq!(open(&rig.view()), expected);
    assert!(rig.waits());
    // Once it is started again, there is nothing left to wait for.
    rig.down(1).expect("down");
    rig.boot(1);
    assert_eq!(open(&rig.view()), seats);
}

/// The processes that timed out on a shard, and when.
type Slow = Vec<(ShardId, Incarnation, u64)>;

/// Reseats `shard` because of one of its nodes, if it is open and has not been
/// reseated too often already.
fn reseat_one(rig: &mut Rig, random: &mut Random, shard: ShardId, slow: &mut Slow) {
    let view = rig.view();
    let Some(epoch) = view.shard(shard).and_then(ShardView::current) else {
        return;
    };
    let member = epoch.replicas[random.below(epoch.replicas.len() as u64) as usize];
    if rig.reseat_shard(shard, &[member.node.0], 0).is_ok() {
        slow.push((shard, member, view.time_ms));
    }
}

/// A cluster in which nodes come and go until none is left, and then come back
/// one after the other. Some of them fall again meanwhile, or time out.
fn one_cold_start(seed: u64) -> BTreeMap<&'static str, u32> {
    let mut random = Random::new(seed);
    let mut seen = BTreeMap::new();
    let nodes = 2 + random.below(5);
    let replication = if nodes < 3 {
        1
    } else {
        [1, 3, 3][random.below(3) as usize]
    };
    let some = |random: &mut Random| TestNode {
        roles: [Roles::ALL, Roles::ALL, Roles::ALL, Roles::STORAGE][random.below(4) as usize],
        weight: 1 + random.below(3) as u32,
        zone: [None, Some("a"), Some("b")][random.below(3) as usize].map(str::to_owned),
    };
    let others = (1..nodes).map(|_| some(&mut random)).collect();
    let mut rig = Rig::cold(bootstrap(replication, 12), others);
    for node in 1..=nodes {
        rig.boot(node);
    }
    let mut slow = Slow::new();
    for _ in 0..random.below(8) {
        let node = 1 + random.below(nodes);
        let shard = ShardId(random.below(12) as u32);
        let is_up = rig.view().nodes[&NodeId(node)].up;
        let is_open = open(&rig.view())[shard.0 as usize].is_some();
        match random.below(3) {
            0 if is_open => reseat_one(&mut rig, &mut random, shard, &mut slow),
            _ if is_up => _ = rig.down(node).expect("down"),
            _ => _ = rig.boot(node),
        }
        rig.tick(1 + random.below(5_000)).expect("tick");
    }
    match random.below(3) {
        // They stop one after the other, and the last ones have everything.
        0 => (1..=nodes).for_each(|node| {
            if rig.view().nodes[&NodeId(node)].up {
                rig.down(node).expect("down");
            }
        }),
        _ if open(&rig.view()).iter().any(Option::is_some) => rig.stop_all(),
        _ => return seen,
    }
    if rig
        .view()
        .shards
        .iter()
        .any(|shard| shard.epochs.is_empty())
    {
        return seen;
    }
    let had = last(&rig);
    let load = |seats: &mut dyn Iterator<Item = &Seats>| {
        let mut load = BTreeMap::<u64, (u32, u32)>::new();
        for (sequencer, stores) in seats {
            load.entry(*sequencer).or_default().0 += 1;
            for node in stores {
                load.entry(*node).or_default().1 += 1;
            }
        }
        load
    };
    let before = load(&mut had.iter());
    for _ in 0..40 {
        if random.below(3) == 0 {
            let shard = ShardId(random.below(12) as u32);
            reseat_one(&mut rig, &mut random, shard, &mut slow);
        }
        let node = 1 + random.below(nodes);
        let is_up = rig.view().nodes[&NodeId(node)].up;
        match is_up {
            true if random.below(4) == 0 => _ = rig.down(node).expect("down"),
            false => _ = rig.boot(node),
            true => {}
        }
        rig.tick(1 + random.below(2_000)).expect("tick");
        if !rig.waits() {
            *seen.entry("the wait is over").or_insert(0) += 1;
            break;
        }
        // Everybody else comes too, and then the usual rule goes for all.
        let mut all = rig.clone();
        for node in 1..=nodes {
            if !all.view().nodes[&NodeId(node)].up {
                all.boot(node);
            }
        }
        assert!(!all.waits());
        let state = all.registry.state().expect("a cluster");
        let view = rig.view();
        let open = open(&view);
        for (id, open) in (0..).map(ShardId).zip(&open) {
            let had = &had[id.0 as usize];
            let (sequencer, stores) = had;
            let mut seats = stores.iter().chain([sequencer]);
            let are_up = seats.all(|node| view.nodes[&NodeId(*node)].up);
            let runs = |process: &Incarnation| {
                let node = &view.nodes[&process.node];
                node.up && node.boot == Some(process.boot_slot)
            };
            let of_shard = slow.iter().filter(|(shard, _, _)| *shard == id);
            let lately = of_shard.filter(|(_, _, at)| view.time_ms - at < COOLDOWN_MS);
            let lately: Vec<_> = lately.map(|(_, process, _)| process).collect();
            let is_slow = lately.iter().any(|process| runs(process));
            assert_eq!(open.is_some(), are_up && !is_slow, "{id}: {lately:?}");
            let was_slow = lately
                .iter()
                .any(|process| stores.contains(&process.node.0));
            *seen
                .entry(match open {
                    Some(open) => {
                        assert_eq!(open, had, "{id} is elsewhere");
                        let later = state
                            .seats(id, Cause::Handoff, None)
                            .expect("all are there");
                        let later = (
                            later.sequencer.0,
                            later.replicas.iter().map(|n| n.0).collect(),
                        );
                        assert_eq!(*open, later, "{id} would go elsewhere after the wait");
                        if was_slow { "back anew" } else { "back" }
                    }
                    None if are_up => "waits for a slow one",
                    None => "waits",
                })
                .or_insert(0) += 1;
        }
        for (node, (sequences, stores)) in load(&mut open.iter().flatten()) {
            let before = before[&node];
            assert!(
                sequences <= before.0 && stores <= before.1,
                "{node} has more"
            );
        }
    }
    seen
}

/// The wait keeps the first nodes back from taking everything. What does not
/// wait puts nothing on a node that it did not have, and is nowhere else than it
/// would be after the wait.
#[test]
fn what_does_not_wait_is_where_it_would_be_after_the_wait() {
    let all = [
        "back",
        "back anew",
        "waits",
        "waits for a slow one",
        "the wait is over",
    ];
    super::crowd::stores::each_seed(100, &all, one_cold_start);
}
