//! Several voters that agree on one log.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use autobus_core::peer::{LinkClass, MAX_CONSENSUS_FRAME, Origin, PeerId};
use autobus_core::registry::{HaltReason, RegistryClient, RegistryEvent, RequestId, SubmitError};
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;

use super::cluster::{Cluster, LONG, cluster};
use super::durable::create;
use super::*;
use crate::consensus::max_payload;
use crate::engine::{Engine, Request, Seat};
use crate::testing::Random;
use crate::testing::disk::{Memory, aftermaths};
use crate::testing::network::Group;
use crate::{Outbox, Weather};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
fn three(seed: u64) -> Cluster {
    cluster(3, 0, 4, seed)
}

#[test]
fn three_voters_apply_the_same_commands() {
    let mut network = three(1);
    network.boot_all();
    let placed = network.view(NODES[0]);
    assert!(placed.shards.iter().all(|shard| !shard.epochs.is_empty()));

    // Each of them proposes from the same base. The log decides whose tick
    // counts, and everyone learns the same.
    let requests = NODES.map(|node| {
        let command = network.tick(node);
        network.send(node, command)
    });
    let mut outcomes = Vec::new();
    for (node, request) in NODES.into_iter().zip(requests) {
        match network.answer(node, request) {
            Some(RegistryEvent::Completed { outcomes: o, .. }) => outcomes.extend(o),
            other => panic!("{node}: {other:?}"),
        }
    }
    let accepted = outcomes.iter().filter(|outcome| outcome.is_ok());
    assert_eq!(accepted.count(), 1, "{outcomes:?}");
    network.level();
    assert_eq!(network.view(NODES[2]).time_ms, 10);
}

#[test]
fn a_minority_cannot_decide_and_is_told_nothing_false() {
    let mut network = three(2);
    network.boot_all();
    let [alone, others @ ..] = NODES;
    for other in others {
        network.cut(alone, other);
        network.cut(other, alone);
    }
    let command = network.tick(alone);
    let submitted = network.send(alone, command);
    let (asked, patience) = (network.now(), Duration::from_secs(5));
    let barrier = network
        .registry(alone)
        .expect("running")
        .read_barrier(asked);
    for request in [submitted, barrier] {
        let answer = network.answer(alone, request);
        assert!(
            matches!(answer, Some(RegistryEvent::Unknown { .. })),
            "{answer:?}"
        );
        assert_eq!(network.now(), asked + patience);
    }

    // The majority goes on.
    let command = network.tick(others[0]);
    assert!(network.submit(others[0], command).is_ok());
    assert_eq!(network.view(alone).time_ms, 0);

    // What was submitted meanwhile is decided all the same, behind the
    // others, and nobody is told a second time.
    let before = network.state(others[0]).applied();
    network.heal();
    network.pass(LONG);
    network.level();
    assert!(network.state(alone).applied() > before);
    assert_eq!(network.view(alone).time_ms, 10);
    let answers = network.events(alone).into_iter().filter(|event| {
        matches!(
            event,
            RegistryEvent::Completed { .. } | RegistryEvent::Barrier { .. }
        )
    });
    assert_eq!(answers.count(), 0);
}

#[test]
fn a_node_that_starts_again_applies_all_it_applied_before() {
    let mut network = three(3);
    for (node, nonce) in NODES.into_iter().zip(1..) {
        network.boot(node, nonce);
    }
    let first = network.view(NODES[1]).nodes[&NODES[1]].boot;
    let command = network.tick(NODES[1]);
    network.submit(NODES[1], command).expect("applies");
    let applied = network.state(NODES[1]).applied();

    network.crash(NODES[1]);
    let command = network.tick(NODES[0]);
    network.submit(NODES[0], command).expect("two are enough");
    network.restart(NODES[1]).expect("opens");
    // It may have lost the last slots and must not boot before it has them.
    let second = network.boot(NODES[1], 9);
    assert!(Some(second.boot_slot) > first && Some(second.boot_slot) > applied);
    network.level();
}

#[test]
fn all_of_them_can_start_again_together() {
    let mut network = three(4);
    network.boot_all();
    let command = network.tick(NODES[0]);
    network.submit(NODES[0], command).expect("applies");
    for node in NODES {
        network.crash(node);
    }
    network.restart(NODES[2]).expect("opens");
    let now = network.now();
    let alone = network.registry(NODES[2]).expect("running");
    let barrier = alone.read_barrier(now);
    let answer = network.answer(NODES[2], barrier);
    assert!(
        matches!(answer, Some(RegistryEvent::Unknown { .. })),
        "one voter proves nothing: {answer:?}"
    );
    network.restart(NODES[0]).expect("opens");
    network.restart(NODES[1]).expect("opens");
    for (node, nonce) in NODES.into_iter().zip(11..) {
        network.boot(node, nonce);
    }
    network.level();
    assert_eq!(network.view(NODES[2]).time_ms, 10);
}

/// Keeps what is sent, and to whom.
#[derive(Clone, Default)]
pub(super) struct Sent(Arc<Mutex<Vec<(NodeId, RegistryMessage)>>>);

impl Sent {
    /// What was sent to `node`. Everything else is forgotten.
    pub fn take(&self, node: NodeId) -> Vec<RegistryMessage> {
        let sent = std::mem::take(&mut *self.0.lock().expect("sent"));
        let sent = sent.into_iter().filter(|(to, _)| *to == node);
        sent.map(|(_, message)| message).collect()
    }
}

impl Outbox for Sent {
    fn send(&self, to: NodeId, _: LinkClass, message: RegistryMessage) -> bool {
        self.0.lock().expect("sent").push((to, message));
        true
    }

    fn reply(&self, origin: Origin, message: RegistryMessage) -> bool {
        self.send(origin.peer.node, origin.class, message)
    }
}

/// Three voters that nothing connects.
fn three_engines(sent: &Sent) -> [(Memory, Engine<Memory>); 3] {
    engines(sent, vec![plain_node(), plain_node()], Vec::new())
}

/// Three nodes that nothing connects.
pub(super) fn engines(
    sent: &Sent,
    voters: Vec<TestNode>,
    others: Vec<TestNode>,
) -> [(Memory, Engine<Memory>); 3] {
    let (group, _) = Group::found(bootstrap(3, 1), voters, others).expect("valid");
    [1, 2, 3].map(|replica: u8| {
        let seat = Seat {
            genesis: group.genesis.clone(),
            replica: ReplicaId(u32::from(replica)),
            seed: [replica; 32],
            outbox: Box::new(sent.clone()),
        };
        let disk = Memory::default();
        let engine = group.join(disk.clone(), seat).expect("joined");
        (disk, engine)
    })
}

fn link_from(node: NodeId) -> Origin {
    Origin {
        peer: PeerId { node, boot: None },
        class: LinkClass::Control,
        dialed: false,
        link: 1,
    }
}

/// A proposal of exactly `size` bytes, which apply refuses.
fn proposal_of(size: usize, seq: u64) -> Proposal {
    let proposal = |filler: usize| Proposal {
        version: 1,
        id: ProposalId { seq, ..ID },
        from: None,
        commands: vec![Command::Boot {
            generation: GENERATION,
            node: NodeId(1),
            expected_prev: Some(Slot(u64::MAX)),
            nonce: [0; 16],
            binary_version: "x".repeat(filler),
            max_cluster_version: 1,
        }],
    };
    let around = proposal(0).to_bytes().len();
    let proposal = proposal(size - around);
    assert_eq!(proposal.to_bytes().len(), size);
    proposal
}

#[test]
fn the_largest_proposal_fits_and_one_byte_more_does_not() {
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    assert_eq!(genesis.max_message_bytes as usize, MAX_CONSENSUS_FRAME);
    assert_eq!(genesis.max_entry_bytes, 523_261);
    let largest = max_payload(&genesis) as usize;
    assert_eq!(largest, 523_232);

    let mut engine = create(&Memory::default(), bootstrap(1, 1)).expect("created");
    let mut events = Vec::new();
    for (seq, size) in [(1, largest), (2, largest + 1)] {
        let proposal = proposal_of(size, seq);
        let request = Request::Submit {
            id: RequestId(seq),
            proposal: proposal.id,
            payload: proposal.to_bytes().into(),
            boots: false,
        };
        engine.request(MonoTime::ZERO, request, &mut events);
    }
    engine.run(MonoTime::ZERO, &mut events).expect("goes on");
    let refused = SubmitError::TooLarge { limit: 523_232 };
    assert!(events.iter().any(|event| matches!(
        event,
        RegistryEvent::Completed {
            request: RequestId(1),
            ..
        }
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        RegistryEvent::Refused { request: RequestId(2), reason } if *reason == refused
    )));

    // The network fails on any message that does not fit its link, so every
    // node sends as much as it can, with one of them behind for a while.
    let mut network = three(6);
    network.set_weather(Weather {
        delay: (Duration::ZERO, Duration::from_millis(30)),
        lost: 10,
        repeated: 10,
    });
    let filler = largest - proposal_of(200, 0).to_bytes().len() - 100;
    for round in 0..8 {
        match round {
            2 => NODES.map(|node| network.cut(node, NODES[2])),
            6 => {
                network.heal();
                [(); 3]
            }
            _ => [(); 3],
        };
        for node in NODES {
            for size in [filler, 30_000, 30_000, 30_000] {
                let boot = proposal_of(size, 0).commands;
                network.registry(node).expect("running").submit(boot);
            }
        }
        network.pass(Duration::from_millis(20));
    }
    network.pass(LONG);
    network.level();
    let decided = NODES.map(|node| {
        let events = network.events(node).into_iter();
        events
            .filter(|event| matches!(event, RegistryEvent::Completed { .. }))
            .count()
    });
    assert_eq!(decided, [32; 3]);
}

#[test]
fn a_frame_counts_only_from_the_node_that_its_link_proves() {
    let sent = Sent::default();
    let [mut answering, mut asking, _] = three_engines(&sent).map(|(_, engine)| engine);
    let mut events = Vec::new();
    let request = Request::Barrier {
        id: RequestId(1),
        started: MonoTime::ZERO,
    };
    asking.request(MonoTime::ZERO, request, &mut events);
    asking.run(MonoTime::ZERO, &mut events).expect("goes on");
    let question = sent.take(NODES[0]).pop().expect("the leader is asked");

    for (node, answers) in [(NodeId(3), false), (NodeId(9), false), (NodeId(2), true)] {
        answering.deliver(MonoTime::ZERO, link_from(node), question.clone());
        answering.run(MonoTime::ZERO, &mut events).expect("goes on");
        let answered = !sent.take(NODES[1]).is_empty();
        assert_eq!(answered, answers, "from {node}");
    }
}

#[test]
fn a_promise_is_kept_on_disk_before_it_leaves() {
    let sent = Sent::default();
    let [mut leader, mut follower, _] = three_engines(&sent).map(|(_, engine)| engine);
    let mut events = Vec::new();
    let proposal = proposal_of(200, 1);
    let request = Request::Submit {
        id: RequestId(1),
        proposal: proposal.id,
        payload: proposal.to_bytes().into(),
        boots: false,
    };
    leader.request(MonoTime::ZERO, request, &mut events);
    leader.run(MonoTime::ZERO, &mut events).expect("goes on");
    let asked = sent.take(NODES[1]);
    assert!(!asked.is_empty(), "the follower has to accept it");

    // Another follower, whose disk takes nothing, must not answer.
    let [_, (disk, mut failing), _] = three_engines(&sent);
    sent.take(NODES[0]);
    disk.fail_next();
    for question in asked {
        failing.deliver(MonoTime::ZERO, link_from(NODES[0]), question.clone());
        follower.deliver(MonoTime::ZERO, link_from(NODES[0]), question);
    }
    assert_eq!(
        failing.run(MonoTime::ZERO, &mut events),
        Err(HaltReason::Storage)
    );
    assert_eq!(sent.take(NODES[0]), [], "promised and not kept");
    follower.run(MonoTime::ZERO, &mut events).expect("goes on");
    assert_ne!(sent.take(NODES[0]), []);
}

/// Six ticks from alternating nodes. Returns the slots that were reported
/// as decided, and stops early if `watched` halts.
fn six_ticks(network: &mut Cluster, watched: NodeId) -> Vec<Slot> {
    let mut decided = Vec::new();
    for round in 0..6 {
        let node = NODES[round % 3];
        if !network.is_up(node) {
            continue;
        }
        let command = network.tick(node);
        let request = network.send(node, command);
        network.wait(LONG, |network| {
            let events = network.events(node);
            let slot = events.iter().find_map(|event| match event {
                RegistryEvent::Completed {
                    request: id, slot, ..
                } if *id == request => Some(*slot),
                _ => None,
            });
            decided.extend(slot);
            slot.is_some() || !network.is_up(node)
        });
        if !network.is_up(watched) {
            break;
        }
    }
    decided
}

/// Fails one disk operation of `node` while the cluster works, and checks
/// every way in which that node can come back. Returns whether anything
/// failed.
fn fail_operation(node: NodeId, operation: usize) -> bool {
    let run = || {
        let mut network = three(5);
        network.compact_after(3, 2);
        network.boot_all();
        {
            let disk = network.disk(node);
            let mut disk = disk.disk();
            disk.fail_at = Some(disk.operations + operation);
        }
        let decided = six_ticks(&mut network, node);
        (network, decided)
    };
    let (network, decided) = run();
    if network.is_up(node) {
        return false;
    }
    let left = aftermaths(&network.disk(node).disk());
    for (what, disk) in left {
        // The same calls lead to the same run.
        let (mut network, again) = run();
        assert_eq!(again, decided);
        let context = format!("{node}, operation {operation}, {what}");
        network.crash(node);
        network.set_disk(node, disk);
        let restarted = network.restart(node);
        restarted.unwrap_or_else(|error| panic!("{context}: {error}"));
        network.boot(node, 77);
        // Its majority counts from here on, so nothing it promised before
        // may be gone: one of the others goes away for good.
        let gone = if node == NODES[0] { NODES[1] } else { NODES[0] };
        network.crash(gone);
        let command = network.tick(node);
        let outcome = network.submit(node, command);
        outcome.unwrap_or_else(|error| panic!("{context}: {error:?}"));
        network.level();
        let applied = network.state(node).applied();
        assert!(applied > decided.last().copied(), "{context}");
    }
    true
}

#[test]
fn a_voter_comes_back_from_any_failed_operation() {
    // The first leads and the second follows.
    for node in [NODES[0], NODES[1]] {
        let next = AtomicUsize::new(0);
        let failed: usize = std::thread::scope(|scope| {
            let work = || {
                let operations = std::iter::repeat_with(|| next.fetch_add(1, Ordering::Relaxed));
                operations
                    .take_while(|operation| fail_operation(node, *operation))
                    .count()
            };
            let workers: Vec<_> = (0..6).map(|_| scope.spawn(work)).collect();
            let joined = workers.into_iter().map(|worker| worker.join());
            joined.map(|failed| failed.expect("no worker failed")).sum()
        });
        // Six slots of at least one write each, and a replaced log.
        assert!(failed > 6 * 4 + 12, "{node}: {failed} operations");
    }
}

/// What every node must agree on, collected over a whole run.
#[derive(Default)]
struct History {
    /// The state after each slot, as whoever applied it first showed it.
    states: BTreeMap<Slot, String>,
    /// Registry time after each tick.
    times: BTreeMap<u64, u64>,
    /// The last slot somebody was told about.
    acknowledged: Option<Slot>,
    /// What was submitted and not answered. A crash takes a node's away.
    open: BTreeMap<(NodeId, RequestId), Command>,
    /// How long each tick was that somebody was told about, and whether it
    /// was accepted. No two of them are as long.
    ticks: BTreeMap<u64, bool>,
    /// How often a snapshot took the place of the log.
    installed: usize,
    unknown: usize,
}

impl History {
    fn read(&mut self, network: &mut Cluster, seed: u64) {
        for node in network.nodes().collect::<Vec<_>>() {
            for event in network.events(node) {
                self.take(node, event, seed);
            }
        }
    }

    fn take(&mut self, node: NodeId, event: RegistryEvent, seed: u64) {
        match event {
            RegistryEvent::Applied { view, changed } => {
                let slot = view.applied;
                let state = format!("{view:?}");
                let first = self.states.entry(slot).or_insert_with(|| state.clone());
                assert_eq!(*first, state, "seed {seed}: {node} at {slot}");
                self.times.insert(view.tick_seq, view.time_ms);
                self.installed += usize::from(changed.all);
            }
            RegistryEvent::Completed {
                slot,
                request,
                outcomes,
            } => {
                self.acknowledged = self.acknowledged.max(Some(slot));
                let command = self.open.remove(&(node, request)).expect("asked for");
                match (command, &outcomes[0]) {
                    (Command::Tick { delta_ms, .. }, outcome) => {
                        self.ticks.insert(delta_ms, outcome.is_ok());
                    }
                    // A copy that was decided later returns the first slot.
                    (Command::Boot { .. }, Ok(Applied::Boot { incarnation })) => {
                        assert_eq!(incarnation.boot_slot, slot, "seed {seed}: {node}");
                    }
                    _ => {}
                }
            }
            RegistryEvent::Barrier { slot, .. } => {
                self.acknowledged = self.acknowledged.max(Some(slot));
            }
            RegistryEvent::Unknown { request } => {
                self.open.remove(&(node, request));
                self.unknown += 1;
            }
            RegistryEvent::Halted(reason) => panic!("seed {seed}: {node}: {reason:?}"),
            _ => {}
        }
    }

    /// A tick that moved the time was accepted, whatever its later copies
    /// did, and no other tick was.
    fn check_ticks(&self, seed: u64) {
        let mut before = 0;
        let mut accepted = BTreeSet::new();
        for (index, time) in self.times.values().enumerate() {
            assert!(index == 0 || *time > before, "seed {seed}");
            accepted.insert(time - before);
            before = *time;
        }
        for (delta, told) in &self.ticks {
            let happened = accepted.contains(delta);
            assert_eq!(*told, happened, "seed {seed}: the tick of {delta} ms");
        }
    }
}

/// What a storm did, over all seeds.
#[derive(Default)]
struct Damage {
    crashes: AtomicUsize,
    installed: AtomicUsize,
    unknown: AtomicUsize,
    slots: AtomicU64,
}

/// Lets a cluster work under bad weather, with cuts and power failures, and
/// has everyone agree in the end.
fn storm(seed: u64, others: usize, snapshots: (u64, u64), damage: &Damage) {
    let mut random = Random(seed);
    let mut network = cluster(3, others, 4, seed);
    network.compact_after(snapshots.0, snapshots.1);
    let nodes = network.nodes().collect::<Vec<_>>();
    let mut history = History::default();
    let mut nonce = 0_u64;
    for _ in 0..200 {
        let node = nodes[random.below(nodes.len() as u64) as usize];
        match random.below(12) {
            0 if network.is_up(node) => {
                damage.crashes.fetch_add(1, Ordering::Relaxed);
                network.crash(node);
                history.open.retain(|(of, _), _| *of != node);
            }
            1 => network.cut(node, nodes[random.below(nodes.len() as u64) as usize]),
            2 => network.heal(),
            3 => network.set_weather(Weather {
                delay: (Duration::ZERO, Duration::from_millis(random.below(80))),
                lost: random.below(30) as u32,
                repeated: random.below(30) as u32,
            }),
            _ if !network.is_up(node) => {
                let restarted = network.restart(node);
                restarted.unwrap_or_else(|error| panic!("seed {seed}: {node}: {error}"));
            }
            4 | 5 => {
                let now = network.now();
                network.registry(node).expect("running").read_barrier(now);
            }
            _ => {
                nonce += 1;
                let command = if network.boot_of(node).is_none() {
                    network.boot_command(node, nonce)
                } else {
                    let base_seq = network.view(node).tick_seq;
                    Command::Tick {
                        base_seq,
                        delta_ms: nonce,
                    }
                };
                let request = network.send(node, command.clone());
                history.open.insert((node, request), command);
            }
        }
        let pause = Duration::from_micros(random.below(60_000));
        network.pass(pause);
        history.read(&mut network, seed);
    }

    network.heal();
    network.set_weather(Weather::default());
    for node in nodes.iter().copied() {
        if !network.is_up(node) {
            let restarted = network.restart(node);
            restarted.unwrap_or_else(|error| panic!("seed {seed}: {node}: {error}"));
        }
    }
    // A boot asked for in the storm may still be on its way.
    network.pass(LONG);
    history.read(&mut network, seed);
    // Without anything new to decide nobody hears of a last slot that was
    // lost on the way, unless it asks.
    for node in nodes.iter().copied() {
        network.catch_up(node);
    }
    network.level();
    history.read(&mut network, seed);
    history.check_ticks(seed);
    let applied = network.state(nodes[0]).applied();
    assert!(applied >= history.acknowledged, "seed {seed}");
    for (node, nonce) in nodes.into_iter().zip(1_000..) {
        network.crash(node);
        network.restart(node).expect("opens");
        network.catch_up(node);
        // If a snapshot hides what became of it, the same boot again returns
        // what the first one did.
        let boot = network.boot_command(node, nonce);
        let outcome = (0..3).find_map(|_| {
            let request = network.send(node, boot.clone());
            match network.answer(node, request) {
                Some(RegistryEvent::Completed { outcomes, .. }) => Some(outcomes),
                Some(RegistryEvent::Unknown { .. }) => None,
                other => panic!("seed {seed}: {node}: {other:?}"),
            }
        });
        assert!(
            matches!(outcome.as_deref(), Some([Ok(Applied::Boot { .. })])),
            "seed {seed}: {node}: {outcome:?}"
        );
    }
    network.level();
    damage
        .installed
        .fetch_add(history.installed, Ordering::Relaxed);
    damage.unknown.fetch_add(history.unknown, Ordering::Relaxed);
    let slots = applied.map_or(0, |slot| slot.0);
    damage.slots.fetch_add(slots, Ordering::Relaxed);
}

fn storms(seeds: std::ops::Range<u64>, others: usize, snapshots: (u64, u64)) -> Damage {
    let next = AtomicU64::new(seeds.start);
    let damage = Damage::default();
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        break;
                    }
                    storm(seed, others, snapshots, &damage);
                }
            });
        }
    });
    damage
}

/// Checks that the storms left something to agree on.
fn assert_rough(damage: &Damage, seeds: u64, installs: bool) {
    let of = |count: &AtomicUsize| count.load(Ordering::Relaxed);
    let (crashes, installed, unknown) = (
        of(&damage.crashes),
        of(&damage.installed),
        of(&damage.unknown),
    );
    let slots = damage.slots.load(Ordering::Relaxed);
    let told =
        format!("{crashes} crashes, {installed} installed, {unknown} unknown, {slots} slots");
    assert!(crashes as u64 > 5 * seeds && slots > 40 * seeds, "{told}");
    assert!(unknown > 0 && (installed > 0) == installs, "{told}");
}

#[test]
fn nothing_that_was_decided_is_lost_or_changed_in_a_storm() {
    assert_rough(&storms(0..40, 0, (30, 25)), 40, false);
}

#[test]
fn nor_with_nodes_that_do_not_vote_and_snapshots_on_the_way() {
    assert_rough(&storms(100..140, 2, (5, 0)), 40, true);
}
