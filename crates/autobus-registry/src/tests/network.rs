//! Several voters that agree on one log.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use autobus_core::peer::{LinkClass, MAX_CONSENSUS_FRAME, Origin, PeerId};
use autobus_core::registry::{HaltReason, RegistryClient, RegistryEvent, RequestId, SubmitError};
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;

use super::durable::create;
use super::*;
use crate::consensus::max_payload;
use crate::engine::{Engine, Request, Seat};
use crate::testing::Random;
use crate::testing::disk::{Memory, aftermaths};
use crate::testing::network::Group;
use crate::{Network, Outbox, Weather};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
/// More than any request here needs when a majority is there.
const LONG: Duration = Duration::from_secs(20);

fn three(seed: u64) -> Network {
    Network::new(bootstrap(3, 4), vec![plain_node(), plain_node()], seed).expect("valid")
}

fn view(network: &mut Network, node: NodeId) -> Arc<RegistryView> {
    network.registry(node).expect("running").view()
}

/// The answer to `request`, once it is there.
fn answer(network: &mut Network, node: NodeId, request: RequestId) -> Option<RegistryEvent> {
    let mut answer = None;
    network.run_until(LONG, |network| {
        while let Some(event) = network.registry(node).and_then(|r| r.poll()) {
            match &event {
                RegistryEvent::Completed { request: id, .. }
                | RegistryEvent::Barrier { request: id, .. }
                | RegistryEvent::Unknown { request: id }
                | RegistryEvent::Refused { request: id, .. }
                    if *id == request =>
                {
                    answer = Some(event);
                    return true;
                }
                RegistryEvent::Halted(reason) => panic!("{node}: {reason:?}"),
                _ => {}
            }
        }
        false
    });
    answer
}

fn submit(network: &mut Network, node: NodeId, command: Command) -> Outcome {
    let request = network
        .registry(node)
        .expect("running")
        .submit(vec![command]);
    match answer(network, node, request) {
        Some(RegistryEvent::Completed { outcomes, .. }) => outcomes[0].clone(),
        other => panic!("{node}: {other:?}"),
    }
}

/// Catches up with the others and boots, as a process does that starts.
fn boot(network: &mut Network, node: NodeId, nonce: u64) -> Incarnation {
    let now = network.now();
    let barrier = network.registry(node).expect("running").read_barrier(now);
    let caught_up = answer(network, node, barrier);
    assert!(
        matches!(caught_up, Some(RegistryEvent::Barrier { started, .. }) if started == now),
        "{node}: {caught_up:?}"
    );
    let mut bytes = [0xb0; 16];
    bytes[..8].copy_from_slice(&nonce.to_le_bytes());
    let command = Command::Boot {
        generation: GENERATION,
        node,
        expected_prev: view(network, node).nodes[&node].boot,
        nonce: bytes,
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    match submit(network, node, command) {
        Ok(Applied::Boot { incarnation }) => incarnation,
        other => panic!("boot of {node}: {other:?}"),
    }
}

/// Lets every running node apply the same slots and compares their states.
fn level(network: &mut Network) {
    let up = NODES.map(|node| network.is_up(node));
    let level = network.run_until(LONG, |network| {
        let mut applied = Vec::new();
        for (node, _) in NODES.into_iter().zip(up).filter(|(_, up)| *up) {
            applied.push(network.state(node).applied());
        }
        applied.windows(2).all(|pair| pair[0] == pair[1])
    });
    let applied = NODES
        .into_iter()
        .zip(up)
        .filter(|(_, up)| *up)
        .map(|(node, _)| (node, network.state(node).applied()))
        .collect::<Vec<_>>();
    assert!(level, "{applied:?}");
    let mut digests = applied
        .iter()
        .map(|(node, _)| network.state(*node).digest())
        .collect::<Vec<_>>();
    digests.dedup();
    assert_eq!(digests.len(), 1, "{applied:?} hold different states");
}

fn tick(network: &mut Network, node: NodeId) -> Command {
    Command::Tick {
        base_seq: view(network, node).tick_seq,
        delta_ms: 10,
    }
}

#[test]
fn three_voters_apply_the_same_commands() {
    let mut network = three(1);
    for (node, nonce) in NODES.into_iter().zip(1..) {
        boot(&mut network, node, nonce);
    }
    level(&mut network);
    let placed = view(&mut network, NODES[0]);
    assert!(placed.shards.iter().all(|shard| !shard.epochs.is_empty()));

    // Each of them proposes from the same base. The log decides whose tick
    // counts, and everyone learns the same.
    let requests = NODES.map(|node| {
        let command = tick(&mut network, node);
        let registry = network.registry(node).expect("running");
        (node, registry.submit(vec![command]))
    });
    let outcomes = requests.map(
        |(node, request)| match answer(&mut network, node, request) {
            Some(RegistryEvent::Completed { slot, outcomes, .. }) => (slot, outcomes[0].clone()),
            other => panic!("{node}: {other:?}"),
        },
    );
    let accepted = outcomes.iter().filter(|(_, outcome)| outcome.is_ok());
    assert_eq!(accepted.count(), 1, "{outcomes:?}");
    level(&mut network);
    assert_eq!(view(&mut network, NODES[2]).time_ms, 10);
}

#[test]
fn a_minority_cannot_decide_and_is_told_nothing_false() {
    let mut network = three(2);
    for (node, nonce) in NODES.into_iter().zip(1..) {
        boot(&mut network, node, nonce);
    }
    level(&mut network);
    let [alone, others @ ..] = NODES;
    for other in others {
        network.cut(alone, other);
        network.cut(other, alone);
    }
    let command = tick(&mut network, alone);
    let now = network.now();
    let registry = network.registry(alone).expect("running");
    let (submitted, barrier) = (registry.submit(vec![command]), registry.read_barrier(now));
    assert!(answer(&mut network, alone, submitted).is_none());

    // The majority goes on.
    let command = tick(&mut network, others[0]);
    assert!(submit(&mut network, others[0], command).is_ok());
    assert_eq!(view(&mut network, alone).time_ms, 0);

    // What was submitted meanwhile is decided late, behind the others.
    network.heal();
    let (mut completed, mut proved) = (None, None);
    network.run_until(LONG, |network| {
        while let Some(event) = network.registry(alone).and_then(|r| r.poll()) {
            match event {
                RegistryEvent::Completed {
                    request, outcomes, ..
                } if request == submitted => completed = Some(outcomes[0].clone()),
                RegistryEvent::Barrier { request, .. } if request == barrier => {
                    proved = Some(network.state(alone).view().expect("a view").time_ms);
                }
                _ => {}
            }
        }
        completed.is_some() && proved.is_some()
    });
    assert_eq!(completed, Some(Err(Rejected::StaleTick { seq: 1 })));
    assert_eq!(proved, Some(10), "the barrier came before the proof");
    level(&mut network);
}

#[test]
fn a_node_that_starts_again_applies_all_it_applied_before() {
    let mut network = three(3);
    for (node, nonce) in NODES.into_iter().zip(1..) {
        boot(&mut network, node, nonce);
    }
    let first = view(&mut network, NODES[1]).nodes[&NODES[1]].boot;
    let command = tick(&mut network, NODES[1]);
    submit(&mut network, NODES[1], command).expect("applies");
    let applied = network.state(NODES[1]).applied();

    network.crash(NODES[1]);
    let command = tick(&mut network, NODES[0]);
    submit(&mut network, NODES[0], command).expect("two are enough");
    network.restart(NODES[1]).expect("opens");
    // It may have lost the last slots and must not boot before it has them.
    let second = boot(&mut network, NODES[1], 9);
    assert!(Some(second.boot_slot) > first && Some(second.boot_slot) > applied);
    level(&mut network);
}

#[test]
fn all_of_them_can_start_again_together() {
    let mut network = three(4);
    for (node, nonce) in NODES.into_iter().zip(1..) {
        boot(&mut network, node, nonce);
    }
    let command = tick(&mut network, NODES[0]);
    submit(&mut network, NODES[0], command).expect("applies");
    for node in NODES {
        network.crash(node);
    }
    network.restart(NODES[2]).expect("opens");
    let now = network.now();
    let registry = network.registry(NODES[2]).expect("running");
    let barrier = registry.read_barrier(now);
    assert!(
        answer(&mut network, NODES[2], barrier).is_none(),
        "one voter proves nothing"
    );
    network.restart(NODES[0]).expect("opens");
    assert!(answer(&mut network, NODES[2], barrier).is_some());
    assert_eq!(view(&mut network, NODES[2]).time_ms, 10);
    network.restart(NODES[1]).expect("opens");
    for (node, nonce) in NODES.into_iter().zip(11..) {
        boot(&mut network, node, nonce);
    }
    level(&mut network);
}

/// Keeps what is sent, and to whom.
#[derive(Clone, Default)]
struct Sent(Arc<Mutex<Vec<(NodeId, RegistryMessage)>>>);

impl Sent {
    /// What was sent to `node`. Everything else is forgotten.
    fn take(&self, node: NodeId) -> Vec<RegistryMessage> {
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

    fn reply(&self, _: Origin, _: RegistryMessage) -> bool {
        false
    }
}

/// Three voters that nothing connects.
fn three_engines(sent: &Sent) -> [(Memory, Engine<Memory>); 3] {
    let others = vec![plain_node(), plain_node()];
    let (group, _) = Group::found(bootstrap(3, 1), others).expect("valid");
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
        network.run(network.now() + Duration::from_millis(20));
    }
    network.run(network.now() + LONG);
    level(&mut network);
    let decided = NODES.map(|node| {
        let registry = network.registry(node).expect("running");
        let events = std::iter::from_fn(|| registry.poll());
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
fn six_ticks(network: &mut Network, watched: NodeId) -> Vec<Slot> {
    let mut decided = Vec::new();
    for round in 0..6 {
        let node = NODES[round % 3];
        if !network.is_up(node) {
            continue;
        }
        let command = tick(network, node);
        let registry = network.registry(node).expect("running");
        let request = registry.submit(vec![command]);
        network.run_until(LONG, |network| {
            while let Some(event) = network.registry(node).and_then(|r| r.poll()) {
                if let RegistryEvent::Completed {
                    request: id, slot, ..
                } = event
                    && id == request
                {
                    decided.push(slot);
                    return true;
                }
            }
            !network.is_up(node)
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
        for (node, nonce) in NODES.into_iter().zip(1..) {
            boot(&mut network, node, nonce);
        }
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
        boot(&mut network, node, 77);
        // Its majority counts from here on, so nothing it promised before
        // may be gone: one of the others goes away for good.
        let gone = if node == NODES[0] { NODES[1] } else { NODES[0] };
        network.crash(gone);
        let command = tick(&mut network, node);
        submit(&mut network, node, command).unwrap_or_else(|e| panic!("{context}: {e:?}"));
        level(&mut network);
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
    /// The last slot somebody was told about.
    acknowledged: Option<Slot>,
}

impl History {
    fn read(&mut self, network: &mut Network, seed: u64) {
        for node in NODES {
            while let Some(event) = network.registry(node).and_then(|r| r.poll()) {
                match event {
                    RegistryEvent::Applied { view, .. } => {
                        let slot = view.applied;
                        let state = format!("{view:?}");
                        let first = self.states.entry(slot).or_insert_with(|| state.clone());
                        assert_eq!(*first, state, "seed {seed}: {node} at {slot}");
                    }
                    RegistryEvent::Completed { slot, .. } | RegistryEvent::Barrier { slot, .. } => {
                        self.acknowledged = self.acknowledged.max(Some(slot));
                    }
                    RegistryEvent::Halted(reason) => panic!("seed {seed}: {node}: {reason:?}"),
                    _ => {}
                }
            }
        }
    }
}

/// Lets a cluster work under bad weather, with cuts and power failures, and
/// has everyone agree in the end.
fn storm(seed: u64, snapshots: (u64, u64)) {
    let mut random = Random(seed);
    let mut network = three(seed);
    network.compact_after(snapshots.0, snapshots.1);
    let mut history = History::default();
    let mut nonce = 0_u64;
    let mut crashes = 0;
    for _ in 0..200 {
        let node = NODES[random.below(3) as usize];
        match random.below(12) {
            0 if network.is_up(node) => {
                crashes += 1;
                network.crash(node);
            }
            1 => network.cut(node, NODES[random.below(3) as usize]),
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
                let mut bytes = [0xb0; 16];
                bytes[..8].copy_from_slice(&nonce.to_le_bytes());
                let boot = Command::Boot {
                    generation: GENERATION,
                    node,
                    expected_prev: view(&mut network, node).nodes[&node].boot,
                    nonce: bytes,
                    binary_version: "0.1.0".to_owned(),
                    max_cluster_version: 1,
                };
                let command = if !network.has_booted(node) {
                    boot
                } else {
                    tick(&mut network, node)
                };
                network
                    .registry(node)
                    .expect("running")
                    .submit(vec![command]);
            }
        }
        let pause = Duration::from_micros(random.below(60_000));
        network.run(network.now() + pause);
        history.read(&mut network, seed);
    }

    network.heal();
    network.set_weather(Weather::default());
    for node in NODES {
        if !network.is_up(node) {
            let restarted = network.restart(node);
            restarted.unwrap_or_else(|error| panic!("seed {seed}: {node}: {error}"));
        }
    }
    // A boot asked for in the storm may still be on its way.
    network.run(network.now() + LONG);
    for (node, nonce) in NODES.into_iter().zip(1_000..) {
        boot(&mut network, node, nonce);
    }
    level(&mut network);
    history.read(&mut network, seed);
    let applied = network.state(NODES[0]).applied();
    assert!(applied >= history.acknowledged, "seed {seed}");
    // The storm left something to agree on.
    assert!(
        crashes > 2 && applied > Some(Slot(40)),
        "seed {seed}: {crashes} crashes, {applied:?}"
    );
}

fn storms(seeds: std::ops::Range<u64>, snapshots: (u64, u64)) {
    let next = AtomicU64::new(seeds.start);
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        break;
                    }
                    storm(seed, snapshots);
                }
            });
        }
    });
}

#[test]
fn nothing_that_was_decided_is_lost_or_changed_in_a_storm() {
    storms(0..40, (30, 25));
}
