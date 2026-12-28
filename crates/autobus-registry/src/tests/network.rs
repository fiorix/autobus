//! Several voters that agree on one log.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use autobus_core::peer::{LinkClass, MAX_CONSENSUS_FRAME, Origin, PeerId};
use autobus_core::registry::{
    HaltReason, RegistryClient, RegistryEvent, RequestId, SettingsChange, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;

use super::cluster::{Cluster, LONG, cluster, cluster_of, order};
use super::durable::create;
use super::inspect::open_as_seen;
use super::moves::set_config;
use super::*;
use crate::consensus::max_payload;
use crate::engine::{Engine, Pace, Request, Seat};
use crate::testing::disk::{Memory, Unsynced, aftermaths};
use crate::testing::network::Group;
use crate::testing::{Random, Trail};
use crate::transfer::{Offer, Wanted};
use crate::{Outbox, SnapshotPull, Weather};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const SECOND: Duration = Duration::from_secs(1);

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
fn a_banned_boot_has_no_say_in_what_is_decided() {
    let mut network = cluster_of(bootstrap(1, 8), 3, 0, 2);
    network.boot_all();
    let [first, ..] = NODES;
    let view = network.view(first);
    let mut current = view.shards.iter().filter_map(|shard| shard.current());
    let epoch = current.find(|epoch| epoch.sequencer.node != first);
    let epoch = epoch.expect("eight shards on three nodes").clone();
    let banned = epoch.sequencer.node;
    let third = NODES.into_iter().find(|n| ![first, banned].contains(n));
    let third = third.expect("a third node");
    let reseat = Command::Reseat {
        key: epoch.key,
        sequencer: epoch.sequencer,
        timed_out: Vec::new(),
        committed: offset(0),
        durable: Vec::new(),
        unreleased_bytes: 0,
    };
    network.submit(banned, reseat).expect("superseded");
    let abandon = Command::AbandonEpoch {
        request_id: [7; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    };
    network.submit(first, abandon).expect("abandoned");
    network.catch_up(third);

    // Two of three voters go on without it, and one does not with it.
    let command = network.tick(first);
    network.submit(first, command).expect("a majority");
    network.crash(third);
    let time_ms = network.view(first).time_ms;
    let command = network.tick(first);
    let request = network.send(first, command);
    let answer = network.answer(first, request);
    assert!(
        matches!(answer, Some(RegistryEvent::Unknown { .. })),
        "{answer:?}"
    );
    network.pass(LONG);
    assert_eq!(network.view(first).time_ms, time_ms);

    // The next process of the node has a say before it has a boot.
    network.crash(banned);
    network.restart(banned).expect("opens");
    let decides = |network: &mut Cluster| network.view(first).time_ms > time_ms;
    assert!(network.wait(LONG, decides));
    let next = network.boot(banned, 77);
    assert!(next.boot_slot > epoch.sequencer.boot_slot);
    let command = network.tick(first);
    network.submit(first, command).expect("a majority");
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

    /// The same, but nothing is forgotten.
    pub fn of(&self, node: NodeId) -> Vec<RegistryMessage> {
        let sent = self.0.lock().expect("sent");
        let sent = sent.iter().filter(|(to, _)| *to == node);
        sent.map(|(_, message)| message.clone()).collect()
    }

    pub fn clear(&self) {
        self.0.lock().expect("sent").clear();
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
        let id = ReplicaId(u32::from(replica));
        let outbox = Box::new(sent.clone());
        let seat = Seat::new(group.genesis.clone(), id, [replica; 32], outbox);
        let disk = Memory::default();
        let engine = group.join(disk.clone(), seat).expect("joined");
        (disk, engine)
    })
}

/// The link on which `node`, which has no boot, sends `message`.
pub(super) fn link_from(node: NodeId, message: &RegistryMessage) -> Origin {
    let (class, dialed) = match message {
        RegistryMessage::Relayed { .. } => (LinkClass::Control, true),
        RegistryMessage::SnapshotRead { .. } => (LinkClass::Bulk, false),
        RegistryMessage::SnapshotPart { .. } | RegistryMessage::SnapshotGone { .. } => {
            (LinkClass::Bulk, true)
        }
        _ => (LinkClass::Control, false),
    };
    Origin {
        peer: PeerId { node, boot: None },
        class,
        dialed,
        link: 1,
    }
}

/// A proposal of exactly `size` bytes, which apply refuses.
pub(super) fn proposal_of(size: usize, seq: u64) -> Proposal {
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
}

/// Commands that make a proposal of exactly `size` bytes. Apply refuses all
/// of them, and there are `ticks` outcomes besides the last.
fn commands_of(size: usize, from: Incarnation, ticks: usize) -> Vec<Command> {
    let commands = |filler: usize| {
        let stale = Command::Tick {
            base_seq: u64::MAX,
            delta_ms: 1,
        };
        let mut commands = vec![stale; ticks];
        commands.push(Command::Admit {
            token: autobus_core::id::TokenId([0; 16]),
            secret_sha256: [0; 32],
            expires_ms: 0,
            key: NodeKey([0xee; 32]),
            url: "x".repeat(filler),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
        });
        commands
    };
    let encoded = |commands| {
        let proposal = Proposal {
            version: 1,
            id: ID,
            from: Some(from),
            commands,
        };
        proposal.to_bytes().len()
    };
    let commands = commands(size - encoded(commands(0)));
    assert_eq!(encoded(commands.clone()), size);
    commands
}

#[test]
fn the_largest_proposals_cross_the_network_and_each_gets_its_own_outcome() {
    let largest = max_payload(&crate::genesis(GENERATION, ReplicaId(1))) as usize;
    let mut network = three(22);
    let mut booted = Vec::new();
    for (node, nonce) in NODES.into_iter().zip(1..) {
        booted.push(network.boot(node, nonce));
    }
    let one_more = commands_of(largest + 1, booted[0], 1);
    let request = network
        .registry(NODES[0])
        .expect("running")
        .submit(one_more);
    assert!(matches!(
        network.answer(NODES[0], request),
        Some(RegistryEvent::Refused {
            reason: SubmitError::TooLarge { limit: 523_232 },
            ..
        })
    ));

    // The network fails on any message that does not fit its link, so every
    // node sends as much as it can, with one of them behind for a while.
    network.set_weather(Weather {
        delay: (Duration::ZERO, Duration::from_millis(30)),
        lost: 10,
        repeated: 10,
    });
    let mut expected = BTreeMap::new();
    for round in 0..8 {
        match round {
            2 => NODES.map(|node| network.cut(node, NODES[2])),
            6 => {
                network.heal();
                [(); 3]
            }
            _ => [(); 3],
        };
        for from in &booted {
            for size in [largest, 30_000, 30_000, 30_000] {
                let ticks = expected.len() + 1;
                let registry = network.registry(from.node).expect("running");
                let request = registry.submit(commands_of(size, *from, ticks));
                expected.insert((from.node, request), ticks + 1);
            }
        }
        network.pass(Duration::from_millis(20));
    }
    network.pass(LONG);
    network.level();
    for node in NODES {
        for event in network.events(node) {
            if let RegistryEvent::Completed {
                request, outcomes, ..
            } = event
                && let Some(count) = expected.remove(&(node, request))
            {
                assert_eq!(outcomes.len(), count, "{node}, {request:?}");
            }
        }
    }
    assert!(expected.is_empty(), "never told: {expected:?}");
    // Two of them went into one message. Not every seed gets there.
    assert!(network.largest() > 2 * largest, "{}", network.largest());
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

    let right = LinkClass::Control;
    for (node, class, dialed, answers) in [
        (NodeId(3), right, false, false),
        (NodeId(9), right, false, false),
        (NodeId(2), LinkClass::Bulk, false, false),
        (NodeId(2), LinkClass::Data, false, false),
        (NodeId(2), right, true, false),
        (NodeId(2), right, false, true),
    ] {
        let origin = Origin {
            class,
            dialed,
            ..link_from(node, &question)
        };
        answering.deliver(MonoTime::ZERO, origin, question.clone());
        answering.run(MonoTime::ZERO, &mut events).expect("goes on");
        let answered = !sent.take(NODES[1]).is_empty();
        assert_eq!(answered, answers, "from {node} on {class:?}");
    }
}

/// Nobody else tells a process that its node has another member ID by now.
#[test]
fn only_a_frame_from_a_retired_id_is_answered_with_the_present_one() {
    let sent = Sent::default();
    let [mut answering, mut asking, mut other] = three_engines(&sent).map(|(_, engine)| engine);
    let mut events = Vec::new();
    let request = Request::Barrier {
        id: RequestId(1),
        started: MonoTime::ZERO,
    };
    asking.request(MonoTime::ZERO, request, &mut events);
    asking.run(MonoTime::ZERO, &mut events).expect("goes on");
    let question = sent.take(NODES[0]).pop().expect("the leader is asked");

    let mut answer = |replica, state, origin: Origin| {
        answering.edit(|known| {
            let node = known.nodes.get_mut(&NODES[1]).expect("known");
            (node.replica, node.state) = (ReplicaId(replica), state);
        });
        answering.deliver(MonoTime::ZERO, origin, question.clone());
        sent.take(NODES[1])
    };
    let right = link_from(NODES[1], &question);
    let bulk = Origin {
        class: LinkClass::Bulk,
        ..right
    };
    let dialed = Origin {
        dialed: true,
        ..right
    };
    let (active, blocked) = (NodeState::Active, NodeState::Blocked);
    let present = |replica| {
        let replica = ReplicaId(replica);
        vec![RegistryMessage::Rebound { replica }]
    };
    assert_eq!(answer(4, active, right), present(4));
    assert_eq!(answer(9, active, right), present(9));
    // An ID that this state does not know of yet.
    assert_eq!(answer(1, active, right), []);
    assert_eq!(answer(4, blocked, right), []);
    assert_eq!(answer(4, active, bulk), []);
    assert_eq!(answer(4, active, dialed), []);

    let hears = |engine: &mut Engine<Memory>, replica, class, dialed| {
        let origin = Origin {
            class,
            dialed,
            ..link_from(NODES[0], &question)
        };
        let replica = ReplicaId(replica);
        engine.deliver(MonoTime::ZERO, origin, RegistryMessage::Rebound { replica });
        engine.run(MonoTime::ZERO, &mut Vec::new())
    };
    let control = LinkClass::Control;
    assert_eq!(hears(&mut asking, 4, control, false), Ok(()));
    // Of the ID that it has, and of one from before that.
    assert_eq!(hears(&mut asking, 2, control, true), Ok(()));
    assert_eq!(hears(&mut asking, 1, control, true), Ok(()));
    let replica = ReplicaId(4);
    let ended = Err(HaltReason::Rebound { replica });
    assert_eq!(hears(&mut asking, 4, control, true), ended);
    assert_eq!(hears(&mut other, 4, LinkClass::Bulk, true), ended);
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

    // Another follower, whose disk fails in any of the writes and syncs that
    // it takes, must not answer.
    for operation in 0..4 {
        let [_, (disk, mut failing), _] = three_engines(&sent);
        sent.take(NODES[0]);
        {
            let mut disk = disk.disk();
            disk.fail_at = Some(disk.operations + operation);
        }
        for question in asked.iter().cloned() {
            failing.deliver(MonoTime::ZERO, link_from(NODES[0], &question), question);
        }
        assert_eq!(
            failing.run(MonoTime::ZERO, &mut events),
            Err(HaltReason::Storage)
        );
        assert_eq!(sent.take(NODES[0]), [], "operation {operation}");
    }
    for question in asked {
        follower.deliver(MonoTime::ZERO, link_from(NODES[0], &question), question);
    }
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
    let others = NODES.into_iter().filter(|other| *other != node);
    let ways = others.flat_map(|gone| left.iter().map(move |left| (gone, left)));
    for (gone, (what, disk)) in ways {
        // The same calls lead to the same run.
        let (mut network, again) = run();
        assert_eq!(again, decided);
        let context = format!("{node}, operation {operation}, {what}, without {gone}");
        network.crash(node);
        // One of the others goes away for good before it can repair
        // anything. The majority needs what this one promised, and the
        // network checks that no slot is decided anew.
        network.crash(gone);
        network.lose_from(gone);
        network.set_disk(node, disk.clone());
        let restarted = network.restart(node);
        restarted.unwrap_or_else(|error| panic!("{context}: {error}"));
        network.boot(node, 77);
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

/// Fails one disk operation of `node` after the other while the cluster
/// works. What it shows after a restart can be more than was ever synced, and
/// somebody can act on it at once, so it has to outlast a power cut.
fn assert_shown_is_kept(node: NodeId) {
    let mut unsynced = 0;
    for operation in 0.. {
        let mut network = cluster(3, 1, 1, 5);
        network.boot_all();
        {
            let disk = network.disk(node);
            let mut disk = disk.disk();
            disk.fail_at = Some(disk.operations + operation);
        }
        six_ticks(&mut network, node);
        network.wait(LONG, |network| {
            let all = |network: &Cluster| network.state(NODES[0]).applied();
            !network.is_up(node) || network.state(node).applied() == all(network)
        });
        if network.is_up(node) {
            assert!(unsynced > 0, "{node} never read more than was synced");
            return;
        }
        let replica = network.view(NODES[2]).nodes[&node].replica;
        let left = network.disk(node).disk().after_restart();
        let open = |memory: &Memory| {
            let others = vec![plain_node(), plain_node()];
            let group = Group::found(bootstrap(3, 1), others, vec![plain_node()]);
            let (group, _) = group.expect("valid");
            let seat = Seat::new(group.genesis, replica, [9; 32], Box::new(()));
            let engine = open_as_seen(memory, seat).expect("opens");
            engine.registry().applied()
        };
        let synced = left.after_power_cut(Unsynced::Lost, false);
        let synced = open(&Memory::new(synced));
        let memory = Memory::new(left);
        let shown = open(&memory);
        unsynced += usize::from(shown > synced);
        for (what, disk) in aftermaths(&memory.disk()) {
            let applied = open(&Memory::new(disk));
            assert!(
                applied >= shown,
                "{node}, operation {operation}, {what}: {applied:?} after {shown:?}"
            );
        }
    }
}

#[test]
fn what_a_voter_shows_after_a_start_outlasts_a_power_cut() {
    assert_shown_is_kept(NODES[1]);
}

#[test]
fn what_a_node_without_a_vote_shows_after_a_start_outlasts_a_power_cut() {
    assert_shown_is_kept(NodeId(4));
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
    /// How often somebody was told that the settings are others now.
    configured: usize,
    /// The last state that each node was told of.
    told: BTreeMap<NodeId, Slot>,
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
                self.told.insert(node, slot);
            }
            RegistryEvent::Completed {
                slot,
                request,
                outcomes,
            } => {
                self.acknowledged = self.acknowledged.max(Some(slot));
                let told = self.told.get(&node).copied();
                assert!(told >= Some(slot), "seed {seed}: {node}: {told:?}, {slot}");
                let command = self.open.remove(&(node, request)).expect("asked for");
                match (command, &outcomes[0]) {
                    (Command::Tick { delta_ms, .. }, outcome) => {
                        self.ticks.insert(delta_ms, outcome.is_ok());
                    }
                    // A copy that was decided later returns the first slot.
                    (Command::Boot { .. }, Ok(Applied::Boot { incarnation })) => {
                        assert_eq!(incarnation.boot_slot, slot, "seed {seed}: {node}");
                    }
                    (Command::SetConfig { .. }, outcome) => {
                        let is_late = matches!(outcome, Err(Rejected::Changed { .. }));
                        assert!(outcome.is_ok() || is_late, "seed {seed}: {outcome:?}");
                        self.configured += usize::from(outcome.is_ok());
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
    grown: AtomicUsize,
    configured: AtomicUsize,
}

/// Settings with which nodes are quicker or slower to give each other up.
fn other_timing(random: &mut Random) -> SettingsChange {
    let node_timeout_ms = [1_000, 2_500, 5_000][random.below(3) as usize];
    SettingsChange {
        node_timeout_ms: Some(node_timeout_ms),
        store_timeout_ms: Some(node_timeout_ms / 2),
        liveness_interval_ms: Some(node_timeout_ms / [3, 10][random.below(2) as usize]),
        follow_interval_ms: Some([100, 200, 1_000][random.below(3) as usize]),
        tick_interval_ms: Some([100, 1_000][random.below(2) as usize]),
        ..SettingsChange::default()
    }
}

/// Lets a cluster work under bad weather, with cuts and power failures, and
/// has everyone agree in the end.
fn storm(seed: u64, kind: Kind, damage: &Damage) {
    let Kind {
        voters,
        others,
        snapshots,
    } = kind;
    let mut random = Random(seed);
    // Quick enough for nodes to go down and come back while it lasts.
    let mut quick = bootstrap(3, 4);
    quick.settings.liveness_interval_ms = 100;
    quick.settings.node_timeout_ms = 1_000;
    quick.settings.store_timeout_ms = 500;
    let mut network = cluster_of(quick, voters, others, seed);
    network.compact_after(snapshots.0, snapshots.1);
    let nodes = network.nodes().collect::<Vec<_>>();
    let first = nodes[0];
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
            7 if random.below(3) == 0 && network.boot_of(node).is_some() => {
                let expect = network.view(node).cluster.configured;
                let command = set_config(expect, other_timing(&mut random), false);
                let request = network.send(node, command.clone());
                history.open.insert((node, request), command);
            }
            6 if voters == 1 && network.boot_of(node).is_some() => {
                let cluster = network.view(node).cluster.clone();
                let votes = |id: &NodeId| cluster.voters.contains(&ReplicaId(id.0 as u32));
                let width = if cluster.voters.len() == 1 { 2 } else { 1 };
                let command = Command::Promote {
                    by: ADMIN,
                    expect: cluster.elected,
                    nodes: nodes
                        .iter()
                        .copied()
                        .filter(|id| !votes(id))
                        .take(width)
                        .collect(),
                };
                let request = network.send(node, command.clone());
                history.open.insert((node, request), command);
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
    // Slot 0 came with the cluster. Every other one was compared wherever it
    // was applied or read back.
    let slots = applied.map_or(0, |slot| slot.0);
    assert_eq!(network.decided() as u64, slots, "seed {seed}");
    for (node, nonce) in nodes.into_iter().zip(1_000..) {
        network.crash(node);
        network.restart(node).expect("opens");
        network.boot(node, nonce);
    }
    // Four times as long as the longest timeout.
    network.pass(10 * SECOND);
    network.level();
    let view = network.view(first);
    for (id, node) in view.nodes.iter() {
        assert!(
            node.up && node.suspected_by.is_empty(),
            "seed {seed}: {id} is well, and {node:?}"
        );
    }
    damage
        .installed
        .fetch_add(history.installed, Ordering::Relaxed);
    damage.unknown.fetch_add(history.unknown, Ordering::Relaxed);
    damage.slots.fetch_add(slots, Ordering::Relaxed);
    let configured = history.configured;
    damage.configured.fetch_add(configured, Ordering::Relaxed);
    let grown = network.view(first).cluster.voters.len() - voters;
    damage.grown.fetch_add(grown, Ordering::Relaxed);
}

/// Where a storm begins. A single voter asks for more on the way.
#[derive(Clone, Copy)]
struct Kind {
    voters: usize,
    others: usize,
    snapshots: (u64, u64),
}

fn storms(seeds: std::ops::Range<u64>, kind: Kind) -> Damage {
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
                    storm(seed, kind, &damage);
                }
            });
        }
    });
    damage
}

/// Checks that the storms left something to agree on.
fn assert_rough(damage: &Damage, seeds: u64, installs: usize) {
    let of = |count: &AtomicUsize| count.load(Ordering::Relaxed);
    let (crashes, installed, unknown) = (
        of(&damage.crashes),
        of(&damage.installed),
        of(&damage.unknown),
    );
    let slots = damage.slots.load(Ordering::Relaxed);
    let configured = of(&damage.configured);
    let told = format!(
        "{crashes} crashes, {installed} installed, {unknown} unknown, {slots} slots, \
         {configured} times other settings"
    );
    println!("{told}");
    assert!(crashes as u64 > 5 * seeds && slots > 40 * seeds, "{told}");
    assert!(configured as u64 > seeds, "{told}");
    assert!(unknown > 0 && installed >= installs, "{told}");
}

#[test]
fn nothing_that_was_decided_is_lost_or_changed_in_a_storm() {
    let kind = Kind {
        voters: 3,
        others: 0,
        snapshots: (30, 25),
    };
    assert_rough(&storms(0..40, kind), 40, 0);
}

#[test]
fn nor_with_nodes_that_do_not_vote_and_snapshots_on_the_way() {
    let kind = Kind {
        voters: 3,
        others: 2,
        snapshots: (5, 0),
    };
    assert_rough(&storms(100..140, kind), 40, 40);
}

#[test]
fn nor_while_nodes_get_a_vote() {
    let kind = Kind {
        voters: 1,
        others: 4,
        snapshots: (25, 5),
    };
    let damage = storms(200..240, kind);
    assert_rough(&damage, 40, 40);
    let grown = damage.grown.load(Ordering::Relaxed);
    // Two in each storm on average, and it varies.
    assert!(grown > 60, "{grown} nodes got a vote");
}

#[test]
fn an_outcome_goes_to_whoever_asked_even_if_two_use_one_name() {
    for pair in [[NODES[0], NODES[1]], [NODES[1], NODES[0]]] {
        let mut network = three(7);
        for node in pair {
            network.catch_up(node);
        }
        // The numbers of their requests are the same, and so are their
        // nonces. They hand their boots to each other.
        let sent = pair.map(|node| {
            let command = network.boot_command(node, 1);
            let request = network.send(node, command);
            network.pass(Duration::from_micros(100));
            request
        });
        assert_eq!(sent[0], sent[1]);
        for node in pair {
            let (slot, outcomes) = match network.answer(node, sent[0]) {
                Some(RegistryEvent::Completed { slot, outcomes, .. }) => (slot, outcomes),
                other => panic!("{node}: {other:?}"),
            };
            let [Ok(Applied::Boot { incarnation })] = outcomes[..] else {
                panic!("{node}: {outcomes:?}");
            };
            assert_eq!((incarnation.node, incarnation.boot_slot), (node, slot));
            assert_eq!(network.boot_of(node), Some(slot));
        }
        network.level();

        // These they propose themselves, and only one can be accepted.
        let sent = pair.map(|node| {
            let command = network.tick(node);
            let request = network.send(node, command);
            network.pass(Duration::from_micros(100));
            request
        });
        assert_eq!(sent[0], sent[1]);
        let accepted = pair.map(|node| match network.answer(node, sent[0]) {
            Some(RegistryEvent::Completed { outcomes, .. }) => outcomes[0].is_ok(),
            other => panic!("{node}: {other:?}"),
        });
        assert_ne!(accepted[0], accepted[1], "{pair:?}");
    }
}

#[test]
fn the_boot_of_another_node_answers_nobody_who_was_dropped() {
    let mut network = three(8);
    let [dropped, other, third] = NODES;
    for node in NODES {
        network.catch_up(node);
    }
    // It hears everything, and nobody hears it.
    for to in [other, third] {
        network.cut(dropped, to);
    }
    let sent = [dropped, other].map(|node| {
        let command = network.boot_command(node, 1);
        network.send(node, command)
    });
    assert_eq!(sent[0], sent[1]);
    let answers = [(other, sent[1]), (dropped, sent[0])].map(|(node, request)| {
        let answer = network.answer(node, request);
        matches!(answer, Some(RegistryEvent::Completed { .. }))
    });
    assert_eq!(answers, [true, false]);
    assert!(network.boot_of(other).is_some());
    assert_eq!(network.boot_of(dropped), None);
    assert!(network.view(dropped).nodes[&other].boot.is_some());
}

#[test]
fn states_that_nobody_polls_become_one() {
    let mut network = three(9);
    network.boot_all();
    let [first, second, slow] = NODES;
    network.events(slow);
    network.deaf.insert(slow);
    let ticks = |network: &mut Cluster| {
        for node in [first, second].repeat(20) {
            network.level();
            let command = network.tick(node);
            network.submit(node, command).expect("applies");
        }
        network.level();
    };
    ticks(&mut network);
    let now = network.now();
    let barrier = network.registry(slow).expect("running").read_barrier(now);
    network.pass(SECOND);
    let answered = network.state(slow).applied();
    ticks(&mut network);
    let command = network.boot_command(first, 99);
    network.crash(first);
    network.restart(first).expect("opens");
    network.catch_up(first);
    network.submit(first, command).expect("applies");
    network.level();

    network.deaf.clear();
    let events = network.events(slow);
    assert_eq!(order(&events), [None, Some(barrier), None], "{events:?}");
    let states = events.into_iter().filter_map(|event| match event {
        RegistryEvent::Applied { view, changed } => Some((view, changed)),
        _ => None,
    });
    let [(before, _), (last, changed)] = &states.collect::<Vec<_>>()[..] else {
        panic!("two states");
    };
    assert_eq!(Some(before.applied), answered);
    assert_eq!(Some(last.applied), network.state(slow).applied());
    // The ticks after the boot changed nothing else.
    assert_eq!((&changed.nodes[..], changed.all), (&[first][..], false));
}

/// A node that is busy can have asked for much that is decided meanwhile.
#[test]
fn states_become_one_past_what_came_of_proposals() {
    let mut network = three(9);
    network.boot_all();
    let [first, second, slow] = NODES;
    // Until then it has something to say of the voters.
    network.pass(2 * SECOND);
    network.events(slow);
    network.deaf.insert(slow);
    let mut asked = Vec::new();
    for _ in 0..20 {
        let command = network.tick(slow);
        asked.push(Some(network.send(slow, command)));
        network.pass(SECOND / 10);
    }
    // And something of which nobody can say what became.
    for other in [first, second] {
        network.cut(slow, other);
    }
    let command = network.tick(slow);
    asked.push(Some(network.send(slow, command)));
    network.pass(6 * SECOND);
    network.heal();
    let command = network.tick(first);
    // The lost one may still get there before it.
    let _ = network.submit(first, command);
    network.level();

    network.deaf.clear();
    let events = network.events(slow);
    let answers = asked.iter().copied();
    let expected: Vec<_> = [None].into_iter().chain(answers).collect();
    assert_eq!(order(&events), expected, "{events:?}");
    let last = network.state(slow).applied();
    let mut completed = 0;
    for event in &events {
        match event {
            RegistryEvent::Applied { view, .. } => assert_eq!(Some(view.applied), last),
            RegistryEvent::Completed { slot, outcomes, .. } => {
                assert!(Some(*slot) < last && outcomes[0].is_ok(), "{event:?}");
                completed += 1;
            }
            _ => {}
        }
    }
    assert_eq!(completed, 20);
}

#[test]
fn nothing_that_arrived_waits_for_something_else_to_arrive() {
    let mut network = cluster(1, 0, 1, 1);
    network.boot_all();
    let inbox = network.inbox(NODES[0]);
    // One more than it takes in at once.
    for _ in 0..1_025 {
        let nothing = RegistryMessage::Consensus(Default::default());
        inbox.deliver(link_from(NODES[0], &nothing), nothing);
    }
    let now = network.now();
    let barrier = network
        .registry(NODES[0])
        .expect("running")
        .read_barrier(now);
    let answer = network.answer(NODES[0], barrier);
    assert!(matches!(answer, Some(RegistryEvent::Barrier { .. })));
    assert_eq!(network.now(), now);
}

#[test]
#[should_panic(expected = "every slot")]
fn a_snapshot_after_no_slot_at_all_is_a_mistake() {
    three(1).compact_after(0, 0);
}

/// Runs every engine at `now` and hands around what they send, until
/// nothing is left to do. Adds what goes to anybody else to `strays`.
fn exchange(
    engines: &mut [&mut Engine<Memory>],
    sent: &Sent,
    strays: &mut Vec<RegistryMessage>,
    now: MonoTime,
) -> Vec<Vec<RegistryEvent>> {
    let mut events = vec![Vec::new(); engines.len()];
    loop {
        let mut quiet = true;
        for at in 0..engines.len() {
            engines[at].run(now, &mut events[at]).expect("goes on");
            let node = engines[at].node().expect("a node");
            for (to, message) in std::mem::take(&mut *sent.0.lock().expect("sent")) {
                let to = engines.iter_mut().find(|e| e.node() == Some(to));
                let Some(to) = to else {
                    strays.push(message);
                    continue;
                };
                let from = link_from(node, &message);
                if matches!(message, RegistryMessage::Consensus(_)) {
                    // It counts on the link that it belongs on.
                    let class = LinkClass::Bulk;
                    to.deliver(now, Origin { class, ..from }, message.clone());
                }
                to.deliver(now, from, message);
                quiet = false;
            }
        }
        if quiet {
            return events;
        }
    }
}

pub(super) fn direct(id: u64, proposal: &Proposal) -> Request {
    Request::Submit {
        id: RequestId(id),
        proposal: proposal.id,
        payload: proposal.to_bytes().into(),
        boots: false,
    }
}

fn completed(events: &[RegistryEvent]) -> Vec<RequestId> {
    let completed = events.iter().filter_map(|event| match event {
        RegistryEvent::Completed { request, .. } => Some(*request),
        _ => None,
    });
    completed.collect()
}

#[test]
fn what_an_earlier_start_proposed_is_not_taken_for_a_new_proposal() {
    let sent = Sent::default();
    let trail = Trail::new();
    let (group, _) = Group::found(
        bootstrap(3, 1),
        vec![plain_node(), plain_node()],
        Vec::new(),
    )
    .expect("valid");
    let seat = |replica: u8, seed: u8| {
        let id = ReplicaId(u32::from(replica));
        let outbox = Box::new(sent.clone());
        let mut seat = Seat::new(group.genesis.clone(), id, [seed; 32], outbox);
        seat.trail = trail.clone();
        seat
    };
    let disk = Memory::default();
    let mut first = group.join(disk.clone(), seat(1, 1)).expect("joined");
    let mut second = group.join(Memory::default(), seat(2, 2)).expect("joined");
    sent.0.lock().expect("sent").clear();
    // It is on the disk of the first, and nobody else heard of it.
    let mut events = Vec::new();
    first.request(MonoTime::ZERO, direct(1, &proposal_of(300, 1)), &mut events);
    first.run(MonoTime::ZERO, &mut events).expect("goes on");
    assert_eq!(completed(&events), []);
    drop(first);
    sent.0.lock().expect("sent").clear();

    let mut first = open_as_seen(&disk, seat(1, 3)).expect("opens");
    first.request(first.now(), direct(2, &proposal_of(300, 2)), &mut events);
    let mut told = Vec::new();
    for tenth in 0..40 {
        let now = MonoTime::ZERO + tenth * SECOND / 10;
        let both = &mut [&mut first, &mut second];
        let [events, _] = &exchange(both, &sent, &mut Vec::new(), now)[..] else {
            panic!("two of them");
        };
        told.extend(completed(events));
    }
    assert_eq!(told, [RequestId(2)]);
    // Both were decided, so there was something to confuse.
    assert_eq!(trail.len(), 2);
}

#[test]
fn a_snapshot_covers_what_was_decided_in_the_same_turn() {
    let sent = Sent::default();
    let [mut leader, mut follower, _] = three_engines(&sent).map(|(_, engine)| engine);
    sent.0.lock().expect("sent").clear();
    let (now, mut events) = (MonoTime::ZERO, Vec::new());
    leader.request(now, direct(1, &proposal_of(300, 1)), &mut events);
    leader.run(now, &mut events).expect("goes on");
    for question in sent.take(NODES[1]) {
        follower.deliver(now, link_from(NODES[0], &question), question);
    }
    follower.run(now, &mut events).expect("goes on");
    for answer in sent.take(NODES[0]) {
        leader.deliver(now, link_from(NODES[1], &answer), answer);
    }
    // The answer decides the slot, and this arrives together with it.
    let mut pull = SnapshotPull::new(now, 1, Slot(0));
    let request = pull.poll(now).expect("goes on").expect("is due");
    leader.deliver(now, link_from(NODES[2], &request), request);
    leader.run(now, &mut events).expect("goes on");
    assert_eq!(completed(&events), [RequestId(1)]);
    let mut answers = sent.take(NODES[2]).into_iter();
    let snapshot = answers.find_map(|answer| pull.receive(now, answer).expect("goes on"));
    let snapshot = snapshot.expect("one part is enough");
    assert_eq!(snapshot.through(), Slot(1));

    let genesis = Group::found(
        bootstrap(3, 1),
        vec![plain_node(), plain_node()],
        Vec::new(),
    )
    .expect("valid")
    .0
    .genesis;
    let seat = Seat::new(genesis, ReplicaId(3), [9; 32], Box::new(sent.clone()));
    let adopted = Engine::adopt(Memory::default(), seat, snapshot).expect("fits");
    assert_eq!(adopted.registry().applied(), Some(Slot(1)));
}

#[test]
fn a_node_boots_nobody_but_itself() {
    let mut network = three(10);
    for booted in [false, true] {
        if booted {
            network.boot(NODES[0], 1);
        }
        let other = network.boot_command(NODES[1], 2);
        let own = network.boot_command(NODES[0], 3);
        let tick = network.tick(NODES[0]);
        let registry = network.registry(NODES[0]).expect("running");
        for commands in [
            vec![other.clone()],
            vec![tick.clone(), other],
            vec![own.clone(), tick],
            vec![own.clone(), own],
        ] {
            let request = registry.submit(commands);
            let answer = std::iter::from_fn(|| registry.poll()).last();
            let refused = matches!(
                &answer,
                Some(RegistryEvent::Refused { request: of, reason: SubmitError::NotBooted })
                    if *of == request
            );
            assert!(refused, "{booted}: {answer:?}");
        }
    }
    // It has not taken the name of any of these.
    let tick = network.tick(NODES[0]);
    assert!(network.submit(NODES[0], tick).is_ok());
}

#[test]
fn a_voter_that_restarts_still_knows_what_it_was_handed() {
    let sent = Sent::default();
    let others = || vec![plain_node(), plain_node()];
    let [(disk, mut voter), ..] = engines(&sent, Vec::new(), others());
    let now = MonoTime::ZERO;
    let booted = Incarnation {
        generation: GENERATION,
        node: NODES[2],
        boot_slot: Slot(1),
    };
    // A node that has no vote may not advance the time.
    let tick = Proposal {
        id: ProposalId { seq: 2, ..ID },
        from: Some(booted),
        commands: vec![Command::Tick {
            base_seq: 0,
            delta_ms: 5,
        }],
        ..third_boots()
    };
    let relay = |voter: &mut Engine<Memory>, proposal: &Proposal| {
        let message = RegistryMessage::Relay {
            id: proposal.id,
            proposal: proposal.to_bytes().into(),
        };
        let mut origin = link_from(NODES[2], &message);
        origin.peer.boot = proposal.from.map(|from| from.boot_slot);
        voter.deliver(now, origin, message);
        voter.run(now, &mut Vec::new()).expect("goes on");
        let answers = sent.take(NODES[2]);
        answers.into_iter().find_map(|answer| match answer {
            RegistryMessage::Relayed { result, .. } => Some(result),
            _ => None,
        })
    };
    assert_eq!(relay(&mut voter, &third_boots()), Some(Ok(Slot(1))));
    assert_eq!(relay(&mut voter, &tick), Some(Ok(Slot(2))));
    let snapshot = voter.registry().snapshot();
    drop(voter);
    let (group, _) = Group::found(bootstrap(3, 1), Vec::new(), others()).expect("valid");
    let seat = Seat::new(group.genesis, ReplicaId(1), [9; 32], Box::new(sent.clone()));
    let mut voter = open_as_seen(&disk, seat).expect("opens");
    assert_eq!(relay(&mut voter, &tick), Some(Ok(Slot(2))));
    assert_eq!(voter.registry().snapshot(), snapshot);
}

/// Three voters of which the second hands `carried` to the others, hears
/// nothing from then on, and is behind by more than they still have in
/// their logs. Returns the slot that `carried` got.
fn left_behind(
    sent: &Sent,
    before: Option<&Proposal>,
    (origin, carried): (Origin, &Proposal),
) -> ([Engine<Memory>; 3], Slot) {
    let [mut leader, mut voter, mut third] = three_engines(sent).map(|(_, engine)| engine);
    sent.0.lock().expect("sent").clear();
    let now = MonoTime::ZERO;
    let nobody = &mut Vec::new();
    if let Some(before) = before {
        leader.request(now, direct(1, before), &mut Vec::new());
        let all = &mut [&mut leader, &mut voter, &mut third];
        exchange(all, sent, nobody, now);
    }
    for engine in [&mut leader, &mut third] {
        engine.set_pace(Pace::of_slots(1, 0));
    }
    let relay = RegistryMessage::Relay {
        id: carried.id,
        proposal: carried.to_bytes().into(),
    };
    let known = voter.registry().applied();
    voter.deliver(now, origin, relay);
    voter.run(now, &mut Vec::new()).expect("goes on");
    for (to, message) in std::mem::take(&mut *sent.0.lock().expect("sent")) {
        let engine = if to == NODES[0] {
            &mut leader
        } else {
            &mut third
        };
        engine.deliver(now, link_from(NODES[1], &message), message);
    }
    let two = &mut [&mut leader, &mut third];
    exchange(two, sent, nobody, now);
    let slot = two[0].registry().applied().expect("a slot");
    assert!(Some(slot) > known, "never decided");
    for seq in 10..14 {
        two[0].request(now, direct(seq, &proposal_of(300, seq)), &mut Vec::new());
        exchange(two, sent, nobody, now);
    }
    assert_eq!(voter.registry().applied(), known);
    ([leader, voter, third], slot)
}

#[test]
fn a_registry_that_halts_in_mid_turn_shows_only_what_it_still_has() {
    let sent = Sent::default();
    let [(_, leader), (disk, mut behind), (_, third)] = three_engines(&sent);
    sent.0.lock().expect("sent").clear();
    let now = MonoTime::ZERO;
    let known = behind.registry().applied();
    let mut others = [(NODES[0], Some(leader)), (NODES[2], Some(third))];
    let mut mail = Vec::new();
    let needed = SCHEMA_VERSION + 1;
    let newer = Proposal {
        version: needed,
        ..proposal_of(300, 2)
    };
    for (seq, proposal) in [(1, proposal_of(300, 1)), (2, newer)] {
        let leader = others[0].1.as_mut().expect("runs");
        leader.request(now, direct(seq, &proposal), &mut Vec::new());
        loop {
            let mut letters = Vec::new();
            for (node, engine) in &mut others {
                let result = engine.as_mut().map(|e| e.run(now, &mut Vec::new()));
                if let Some(Err(reason)) = result {
                    assert_eq!(reason, HaltReason::UnsupportedVersion { needed });
                    *engine = None;
                }
                let posted = std::mem::take(&mut *sent.0.lock().expect("sent"));
                letters.extend(posted.into_iter().map(|letter| (*node, letter)));
            }
            if letters.is_empty() {
                break;
            }
            for (from, (to, message)) in letters {
                let origin = link_from(from, &message);
                match others.iter_mut().find(|(node, _)| *node == to) {
                    Some((_, Some(engine))) => engine.deliver(now, origin, message),
                    Some((_, None)) => {}
                    None => mail.push((origin, message)),
                }
            }
        }
    }

    // It reads of both slots at once and cannot apply the second.
    for (origin, message) in mail {
        behind.deliver(now, origin, message);
    }
    let mut events = Vec::new();
    let result = behind.run(now, &mut events);
    assert_eq!(result, Err(HaltReason::UnsupportedVersion { needed }));
    assert!(behind.registry().applied() > known, "nothing was at stake");
    assert!(events.is_empty(), "{events:?}");
    drop(behind);
    let (group, _) = Group::found(
        bootstrap(3, 1),
        vec![plain_node(), plain_node()],
        Vec::new(),
    )
    .expect("valid");
    let seat = Seat::new(group.genesis, ReplicaId(2), [9; 32], Box::new(()));
    let again = open_as_seen(&disk, seat).expect("opens");
    assert_eq!(again.registry().applied(), known);
}

/// The first boot of the third node.
fn third_boots() -> Proposal {
    Proposal {
        version: 1,
        id: ID,
        from: None,
        commands: vec![Command::Boot {
            generation: GENERATION,
            node: NODES[2],
            expected_prev: None,
            nonce: ID.process,
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
        }],
    }
}

#[test]
fn a_voter_answers_for_what_a_snapshot_hides_with_the_first_slot_or_not_at_all() {
    let boot = third_boots();
    let booted = Incarnation {
        generation: GENERATION,
        node: NODES[2],
        boot_slot: Slot(1),
    };
    let tick = Proposal {
        version: 1,
        id: ProposalId { seq: 2, ..ID },
        from: Some(booted),
        commands: vec![Command::Tick {
            base_seq: 0,
            delta_ms: 5,
        }],
    };
    for (before, carried) in [(None, &boot), (Some(&boot), &tick)] {
        let sent = Sent::default();
        let peer = PeerId {
            node: NODES[2],
            boot: carried.from.map(|from| from.boot_slot),
        };
        let nothing = RegistryMessage::SnapshotGone { read: 0 };
        let origin = Origin {
            peer,
            class: LinkClass::Control,
            dialed: false,
            ..link_from(NODES[2], &nothing)
        };
        let (engines, slot) = left_behind(&sent, before, (origin, carried));
        let [mut leader, mut voter, _] = engines;
        // The state says nothing of the name of a boot.
        let expected = match before {
            Some(_) => Ok(slot),
            None => Err(RelayRefusal::Unknown),
        };
        let mut strays = Vec::new();
        let told = (1..4).find_map(|second| {
            let both = &mut [&mut leader, &mut voter];
            exchange(both, &sent, &mut strays, MonoTime::ZERO + second * SECOND);
            strays.iter().find_map(|message| match message {
                RegistryMessage::Relayed { id, result } if *id == carried.id => Some(*result),
                _ => None,
            })
        });
        assert_eq!(told, Some(expected), "{strays:?}");
        assert!(voter.registry().applied() >= Some(Slot(5)));
    }
}

#[test]
fn a_voter_goes_on_only_from_a_state_of_its_own_cluster() {
    type Edit = fn(&mut crate::state::State);
    let edits: [(&str, Option<Edit>, bool); 7] = [
        ("its own", Some(|_| {}), true),
        ("no state", None, false),
        (
            "other voters all along",
            Some(|s| s.cluster.voters.truncate(2)),
            false,
        ),
        // Only what consensus makes of the other part tells this one.
        (
            "other voters since then",
            Some(|s| {
                s.cluster.voters.truncate(2);
                s.cluster.elected = Slot(1);
            }),
            false,
        ),
        (
            "another past of a node",
            Some(|s| s.nodes.get_mut(&NODES[0]).expect("node").weight += 1),
            false,
        ),
        (
            "another cluster",
            Some(|s| s.cluster.id = autobus_core::id::ClusterId([0xee; 16])),
            false,
        ),
        (
            "another generation",
            Some(|s| s.cluster.generations[0].id = GenerationId([0xee; 16])),
            false,
        ),
    ];
    let boot = third_boots();
    let nothing = RegistryMessage::Consensus(Bytes::new());
    for (what, edit, fits) in edits {
        let sent = Sent::default();
        let origin = link_from(NODES[2], &nothing);
        let (engines, _) = left_behind(&sent, None, (origin, &boot));
        let [leader, voter, _] = engines;
        let mut snapshot = leader.export();
        let mut registry = Registry::from_snapshot(&snapshot.state).expect("its own");
        if let Some(edit) = edit {
            registry.edit(edit);
        } else {
            registry = Registry::new();
            for slot in 0..=snapshot.through.0 {
                registry.apply_slot(Slot(slot), &[]).expect("next");
            }
        }
        snapshot.state = registry.snapshot().into();
        let (mut both, mut reads) = ([leader, voter], 0);
        for tenth in 1..40 {
            let now = MonoTime::ZERO + tenth * SECOND / 10;
            for at in [1, 0] {
                let went_on = both[at].run(now, &mut Vec::new());
                went_on.unwrap_or_else(|reason| panic!("{what}: {at} halts: {reason:?}"));
                let messages = std::mem::take(&mut *sent.0.lock().expect("sent"));
                for (to, message) in messages {
                    // This stands in for what the leader would answer.
                    let RegistryMessage::SnapshotRead {
                        read,
                        through,
                        at_least,
                        offset,
                        max_bytes,
                    } = message
                    else {
                        if let Some(to) = both.iter_mut().find(|e| e.node() == Some(to)) {
                            to.deliver(now, link_from(NODES[at], &message), message);
                        }
                        continue;
                    };
                    reads += 1;
                    assert!(read > 1_000, "an earlier process used that");
                    let wanted = Wanted {
                        read,
                        through,
                        at_least,
                        offset,
                        max_bytes,
                    };
                    let latest = || Some(snapshot.clone());
                    let part = Offer::default().answer(now, &wanted, latest);
                    both[1].deliver(now, link_from(NODES[0], &part), part);
                }
            }
        }
        let [_, voter] = both;
        assert!(reads > 0, "{what}: it never asked");
        let went_on = voter.registry().applied() >= Some(snapshot.through);
        assert_eq!(went_on, fits, "{what}");
    }
}

/// How many bytes wait for the first voter after one message for which
/// `is_it` was sent to it, over links that repeat whatever they may. Before
/// it arrives the voter `restarts` or not.
fn bytes_that_wait(is_it: fn(&RegistryMessage) -> bool, repeated: u32, restarts: bool) -> usize {
    let voter = NodeId(1);
    let mut network = cluster(3, 1, 4, 5);
    network.boot_all();
    network.set_weather(Weather {
        repeated,
        ..Weather::default()
    });
    network.lose_if(move |to, _, _, _| to == voter);
    network.pass(SECOND / 100);
    let (tell, sent) = mpsc::channel();
    let mut is_first = true;
    network.lose_if(move |to, _, message, _| {
        let passes = to != voter || is_first && is_it(message);
        if to == voter && passes {
            is_first = false;
            let _ = tell.send(());
        }
        !passes
    });
    network.delay_by(move |to, _, _, _| (to == voter).then_some(SECOND / 2));
    let now = network.now();
    let other = network.registry(NodeId(2)).expect("running");
    other.read_barrier(now);
    assert!(network.wait(LONG, |_| sent.try_recv().is_ok()));
    if restarts {
        network.crash(voter);
        network.restart(voter).expect("opens");
    }
    let until = network.now() + SECOND;
    network.stand_still(voter, until);
    network.pass(SECOND * 3 / 4);
    network.inbox(voter).waiting_bytes()
}

#[test]
fn a_link_brings_a_message_once_and_to_no_later_process() {
    type Kind = fn(&RegistryMessage) -> bool;
    let probe: Kind = |m| matches!(m, RegistryMessage::Probe(_));
    let answer: Kind = |m| matches!(m, RegistryMessage::ProbeSeen(_));
    let consensus: Kind = |m| matches!(m, RegistryMessage::Consensus(_));
    for (what, is_it) in [
        ("probe", probe),
        ("answer", answer),
        ("consensus", consensus),
    ] {
        let once = bytes_that_wait(is_it, 0, false);
        assert!(once > 0, "{what}");
        // Consensus has to bear more than the links do.
        let bears = usize::from(what == "consensus");
        let twice = bytes_that_wait(is_it, 100, false);
        assert_eq!(twice, once * (1 + bears), "{what}");
        let later = bytes_that_wait(is_it, 0, true);
        assert_eq!(later, once * bears, "{what}");
    }
}

#[test]
fn an_answer_goes_only_to_the_process_that_asked() {
    let voter = NodeId(1);
    for restarts in [false, true] {
        let mut network = cluster(3, 1, 4, 5);
        network.boot_all();
        network.lose_if(move |to, _, _, _| to == voter);
        network.pass(SECOND / 100);
        network
            .lose_if(move |to, _, m, _| to == voter && !matches!(m, RegistryMessage::ProbeSeen(_)));
        let (tell, asked) = mpsc::channel();
        network.delay_by(move |_, origin, message, _| {
            let asks = matches!(message, RegistryMessage::Probe(_)) && origin.peer.node == voter;
            asks.then(|| {
                let _ = tell.send(());
                SECOND / 2
            })
        });
        assert!(network.wait(LONG, |_| asked.try_recv().is_ok()));
        // The question is still on its way.
        if restarts {
            network.crash(voter);
            network.restart(voter).expect("opens");
        }
        let until = network.now() + SECOND;
        network.stand_still(voter, until);
        network.pass(SECOND * 3 / 4);
        let waits = network.inbox(voter).waiting_bytes();
        assert_eq!(waits > 0, !restarts, "{waits} bytes");
    }
}

#[test]
fn a_node_without_a_vote_rehearses_on_what_it_has_applied() {
    let mut network = cluster(3, 1, 2, 5);
    network.boot_all();
    network.level();
    let (voter, other) = (NodeId(1), NodeId(4));
    let drain = |network: &mut Cluster| Command::Drain {
        by: ADMIN,
        node: NodeId(2),
        expect: network.view(voter).nodes[&NodeId(2)].changed,
        force: false,
    };
    let rehearse = |network: &mut Cluster, node, command| {
        let registry = network.registry(node).expect("running");
        let request = registry.rehearse(command);
        match network.answer(node, request) {
            Some(RegistryEvent::Rehearsed { slot, outcome, .. }) => (slot, outcome),
            answer => panic!("{node}: {answer:?}"),
        }
    };
    // It needs nobody else for that, and says of when its answer is.
    for node in [1, 2, 3].map(NodeId) {
        network.cut(node, other);
    }
    let command = drain(&mut network);
    let seen = network.view(other).applied;
    let (slot, outcome) = rehearse(&mut network, other, command.clone());
    assert_eq!(slot, seen);
    let changed = Slot(seen.0 + 1);
    assert_eq!(outcome, Ok(Applied::Drain { changed }));
    network.submit(voter, command.clone()).expect("drains");
    let (slot, outcome) = rehearse(&mut network, other, command.clone());
    assert_eq!((slot, outcome.is_ok()), (seen, true), "it lags");
    network.heal();
    network.catch_up(other);
    let current = network.view(other).nodes[&NodeId(2)].changed;
    let (slot, outcome) = rehearse(&mut network, other, command);
    assert!(slot >= current);
    assert_eq!(outcome, Ok(Applied::Drain { changed: current }));
}
