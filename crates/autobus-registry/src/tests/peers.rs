//! What nodes do for each other: proposals, boots, snapshots and the lead.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use autobus_core::codec::Decode;
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{
    HaltReason, RegistryClient, RegistryEvent, SettingsChange, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;

use super::cluster::{Cluster, LONG, cluster};
use super::moves::set_config;
use super::network::{Sent, direct, engines, link_from};
use super::*;
use crate::Weather;
use crate::dials::HOST_WAIT;
use crate::engine::{Engine, Seat};
use crate::testing::disk::{Memory, aftermaths};
use crate::testing::network::Group;
use crate::transfer::Snapshot;

const SECOND: Duration = Duration::from_secs(1);
/// The first node without a vote behind three voters.
const OTHER: NodeId = NodeId(4);
/// Enough for a snapshot of more than two full parts.
const SHARDS: u32 = 4_608;

fn cut_off(network: &mut Cluster, node: NodeId) {
    for other in network.nodes().collect::<Vec<_>>() {
        network.cut(other, node);
    }
}

/// Whether `node` went on from a snapshot since the last time.
fn has_installed(network: &mut Cluster, node: NodeId) -> bool {
    let events = network.events(node);
    let mut events = events.iter();
    events.any(|event| matches!(event, RegistryEvent::Applied { changed, .. } if changed.all))
}

#[test]
fn nodes_without_a_vote_take_part_like_any_other() {
    for (voters, others) in [(1, 1), (1, 2), (3, 2)] {
        let mut network = cluster(voters, others, 4, 1);
        network.boot_all();
        let nodes = network.up();
        for node in nodes.iter().copied() {
            let incarnation = Incarnation {
                generation: GENERATION,
                node,
                boot_slot: network.view(node).nodes[&node].boot.expect("booted"),
            };
            let asked = network.now();
            let outcome = network.submit(node, Command::Down { incarnation });
            assert!(outcome.is_ok(), "{node} of {voters}+{others}: {outcome:?}");
            // It does not wait until it would ask for news anyway.
            let took = network.now().saturating_since(asked);
            assert!(took < SECOND / 20, "{node} of {voters}+{others}: {took:?}");
            assert!(!network.view(node).nodes[&node].up);
            network.catch_up(*nodes.last().expect("a node"));
            network.level();
        }
        // The first boot of a node replaces nobody.
        assert_eq!(network.probes, 0);
    }
}

/// One voter and two nodes without a vote, by themselves.
struct Desk {
    voter: Engine<Memory>,
    other: Engine<Memory>,
    sent: Sent,
}

impl Desk {
    fn new() -> Self {
        let sent = Sent::default();
        let nodes = vec![plain_node(), plain_node()];
        let [voter, other, _] = engines(&sent, Vec::new(), nodes).map(|(_, engine)| engine);
        Self { voter, other, sent }
    }

    /// Hands `payload` over and returns what comes back at once.
    fn relay(
        engine: &mut Engine<Memory>,
        sent: &Sent,
        peer: PeerId,
        id: ProposalId,
        payload: Vec<u8>,
    ) -> Option<Result<Slot, RelayRefusal>> {
        let origin = Origin {
            peer,
            class: LinkClass::Control,
            dialed: false,
            link: 7,
        };
        let proposal = payload.into();
        engine.deliver(
            MonoTime::ZERO,
            origin,
            RegistryMessage::Relay { id, proposal },
        );
        let mut events = Vec::new();
        engine.run(MonoTime::ZERO, &mut events).expect("goes on");
        sent.take(peer.node)
            .into_iter()
            .find_map(|message| match message {
                RegistryMessage::Relayed { id: of, result } if of == id => Some(result),
                _ => None,
            })
    }
}

fn proposal(seq: u64, from: Option<Incarnation>, commands: Vec<Command>) -> Proposal {
    Proposal {
        version: 1,
        id: ProposalId { seq, ..ID },
        from,
        commands,
    }
}

fn first_boot(node: u64) -> Command {
    Command::Boot {
        generation: GENERATION,
        node: NodeId(node),
        expected_prev: None,
        nonce: [node as u8; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    }
}

#[test]
fn a_voter_proposes_only_what_the_sender_may_say() {
    let mut desk = Desk::new();
    let peer = |node, boot| PeerId {
        node: NodeId(node),
        boot,
    };
    let mut relay = |peer, id, payload| Desk::relay(&mut desk.voter, &desk.sent, peer, id, payload);
    let tick = || Command::Tick {
        base_seq: 0,
        delta_ms: 10,
    };

    let refused = Some(Err(RelayRefusal::WrongSender));
    let bootless = [
        (
            "the boot of another node",
            proposal(1, None, vec![first_boot(3)]),
        ),
        ("a tick of nobody", proposal(2, None, vec![tick()])),
        (
            "more than a boot",
            proposal(3, None, vec![first_boot(2), tick()]),
        ),
        ("nothing", proposal(4, None, Vec::new())),
    ];
    for (what, proposal) in bootless {
        let answer = relay(peer(2, None), proposal.id, proposal.to_bytes());
        assert_eq!(answer, refused, "{what}");
    }
    let boot = proposal(5, None, vec![first_boot(2)]);
    let booted = Some(Slot(1));
    assert_eq!(relay(peer(2, booted), boot.id, boot.to_bytes()), refused);
    assert_eq!(relay(peer(3, None), boot.id, boot.to_bytes()), refused);
    let answer = relay(peer(2, None), boot.id, boot.to_bytes());
    assert_eq!(answer, Some(Ok(Slot(1))));

    let sender = Incarnation {
        generation: GENERATION,
        node: NodeId(2),
        boot_slot: Slot(1),
    };
    let elsewhere = Incarnation {
        generation: GenerationId([0xee; 16]),
        ..sender
    };
    for (what, from, peer) in [
        ("another node", sender, peer(3, booted)),
        ("a process without a boot", sender, peer(2, None)),
        ("another boot", sender, peer(2, Some(Slot(9)))),
        ("another generation", elsewhere, peer(2, booted)),
    ] {
        let tick = proposal(6, Some(from), vec![tick()]);
        assert_eq!(relay(peer, tick.id, tick.to_bytes()), refused, "{what}");
    }
    let ticks = proposal(7, Some(sender), vec![tick()]);
    let other_name = ProposalId { seq: 8, ..ID };
    let peer = peer(2, booted);
    assert_eq!(relay(peer, other_name, ticks.to_bytes()), refused);
    assert_eq!(relay(peer, ticks.id, ticks.to_bytes()), Some(Ok(Slot(2))));

    // Asked again it names the same slot, and proposes nothing. The name
    // stays with what it was given to.
    assert_eq!(relay(peer, ticks.id, ticks.to_bytes()), Some(Ok(Slot(2))));
    let changed = proposal(7, Some(sender), vec![tick(), tick()]);
    let unknown = Some(Err(RelayRefusal::Unknown));
    assert_eq!(relay(peer, changed.id, changed.to_bytes()), unknown);
    let boots = proposal(9, Some(sender), vec![tick(), first_boot(3)]);
    assert_eq!(relay(peer, boots.id, boots.to_bytes()), refused);
    assert_eq!(relay(peer, other_name, vec![1, 2, 3]), unknown);
    assert_eq!(desk.voter.registry().applied(), Some(Slot(2)));
}

#[test]
fn a_voter_refuses_an_old_binary_and_others_refuse_everything() {
    let mut desk = Desk::new();
    let peer = PeerId {
        node: NodeId(3),
        boot: None,
    };
    let mut old = first_boot(3);
    if let Command::Boot {
        max_cluster_version,
        ..
    } = &mut old
    {
        *max_cluster_version = 0;
    }
    let old = proposal(1, None, vec![old]);
    let answer = Desk::relay(&mut desk.voter, &desk.sent, peer, old.id, old.to_bytes());
    let too_old = RelayRefusal::VersionTooOld { need: 1 };
    assert_eq!(answer, Some(Err(too_old)));
    let boot = proposal(2, None, vec![first_boot(3)]);
    let answer = Desk::relay(&mut desk.other, &desk.sent, peer, boot.id, boot.to_bytes());
    assert_eq!(answer, Some(Err(RelayRefusal::NotVoter)));
    assert_eq!(desk.voter.registry().applied(), Some(Slot(0)));
}

/// Its sender can have read of an update that the voter has yet to apply.
/// Before that slot the entry would stop every voter with the older binary.
#[test]
fn a_proposal_of_a_later_version_than_the_cluster_has_waits() {
    let sent = Sent::default();
    let (group, _) = Group::found(bootstrap(1, 1), Vec::new(), vec![plain_node()]).expect("valid");
    let outbox = Box::new(sent.clone());
    let mut seat = Seat::new(group.genesis.clone(), ReplicaId(1), [1; 32], outbox);
    seat.latest = SCHEMA_VERSION + 1;
    let mut voter = group.join(Memory::default(), seat).expect("joined");
    let peer = PeerId {
        node: NodeId(2),
        boot: None,
    };
    let now = proposal(1, None, vec![first_boot(2)]);
    let later = Proposal {
        version: SCHEMA_VERSION + 1,
        ..now.clone()
    };
    let mut relay =
        |sent: &Proposal, to: &Sent| Desk::relay(&mut voter, to, peer, sent.id, sent.to_bytes());
    assert_eq!(relay(&later, &sent), Some(Err(RelayRefusal::Busy)));
    assert_eq!(relay(&now, &sent), Some(Ok(Slot(1))));
}

#[test]
fn a_snapshot_names_the_version_that_it_needs_whatever_comes_with_it() {
    let mut desk = Desk::new();
    let peer = PeerId {
        node: NodeId(1),
        boot: None,
    };
    let boot = proposal(1, None, vec![first_boot(1)]);
    let answer = Desk::relay(&mut desk.voter, &desk.sent, peer, boot.id, boot.to_bytes());
    assert_eq!(answer, Some(Ok(Slot(1))));
    let ahead = desk.voter.export();
    let mut other = desk.other;
    let old = other.export();
    let mut bring = |through, state: &Bytes, core: &Bytes| {
        let snapshot = Snapshot {
            through,
            state: state.clone(),
            core: core.clone(),
        };
        other.bring(NodeId(1), snapshot);
        let result = other.run(MonoTime::ZERO, &mut Vec::new());
        (result, other.registry().applied())
    };

    let needed = SCHEMA_VERSION + 1;
    let later = |state: &Bytes| {
        let schema = needed.to_bytes();
        Bytes::from([&schema, &state[schema.len()..]].concat())
    };
    // Whoever takes the second for damage asks for it again without end.
    let unknown = Bytes::from_static(b"of another kind");
    let halt = (
        Err(HaltReason::UnsupportedVersion { needed }),
        Some(Slot(0)),
    );
    for core in [&ahead.core, &unknown] {
        assert_eq!(bring(ahead.through, &later(&ahead.state), core), halt);
    }
    // In a version that it knows, that is damage, and somebody else has one.
    // It has no use for one that does not lead any further.
    let same = (Ok(()), Some(Slot(0)));
    assert_eq!(bring(ahead.through, &ahead.state, &unknown), same);
    assert_eq!(bring(old.through, &later(&old.state), &old.core), same);
    let whole = bring(ahead.through, &ahead.state, &ahead.core);
    assert_eq!(whole, (Ok(()), Some(Slot(1))));
}

#[test]
fn a_snapshot_of_another_history_is_not_taken_and_told_of_once_for_each_node() {
    // The same node starts in the same slot of both, as two processes.
    let after = |nonce, nodes: &[u64]| {
        let mut desk = Desk::new();
        for node in nodes {
            let peer = PeerId {
                node: NodeId(*node),
                boot: None,
            };
            let mut boot = first_boot(*node);
            if let Command::Boot { nonce: own, .. } = &mut boot {
                *own = [nonce; 16];
            }
            let sent = proposal(*node, None, vec![boot]);
            let answer = Desk::relay(&mut desk.voter, &desk.sent, peer, sent.id, sent.to_bytes());
            assert_eq!(answer, Some(Ok(Slot(*node))));
        }
        desk.voter
    };
    let mut one = after(1, &[1]);
    let other = after(2, &[1, 2]);
    let mut bring = |from, snapshot| {
        one.bring(NodeId(from), snapshot);
        let mut events = Vec::new();
        one.run(MonoTime::ZERO, &mut events).expect("it goes on");
        events.retain(|event| matches!(event, RegistryEvent::OtherHistory { .. }));
        (format!("{events:?}"), one.registry().applied())
    };
    let told = |node| {
        let event = RegistryEvent::OtherHistory {
            node: NodeId(node),
            own: Slot(1),
            theirs: Slot(2),
        };
        (format!("{:?}", [event]), Some(Slot(1)))
    };
    let nothing = ("[]".to_owned(), Some(Slot(1)));
    assert_eq!(bring(2, other.export()), told(2));
    assert_eq!(bring(2, other.export()), nothing);
    assert_eq!(bring(3, other.export()), told(3));
    // One of the same history is taken without a word.
    let same = after(1, &[1, 2]);
    assert_eq!(bring(2, same.export()), ("[]".to_owned(), Some(Slot(2))));
}

#[test]
fn a_binary_that_is_too_old_stops_with_the_version_it_needs() {
    let mut network = cluster(3, 1, 4, 2);
    let mut command = network.boot_command(OTHER, 1);
    if let Command::Boot {
        max_cluster_version,
        ..
    } = &mut command
    {
        *max_cluster_version = 0;
    }
    network.send(OTHER, command);
    network.wait(LONG, |network| !network.is_up(OTHER));
    let events = network.events(OTHER);
    let needs = HaltReason::UnsupportedVersion { needed: 1 };
    assert!(
        matches!(events.last(), Some(RegistryEvent::Halted(reason)) if *reason == needs),
        "{events:?}"
    );
}

#[test]
fn a_boot_is_refused_while_the_process_it_replaces_still_answers() {
    // A voter goes through another one, too: it cannot tell by itself.
    for node in [NodeId(1), NodeId(2), OTHER] {
        let mut network = cluster(3, 1, 4, 3);
        network.boot_all();
        let first = network.view(node).nodes[&node].boot;
        network.crash(node);
        network.restart(node).expect("opens");
        network.twins.insert(node);
        network.catch_up(node);
        let command = network.boot_command(node, 9);
        let (asked, request) = (network.now(), network.send(node, command.clone()));
        let answer = network.answer(node, request);
        let running = |reason: &SubmitError| match reason {
            SubmitError::Running { boot } => Some(*boot) == first,
            _ => false,
        };
        assert!(
            matches!(&answer, Some(RegistryEvent::Refused { reason, .. }) if running(reason)),
            "{node}: {answer:?}"
        );
        let took = network.now().saturating_since(asked);
        assert!(
            took < SECOND,
            "{node}: only gave up, after {took:?}, {} probes",
            network.probes
        );
        network.pass(LONG);
        assert_eq!(network.view(node).nodes[&node].boot, first, "{node}");

        // Once it is gone the same request succeeds.
        network.twins.clear();
        let outcome = network.submit(node, command);
        assert!(outcome.is_ok(), "{node}: {outcome:?}");
        assert_eq!(network.probes, 2, "{node}");
    }
}

#[test]
fn a_boot_goes_on_when_nobody_can_say_whether_the_old_process_runs() {
    let mut network = cluster(3, 1, 4, 4);
    network.boot_all();
    for node in [NodeId(3), OTHER] {
        let first = network.view(node).nodes[&node].boot;
        network.crash(node);
        network.restart(node).expect("opens");
        // It may well run where no voter reaches it.
        network.twins.insert(node);
        network.refused.extend((1..=4).map(|by| (NodeId(by), node)));
        network.catch_up(node);
        let asked = network.now();
        let boot = network.boot(node, 9);
        let took = network.now().saturating_since(asked);
        assert!(
            Some(boot.boot_slot) > first && took < SECOND,
            "{node}: {took:?}"
        );
    }
    assert_eq!(network.probes, 2);
}

/// The hosts of the voters have no time to look for the process that a boot
/// replaces, and it still runs.
#[test]
fn a_boot_waits_as_long_as_no_voter_can_look_for_the_old_process() {
    let (mut network, first) = cluster_to_boot_again(3);
    network.twins.insert(OTHER);
    network.mute = true;
    let command = network.boot_command(OTHER, 9);
    let asked = network.now();
    let request = network.send(OTHER, command.clone());
    let answer = network.answer(OTHER, request);
    assert!(
        matches!(answer, Some(RegistryEvent::Unknown { .. })),
        "{answer:?}"
    );
    assert_eq!(network.now().saturating_since(asked), 10 * SECOND);
    network.pass(3 * LONG);
    network.catch_up(OTHER);
    assert_eq!(network.view(OTHER).nodes[&OTHER].boot, first);

    // Once they have time again it is found.
    network.mute = false;
    let request = network.send(OTHER, command);
    let answer = network.answer(OTHER, request);
    assert!(is_running(answer.as_ref()), "{answer:?}");
}

/// The new process gives every request up after ten seconds. The first one is
/// decided all the same, and the one that it makes after that returns what the
/// first one did.
#[test]
fn a_boot_gets_through_although_the_hosts_take_longer_than_its_process_waits() {
    for seconds in [12, 17, 23] {
        let (mut network, first) = cluster_to_boot_again(3);
        network.slow = seconds * SECOND;
        let asked = network.now();
        let boot = network.boot(OTHER, 9);
        let took = network.now().saturating_since(asked);
        assert!(Some(boot.boot_slot) > first);
        let limit = network.slow + 11 * SECOND;
        assert!(took >= network.slow && took < limit, "{took:?}");
        assert_eq!(network.view(OTHER).nodes[&OTHER].boot, Some(boot.boot_slot));
    }
}

/// Has a node count as gone after `node_timeout_ms`, and waits until all know.
fn set_timeout(network: &mut Cluster, node_timeout_ms: u64) {
    let change = SettingsChange {
        node_timeout_ms: Some(node_timeout_ms),
        store_timeout_ms: Some(node_timeout_ms / 2),
        liveness_interval_ms: Some(node_timeout_ms / 10),
        ..SettingsChange::default()
    };
    let first = NodeId(1);
    let expect = network.view(first).cluster.configured;
    let outcome = network.submit(first, set_config(expect, change, false));
    assert!(outcome.is_ok(), "{outcome:?}");
    let all_know = |network: &mut Cluster| {
        let up = network.up().into_iter();
        let mut settings = up.map(|node| network.view(node).cluster.settings.clone());
        settings.all(|settings| settings.node_timeout_ms == node_timeout_ms)
    };
    assert!(network.wait(SECOND, all_know));
}

#[test]
fn what_waits_already_goes_by_the_timeout_as_it_is_now() {
    // Five seconds are the timeout when it begins to wait. Consensus asks
    // again after round times, and that must not be what ends the wait.
    for (timeout, boots) in [(1_537, false), (1_537, true), (9_013, false), (9_013, true)] {
        let mut network = cluster(3, 0, 4, 5);
        network.boot_all();
        let node = NodeId(3);
        if boots {
            network.crash(node);
            network.restart(node).expect("opens");
        }
        // It hears the others and nobody hears it, so nothing that it asks
        // for gets done.
        for other in [1, 2].map(NodeId) {
            network.cut(node, other);
        }
        // Each at a time of its own, at which nothing else is due.
        network.pass(Duration::from_micros(7_001));
        let command = if boots {
            network.boot_command(node, 9)
        } else {
            network.tick(node)
        };
        let proposed = (network.now(), network.send(node, command));
        network.pass(Duration::from_micros(7_001));
        let now = network.now();
        let registry = network.registry(node).expect("running");
        let barrier = (now, registry.read_barrier(now));
        network.pass(SECOND / 2);
        set_timeout(&mut network, timeout);
        let timeout = Duration::from_millis(timeout);
        // The voter that takes a boot may have to wait itself.
        let times = if boots { 2 } else { 1 };
        let mut waits = [(proposed, timeout * times), (barrier, timeout)];
        waits.sort_by_key(|((asked, _), wait)| *asked + *wait);
        for ((asked, request), expected) in waits {
            let answer = network.answer(node, request);
            assert!(
                matches!(answer, Some(RegistryEvent::Unknown { .. })),
                "{answer:?}"
            );
            // To the moment, whatever else wakes it.
            assert_eq!(network.now().saturating_since(asked), expected);
        }
    }
}

/// A cluster in which a new process of [`OTHER`] is about to replace the one
/// that has booted, and the slot of that boot.
fn cluster_to_boot_again(seed: u64) -> (Cluster, Option<Slot>) {
    let mut network = cluster(3, 1, 4, seed);
    network.boot_all();
    let first = network.view(OTHER).nodes[&OTHER].boot;
    network.crash(OTHER);
    network.restart(OTHER).expect("opens");
    network.catch_up(OTHER);
    (network, first)
}

fn is_running(answer: Option<&RegistryEvent>) -> bool {
    let reason = match answer {
        Some(RegistryEvent::Refused { reason, .. }) => reason,
        _ => return false,
    };
    matches!(reason, SubmitError::Running { .. })
}

#[test]
fn a_refused_boot_does_not_come_back_through_a_voter_that_restarted() {
    let (mut network, first) = cluster_to_boot_again(3);
    network.twins.insert(OTHER);
    // If the link brings it twice, then once before and once after.
    network.set_weather(Weather {
        repeated: 100,
        ..Weather::default()
    });
    let late = network.now() + 3 * SECOND;
    let mut copies = 0;
    let (tell, voters) = mpsc::channel();
    network.delay_by(move |to, _, message, now| {
        if !matches!(message, RegistryMessage::Relay { .. }) {
            return None;
        }
        copies += 1;
        let _ = tell.send(to);
        (copies == 2).then(|| late.saturating_since(now))
    });
    let command = network.boot_command(OTHER, 9);
    let request = network.send(OTHER, command);
    let answer = network.answer(OTHER, request);
    assert!(is_running(answer.as_ref()), "{answer:?}");

    // Neither the voter that refused it nor the old process is there any
    // more to stop it.
    let voter = voters.try_iter().next().expect("one was asked");
    network.crash(voter);
    network.restart(voter).expect("opens");
    network.twins.clear();
    network.pass(LONG);
    network.catch_up(OTHER);
    assert_eq!(network.view(OTHER).nodes[&OTHER].boot, first);
}

/// The first voter takes longer than the new process waits, so that one asks
/// the next as well.
#[test]
fn a_boot_is_refused_although_more_than_one_voter_has_it() {
    let (mut network, first) = cluster_to_boot_again(3);
    network.twins.insert(OTHER);
    let (tell, voters) = mpsc::channel();
    network.delay_by(move |to, _, message, _| {
        if !matches!(message, RegistryMessage::Relay { .. }) {
            return None;
        }
        let is_first = tell.send(to).is_ok_and(|()| to == NodeId(1));
        is_first.then_some(3 * SECOND / 2)
    });
    let command = network.boot_command(OTHER, 9);
    let (asked, request) = (network.now(), network.send(OTHER, command));
    let answer = network.answer(OTHER, request);
    assert!(is_running(answer.as_ref()), "{answer:?}");
    let took = network.now().saturating_since(asked);
    assert!(took >= SECOND && took < 2 * SECOND, "{took:?}");
    assert!(voters.try_iter().count() > 1, "it asked only one");
    network.pass(LONG);
    assert_eq!(network.view(OTHER).nodes[&OTHER].boot, first);
}

/// One voter did not find the old process and another did. The new one ends,
/// and with it nobody runs as the node: the old one ends when it reads of the
/// boot. If both had to be sure first, a copy of a node could take over.
#[test]
fn a_boot_that_was_refused_can_still_be_decided() {
    let (mut network, first) = cluster_to_boot_again(3);
    network.set_weather(Weather {
        repeated: 100,
        ..Weather::default()
    });
    let late = network.now() + 6 * SECOND;
    let mut copies = 0;
    network.delay_by(move |_, _, message, now| {
        if !matches!(message, RegistryMessage::Relay { .. }) {
            return None;
        }
        copies += 1;
        (copies == 2).then(|| late.saturating_since(now))
    });
    // The voter that is asked puts it to consensus and gets no majority.
    let voters = [1, 2, 3].map(NodeId);
    for (from, to) in voters.iter().flat_map(|a| voters.map(|b| (*a, b))) {
        network.cut(from, to);
    }
    let command = network.boot_command(OTHER, 9);
    let request = network.send(OTHER, command);
    network.pass(SECOND / 10);
    assert_eq!(network.probes, 1);
    // By the time that it hears of anything the voter has forgotten that,
    // and would find the old process now.
    let until = network.now() + 6 * SECOND + SECOND / 2;
    network.stand_still(OTHER, until);
    network.twins.insert(OTHER);
    let answer = network.answer(OTHER, request);
    network.heal();
    network.pass(LONG);
    network.catch_up(OTHER);
    let boot = network.view(OTHER).nodes[&OTHER].boot;
    assert!(boot > first, "nothing was left to decide");
    assert!(is_running(answer.as_ref()), "{answer:?}, and then {boot:?}");
}

/// Boots the voters, and leaves the first boot of the last node for later.
fn boot_voters(network: &mut Cluster) {
    for node in [1, 2, 3] {
        network.boot(NodeId(node), node);
    }
    network.catch_up(OTHER);
    network.level();
}

#[test]
fn the_first_outcome_counts_when_several_voters_propose_the_same() {
    let mut network = cluster(3, 1, 4, 5);
    boot_voters(&mut network);
    let before = network.state(NodeId(1)).applied().expect("a slot");
    // It is heard by everyone and hears nobody, so it asks one voter after
    // the other.
    cut_off(&mut network, OTHER);
    let command = network.boot_command(OTHER, 4);
    let request = network.send(OTHER, command);
    network.pass(3 * SECOND + SECOND / 2);
    let after = network.state(NodeId(1)).applied().expect("a slot");
    assert!(after.0 >= before.0 + 3, "{before} to {after}: no copies");
    network.heal();
    match network.answer(OTHER, request) {
        Some(RegistryEvent::Completed { slot, outcomes, .. }) => {
            assert_eq!(slot, Slot(before.0 + 1), "the slot of a copy");
            assert!(
                matches!(&outcomes[..], [Ok(Applied::Boot { incarnation })] if incarnation.boot_slot == slot),
                "{outcomes:?}"
            );
        }
        other => panic!("{other:?}"),
    }
    network.level();
}

#[test]
fn what_a_snapshot_hides_is_in_the_state_unless_it_was_a_boot() {
    for (node, boots) in [(NodeId(3), false), (OTHER, false), (OTHER, true)] {
        let mut network = cluster(3, 1, 4, 6);
        boot_voters(&mut network);
        if node == OTHER && !boots {
            network.boot(OTHER, 4);
            network.level();
        }
        network.compact_after(2, 0);
        cut_off(&mut network, node);
        let command = if boots {
            network.boot_command(OTHER, 4)
        } else {
            network.tick(node)
        };
        let next = network.state(NodeId(1)).next_slot();
        let (asked, request) = (network.now(), network.send(node, command));
        network.pass(SECOND / 10);
        for _ in 0..4 {
            let command = network.tick(NodeId(1));
            network.submit(NodeId(1), command).expect("applies");
        }
        network.heal();
        let answer = network.answer(node, request);
        let is_right = match &answer {
            Some(RegistryEvent::Unknown { .. }) => boots,
            Some(RegistryEvent::Completed { slot, outcomes, .. }) => {
                // Only a voter may advance the time.
                let ticks = outcomes == &[Err(Rejected::NotPermitted)] || node != OTHER;
                !boots && *slot == next && ticks
            }
            _ => false,
        };
        assert!(is_right, "{node}: {answer:?}, not in {next}");
        assert!(network.now() < asked + 5 * SECOND, "{node}: only gave up");
        assert!(has_installed(&mut network, node), "{node}");
        // It was accepted all the same.
        network.catch_up(node);
        network.level();
        let view = network.view(node);
        assert!(view.nodes[&node].up);
        assert_eq!(view.time_ms, if node == OTHER { 40 } else { 50 });
    }
}

#[test]
fn what_had_not_left_before_a_snapshot_came_goes_on() {
    let mut network = cluster(3, 1, 4, 6);
    network.boot_all();
    network.compact_after(2, 0);
    cut_off(&mut network, OTHER);
    for other in [1, 2, 3].map(NodeId) {
        network.cut(OTHER, other);
    }
    let incarnation = Incarnation {
        generation: GENERATION,
        node: OTHER,
        boot_slot: network.view(OTHER).nodes[&OTHER].boot.expect("booted"),
    };
    let request = network.send(OTHER, Command::Down { incarnation });
    network.pass(SECOND / 10);
    for _ in 0..4 {
        let command = network.tick(NodeId(1));
        network.submit(NodeId(1), command).expect("applies");
    }
    let hidden = network.state(NodeId(1)).applied().expect("a slot");
    network.heal();
    let answer = network.answer(OTHER, request);
    assert!(
        matches!(&answer, Some(RegistryEvent::Completed { slot, outcomes, .. })
            if *slot > hidden && outcomes[0].is_ok()),
        "{answer:?}, not after {hidden}"
    );
    assert!(has_installed(&mut network, OTHER));
}

/// The incarnation of the second node of a desk, once it has booted there.
fn boot_second(desk: &mut Desk) -> (Incarnation, PeerId) {
    let mut peer = PeerId {
        node: NodeId(2),
        boot: None,
    };
    let boot = proposal(0, None, vec![first_boot(2)]);
    let answer = Desk::relay(&mut desk.voter, &desk.sent, peer, boot.id, boot.to_bytes());
    let Some(Ok(boot_slot)) = answer else {
        panic!("{answer:?}");
    };
    peer.boot = Some(boot_slot);
    let incarnation = Incarnation {
        generation: GENERATION,
        node: NodeId(2),
        boot_slot,
    };
    (incarnation, peer)
}

/// Bans `incarnation` in the state of `engine`.
fn ban(engine: &mut Engine<Memory>, incarnation: Incarnation) {
    engine.edit(|state| {
        let node = state.nodes.get_mut(&incarnation.node).expect("a node");
        node.banned.insert(incarnation);
        node.up = false;
    });
}

#[test]
fn a_banned_boot_is_not_served_and_the_next_process_is() {
    let mut desk = Desk::new();
    let (second, peer) = boot_second(&mut desk);
    let read = RegistryMessage::SnapshotRead {
        read: 1,
        through: None,
        at_least: Slot(0),
        offset: 0,
        max_bytes: 100,
    };
    let reads = |desk: &mut Desk, peer| {
        let origin = Origin {
            peer,
            ..link_from(peer.node, &read)
        };
        let (_, answers) = told(desk, MonoTime::ZERO, origin, read.clone());
        !answers.is_empty()
    };
    let relays = |desk: &mut Desk, peer, seq, from| {
        let tick = Command::Tick {
            base_seq: 0,
            delta_ms: 10,
        };
        let tick = proposal(seq, Some(from), vec![tick]);
        let payload = tick.to_bytes();
        Desk::relay(&mut desk.voter, &desk.sent, peer, tick.id, payload)
    };
    assert!(reads(&mut desk, peer));
    assert!(relays(&mut desk, peer, 5, second).is_some());

    ban(&mut desk.voter, second);
    let applied = desk.voter.registry().applied();
    assert!(!reads(&mut desk, peer));
    assert_eq!(relays(&mut desk, peer, 6, second), None);
    assert_eq!(desk.voter.registry().applied(), applied);

    // A process that has no boot yet catches up and boots.
    let fresh = PeerId { boot: None, ..peer };
    assert!(reads(&mut desk, fresh));
    let boot = next_boot(7, 9, second.boot_slot);
    let origin = Origin {
        peer: fresh,
        ..link_from(peer.node, &boot)
    };
    let (events, _) = told(&mut desk, MonoTime::ZERO, origin, boot);
    let probe = probe_in(&events).expect("it looks for the old process");
    desk.voter.probed(MonoTime::ZERO, probe, None);
    let mut events = Vec::new();
    let goes_on = desk.voter.run(MonoTime::ZERO, &mut events);
    goes_on.expect("goes on");
    let answers = results(&desk.sent.take(peer.node));
    let [Ok(boot_slot)] = answers[..] else {
        panic!("{answers:?}");
    };
    let next = Incarnation {
        boot_slot,
        ..second
    };
    let peer = PeerId {
        boot: Some(boot_slot),
        ..peer
    };
    assert!(reads(&mut desk, peer));
    assert!(relays(&mut desk, peer, 8, next).is_some());
}

#[test]
fn two_senders_can_use_the_same_name() {
    let mut desk = Desk::new();
    let (second, peer) = boot_second(&mut desk);
    let third = PeerId {
        node: NodeId(3),
        boot: None,
    };
    let own = Command::Down {
        incarnation: second,
    };
    let downs = proposal(5, Some(second), vec![own]);
    let boots = proposal(5, None, vec![first_boot(3)]);
    let mut relay = |peer, proposal: &Proposal| {
        let payload = proposal.to_bytes();
        Desk::relay(&mut desk.voter, &desk.sent, peer, proposal.id, payload)
    };
    assert_eq!(relay(peer, &downs), Some(Ok(Slot(2))));
    assert_eq!(relay(third, &boots), Some(Ok(Slot(3))));
    // Neither learns anything of what the other did.
    let refused = Some(Err(RelayRefusal::WrongSender));
    assert_eq!(relay(third, &downs), refused);
    assert_eq!(relay(peer, &boots), refused);
    assert_eq!(relay(peer, &downs), Some(Ok(Slot(2))));
    assert_eq!(desk.voter.registry().applied(), Some(Slot(3)));
}

/// What a voter reports and answers after it got `message` on `origin`.
fn told(
    desk: &mut Desk,
    now: MonoTime,
    origin: Origin,
    message: RegistryMessage,
) -> (Vec<RegistryEvent>, Vec<RegistryMessage>) {
    let mut events = Vec::new();
    desk.voter.deliver(now, origin, message);
    desk.voter.run(now, &mut events).expect("goes on");
    (events, desk.sent.take(origin.peer.node))
}

/// The probe that `events` ask for.
fn probe_in(events: &[RegistryEvent]) -> Option<u64> {
    events.iter().find_map(|event| match event {
        RegistryEvent::ProbeNode { probe, .. } => Some(*probe),
        _ => None,
    })
}

/// The boot of a process of the second node that replaces `replaced`.
fn next_boot(seq: u64, nonce: u8, replaced: Slot) -> RegistryMessage {
    let mut command = first_boot(2);
    if let Command::Boot {
        nonce: of,
        expected_prev,
        ..
    } = &mut command
    {
        (*of, *expected_prev) = ([nonce; 16], Some(replaced));
    }
    let mut proposal = proposal(seq, None, vec![command]);
    proposal.id.process = [nonce; 16];
    RegistryMessage::Relay {
        id: proposal.id,
        proposal: proposal.to_bytes().into(),
    }
}

fn results(messages: &[RegistryMessage]) -> Vec<Result<Slot, RelayRefusal>> {
    let results = messages.iter().filter_map(|message| match message {
        RegistryMessage::Relayed { result, .. } => Some(*result),
        _ => None,
    });
    results.collect()
}

#[test]
fn a_refused_boot_stays_refused_when_a_copy_comes_later() {
    let mut desk = Desk::new();
    let (second, _) = boot_second(&mut desk);
    let (first, now) = (second.boot_slot, MonoTime::ZERO);
    let applied = desk.voter.registry().applied();
    let asks = PeerId {
        node: NodeId(2),
        boot: None,
    };
    let runs = PeerId {
        boot: Some(first),
        ..asks
    };
    let from = |peer, message: &RegistryMessage| Origin {
        peer,
        ..link_from(NodeId(2), message)
    };
    let boot = next_boot(1, 7, first);
    let (events, answers) = told(&mut desk, now, from(asks, &boot), boot.clone());
    let probe = probe_in(&events).expect("somebody may still run");
    assert_eq!(results(&answers), []);
    desk.voter.probed(now, probe, Some(runs));
    let running = Err(RelayRefusal::Running { boot: first });
    assert_eq!(results(&desk.sent.take(NodeId(2))), [running]);

    // The process that it was to replace is gone by the time of the copy,
    // and nobody asks for that any more.
    for second in [1, 100, 10_000] {
        let now = now + second * SECOND;
        let (events, answers) = told(&mut desk, now, from(asks, &boot), boot.clone());
        assert_eq!(probe_in(&events), None);
        assert_eq!(results(&answers), [running]);
    }
    assert_eq!(desk.voter.registry().applied(), applied);

    // Whoever asks again gets in.
    let again = next_boot(2, 7, first);
    let now = desk.voter.now();
    let (events, _) = told(&mut desk, now, from(asks, &again), again.clone());
    let probe = probe_in(&events).expect("asks again");
    desk.voter.probed(now, probe, None);
    desk.voter.run(now, &mut Vec::new()).expect("goes on");
    let slot = desk.voter.registry().applied().expect("a slot");
    assert_eq!(results(&desk.sent.take(NodeId(2))), [Ok(slot)]);
    assert_eq!(
        results(&told(&mut desk, now, from(asks, &boot), boot).1),
        [Ok(Slot(slot.0 + 1))]
    );
    let view = desk.voter.registry().view().expect("a cluster");
    assert_eq!(
        view.nodes[&NodeId(2)].boot,
        Some(slot),
        "a copy of an old one"
    );
}

/// Its host is slow, and what it has not said shows nothing of another node.
#[test]
fn a_voter_gives_a_boot_back_if_its_host_never_says_who_answers() {
    let asks = PeerId {
        node: NodeId(2),
        boot: None,
    };
    let from = |message: &RegistryMessage| Origin {
        peer: asks,
        ..link_from(NodeId(2), message)
    };
    let mut desk = Desk::new();
    let (second, _) = boot_second(&mut desk);
    let applied = desk.voter.registry().applied();
    let start = desk.voter.now();
    let boot = next_boot(1, 7, second.boot_slot);
    let (events, _) = told(&mut desk, start, from(&boot), boot.clone());
    let probe = probe_in(&events).expect("somebody may still run");
    let end = start + HOST_WAIT;
    assert!(desk.voter.deadline().is_some_and(|at| at <= end));
    for quarters in 1..100 {
        let now = start + quarters * SECOND / 4;
        desk.voter.run(now, &mut Vec::new()).expect("goes on");
        assert_eq!(results(&desk.sent.take(NodeId(2))), [], "at {now:?}");
    }
    desk.voter.run(end, &mut Vec::new()).expect("goes on");
    let busy = Err(RelayRefusal::Busy);
    assert_eq!(results(&desk.sent.take(NodeId(2))), [busy]);
    // Now it is too late to let it through.
    desk.voter.probed(end, probe, None);
    desk.voter.run(end, &mut Vec::new()).expect("goes on");
    assert_eq!(desk.voter.registry().applied(), applied);

    // Whoever asks again gets in, although the answer waits for two rounds of
    // ten seconds and the host tried for three.
    let (events, answers) = told(&mut desk, end, from(&boot), boot);
    assert_eq!(results(&answers), []);
    let probe = probe_in(&events).expect("it asks again");
    let late = end + 23 * SECOND;
    desk.voter.probed(late, probe, None);
    desk.voter.run(late, &mut Vec::new()).expect("goes on");
    let slot = desk.voter.registry().applied().expect("a slot");
    assert_eq!(results(&desk.sent.take(NodeId(2))), [Ok(slot)]);
}

#[test]
fn a_boot_is_refused_also_if_that_cannot_be_kept() {
    let mut desk = Desk::new();
    let (second, _) = boot_second(&mut desk);
    let (first, now) = (second.boot_slot, MonoTime::ZERO);
    let runs = PeerId {
        node: NodeId(2),
        boot: Some(first),
    };
    let running = RelayRefusal::Running { boot: first };
    for process in 0..=256_u32 {
        let RegistryMessage::Relay { mut id, proposal } = next_boot(1, 7, first) else {
            panic!("a relay");
        };
        id.process[..4].copy_from_slice(&process.to_le_bytes());
        let mut proposal = Proposal::from_slice(&proposal).expect("a proposal");
        proposal.id = id;
        let proposal = proposal.to_bytes().into();
        let boot = RegistryMessage::Relay { id, proposal };
        let origin = link_from(NodeId(2), &boot);
        let (events, _) = told(&mut desk, now, origin, boot);
        let probe = probe_in(&events).expect("somebody may still run");
        desk.voter.probed(now, probe, Some(runs));
        let answer = results(&desk.sent.take(NodeId(2)));
        assert_eq!(answer, [Err(running)], "{process}");
    }
}

#[test]
fn a_late_turn_neither_asks_again_nor_answers() {
    for late in [false, true] {
        let mut desk = Desk::new();
        let mut events = Vec::new();
        let boot = proposal(1, None, vec![first_boot(2)]);
        desk.other
            .request(MonoTime::ZERO, direct(1, &boot), &mut events);
        desk.other.run(MonoTime::ZERO, &mut events).expect("asks");
        let relays = |sent: &Sent| {
            let messages = sent.take(NodeId(1));
            let relays = messages.iter();
            relays
                .filter(|m| matches!(m, RegistryMessage::Relay { .. }))
                .count()
        };
        assert_eq!(relays(&desk.sent), 1);
        let now = MonoTime::ZERO + if late { 5 * SECOND } else { 4 * SECOND };
        desk.other.run(now, &mut events).expect("goes on");
        assert_eq!(relays(&desk.sent), usize::from(!late));
        let given_up = events
            .iter()
            .any(|event| matches!(event, RegistryEvent::Unknown { .. }));
        assert_eq!(given_up, late, "{events:?}");
    }
}

#[test]
fn only_the_sender_of_a_boot_gets_to_hear_of_it() {
    let mut desk = Desk::new();
    let (second, _) = boot_second(&mut desk);
    let (first, now) = (second.boot_slot, MonoTime::ZERO);
    let link = |node: u64, boot, message: &RegistryMessage| Origin {
        peer: PeerId {
            node: NodeId(node),
            boot,
        },
        ..link_from(NodeId(node), message)
    };
    let boot = next_boot(1, 7, first);
    let (events, _) = told(&mut desk, now, link(2, None, &boot), boot.clone());
    let probe = probe_in(&events).expect("somebody may still run");
    // Another node repeats it, and so does the process that is probed.
    let refused = Err(RelayRefusal::WrongSender);
    for origin in [link(3, None, &boot), link(2, Some(first), &boot)] {
        let (events, answers) = told(&mut desk, now, origin, boot.clone());
        assert_eq!(
            (probe_in(&events), results(&answers)),
            (None, vec![refused])
        );
    }
    // The answer still counts for the node that was asked about.
    let runs = PeerId {
        node: NodeId(2),
        boot: Some(first),
    };
    desk.voter.probed(now, probe, Some(runs));
    let running = Err(RelayRefusal::Running { boot: first });
    assert_eq!(results(&desk.sent.take(NodeId(2))), [running]);
    assert_eq!(results(&desk.sent.take(NodeId(3))), []);
}

#[test]
fn a_voter_that_has_not_read_of_the_old_boot_looks_for_nobody() {
    let mut desk = Desk::new();
    let now = MonoTime::ZERO;
    let third = PeerId {
        node: NodeId(3),
        boot: None,
    };
    let late = |boot: &RegistryMessage| Origin {
        peer: PeerId {
            node: NodeId(2),
            boot: None,
        },
        ..link_from(NodeId(2), boot)
    };
    // It knows of no boot of the second node, and then of an earlier one.
    let boot = next_boot(1, 7, Slot(5));
    let busy = Err(RelayRefusal::Busy);
    let (events, answers) = told(&mut desk, now, late(&boot), boot.clone());
    assert_eq!((probe_in(&events), results(&answers)), (None, vec![busy]));
    let (second, _) = boot_second(&mut desk);
    let (events, answers) = told(&mut desk, now, late(&boot), boot);
    assert_eq!((probe_in(&events), results(&answers)), (None, vec![busy]));

    // One that was replaced since is no reason to look for anybody. It is
    // rejected where it applies.
    let next = next_boot(2, 8, second.boot_slot);
    let (events, _) = told(&mut desk, now, late(&next), next);
    let probe = probe_in(&events).expect("somebody may still run");
    let other = proposal(1, None, vec![first_boot(3)]);
    Desk::relay(
        &mut desk.voter,
        &desk.sent,
        third,
        other.id,
        other.to_bytes(),
    );
    // Two nodes can have booted in the same slot.
    let same_slot = PeerId {
        boot: Some(second.boot_slot),
        ..third
    };
    desk.voter.probed(now, probe, Some(same_slot));
    desk.voter.run(now, &mut Vec::new()).expect("goes on");
    let current = desk.voter.registry().applied().expect("a slot");
    assert_eq!(results(&desk.sent.take(NodeId(2))), [Ok(current)]);
    let stale = next_boot(3, 9, second.boot_slot);
    let (events, answers) = told(&mut desk, now, late(&stale), stale);
    assert_eq!(probe_in(&events), None);
    assert_eq!(results(&answers), [Ok(Slot(current.0 + 1))]);
    let view = desk.voter.registry().view().expect("a cluster");
    assert_eq!(view.nodes[&NodeId(2)].boot, Some(current));
}

#[test]
fn a_message_counts_only_on_the_link_it_belongs_on() {
    let mut desk = Desk::new();
    let (now, node) = (MonoTime::ZERO, NodeId(3));
    let boot = proposal(1, None, vec![first_boot(3)]);
    let messages = [
        RegistryMessage::Relay {
            id: boot.id,
            proposal: boot.to_bytes().into(),
        },
        RegistryMessage::SnapshotRead {
            read: 1,
            through: None,
            at_least: Slot(0),
            offset: 0,
            max_bytes: 100,
        },
    ];
    for message in messages {
        let right = link_from(node, &message);
        for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
            for dialed in [false, true] {
                let origin = Origin {
                    class,
                    dialed,
                    ..right
                };
                let (_, answers) = told(&mut desk, now, origin, message.clone());
                assert_eq!(answers.is_empty(), origin != right, "{origin:?}");
            }
        }
    }
}

#[test]
fn a_snapshot_from_elsewhere_ends_the_wait_of_an_older_one() {
    let node = NodeId(3);
    // One of these ends while a snapshot of its own waits for its lag.
    for before in 0..7 {
        let mut network = cluster(3, 0, 4, 8);
        network.compact_after(4, 3);
        network.boot_all();
        let ticks = |network: &mut Cluster, count: u32| {
            for _ in 0..count {
                let command = network.tick(NodeId(1));
                network.submit(NodeId(1), command).expect("applies");
            }
        };
        ticks(&mut network, before);
        network.level();
        cut_off(&mut network, node);
        ticks(&mut network, 15);
        network.heal();
        network.catch_up(node);
        assert!(has_installed(&mut network, node), "{before}");
        ticks(&mut network, 9);
        network.catch_up(node);
        network.level();
        assert!(network.is_up(node), "{before}");
        network.crash(node);
        network.restart(node).expect("opens");
        network.catch_up(node);
        network.level();
    }
}

/// Leaves `node` behind by more than the others still have in their logs.
fn fall_behind(network: &mut Cluster, node: NodeId) {
    network.crash(node);
    for _ in 0..8 {
        let command = network.tick(NodeId(1));
        network.submit(NodeId(1), command).expect("applies");
    }
}

/// Has `node` read a snapshot from a node that goes away meanwhile.
fn lose_the_source(node: NodeId) {
    let mut network = cluster(3, 1, SHARDS, 7);
    network.boot_all();
    let parts = network.state(node).snapshot().len() / (512 << 10);
    assert!(parts >= 2, "{parts} full parts");
    network.compact_after(3, 0);
    fall_behind(&mut network, node);
    network.restart(node).expect("opens");
    network.wait(LONG, |network| network.snapshot_from().is_some());
    let source = network.snapshot_from().expect("a snapshot on its way");
    network.crash(source);
    let applied = network.state(node).applied();
    network.catch_up(node);
    assert!(has_installed(&mut network, node));
    network.level();
    assert!(network.state(node).applied() > applied);
    network.restart(source).expect("opens");
    network.catch_up(source);
    network.level();
}

#[test]
fn a_voter_that_fell_behind_reads_a_snapshot_whoever_goes_away() {
    lose_the_source(NodeId(3));
}

#[test]
fn a_node_without_a_vote_does_so_too() {
    lose_the_source(OTHER);
}

#[test]
fn a_snapshot_arrives_over_a_bad_network() {
    let mut network = cluster(3, 1, SHARDS, 8);
    network.boot_all();
    network.compact_after(3, 0);
    fall_behind(&mut network, OTHER);
    network.set_weather(Weather {
        delay: (Duration::ZERO, Duration::from_millis(300)),
        lost: 20,
        repeated: 30,
    });
    network.restart(OTHER).expect("opens");
    let installed = network.wait(3 * LONG, |network| has_installed(network, OTHER));
    assert!(installed);
    network.set_weather(Weather::default());
    network.catch_up(OTHER);
    network.level();
}

/// Has `node` install a snapshot with a disk that fails at `operation`.
fn install_with_failure(node: NodeId, operation: usize) -> Cluster {
    let mut network = cluster(3, 1, 4, 9);
    network.boot_all();
    network.compact_after(3, 0);
    fall_behind(&mut network, node);
    network.restart(node).expect("opens");
    let disk = network.disk(node);
    {
        let mut disk = disk.disk();
        disk.fail_at = Some(disk.operations + operation);
    }
    network.wait(LONG, |network| {
        !network.is_up(node) || has_installed(network, node)
    });
    network.pass(SECOND);
    network
}

/// Returns whether anything failed.
fn fail_an_install(node: NodeId, operation: usize) -> bool {
    let network = install_with_failure(node, operation);
    if network.is_up(node) {
        return false;
    }
    for (what, disk) in aftermaths(&network.disk(node).disk()) {
        let mut network = install_with_failure(node, operation);
        network.crash(node);
        network.set_disk(node, disk);
        let context = format!("{node}, operation {operation}, {what}");
        let restarted = network.restart(node);
        restarted.unwrap_or_else(|error| panic!("{context}: {error}"));
        network.catch_up(node);
        network.level();
        assert_eq!(network.view(node).time_ms, 80, "{context}");
    }
    true
}

#[test]
fn no_failed_operation_while_a_snapshot_is_installed_leaves_a_node_behind() {
    for node in [NodeId(3), OTHER] {
        let next = AtomicUsize::new(0);
        let failed: usize = std::thread::scope(|scope| {
            let work = || {
                let operations = std::iter::repeat_with(|| next.fetch_add(1, Ordering::Relaxed));
                operations
                    .take_while(|operation| fail_an_install(node, *operation))
                    .count()
            };
            let workers: Vec<_> = (0..4).map(|_| scope.spawn(work)).collect();
            let joined = workers.into_iter().map(|worker| worker.join());
            joined.map(|failed| failed.expect("no worker failed")).sum()
        });
        // A new snapshot file, its rename and the log that follows it.
        assert!(failed >= 6, "{node}: {failed} operations");
    }
}

fn leads(network: &mut Cluster, node: NodeId) -> Option<bool> {
    let events = network.events(node).into_iter();
    let leads = events.filter_map(|event| match event {
        RegistryEvent::Leads(leads) => Some(leads),
        _ => None,
    });
    leads.last()
}

#[test]
fn the_next_voter_leads_when_the_first_is_silent() {
    let [first, second, third] = [1, 2, 3].map(NodeId);
    let mut network = cluster(3, 1, 4, 10);
    network.boot_all();
    // What nobody says is that the first one leads.
    let told = [first, second, third, OTHER].map(|node| leads(&mut network, node));
    assert_eq!(told, [None, Some(false), Some(false), Some(false)]);

    network.crash(first);
    let crashed = network.now();
    let mut took_over = None;
    for _ in 0..8 {
        let command = network.tick(second);
        network.submit(second, command).expect("applies");
        network.pass(SECOND);
        if let Some(leads) = leads(&mut network, second) {
            assert!(leads && took_over.is_none());
            took_over = Some(network.now().saturating_since(crashed));
        }
        assert_eq!(leads(&mut network, third), None);
        assert_eq!(leads(&mut network, OTHER), None);
    }
    let took_over = took_over.expect("nobody leads");
    assert!(
        (5 * SECOND..7 * SECOND).contains(&took_over),
        "{took_over:?}"
    );

    network.restart(first).expect("opens");
    network.boot(first, 9);
    network.pass(SECOND);
    // It was down until it booted.
    assert_eq!(leads(&mut network, first), Some(true));
    assert_eq!(leads(&mut network, second), Some(false));
}

#[test]
fn a_voter_that_stood_still_does_not_lead_for_that() {
    let [first, second, third] = [1, 2, 3].map(NodeId);
    let mut network = cluster(3, 1, 4, 10);
    network.boot_all();
    // The second voter leads for a while, and goes on to in consensus. So the
    // first one shows only by its heartbeats that it is back.
    network.crash(first);
    for _ in 0..8 {
        let command = network.tick(second);
        network.submit(second, command).expect("applies");
        network.pass(SECOND);
    }
    network.restart(first).expect("opens");
    network.boot(first, 9);
    network.pass(SECOND);
    for node in [second, third] {
        assert_eq!(leads(&mut network, node), Some(false), "{node}");
    }

    // Never for so long that it is reported.
    for _ in 0..5 {
        let until = network.now() + 3 * SECOND;
        network.stand_still(second, until);
        network.pass(6 * SECOND);
        for node in [second, third] {
            assert_eq!(leads(&mut network, node), None, "{node}");
        }
    }
}

#[test]
fn a_voter_that_has_yet_to_boot_leads_while_it_speaks() {
    let [first, second, third] = [1, 2, 3].map(NodeId);
    let mut network = cluster(3, 0, 4, 15);
    // All that shows a voter then is what it asks of consensus.
    let mut others_that_lead = |speaks: NodeId, others: &[NodeId]| {
        let mut lead = BTreeSet::new();
        for _ in 0..10 {
            let now = network.now();
            let registry = network.registry(speaks).expect("running");
            registry.read_barrier(now);
            network.pass(SECOND);
            let is_led = |other: &&NodeId| leads(&mut network, **other) == Some(true);
            lead.extend(others.iter().filter(is_led).copied());
        }
        network.crash(speaks);
        lead
    };
    assert_eq!(others_that_lead(first, &[second, third]), [].into());
    assert_eq!(others_that_lead(second, &[third]), [].into());
    network.pass(LONG);
    assert_eq!(leads(&mut network, third), Some(true));
}

#[test]
fn a_voter_that_was_never_asked_says_nothing_about_a_probe() {
    let mut network = cluster(1, 1, 4, 11);
    network.boot_all();
    let registry = network.registry(NodeId(1)).expect("running");
    registry.probed(77, None);
    network.pass(SECOND);
    network.level();
}
