//! Nodes that fall silent in a running cluster, and what the others make of
//! it.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::mpsc;
use std::time::Duration;

use autobus_core::id::Paths;
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{HaltReason, RegistryEvent};
use autobus_core::wire::{Health, RegistryMessage};

use super::cluster::{Cluster, LONG, cluster, cluster_of};
use super::commands::shortest;
use super::metrics::shown;
use super::moves::{limits, set_config};
use super::voters::{Lone, lone_voter};
use super::*;
use crate::testing::Weather;

const SECOND: Duration = Duration::from_secs(1);
const FIRST: NodeId = NodeId(1);
const OTHER: NodeId = NodeId(4);
const BOTH: Paths = Paths::HEARTBEAT.union(Paths::PROBE);
const ALL: Paths = BOTH.union(Paths::FRESH_DIAL);

/// Three voters and as many `others` as asked for, all of them well.
fn healthy(others: usize, seed: u64) -> Cluster {
    let mut network = cluster(3, others, 4, seed);
    network.boot_all();
    network.pass(3 * SECOND);
    assert_well(&mut network);
    network
}

fn assert_well(network: &mut Cluster) {
    for node in network.up() {
        for (id, seen) in network.view(node).nodes.iter() {
            assert!(seen.up && seen.suspected_by.is_empty(), "{id}: {seen:?}");
        }
    }
}

/// Waits until `node` is up or not, as the voters that run see it, and
/// returns how long that took.
fn until(network: &mut Cluster, node: NodeId, up: bool) -> Duration {
    let start = network.now();
    let voters = network.view(FIRST).cluster.voters.clone();
    let mut observers = network.up();
    observers.retain(|id| voters.contains(&ReplicaId(id.0 as u32)));
    let done = network.wait(LONG, |network| {
        let mut all = observers.iter();
        all.all(|observer| network.view(*observer).nodes[&node].up == up)
    });
    assert!(done, "{node} is not {}", if up { "up" } else { "down" });
    network.now().saturating_since(start)
}

/// Who reports `node`, and which paths.
fn reports(network: &mut Cluster, node: NodeId) -> Vec<(u64, Paths)> {
    let view = network.view(FIRST);
    let reports = view.nodes[&node].suspected_by.iter();
    reports.map(|(voter, s)| (voter.0, s.failed)).collect()
}

fn seats(network: &mut Cluster, node: NodeId) -> usize {
    let view = network.view(FIRST);
    let open = view.shards.iter().filter_map(|shard| shard.current());
    open.filter(|epoch| epoch.sequencer.node == node || epoch.replica(node).is_some())
        .count()
}

#[test]
fn a_node_that_dies_goes_down_and_comes_back_with_its_next_boot() {
    for node in [1, 3, 5].map(NodeId) {
        let mut network = healthy(2, 1);
        assert!(seats(&mut network, node) > 0);
        network.crash(node);
        let observer = NodeId(2);
        let start = network.now();
        let down = |network: &mut Cluster| !network.view(observer).nodes[&node].up;
        assert!(network.wait(LONG, down), "{node}");
        let took = network.now().saturating_since(start);
        assert!((4 * SECOND..7 * SECOND).contains(&took), "{took:?}");
        // In that same slot the others took over what it held.
        let view = network.view(observer);
        for shard in &view.shards {
            let epoch = shard.current().expect("four nodes are enough");
            assert!(epoch.sequencer.node != node && epoch.replica(node).is_none());
        }
        network.pass(LONG);
        assert!(down(&mut network), "nothing was heard of it");
        network.restart(node).expect("opens");
        network.pass(LONG);
        assert!(down(&mut network), "it has not booted");
        network.boot(node, 50);
        network.pass(LONG);
        assert_well(&mut network);
    }
}

#[test]
fn either_path_that_fails_takes_a_node_down_for_as_long() {
    type Lost = fn(NodeId, NodeId, &RegistryMessage) -> bool;
    let cases: [(Lost, Paths); 4] = [
        (
            |from, _, message| from == OTHER && matches!(message, RegistryMessage::Heartbeat(_)),
            Paths::HEARTBEAT,
        ),
        (
            |_, to, message| to == OTHER && matches!(message, RegistryMessage::Probe(_)),
            Paths::PROBE,
        ),
        (
            |from, _, message| from == OTHER && matches!(message, RegistryMessage::ProbeSeen(_)),
            Paths::PROBE,
        ),
        (
            |from, _, _| from == OTHER,
            Paths::HEARTBEAT.union(Paths::PROBE),
        ),
    ];
    for (index, (lost, failed)) in cases.into_iter().enumerate() {
        let mut network = healthy(2, 2);
        let boot = network.boot_of(OTHER);
        network.lose_if(move |to, origin, message, _| lost(origin.peer.node, to, message));
        let took = until(&mut network, OTHER, false);
        assert!(
            (4 * SECOND..7 * SECOND).contains(&took),
            "{index}: {took:?}"
        );
        network.pass(3 * SECOND);
        let all = [1, 2, 3].map(|voter| (voter, failed));
        assert_eq!(reports(&mut network, OTHER), all, "{index}");
        assert_eq!(seats(&mut network, OTHER), 0);
        // As long as it can follow the registry it learns of it itself.
        let knows = !network.view(OTHER).nodes[&OTHER].up;
        assert_eq!(knows, index < 3, "{index}");

        network.lose_if(|_, _, _, _| false);
        let took = until(&mut network, OTHER, true);
        assert!(took < 3 * SECOND, "{index}: {took:?}");
        network.pass(3 * SECOND);
        assert_well(&mut network);
        assert_eq!(network.boot_of(OTHER), boot, "without a new boot");
    }
}

#[test]
fn an_answer_that_is_lost_is_no_sign_of_a_dead_node() {
    // The node sees that its heartbeats are not answered. For the voters
    // they arrive.
    let mut network = healthy(2, 3);
    network.lose_if(|_, _, message, _| matches!(message, RegistryMessage::HeartbeatSeen(_)));
    network.pass(LONG);
    assert_well(&mut network);
}

#[test]
fn a_voter_that_alone_cannot_reach_a_node_takes_nobody_down() {
    let mut network = healthy(2, 4);
    network.cut(FIRST, OTHER);
    network.cut(OTHER, FIRST);
    network.pass(LONG);
    assert_eq!(reports(&mut network, OTHER), [(1, ALL)]);
    assert!(network.view(FIRST).nodes[&OTHER].up);
    assert!(seats(&mut network, OTHER) > 0);
    network.heal();
    network.pass(3 * SECOND);
    assert_well(&mut network);
}

#[test]
fn voters_that_were_cut_off_from_each_other_report_nobody() {
    for split in [
        // Everybody from everybody.
        &[1, 2, 3, 4, 5][..],
        // The first voter from all the others.
        &[1],
    ] {
        let mut network = healthy(2, 5);
        network.events(NodeId(2));
        let nodes: Vec<_> = network.nodes().collect();
        for a in split.iter().copied().map(NodeId) {
            for b in nodes.iter().copied().filter(|b| *b != a) {
                network.cut(a, b);
                network.cut(b, a);
            }
        }
        network.pass(LONG);
        network.heal();
        network.pass(LONG);
        assert_well(&mut network);
        // The first voter never says that the others were silent.
        let mut accused = Vec::new();
        for event in network.events(NodeId(2)) {
            if let RegistryEvent::Applied { view, .. } = event {
                for (id, node) in view.nodes.iter() {
                    let by_first = node.suspected_by.contains_key(&FIRST);
                    accused.extend((by_first || split.len() > 1 && !node.up).then_some(*id));
                }
            }
        }
        assert_eq!(accused, [], "{split:?}");
    }
}

#[test]
fn a_dead_node_stays_down_while_voters_start_again() {
    let mut network = healthy(2, 6);
    network.crash(OTHER);
    until(&mut network, OTHER, false);
    for (voter, nonce) in [1, 2, 3].map(NodeId).into_iter().zip(60..) {
        network.crash(voter);
        network.restart(voter).expect("opens");
        network.boot(voter, nonce);
        for _ in 0..20 {
            network.pass(SECOND / 2);
            assert!(!network.view(voter).nodes[&OTHER].up);
        }
    }
    network.restart(OTHER).expect("opens");
    network.boot(OTHER, 70);
    network.pass(3 * SECOND);
    assert_well(&mut network);
}

#[test]
fn a_node_that_one_voter_cannot_reach_is_up_once_there_are_three() {
    let mut network = cluster(1, 3, 4, 7);
    network.boot_all();
    network.lose_if(|to, origin, message, _| {
        let probed = matches!(message, RegistryMessage::Probe(_));
        probed && (origin.peer.node, to) == (FIRST, OTHER)
    });
    until(&mut network, OTHER, false);
    let command = Command::Promote {
        by: ADMIN,
        expect: Slot(0),
        nodes: vec![NodeId(2), NodeId(3)],
    };
    network.submit(FIRST, command).expect("recorded");
    let begun = network.wait(LONG, |network| {
        let view = network.view(FIRST);
        let voters = view.cluster.voters.len();
        assert!(view.nodes[&OTHER].up == (voters == 3), "with {voters}");
        if voters == 1 {
            let command = network.tick(FIRST);
            network.send(FIRST, command);
            network.pass(SECOND / 10);
        }
        voters == 3
    });
    assert!(begun);
    // The new voters hear it.
    network.pass(LONG);
    let view = network.view(FIRST);
    assert!(view.nodes[&OTHER].up);
    assert_eq!(reports(&mut network, OTHER), [(1, Paths::PROBE)]);
}

#[test]
fn a_voter_that_is_down_does_not_lead_although_it_speaks() {
    let leads = |network: &mut Cluster| {
        [1, 2, 3].map(|node| {
            let events = network.events(NodeId(node)).into_iter();
            let leads = events.filter_map(|event| match event {
                RegistryEvent::Leads(leads) => Some(leads),
                _ => None,
            });
            leads.last()
        })
    };
    let mut network = healthy(1, 8);
    leads(&mut network);
    // Consensus still hears from it.
    network.lose_if(|_, origin, message, _| {
        origin.peer.node == FIRST && matches!(message, RegistryMessage::Heartbeat(_))
    });
    until(&mut network, FIRST, false);
    network.pass(SECOND);
    assert_eq!(leads(&mut network), [Some(false), Some(true), None]);
    network.pass(LONG);
    assert_eq!(leads(&mut network), [None; 3]);
    network.lose_if(|_, _, _, _| false);
    until(&mut network, FIRST, true);
    network.pass(SECOND);
    assert_eq!(leads(&mut network), [Some(true), Some(false), None]);
}

/// What `node` found out about the state of others, and why it halted.
fn differences(network: &mut Cluster, node: u64) -> (Vec<u64>, Option<HaltReason>) {
    let (mut told, mut halted) = (Vec::new(), None);
    for event in network.events(NodeId(node)) {
        match event {
            RegistryEvent::DigestDiffers { node, own, theirs } => {
                assert_eq!((own.through, theirs.through), (Slot(1_023), Slot(1_023)));
                assert_ne!(own.sha256, theirs.sha256);
                told.push(node.0);
            }
            RegistryEvent::Halted(reason) => halted = Some(reason),
            _ => {}
        }
    }
    told.sort_unstable();
    (told, halted)
}

#[test]
fn a_node_that_differs_from_most_voters_stops_and_otherwise_goes_on() {
    let mut network = damaged(&[NodeId(3), OTHER]);
    // The third voter hears of nobody but the first.
    let (second, third) = (NodeId(2), NodeId(3));
    for (a, b) in [(second, third), (OTHER, third)] {
        network.cut(a, b);
        network.cut(b, a);
    }
    tick_through(&mut network, 1_023);
    network.pass(LONG);
    let mismatch = Some(HaltReason::DigestMismatch);
    assert_eq!(differences(&mut network, 3), (vec![1], None));
    // Without a vote it is measured by the voters all the same.
    let (told, halted) = differences(&mut network, 4);
    assert_eq!((told, halted), (vec![1, 2], mismatch));
    let (told, halted) = differences(&mut network, 1);
    assert!(told.contains(&3) && !told.contains(&2) && halted.is_none());

    network.heal();
    network.pass(LONG);
    assert_eq!(differences(&mut network, 3), (vec![2], mismatch));
    assert_eq!(differences(&mut network, 1), (vec![], None));
    let command = network.tick(FIRST);
    network.submit(FIRST, command).expect("two voters go on");
}

/// Whether `message` says how a node is.
fn is_health(message: &RegistryMessage) -> bool {
    matches!(
        message,
        RegistryMessage::Heartbeat(_)
            | RegistryMessage::HeartbeatSeen(_)
            | RegistryMessage::Probe(_)
            | RegistryMessage::ProbeSeen(_)
    )
}

/// Three voters and one node that does not vote, on their second boot. The
/// states of the `damaged` ones differ from the others and from each other.
pub(super) fn damaged(damaged: &[NodeId]) -> Cluster {
    let mut network = cluster(3, 1, 1, 9);
    boot_uncompared(&mut network);
    for (node, weight) in damaged.iter().zip(7..) {
        damage(&mut network, *node, weight);
    }
    network
}

/// Boots all four nodes and lets their states differ from now on.
fn boot_uncompared(network: &mut Cluster) {
    network.compare_no_more();
    for (node, nonce) in [1, 2, 3, 4].map(NodeId).into_iter().zip(1..) {
        network.crash(node);
        network.restart(node).expect("opens");
        network.boot(node, nonce);
    }
    network.catch_up(FIRST);
}

fn damage(network: &mut Cluster, node: NodeId, weight: u32) {
    network.edit(node, |state| {
        state.nodes.get_mut(&FIRST).expect("a node").weight = weight;
    });
}

pub(super) fn tick_through(network: &mut Cluster, slot: u64) {
    while network.view(FIRST).applied < Slot(slot) {
        let command = network.tick(FIRST);
        network.submit(FIRST, command).expect("applies");
    }
}

#[test]
fn a_node_that_gets_to_a_slot_last_sees_all_that_differ_there() {
    let mut network = damaged(&[OTHER]);
    // It hears of the digests of the voters long before it has its own.
    network.lose_if(|to, _, message, _| to == OTHER && !is_health(message));
    tick_through(&mut network, 1_023);
    network.pass(3 * SECOND);
    assert_eq!(differences(&mut network, 4), (vec![], None));
    network.lose_if(|to, _, message, _| to == OTHER && is_health(message));
    network.pass(LONG);
    let mismatch = Some(HaltReason::DigestMismatch);
    assert_eq!(differences(&mut network, 4), (vec![1, 2, 3], mismatch));
    assert_eq!(shown(&mut network, 4).get("digests_differ_total"), 3);
}

#[test]
fn a_message_from_before_a_slot_takes_no_difference_back() {
    let mut network = damaged(&[OTHER]);
    // Of the voters it gets the probes of two, and one answer of the first,
    // from before the slot, that takes a minute.
    let from_first = |origin: Origin, message: &RegistryMessage| {
        let is_answer = matches!(message, RegistryMessage::HeartbeatSeen(_));
        is_answer && origin.peer.node == FIRST
    };
    let minute = 60 * SECOND;
    let arrives = network.now() + minute;
    network.delay_by(move |to, origin, message, _| {
        (to == OTHER && from_first(origin, message)).then_some(minute)
    });
    let mut answers = 0;
    network.lose_if(move |to, origin, message, _| {
        answers += u32::from(to == OTHER && from_first(origin, message));
        let is_probe = matches!(message, RegistryMessage::Probe(_));
        let is_heard = is_probe && origin.peer.node != NodeId(3);
        let is_the_answer = from_first(origin, message) && answers == 1;
        to == OTHER && !is_heard && !is_the_answer
    });
    network.pass(2 * SECOND);
    assert!(network.view(FIRST).applied < Slot(1_000));
    tick_through(&mut network, 1_023);
    network.pass(3 * SECOND);
    assert!(network.now() < arrives);

    // From then on it hears nothing but the slots that it is behind.
    network.lose_if(|to, _, _, _| to == OTHER);
    network.pass(minute);
    assert_eq!(differences(&mut network, 4), (vec![], None));
    network.lose_if(|to, _, message, _| to == OTHER && is_health(message));
    network.pass(LONG);
    let mismatch = Some(HaltReason::DigestMismatch);
    assert_eq!(differences(&mut network, 4), (vec![1, 2], mismatch));
}

#[test]
fn a_voter_goes_on_when_the_one_that_differed_started_again() {
    let (second, third) = (NodeId(2), NodeId(3));
    let mut network = damaged(&[second]);
    network.cut(FIRST, third);
    network.cut(second, third);
    network.cut(OTHER, third);
    tick_through(&mut network, 1_023);
    network.pass(3 * SECOND);
    assert_eq!(differences(&mut network, 1), (vec![2], None));

    // The log of the second one is good. The third one is damaged only now,
    // and is the first of the two that is heard again.
    damage(&mut network, third, 9);
    network.crash(second);
    network.lose_if(move |to, origin, message, _| {
        let from = origin.peer.node;
        to == FIRST && is_health(message) && (from == second || from == third)
    });
    network.heal();
    network.restart(second).expect("opens");
    network.boot(second, 20);
    network.catch_up(third);
    let boot = network.boot_of(second);
    assert_eq!(network.view(FIRST).nodes[&second].boot, boot);
    network.lose_if(move |to, origin, message, _| {
        to == FIRST && is_health(message) && origin.peer.node == second
    });
    network.pass(3 * SECOND);
    assert_eq!(differences(&mut network, 1), (vec![3], None));
    network.lose_if(|_, _, _, _| false);
    network.pass(LONG);
    assert_eq!(differences(&mut network, 1), (vec![], None));
    let mismatch = Some(HaltReason::DigestMismatch);
    assert_eq!(differences(&mut network, 3).1, mismatch);
}

#[test]
fn a_change_waits_for_a_node_that_fell_behind_since_it_spoke() {
    let mut network = healthy(2, 11);
    let voters = [1, 2, 3].map(NodeId);
    for voter in voters {
        let later = network.now() + 10 * LONG;
        network.hold_change(voter, later);
    }
    let command = Command::Promote {
        by: ADMIN,
        expect: Slot(0),
        nodes: vec![OTHER],
    };
    network.submit(FIRST, command).expect("recorded");
    network.pass(2 * SECOND);
    for voter in voters {
        network.cut(voter, OTHER);
        network.cut(OTHER, voter);
    }
    let last = network.view(OTHER).applied;
    tick_through(&mut network, last.0 + 80);
    for voter in voters {
        let now = network.now();
        network.hold_change(voter, now);
    }
    let effective = |network: &mut Cluster| {
        let command = network.tick(FIRST);
        network.submit(FIRST, command).expect("applies");
        let view = network.view(FIRST);
        assert!(view.nodes[&OTHER].up, "not silent for long enough yet");
        let change = view.cluster.change.as_ref();
        change.is_none_or(|change| change.effective.is_some())
    };
    for _ in 0..5 {
        assert!(!effective(&mut network));
        network.pass(SECOND / 5);
    }
    network.heal();
    network.pass(2 * SECOND);
    assert!(effective(&mut network));
}

#[test]
fn a_node_is_answered_only_when_it_speaks_for_itself() {
    let (memory, rig) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    assert!(engine.pass(SECOND / 2));
    let third = rig.incarnation(3);
    let earlier = Incarnation {
        boot_slot: Slot(third.boot_slot.0 - 1),
        ..third
    };
    let origin = Origin {
        peer: PeerId {
            node: third.node,
            boot: Some(third.boot_slot),
        },
        class: LinkClass::Control,
        dialed: false,
        link: 0,
    };
    for (from, expected) in [
        (third, &["heartbeat 77", "probe 77"][..]),
        (rig.incarnation(2), &[]),
        (earlier, &[]),
    ] {
        engine.sent.clear();
        for message in [RegistryMessage::Heartbeat, RegistryMessage::Probe] {
            let health = Health {
                from,
                round: 77,
                applied: Slot(0),
                digests: Vec::new(),
            };
            let now = engine.now();
            engine.deliver(now, origin, message(health));
        }
        engine.go_on().expect("goes on");
        let sent = engine.sent.of(third.node).into_iter();
        let answers = sent.filter_map(|message| match message {
            RegistryMessage::HeartbeatSeen(health) => Some(format!("heartbeat {}", health.round)),
            RegistryMessage::ProbeSeen(health) => Some(format!("probe {}", health.round)),
            _ => None,
        });
        assert_eq!(answers.collect::<Vec<_>>(), expected, "{from:?}");
    }
}

#[test]
fn a_banned_boot_is_not_answered() {
    let (memory, rig) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    assert!(engine.pass(SECOND / 2));
    let third = rig.incarnation(3);
    let next = Incarnation {
        boot_slot: Slot(third.boot_slot.0 + 1),
        ..third
    };
    let answers = |engine: &mut Lone, from: Incarnation| {
        engine.sent.clear();
        for message in [RegistryMessage::Heartbeat, RegistryMessage::Probe] {
            let origin = Origin {
                peer: PeerId {
                    node: from.node,
                    boot: Some(from.boot_slot),
                },
                class: LinkClass::Control,
                dialed: false,
                link: 0,
            };
            let health = Health {
                from,
                round: 77,
                applied: Slot(0),
                digests: Vec::new(),
            };
            let now = engine.now();
            engine.deliver(now, origin, message(health));
        }
        engine.go_on().expect("goes on");
        engine.sent.of(from.node).len()
    };
    assert_eq!(answers(&mut engine, third), 2);
    engine.edit(|state| {
        let node = state.nodes.get_mut(&third.node).expect("a node");
        node.banned.insert(third);
        node.up = false;
    });
    assert_eq!(answers(&mut engine, third), 0);
    assert_eq!(answers(&mut engine, next), 2);
}

/// The first epoch of the only shard and a node that has no part in it.
fn owned(network: &mut Cluster) -> (EpochView, NodeId) {
    let view = network.view(FIRST);
    let epoch = view.shards[0].current().expect("assigned").clone();
    let mut nodes = view.nodes.keys().copied();
    let spare = nodes.find(|node| epoch.replica(*node).is_none() && epoch.sequencer.node != *node);
    (epoch, spare.expect("one more node than owners"))
}

/// Has the sequencer of `epoch` ask for another one.
fn reseat(network: &mut Cluster, epoch: &EpochView) {
    let command = Command::Reseat {
        key: epoch.key,
        sequencer: epoch.sequencer,
        timed_out: Vec::new(),
        committed: offset(0),
        durable: Vec::new(),
        unreleased_bytes: 0,
    };
    let node = epoch.sequencer.node;
    network.submit(node, command).expect("superseded");
}

fn abandon(epoch: &EpochView) -> Command {
    Command::AbandonEpoch {
        request_id: [7; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    }
}

#[test]
fn what_a_banned_boot_said_comes_too_late_to_stop_a_voter() {
    let mut network = cluster(4, 0, 1, 9);
    boot_uncompared(&mut network);
    let (epoch, survivor) = owned(&mut network);
    let owners = epoch.replicas.iter().map(|owner| owner.node);
    let owners = owners.collect::<Vec<_>>();
    // All of them are damaged in the same way, so that they agree.
    for owner in &owners {
        damage(&mut network, *owner, 7);
    }
    let last = owners[2];
    // What the last one says from that slot on takes its time.
    network.delay_by(move |to, origin, message, _| {
        let (RegistryMessage::Heartbeat(health)
        | RegistryMessage::HeartbeatSeen(health)
        | RegistryMessage::Probe(health)
        | RegistryMessage::ProbeSeen(health)) = message
        else {
            return None;
        };
        let is_late = (origin.peer.node, to) == (last, survivor) && !health.digests.is_empty();
        is_late.then_some(3 * SECOND)
    });
    tick_through(&mut network, 1_023);
    let mut told = Vec::new();
    let both = network.wait(LONG, |network| {
        let (more, halted) = differences(network, survivor.0);
        assert_eq!(halted, None);
        told.extend(more);
        told.len() == 2
    });
    assert!(both && !told.contains(&last.0), "{told:?}");

    reseat(&mut network, &epoch);
    let command = abandon(&epoch);
    network.submit(survivor, command).expect("abandoned");
    network.pass(LONG);
    assert_eq!(differences(&mut network, survivor.0), (vec![], None));
    assert!(network.is_up(survivor));
}

#[test]
fn only_voters_ask_and_only_they_are_told() {
    let mut network = healthy(2, 10);
    let sent = Rc::new(RefCell::new(Vec::new()));
    let log = sent.clone();
    network.lose_if(move |to, origin, message, _| {
        let kind = match message {
            RegistryMessage::Heartbeat(_) => "heartbeat",
            RegistryMessage::HeartbeatSeen(_) => "heartbeat seen",
            RegistryMessage::Probe(_) => "probe",
            RegistryMessage::ProbeSeen(_) => "probe seen",
            _ => return false,
        };
        log.borrow_mut().push((kind, origin.peer.node.0, to.0));
        false
    });
    network.pass(10 * SECOND);
    let sent = sent.borrow();
    let count = |kind, from, to| sent.iter().filter(|s| **s == (kind, from, to)).count();
    for (from, to) in (1..=5).flat_map(|from| (1..=5).map(move |to| (from, to))) {
        let to_voter = if from != to && to <= 3 { 9..=11 } else { 0..=0 };
        let by_voter = if from != to && from <= 3 {
            9..=11
        } else {
            0..=0
        };
        for (kind, back, expected) in [
            ("heartbeat", "heartbeat seen", to_voter),
            ("probe", "probe seen", by_voter),
        ] {
            for sent in [count(kind, from, to), count(back, to, from)] {
                assert!(expected.contains(&sent), "{kind} {from} to {to}: {sent}");
            }
        }
    }
}

#[test]
fn nobody_votes_who_is_down_although_the_leader_hears_it() {
    let mut network = healthy(2, 11);
    for voter in [1, 2, 3].map(NodeId) {
        let later = network.now() + 10 * LONG;
        network.hold_change(voter, later);
    }
    let command = Command::Promote {
        by: ADMIN,
        expect: Slot(0),
        nodes: vec![OTHER],
    };
    network.submit(FIRST, command).expect("recorded");
    for voter in [2, 3].map(NodeId) {
        network.cut(OTHER, voter);
    }
    until(&mut network, OTHER, false);
    for voter in [1, 2, 3].map(NodeId) {
        let now = network.now();
        network.hold_change(voter, now);
    }
    let effective = |network: &mut Cluster| {
        let view = network.view(FIRST);
        let change = view.cluster.change.as_ref();
        change.map(|change| change.effective.is_some())
    };
    network.pass(LONG);
    assert_eq!(effective(&mut network), Some(false));
    network.heal();
    until(&mut network, OTHER, true);
    network.pass(2 * SECOND);
    assert_eq!(effective(&mut network), Some(true));
}

#[test]
fn a_cut_of_any_length_between_all_voters_takes_nobody_down() {
    for tenths in (5..80).step_by(3) {
        let mut network = healthy(2, 12);
        network.events(NodeId(2));
        let nodes: Vec<_> = network.nodes().collect();
        for a in nodes.iter().copied() {
            for b in nodes.iter().copied().filter(|b| *b != a) {
                network.cut(a, b);
            }
        }
        network.pass(tenths * SECOND / 10);
        network.heal();
        network.pass(LONG);
        assert_well(&mut network);
        for event in network.events(NodeId(2)) {
            if let RegistryEvent::Applied { view, .. } = event {
                assert!(view.nodes.values().all(|node| node.up), "{tenths}");
            }
        }
    }
}

#[test]
fn a_dead_node_is_found_however_long_messages_take() {
    // Each round takes 400 ms, and silence counts after three.
    let mut quick = bootstrap(3, 4);
    quick.settings.liveness_interval_ms = 400;
    quick.settings.node_timeout_ms = 1_200;
    quick.settings.store_timeout_ms = 200;
    for delay in [4, 160, 320, 440, 580].map(Duration::from_millis) {
        let mut network = cluster_of(quick.clone(), 3, 2, 2);
        network.boot_all();
        network.pass(12 * SECOND);
        network.set_weather(Weather {
            delay: (delay, delay),
            ..Weather::default()
        });
        network.pass(12 * SECOND);
        assert_well(&mut network);
        network.crash(OTHER);
        network.pass(8 * SECOND);
        for voter in [1, 2, 3].map(NodeId) {
            let view = network.view(voter);
            assert!(!view.nodes[&OTHER].up, "{delay:?}");
            assert_eq!(view.nodes[&OTHER].suspected_by.len(), 3, "{delay:?}");
            let mut others = view.nodes.iter().filter(|(id, _)| **id != OTHER);
            assert!(others.all(|(_, node)| node.up), "{delay:?}");
        }
    }
}

/// Whoever set them can set others, with a third of a second there and back.
#[test]
fn a_cluster_works_with_the_shortest_times_that_can_be_set() {
    let mut quick = bootstrap(3, 4);
    shortest(&mut quick.settings);
    for delay in [1, 20, 80, 160].map(Duration::from_millis) {
        let mut network = cluster_of(quick.clone(), 3, 2, 2);
        network.set_weather(Weather {
            delay: (delay / 2, delay),
            ..Weather::default()
        });
        network.boot_all();
        network.pass(LONG);
        assert_well(&mut network);
        for node in [1, 5].map(NodeId) {
            network.catch_up(node);
            let configured = network.view(node).cluster.configured;
            let command = set_config(configured, limits(1, node.0 as u32), false);
            let outcome = network.submit(node, command);
            assert!(outcome.is_ok(), "{delay:?}: {outcome:?}");
        }
        let view = network.view(FIRST);
        assert!(view.shards.iter().all(|shard| shard.current.is_some()));
    }
}

/// A node asks for a barrier with every interval. So it shuts nobody out if
/// it hardly ever asks for news.
#[test]
fn a_barrier_brings_a_node_what_it_has_not_heard_of() {
    let mut slow = bootstrap(3, 4);
    slow.settings.follow_interval_ms = 86_400_000;
    let mut network = cluster_of(slow, 3, 2, 2);
    for (node, nonce) in network.up().into_iter().zip(1..) {
        network.boot(node, nonce);
    }
    let configured = network.view(FIRST).cluster.configured;
    let outcome = network.submit(FIRST, set_config(configured, limits(1, 1), false));
    assert!(outcome.is_ok(), "{outcome:?}");
    network.pass(LONG);
    let settings = |network: &mut Cluster, node| network.view(node).cluster.settings.clone();
    let is = settings(&mut network, FIRST);
    assert_ne!(settings(&mut network, OTHER), is);
    network.catch_up(OTHER);
    assert_eq!(settings(&mut network, OTHER), is);
}

#[test]
fn a_dead_node_is_found_although_answers_come_in_batches() {
    let mut network = healthy(2, 5);
    // Everything else is fast. All answers arrive within the timeout.
    let start = network.now();
    network.delay_by(move |_, _, message, now| {
        let every = (4 * SECOND).as_nanos() as u64;
        let sent = now.saturating_since(start).as_nanos() as u64;
        let is_answer = matches!(message, RegistryMessage::ProbeSeen(_));
        is_answer.then(|| Duration::from_nanos(sent.next_multiple_of(every) - sent))
    });
    network.pass(LONG);
    assert_well(&mut network);
    network.crash(OTHER);
    let found = until(&mut network, OTHER, false);
    assert!(found < 11 * SECOND, "{found:?}");
    network.pass(LONG);
    let view = network.view(FIRST);
    assert_eq!(view.nodes[&OTHER].suspected_by.len(), 3);
    assert!(view.nodes.iter().all(|(id, node)| node.up || *id == OTHER));
}

#[test]
fn one_lost_answer_on_a_slow_path_takes_nobody_down() {
    let mut brief = bootstrap(3, 4);
    brief.settings.node_timeout_ms = 3_000;
    brief.settings.store_timeout_ms = 500;
    for voters in [1, 3] {
        let mut network = cluster_of(brief.clone(), voters, 5 - voters, 2);
        network.boot_all();
        network.pass(5 * SECOND);
        // The voters hear each other at once, and the fourth node late.
        let is_answer = |origin: Origin, message: &RegistryMessage| {
            let from = origin.peer.node;
            matches!(message, RegistryMessage::ProbeSeen(_)) && from == OTHER
        };
        let mut sent = 0;
        network.delay_by(move |_, origin, message, _| {
            is_answer(origin, message).then(|| {
                sent += 1;
                Duration::from_millis(1_300 + 17 * sent % 100)
            })
        });
        network.pass(5 * SECOND);
        // Each voter loses one.
        let mut lost = BTreeSet::new();
        network.lose_if(move |to, origin, message, _| {
            is_answer(origin, message) && to.0 <= voters as u64 && lost.insert(to)
        });
        for _ in 0..100 {
            network.pass(SECOND / 10);
            let node = network.view(FIRST).nodes[&OTHER].clone();
            let is_well = node.up && node.suspected_by.is_empty();
            assert!(is_well, "{voters} voters");
        }
    }
}

#[test]
fn voters_that_stood_still_take_nobody_down() {
    for voters in [1, 3] {
        for (timeout, late) in [(3_000, 2_500), (3_500, 3_250), (5_000, 4_500)] {
            for start in [100, 600] {
                let mut brief = bootstrap(3, 4);
                brief.settings.node_timeout_ms = timeout;
                brief.settings.store_timeout_ms = 500;
                let mut network = cluster_of(brief, voters, 5 - voters, 2);
                let late = Duration::from_millis(late);
                network.delay_by(move |_, origin, message, _| {
                    let is_answer = matches!(message, RegistryMessage::ProbeSeen(_));
                    (is_answer && origin.peer.node == OTHER).then_some(late)
                });
                network.boot_all();
                network.pass(15 * SECOND + Duration::from_millis(start));
                assert_well(&mut network);
                // Everything still arrives, and waits.
                let until = network.now() + 60 * SECOND;
                for voter in (1..=voters as u64).map(NodeId) {
                    network.stand_still(voter, until);
                }
                network.pass(60 * SECOND);
                for _ in 0..100 {
                    network.pass(SECOND / 10);
                    let node = network.view(FIRST).nodes[&OTHER].clone();
                    let is_well = node.up && node.suspected_by.is_empty();
                    assert!(is_well, "{voters} voters, {timeout}, {late:?}, {start}");
                }
            }
        }
    }
}

#[test]
fn a_cut_between_the_voters_brings_nobody_back() {
    for crashes in [true, false] {
        let mut network = healthy(2, 2);
        let voters = [1, 2, 3].map(NodeId);
        if crashes {
            network.crash(OTHER);
        } else {
            for voter in voters {
                network.cut(voter, OTHER);
                network.cut(OTHER, voter);
            }
        }
        network.pass(10 * SECOND);
        let reported = [1, 2, 3].map(|voter| (voter, ALL));
        assert_eq!(reports(&mut network, OTHER), reported);
        for (from, to) in voters.iter().flat_map(|a| voters.map(|b| (*a, b))) {
            network.cut(from, to);
        }
        network.pass(60 * SECOND);
        network.heal();
        if crashes {
            for _ in 0..200 {
                network.pass(SECOND / 10);
                assert!(!network.view(FIRST).nodes[&OTHER].up);
                assert_eq!(reports(&mut network, OTHER), reported);
            }
        } else {
            // This one never stopped.
            let took = until(&mut network, OTHER, true);
            assert!(took < 4 * SECOND, "{took:?}");
            network.pass(10 * SECOND);
            assert_well(&mut network);
        }
    }
}

#[test]
fn a_probe_that_returns_during_a_cut_brings_nobody_back() {
    // Consensus works all the time. Only the answers that show a majority
    // are late once and then missing.
    for crashes in [false, true] {
        let mut network = healthy(2, 2);
        let (tell, answered) = mpsc::channel();
        network.lose_if(move |to, origin, message, _| {
            let is_other = origin.peer.node == OTHER;
            match message {
                _ if to.0 > 3 || origin.peer.node.0 > 4 => false,
                RegistryMessage::Heartbeat(health) => is_other && health.round >= 17,
                RegistryMessage::ProbeSeen(health) if is_other => {
                    let is_lost = (10..24).contains(&health.round);
                    if health.round == 24 {
                        let _ = tell.send(());
                    }
                    is_lost
                }
                RegistryMessage::ProbeSeen(health) => {
                    (11..15).contains(&health.round) || (21..=80).contains(&health.round)
                }
                _ => false,
            }
        });
        network.delay_by(|to, origin, message, _| {
            let among_voters = to.0 <= 3 && origin.peer.node.0 <= 3;
            let RegistryMessage::ProbeSeen(health) = message else {
                return None;
            };
            (among_voters && health.round == 10).then_some(SECOND * 9 / 2)
        });
        until(&mut network, OTHER, false);
        assert!(network.wait(LONG, |_| answered.try_iter().count() > 0));
        if crashes {
            // As soon as each voter has its answer.
            network.pass(SECOND);
            network.crash(OTHER);
        }
        for _ in 0..800 {
            network.pass(SECOND / 10);
            assert!(!network.view(FIRST).nodes[&OTHER].up, "{crashes}");
        }
    }
}

#[test]
fn a_node_whose_heartbeats_arrive_with_the_rounds_comes_back() {
    let mut network = healthy(2, 2);
    let voters = [1, 2, 3].map(NodeId);
    let is_away = Rc::new(Cell::new(true));
    let (tell, beats) = mpsc::channel();
    let away = is_away.clone();
    network.lose_if(move |to, origin, message, _| {
        let is_beat = matches!(message, RegistryMessage::Heartbeat(_));
        if to.0 > 3 || origin.peer.node != OTHER || !is_health(message) {
            return false;
        }
        if is_beat {
            let _ = tell.send(());
        }
        away.get()
    });
    network.delay_by(|to, origin, message, _| match message {
        RegistryMessage::ProbeSeen(_) if to.0 <= 3 && origin.peer.node.0 <= 3 => {
            Some(Duration::from_millis(6_490))
        }
        RegistryMessage::Heartbeat(_) if origin.peer.node == OTHER => Some(Duration::ZERO),
        _ => None,
    });
    // The voters run for a while in each step, and every other step begins
    // when that node sends its heartbeat.
    assert!(network.wait(LONG, |_| beats.try_iter().count() > 0));
    let still = |network: &mut Cluster, time: Duration| {
        let until = network.now() + time;
        for voter in voters {
            network.stand_still(voter, until);
        }
        network.pass(time);
    };
    still(&mut network, SECOND);
    let mut back = None;
    for step in 0..40 {
        if step == 14 {
            assert_eq!(reports(&mut network, OTHER), [1, 2, 3].map(|id| (id, BOTH)));
            is_away.set(false);
        }
        network.pass(SECOND * 4 / 5);
        still(&mut network, SECOND * 7 / 10);
        if step > 14 && network.view(FIRST).nodes[&OTHER].up {
            back = back.or(Some(step));
        }
    }
    assert!(back.is_some_and(|step| step <= 14 + 7), "{back:?}");
    assert_eq!(reports(&mut network, OTHER), []);
}

#[test]
fn the_next_voter_makes_the_change_that_the_leader_cannot() {
    // Those that do not hear the new voters are too few to take them down.
    for (voters, cut, waits) in [(3, 1, 5), (5, 1, 5), (5, 2, 10)] {
        let mut network = cluster(voters, 2, 4, 4);
        network.boot_all();
        network.pass(3 * SECOND);
        let new = [1, 2].map(|n| NodeId(voters as u64 + n));
        for (voter, new) in (1..=cut).flat_map(|v| new.map(|new| (NodeId(v), new))) {
            network.cut(voter, new);
            network.cut(new, voter);
        }
        network.pass(LONG);
        // One after the other, and each of them waits as long.
        for (new, voters) in new.into_iter().zip(voters..) {
            let took = promoted_after(&mut network, new, voters);
            let expected = waits * SECOND..(waits + 2) * SECOND;
            assert!(expected.contains(&took), "{cut} of {voters}: {took:?}");
        }
        network.heal();
        network.pass(LONG);
        network.level();
        assert_well(&mut network);
        let cluster = network.view(new[1]).cluster.clone();
        assert_eq!((cluster.voters.len(), &cluster.change), (voters + 2, &None));
    }
}

#[test]
fn a_change_that_several_voters_make_is_made_once() {
    let mut network = healthy(2, 14);
    // So slow that each of them acts before it hears of the others.
    let delay = Duration::from_millis(100);
    network.set_weather(Weather {
        delay: (delay, delay),
        ..Weather::default()
    });
    for (new, count) in [(OTHER, 3_u32), (NodeId(5), 4)] {
        let voters: Vec<_> = (1..=u64::from(count)).map(NodeId).collect();
        for voter in voters.iter().copied() {
            let later = network.now() + 10 * LONG;
            network.hold_change(voter, later);
        }
        let command = Command::Promote {
            by: ADMIN,
            expect: network.view(FIRST).cluster.elected,
            nodes: vec![new],
        };
        network.submit(FIRST, command).expect("recorded");
        // By now each of them would have had its turn.
        network.pass(LONG);
        for voter in voters.iter().copied() {
            let now = network.now();
            network.hold_change(voter, now);
        }
        let all = |network: &mut Cluster| voters.iter().all(|voter| network.drives(*voter));
        assert!(network.wait(2 * SECOND, all), "{voters:?}");
        while network.view(FIRST).cluster.voters.len() == count as usize {
            let command = network.tick(FIRST);
            network.submit(FIRST, command).expect("applies");
        }
        network.pass(LONG);
        assert!(!voters.iter().any(|voter| network.drives(*voter)));
    }
    network.level();
    assert_well(&mut network);
    let cluster = network.view(FIRST).cluster.clone();
    let all: Vec<_> = (1..=5).map(ReplicaId).collect();
    assert_eq!((&cluster.voters, &cluster.change), (&all, &None));
}

/// Has `new` vote beside the `voters` that there are, and returns how long
/// it took to decide that.
fn promoted_after(network: &mut Cluster, new: NodeId, voters: usize) -> Duration {
    let command = Command::Promote {
        by: ADMIN,
        expect: network.view(FIRST).cluster.elected,
        nodes: vec![new],
    };
    network.submit(FIRST, command).expect("recorded");
    let start = network.now();
    let decided = |network: &mut Cluster| {
        let view = network.view(FIRST);
        assert!(view.nodes[&new].up);
        let change = view.cluster.change.as_ref();
        change.is_none_or(|change| change.effective.is_some())
    };
    assert!(network.wait(LONG, decided), "{new} beside {voters}");
    let took = network.now().saturating_since(start);
    // The others may have put the same one to consensus.
    while network.view(FIRST).cluster.voters.len() == voters {
        let command = network.tick(FIRST);
        network.submit(FIRST, command).expect("applies");
    }
    took
}

#[test]
fn one_lost_message_is_no_silence() {
    let mut brief = bootstrap(3, 4);
    brief.settings.node_timeout_ms = 3_000;
    brief.settings.store_timeout_ms = 500;
    type Kind = fn(&RegistryMessage) -> bool;
    let kinds: [Kind; 3] = [
        |message| matches!(message, RegistryMessage::Heartbeat(_)),
        |message| matches!(message, RegistryMessage::Probe(_)),
        |message| matches!(message, RegistryMessage::ProbeSeen(_)),
    ];
    // The only voter waits for nobody's answer before it judges, so there an
    // answer has to come within the interval.
    for (voters, delay) in [(1, 1), (1, 400), (3, 1), (3, 700)] {
        let delay = Duration::from_millis(delay);
        for (index, kind) in kinds.into_iter().enumerate() {
            let mut network = cluster_of(brief.clone(), voters, 5 - voters, 2);
            network.boot_all();
            network.set_weather(Weather {
                delay: (delay, delay),
                ..Weather::default()
            });
            network.pass(5 * SECOND);
            // Every voter loses one.
            let mut left: Vec<_> = (1..=voters as u64).map(NodeId).collect();
            network.lose_if(move |to, origin, message, _| {
                let ends = [to, origin.peer.node];
                let is_lost = kind(message) && ends.contains(&OTHER);
                let voter = left.iter().position(|voter| ends.contains(voter));
                voter
                    .filter(|_| is_lost)
                    .map(|at| left.remove(at))
                    .is_some()
            });
            for _ in 0..60 {
                network.pass(SECOND / 10);
                let node = network.view(FIRST).nodes[&OTHER].clone();
                let is_well = node.up && node.suspected_by.is_empty();
                assert!(is_well, "{index}, {delay:?}, {voters} voters");
            }
        }
    }
}

/// The interval at which every voter dials every node, and what follows from
/// a dial that fails.
const INTERVAL: Duration = Duration::from_secs(60);

fn refuse(network: &mut Cluster, from: &[u64], to: &[NodeId]) {
    let pairs = from
        .iter()
        .flat_map(|a| to.iter().map(|b| (NodeId(*a), *b)));
    network.refused.extend(pairs.filter(|(a, b)| a != b));
}

#[test]
fn a_node_that_takes_no_new_connections_goes_down_and_comes_back() {
    for (voters, others, seed) in [(3, 2, 1), (3, 1, 2), (1, 3, 3), (3, 0, 4)] {
        let mut network = cluster(voters, others, 4, seed);
        network.boot_all();
        network.pass(2 * INTERVAL);
        assert_well(&mut network);
        let node = NodeId((voters + others) as u64);
        let boot = network.boot_of(node);
        let all: Vec<u64> = (1..=voters as u64).collect();
        refuse(&mut network, &all, &[node]);
        let start = network.now();
        let down = |network: &mut Cluster| !network.view(FIRST).nodes[&node].up;
        let limit = INTERVAL + 5 * SECOND;
        assert!(network.wait(limit, down), "{voters} voters");
        network.pass(INTERVAL);
        let fresh = |voter: &u64| (NodeId(*voter) != node).then_some((*voter, Paths::FRESH_DIAL));
        let reported: Vec<_> = all.iter().filter_map(fresh).collect();
        assert_eq!(reports(&mut network, node), reported);
        assert_eq!(seats(&mut network, node), 0);
        assert!(network.now() > start);

        network.refused.clear();
        let took = until(&mut network, node, true);
        assert!(took < 4 * SECOND, "{voters} voters: {took:?}");
        network.pass(3 * SECOND);
        assert_well(&mut network);
        assert_eq!(network.boot_of(node), boot, "without a new boot");
    }
}

/// What `node` said since the last time of reaching too few: how many of how
/// many, or that it is over.
fn dials_few(network: &mut Cluster, node: NodeId) -> Vec<Option<(u32, u32)>> {
    let events = network.events(node).into_iter();
    let news = events.filter_map(|event| match event {
        RegistryEvent::DialsFew(few) => Some(few.map(|few| (few.nodes, few.of))),
        _ => None,
    });
    news.collect()
}

/// Since the last time `node` has reached one after the other of `of` no more,
/// and said so from when they were too few.
fn assert_said_that_nobody_is_left(network: &mut Cluster, node: NodeId, of: u32) {
    let said = dials_few(network, node);
    let first = (of - 1) / 2;
    let expected: Vec<_> = (0..=first).rev().map(|left| Some((left, of))).collect();
    assert!(
        expected.ends_with(&said) && !said.is_empty(),
        "{node}: {said:?}"
    );
}

/// Since the last time `node` has reached one after the other again.
fn assert_said_that_it_is_over(network: &mut Cluster, node: NodeId, of: u32) {
    let said = dials_few(network, node);
    let Some((None, before)) = said.split_last() else {
        panic!("{node}: {said:?}");
    };
    assert!(
        before.is_sorted() && before.iter().all(Option::is_some),
        "{node}: {said:?}"
    );
    assert!(
        before.last() >= Some(&Some((of.div_ceil(2), of))),
        "{node}: {said:?}"
    );
}

#[test]
fn a_voter_that_can_dial_nobody_takes_nobody_down() {
    // The links that it has go on, so its reports would count.
    for (voters, others) in [(3, 2), (1, 3), (1, 1), (3, 0)] {
        let mut network = cluster(voters, others, 4, 5);
        network.boot_all();
        network.pass(INTERVAL);
        let nodes: Vec<NodeId> = network.up();
        refuse(&mut network, &[1], &nodes);
        for _ in 0..300 {
            network.pass(SECOND);
            assert_well(&mut network);
        }
        let of = nodes.len() as u32 - 1;
        assert_said_that_nobody_is_left(&mut network, FIRST, of);
        network.refused.clear();
        for _ in 0..130 {
            network.pass(SECOND);
            assert_well(&mut network);
        }
        assert_said_that_it_is_over(&mut network, FIRST, of);
        for node in &nodes[1..] {
            assert_eq!(dials_few(&mut network, *node), [], "{node}");
        }
    }
}

/// As when the authority that signed all certificates has expired.
#[test]
fn a_cluster_that_can_open_no_new_connections_goes_on_with_those_it_has() {
    for (voters, others) in [(3, 2), (1, 3), (3, 0), (1, 1)] {
        let mut network = cluster(voters, others, 4, 7);
        network.boot_all();
        network.pass(INTERVAL);
        let nodes: Vec<NodeId> = network.up();
        let all: Vec<u64> = (1..=voters as u64).collect();
        let of = nodes.len() as u32 - 1;
        let epochs = |network: &mut Cluster| {
            let view = network.view(FIRST);
            let epochs = view.shards.iter().map(|shard| shard.current);
            epochs.collect::<Vec<_>>()
        };
        let before = epochs(&mut network);
        assert!(before.iter().all(Option::is_some));

        refuse(&mut network, &all, &nodes);
        for _ in 0..10 * INTERVAL.as_secs() {
            network.pass(SECOND);
            assert_well(&mut network);
            assert_eq!(epochs(&mut network), before);
        }
        for voter in &all {
            assert_said_that_nobody_is_left(&mut network, NodeId(*voter), of);
        }
        network.refused.clear();
        for _ in 0..2 * INTERVAL.as_secs() + 10 {
            network.pass(SECOND);
            assert_well(&mut network);
            assert_eq!(epochs(&mut network), before);
        }
        for voter in &all {
            assert_said_that_it_is_over(&mut network, NodeId(*voter), of);
        }
        for node in &nodes[voters..] {
            assert_eq!(dials_few(&mut network, *node), [], "{node}");
        }
    }
}

fn down(network: &mut Cluster) -> Vec<u64> {
    let view = network.view(FIRST);
    let down = view.nodes.iter().filter(|(_, node)| !node.up);
    down.map(|(id, _)| id.0).collect()
}

/// A node whose own certificate has expired still reaches the ones that are
/// good, so its word would count against all the others. With one good node
/// left all but that one would be down, although every link lives.
#[test]
fn certificates_that_expire_one_after_the_other_leave_half_of_the_nodes_up() {
    // Who expires, and how many are down after each.
    let cases: [(usize, usize, Vec<u64>, &[usize]); 4] = [
        (3, 0, vec![3, 2, 1], &[1, 0, 0]),
        (5, 0, vec![5, 4, 3, 2, 1], &[1, 2, 0, 0, 0]),
        (
            3,
            7,
            (4..=10).chain([3, 2, 1]).collect(),
            &[1, 2, 3, 4, 0, 0, 0, 0, 0, 0],
        ),
        (3, 7, vec![3, 2, 1, 4, 5, 6, 7], &[1, 2, 3, 4, 5, 0, 0]),
    ];
    for (voters, others, order, expected) in cases {
        let mut network = cluster(voters, others, 4, 9);
        network.boot_all();
        network.pass(2 * INTERVAL);
        assert_well(&mut network);
        let all: Vec<u64> = (1..=voters as u64).collect();
        let most = (voters + others) / 2;
        let settled = |network: &mut Cluster| {
            for _ in 0..3 * INTERVAL.as_secs() {
                network.pass(SECOND);
                assert!(down(network).len() <= most, "{:?}", down(network));
            }
            down(network).len()
        };
        let mut seen = Vec::new();
        for node in &order {
            refuse(&mut network, &all, &[NodeId(*node)]);
            seen.push(settled(&mut network));
        }
        assert_eq!(seen, expected, "{order:?}");
        // They are renewed in the same order.
        for node in &order {
            network.refused.retain(|(_, to)| to.0 != *node);
            settled(&mut network);
        }
        assert_well(&mut network);
    }
}

/// One node more or less that is reached decides on all that are not.
#[test]
fn nodes_at_the_limit_go_down_no_more_than_once_per_interval() {
    let mut all_falls = 0;
    for (bad, good) in [(3, 4), (20, 45), (90, 150)] {
        let mut network = cluster(1, 4, 4, 3);
        network.boot_all();
        network.pass(2 * INTERVAL);
        refuse(&mut network, &[1], &[NodeId(4), NodeId(5)]);
        let (mut falls, mut was_down) = (Vec::new(), false);
        for second in 0..40 * INTERVAL.as_secs() {
            match second % (bad + good) {
                0 => refuse(&mut network, &[1], &[NodeId(3)]),
                at if at == bad => network.refused.retain(|(_, to)| to.0 != 3),
                _ => {}
            }
            network.pass(SECOND);
            let is_down = down(&mut network).contains(&5);
            if is_down && !was_down {
                falls.push(second);
            }
            was_down = is_down;
        }
        let gaps = falls.windows(2).map(|pair| pair[1] - pair[0]);
        let least = gaps.min().unwrap_or(u64::MAX);
        assert!(least >= INTERVAL.as_secs(), "{bad}, {good}: {falls:?}");
        all_falls += falls.len();
    }
    assert!(all_falls > 5, "{all_falls}");
}

/// Two of three would be too many to hold a failure against any of them.
#[test]
fn a_node_that_is_down_does_not_come_back_when_another_one_fails_for_a_moment() {
    let mut network = cluster(1, 3, 4, 5);
    network.boot_all();
    network.pass(2 * INTERVAL);
    refuse(&mut network, &[1], &[NodeId(4)]);
    network.pass(2 * INTERVAL);
    assert_eq!(down(&mut network), [4]);
    let (mut changes, mut was_down) = (Vec::new(), true);
    for second in 0..60 * INTERVAL.as_secs() {
        // This moves through the whole interval.
        match second % 7 {
            0 => refuse(&mut network, &[1], &[NodeId(3)]),
            1 => network.refused.retain(|(_, to)| to.0 != 3),
            _ => {}
        }
        network.pass(SECOND);
        let is_down = down(&mut network) == [4];
        if is_down != was_down {
            changes.push(second);
        }
        was_down = is_down;
    }
    assert_eq!(changes, [], "{} changes", changes.len());
}

#[test]
fn a_node_that_dies_is_found_by_its_links_if_nobody_can_dial() {
    for (voters, others) in [(3, 2), (1, 3)] {
        let mut network = cluster(voters, others, 4, 7);
        network.boot_all();
        network.pass(INTERVAL);
        let nodes: Vec<NodeId> = network.up();
        let all: Vec<u64> = (1..=voters as u64).collect();
        refuse(&mut network, &all, &nodes);
        network.pass(3 * INTERVAL);
        assert_well(&mut network);
        network.crash(OTHER);
        until(&mut network, OTHER, false);
        network.pass(INTERVAL);
        let reported: Vec<_> = all.iter().map(|voter| (*voter, BOTH)).collect();
        assert_eq!(reports(&mut network, OTHER), reported);
        let view = network.view(FIRST);
        assert_eq!(view.nodes.values().filter(|node| !node.up).count(), 1);
    }
}

/// It reaches nobody over any path, so it is not new connections that an
/// operator has to look at.
#[test]
fn a_voter_that_is_cut_off_says_nothing_of_its_new_connections() {
    let mut network = healthy(2, 3);
    network.pass(INTERVAL);
    let others: Vec<NodeId> = network.up().into_iter().skip(1).collect();
    for other in &others {
        network.cut(FIRST, *other);
        network.cut(*other, FIRST);
    }
    network.pass(4 * INTERVAL);
    network.heal();
    network.pass(2 * INTERVAL);
    assert_well(&mut network);
    for node in network.up() {
        assert_eq!(dials_few(&mut network, node), [], "{node}");
    }
}

#[test]
fn one_voter_that_cannot_dial_a_node_takes_it_down_only_if_it_is_alone() {
    let mut network = healthy(2, 6);
    refuse(&mut network, &[1], &[OTHER]);
    network.pass(2 * INTERVAL);
    assert_eq!(reports(&mut network, OTHER), [(1, Paths::FRESH_DIAL)]);
    assert!(network.view(FIRST).nodes[&OTHER].up);
    // The second one makes it a majority.
    refuse(&mut network, &[2], &[OTHER]);
    network.pass(2 * INTERVAL);
    assert!(!network.view(FIRST).nodes[&OTHER].up);
}

#[test]
fn as_many_nodes_as_there_are_can_be_reported_at_once() {
    let (memory, _) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    // More than fit one proposal.
    let last = 13_000;
    engine.edit(|state| {
        let node = state.nodes[&NodeId(3)].clone();
        for id in 4..=last {
            let replica = ReplicaId(id as u32);
            let other = crate::state::Node {
                replica,
                ..node.clone()
            };
            state.nodes.insert(NodeId(id), other);
        }
    });
    for _ in 0..8 {
        let next = engine.now() + SECOND;
        engine.run(next, &mut Vec::new()).expect("goes on");
    }
    let view = engine.registry().view().expect("a cluster");
    let up = view.nodes.values().filter(|node| node.up).count();
    assert_eq!((view.nodes.len() as u64, up), (last, 1));
}
