//! Changes of the voters, from the request of an admin to the slot that new
//! voters decide.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{HaltReason, RegistryEvent, VoterChange};
use autobus_core::wire::{Health, RegistryMessage};

use super::admission::{admit, admit_until, decide, second, token};
use super::cluster::{Cluster, LONG, cluster};
use super::durable::{create, seat, submit};
use super::inspect::open_as_seen;
use super::leaving::{cancel, demote};
use super::moves::{drain, limits, set_config};
use super::network::Sent;
use super::*;
use crate::apply::{Changes, apply};
use crate::engine::{Engine, Seat};
use crate::machine::ApplyError;
use crate::testing::disk::{Memory, aftermaths};
use crate::voters::{Change, Decided, LEAD_TIME};
use crate::{Admitted, OpenError, Weather};

pub(super) const SECOND: Duration = Duration::from_secs(1);
pub(super) const FIRST: NodeId = NodeId(1);

pub(super) fn ids(ids: &[u32]) -> Vec<ReplicaId> {
    ids.iter().copied().map(ReplicaId).collect()
}

/// Asks for `nodes` to vote beside those that do since slot `expect`.
pub(super) fn promote(expect: u64, nodes: &[u64]) -> Command {
    Command::Promote {
        by: ADMIN,
        expect: Slot(expect),
        nodes: nodes.iter().copied().map(NodeId).collect(),
    }
}

/// `nodes` nodes that have booted, of which the first `voters` vote.
pub(super) fn rig(voters: usize, nodes: u64) -> Rig {
    let mut rig = Rig::new(1, 1, nodes);
    for registry in [&mut rig.registry, &mut rig.restored] {
        registry.edit(|state| state.cluster.voters.truncate(voters));
    }
    rig
}

#[test]
fn one_voter_gets_two_more_and_then_one_at_a_time() {
    let invalid = || Err(Rejected::Invalid);
    let becomes = |voters: &[u32]| {
        Ok(Applied::Promote {
            voters: ids(voters),
        })
    };
    for (voters, nodes, outcome) in [
        (&[1][..], &[][..], invalid()),
        (&[1], &[2], invalid()),
        (&[1], &[2, 3], becomes(&[1, 2, 3])),
        (&[1], &[3, 5], becomes(&[1, 3, 5])),
        (&[1], &[2, 3, 4], invalid()),
        (&[1], &[3, 2], invalid()),
        (&[1], &[2, 2], invalid()),
        (&[1], &[1, 2], invalid()),
        (&[1], &[2, 9], Err(Rejected::UnknownNode)),
        (&[1, 2, 3], &[], invalid()),
        (&[1, 2, 3], &[4], becomes(&[1, 2, 3, 4])),
        (&[1, 2, 3], &[3], invalid()),
        (&[1, 2, 3], &[4, 5], invalid()),
        (&[1, 2, 3, 4], &[5], becomes(&[1, 2, 3, 4, 5])),
    ] {
        let mut rig = rig(voters.len(), 5);
        let slot = rig.registry.next_slot();
        assert_eq!(
            rig.run(promote(0, nodes)),
            outcome,
            "{voters:?} and {nodes:?}"
        );
        let expected = outcome.ok().map(|applied| match applied {
            Applied::Promote { voters } => VoterChange {
                requested: slot,
                voters,
                effective: None,
                cancelled: false,
            },
            other => panic!("{other:?}"),
        });
        let view = rig.view();
        assert_eq!(view.cluster.change, expected);
        assert_eq!(view.cluster.voters, ids(voters), "nobody votes yet");
    }
}

#[test]
fn a_change_needs_an_admin_who_knows_the_voters_and_nodes_that_run() {
    let mut rig = rig(1, 4);
    let mut stranger = promote(0, &[2, 3]);
    if let Command::Promote { by, .. } = &mut stranger {
        *by = ClientKey([0; 32]);
    }
    assert_eq!(rig.run(stranger), Err(Rejected::NotPermitted));
    let current = Slot(0);
    let outcome = rig.run(promote(1, &[2, 3]));
    assert_eq!(outcome, Err(Rejected::Changed { current }));
    rig.down(3).expect("down");
    let not_ready = |node| Err(Rejected::NotReady { node: NodeId(node) });
    assert_eq!(rig.run(promote(0, &[2, 3])), not_ready(3));
    let drains = |state: &mut crate::state::State| {
        let node = state.nodes.get_mut(&NodeId(2)).expect("node");
        node.state = autobus_core::registry::NodeState::Draining;
    };
    let mut other = rig.registry.clone();
    other.edit(drains);
    let proposal = Proposal {
        version: 1,
        id: ID,
        from: Some(rig.incarnation(1)),
        commands: vec![promote(0, &[2, 4])],
    };
    let entry = other.apply(other.next_slot(), &proposal).expect("next");
    assert_eq!(entry.outcomes, [not_ready(2)]);

    rig.run(promote(0, &[2, 4])).expect("recorded");
    rig.boot(3);
    for again in [promote(0, &[2, 4]), promote(0, &[2, 3])] {
        assert_eq!(rig.run(again), Err(Rejected::ChangePending));
    }
}

#[test]
fn new_voters_count_from_the_slot_that_consensus_names() {
    let mut rig = rig(1, 3);
    rig.run(promote(0, &[2, 3])).expect("recorded");
    let recorded = rig.registry.applied().expect("a slot");
    let mut registry = rig.registry.clone();
    let decided_in = registry.next_slot();
    let from = Slot(decided_in.0 + LEAD_TIME);
    let decided = Decided {
        voters: ids(&[1, 2, 3]),
        from,
    };
    let base_seq = rig.view().tick_seq;
    let tick = |slot: Slot| Proposal {
        version: 1,
        id: ProposalId { seq: slot.0, ..ID },
        from: Some(rig.incarnation(2)),
        commands: vec![Command::Tick {
            base_seq,
            delta_ms: 1,
        }],
    };
    let mut slots = Vec::new();
    while registry.next_slot() <= from {
        let slot = registry.next_slot();
        let voters = (slot == decided_in).then(|| decided.clone());
        let applied = registry
            .apply_decided(slot, voters.as_ref(), &[tick(slot)])
            .expect("next");
        slots.push(Ok((slot, voters, vec![tick(slot)])));
        let votes = slot == from;
        let settled = applied.settled[0].as_ref().expect("a new name");
        assert_eq!(settled.outcomes[0].is_ok(), votes, "{slot}");
        assert_eq!(applied.changed.cluster, votes || slot == decided_in);
        let view = registry.view().expect("a cluster");
        let change = (!votes).then(|| VoterChange {
            requested: recorded,
            voters: ids(&[1, 2, 3]),
            effective: Some(from),
            cancelled: false,
        });
        assert_eq!(view.cluster.change, change, "{slot}");
        let voters = if votes { &[1, 2, 3][..] } else { &[1] };
        assert_eq!(view.cluster.voters, ids(voters), "{slot}");
        let elected = if votes { from } else { Slot(0) };
        assert_eq!(view.cluster.elected, elected, "{slot}");
        // Whoever reads this much of it goes on like everybody else.
        let snapshot = registry.snapshot();
        registry = Registry::from_snapshot(&snapshot).expect("own snapshot");
    }
    let mut replayed = rig.registry.clone();
    replayed.replay(slots.into_iter()).expect("replays");
    assert_eq!(replayed.snapshot(), registry.snapshot());

    // A copy of the promotion was asked of other voters than there are now.
    let again = Proposal {
        commands: vec![promote(0, &[2, 3])],
        ..tick(registry.next_slot())
    };
    let entry = registry.apply(registry.next_slot(), &again).expect("next");
    let changed = Rejected::Changed { current: from };
    assert_eq!(entry.outcomes, [Err(changed)]);
}

#[test]
fn consensus_changes_only_what_somebody_asked_for() {
    let mut asked = rig(1, 4);
    asked.run(promote(0, &[2, 3])).expect("recorded");
    let asked = asked.registry;
    let slot = asked.next_slot();
    let from = Slot(slot.0 + LEAD_TIME);
    let decided = |voters: &[u32], from| Decided {
        voters: ids(voters),
        from,
    };
    let right = decided(&[3, 1, 2], from);
    let mut made = asked.clone();
    made.apply_decided(slot, Some(&right), &[])
        .expect("in any order");
    let later = decided(&[1, 2, 3], Slot(from.0 + 1));
    let cases = [
        ("no request", &rig(1, 4).registry, right.clone()),
        ("no cluster", &Registry::new(), decided(&[1], Slot(64))),
        ("another node", &asked, decided(&[1, 2, 4], from)),
        ("a voter less", &asked, decided(&[1, 2], from)),
        ("a voter lost", &asked, decided(&[2, 3], from)),
        ("a slot early", &asked, decided(&[1, 2, 3], slot)),
        ("a slot late", &asked, later.clone()),
        ("a second time", &made, later),
    ];
    for (what, registry, decided) in cases {
        let mut registry = registry.clone();
        let (slot, before) = (registry.next_slot(), registry.snapshot());
        let decided = Decided {
            from: if what == "no request" {
                Slot(slot.0 + LEAD_TIME)
            } else {
                decided.from
            },
            ..decided
        };
        let error = registry
            .apply_decided(slot, Some(&decided), &[])
            .expect_err(what);
        assert_eq!(error, ApplyError::UnknownVoters, "{what}");
        assert_eq!(error.halts(slot), HaltReason::Corrupt { slot }, "{what}");
        assert_eq!(registry.snapshot(), before, "{what}");
        let replayed = registry.replay([Ok((slot, Some(decided), Vec::new()))].into_iter());
        assert_eq!(replayed, Err(HaltReason::Corrupt { slot }), "{what}");
    }
}

#[test]
fn no_more_voters_are_asked_for_than_consensus_can_count() {
    let rig = rig(1, 2);
    for (voters, outcome) in [(1_023, Ok(1_024)), (1_024, Err(Rejected::Invalid))] {
        // Every id but the one of the second node, which is to come.
        let all: Vec<_> = (1..).filter(|id| *id != 2).take(voters).collect();
        let mut registry = rig.registry.clone();
        registry.edit(|state| state.cluster.voters = ids(&all));
        let proposal = Proposal {
            version: 1,
            id: ID,
            from: Some(rig.incarnation(1)),
            commands: vec![promote(0, &[2])],
        };
        let entry = registry
            .apply(registry.next_slot(), &proposal)
            .expect("next");
        let voters = entry.outcomes[0].clone().map(|applied| match applied {
            Applied::Promote { voters } => voters.len(),
            other => panic!("{other:?}"),
        });
        assert_eq!(voters, outcome);
        let change = &registry.view().expect("a cluster").cluster.change;
        assert_eq!(change.is_some(), outcome.is_ok());
    }
}

/// Everything that depends on who votes, in every slot from the decision to
/// the second one of the new voters.
#[test]
fn a_rehearsal_is_about_the_voters_of_the_slot_that_it_tries() {
    let mut rig = rig(3, 5);
    let requested = rig.registry.next_slot();
    rig.run(promote(0, &[4])).expect("recorded");
    let slot = rig.registry.next_slot();
    let from = Slot(slot.0 + LEAD_TIME);
    let decided = Decided {
        voters: ids(&[1, 2, 3, 4]),
        from,
    };
    let entry = rig.registry.apply_decided(slot, Some(&decided), &[]);
    entry.expect("somebody asked for it");
    let mut accepted = Vec::new();
    while rig.registry.next_slot().0 <= from.0 + 1 {
        let slot = rig.registry.next_slot();
        for command in [
            promote(0, &[5]),
            promote(from.0, &[5]),
            demote(0, 4),
            demote(from.0, 4),
            cancel(requested),
        ] {
            let proposal = Proposal {
                version: 1,
                id: ID,
                from: Some(rig.incarnation(1)),
                commands: vec![command.clone()],
            };
            let (_, outcome) = rig.registry.rehearse(&proposal).expect("a cluster");
            let entry = rig.registry.clone().apply(slot, &proposal).expect("next");
            assert_eq!(
                std::slice::from_ref(&outcome),
                &*entry.outcomes,
                "{slot}: {command:?}"
            );
            if outcome.is_ok() {
                accepted.push(slot);
            }
        }
        rig.registry.apply_slot(slot, &[]).expect("next");
    }
    let next = Slot(from.0 + 1);
    assert_eq!(accepted, [from, from, next, next]);
}

/// A copy of the state costs little as long as nothing in it touches a shard,
/// so the commands of an operator can be tried out at any time.
#[test]
fn a_command_that_changes_no_shard_copies_none() {
    let rig = rig(3, 5);
    let nodes = &rig.view().nodes;
    let changed = nodes[&NodeId(5)].changed;
    let configured = rig.view().cluster.configured;
    let base_seq = rig.view().tick_seq;
    let state = rig.registry.state().expect("a cluster");
    let commands = [
        (drain(5, changed, true), false),
        (set_config(configured, limits(1, 1), false), false),
        (promote(0, &[4]), false),
        (demote(0, 3), false),
        (token(60_000, 1, Roles::ALL), false),
        (admit(9, Roles::ALL), false),
        (
            Command::Tick {
                base_seq,
                delta_ms: 10,
            },
            true,
        ),
    ];
    for (command, copies) in commands {
        let proposal = Proposal {
            version: 1,
            id: ID,
            from: Some(rig.incarnation(1)),
            commands: vec![command],
        };
        let mut other = Some(state.clone());
        let slot = rig.registry.next_slot();
        let command = &proposal.commands[0];
        let outcome = apply(
            &mut other,
            slot,
            &proposal,
            command,
            &mut Changes::default(),
        );
        assert!(
            matches!(outcome, Ok(_) | Err(Rejected::TokenRefused)),
            "{outcome:?}"
        );
        let other = other.expect("a cluster");
        let is_copy = other.shards.as_ptr() != state.shards.as_ptr();
        assert_eq!(is_copy, copies, "{command:?}");
    }

    let mut other = state.clone();
    other.shards[0].trim_ms = 7;
    assert_eq!(state.shards[0].trim_ms, 0);
    assert_ne!(other.shards, state.shards);
    let place = other.shards.as_ptr();
    other.shards[0].trim_ms = 8;
    assert_eq!(other.shards.as_ptr(), place, "nobody else has these");
}

/// Lets the voters advance the time as they do anyway, until the change is
/// in effect at `node`: the slot that it begins with has to hold something.
pub(super) fn settle(network: &mut Cluster, node: NodeId) {
    for _ in 0..30 {
        network.pass(SECOND);
        if network.view(node).cluster.change.is_none() {
            return;
        }
        for voter in network.up() {
            let command = network.tick(voter);
            network.send(voter, command);
        }
    }
    panic!("{node}: {:?}", network.view(node).cluster.change);
}

/// Has `node` ask for a change, waits until it holds and returns the voters.
pub(super) fn change(network: &mut Cluster, node: NodeId, nodes: &[u64]) -> Vec<ReplicaId> {
    network.catch_up(node);
    let command = Command::Promote {
        by: ADMIN,
        expect: network.view(node).cluster.elected,
        nodes: nodes.iter().copied().map(NodeId).collect(),
    };
    let voters = loop {
        let request = network.send(node, command.clone());
        match network.answer(node, request) {
            Some(RegistryEvent::Completed { outcomes, .. }) => match &outcomes[0] {
                Ok(Applied::Promote { voters }) => break voters.clone(),
                other => panic!("{node}: {other:?}"),
            },
            // A snapshot can hide the outcome, but not what came of it.
            Some(RegistryEvent::Unknown { .. }) => {
                network.catch_up(node);
                if let Some(change) = &network.view(node).cluster.change {
                    break change.voters.clone();
                }
            }
            other => panic!("{node}: {other:?}"),
        }
    };
    settle(network, node);
    assert_eq!(network.view(node).cluster.voters, voters);
    voters
}

#[test]
fn a_cluster_outlives_its_first_voter_once_it_has_grown() {
    for seed in 0..6 {
        let mut network = cluster(1, 4, 4, seed);
        network.set_weather(Weather {
            lost: 5,
            repeated: 5,
            ..Weather::default()
        });
        network.compact_after(20 + seed * 10, 0);
        network.boot_all();
        assert_eq!(change(&mut network, NodeId(3), &[2, 3]), ids(&[1, 2, 3]));
        assert_eq!(
            change(&mut network, FIRST, &[5]),
            ids(&[1, 2, 3, 5]),
            "asked by a voter"
        );
        assert_eq!(change(&mut network, NodeId(4), &[4]), ids(&[1, 2, 3, 4, 5]));
        network.crash(FIRST);
        network.crash(NodeId(4));
        for node in [2, 3, 5].map(NodeId) {
            network.catch_up(node);
            let command = network.tick(node);
            network.submit(node, command).expect("it has a vote");
        }
        for node in [FIRST, NodeId(4)] {
            network.restart(node).expect("opens");
            network.catch_up(node);
        }
        network.level();
        let view = network.view(FIRST);
        assert_eq!(view.cluster.voters, ids(&[1, 2, 3, 4, 5]));
    }
}

#[test]
fn a_voter_opens_while_the_ones_to_come_are_away() {
    for pause in [0, 1, 2, 5, 50, 20_000] {
        let mut network = cluster(1, 2, 4, pause);
        network.boot_all();
        let outcome = network.submit(FIRST, promote(0, &[2, 3]));
        assert!(outcome.is_ok(), "{outcome:?}");
        let fixed = |network: &mut Cluster| {
            let change = network.view(FIRST).cluster.change.clone();
            change.and_then(|change| change.effective)
        };
        network.wait(LONG, |network| fixed(network).is_some());
        let from = fixed(&mut network).expect("decided");
        for node in [2, 3].map(NodeId) {
            network.crash(node);
        }
        network.pass(Duration::from_millis(pause));
        let before = network.state(FIRST).applied().expect("a slot");
        assert!(before < from, "they have to decide it");
        if pause == 20_000 {
            assert_eq!(before.0 + 1, from.0, "all it can do alone");
        }
        for _ in 0..2 {
            network.crash(FIRST);
            network.restart(FIRST).expect("opens");
            let state = network.state(FIRST);
            assert_eq!(state.applied(), Some(before), "it decides nothing");
        }
        assert_eq!(fixed(&mut network), Some(from));
        for node in [2, 3].map(NodeId) {
            network.restart(node).expect("opens");
        }
        for node in [1, 2, 3].map(NodeId) {
            network.catch_up(node);
        }
        for node in [1, 2, 3] {
            network.boot(NodeId(node), 100 + node);
        }
        settle(&mut network, FIRST);
        assert_eq!(network.view(FIRST).cluster.voters, ids(&[1, 2, 3]));
        network.crash(FIRST);
        network.catch_up(NodeId(2));
        let command = network.tick(NodeId(2));
        network.submit(NodeId(2), command).expect("goes on");
    }
}

#[test]
fn a_leader_whose_proposal_came_to_nothing_makes_the_next_change() {
    let mut network = cluster(3, 2, 4, 3);
    network.boot_all();
    // Nobody hears the first voter, which hears everybody. So it goes on to
    // lead, beside the second one that takes over, and proposes in vain.
    for other in [2, 3, 4, 5].map(NodeId) {
        network.cut(FIRST, other);
    }
    network.pass(10 * SECOND);
    let voters = ids(&[1, 2, 3, 4]);
    assert_eq!(change(&mut network, NodeId(3), &[4]), voters);
    assert_eq!(network.view(FIRST).cluster.change, None);
    network.heal();
    network.pass(10 * SECOND);
    assert_eq!(change(&mut network, NodeId(3), &[5]), ids(&[1, 2, 3, 4, 5]));
    for node in network.up() {
        network.catch_up(node);
    }
    network.level();
}

#[test]
fn the_next_leader_makes_the_change_that_the_first_one_left() {
    let mut network = cluster(3, 1, 4, 4);
    network.boot_all();
    // The first voter hears nothing from now on, and nobody hears it.
    for other in [2, 3, 4].map(NodeId) {
        network.cut(FIRST, other);
        network.cut(other, FIRST);
    }
    let voters = change(&mut network, NodeId(3), &[4]);
    assert_eq!(voters, ids(&[1, 2, 3, 4]));
    network.heal();
    network.catch_up(FIRST);
    network.level();
    assert_eq!(network.view(FIRST).cluster.voters, voters);
}

const MARK: &str = "kept from somebody ";

/// A command that apply refuses and a message can be told by.
pub(super) fn marked(times: usize) -> Command {
    let mut command = admit(9, Roles::ALL);
    if let Command::Admit { url, .. } = &mut command {
        *url = MARK.repeat(times);
    }
    command
}

pub(super) fn has_mark(bytes: &[u8]) -> bool {
    let mut parts = bytes.windows(MARK.len());
    parts.any(|part| part == MARK.as_bytes())
}

/// Five nodes, of which the first is the third voter that hears nobody.
/// The request for a fourth voter is recorded, and the slot after it holds
/// what the first one never gets to see. Returns both slots. No voter makes
/// the change yet.
pub(super) fn requested_without_the_first() -> (Cluster, Slot, Slot) {
    let mut network = cluster(3, 2, 4, 5);
    network.boot_all();
    let (second, third) = (NodeId(2), NodeId(3));
    let silence = |network: &mut Cluster| {
        for other in [2, 3, 4, 5].map(NodeId) {
            network.cut(FIRST, other);
        }
    };
    // Nobody hears the first voter, so that the second one leads.
    silence(&mut network);
    for _ in 0..20 {
        let command = network.tick(second);
        network.submit(second, command).expect("applies");
        network.pass(SECOND);
    }
    // It has to be up in the last state that it sees. One that is down
    // leaves the lead to the others.
    network.heal();
    let up = |network: &mut Cluster| network.view(FIRST).nodes[&FIRST].up;
    assert!(network.wait(LONG, up));
    silence(&mut network);
    hold_change(&mut network, &[1, 2, 3], 1_000 * LONG);
    // The leader sends out the request by itself. What the third voter
    // hands to it is known by reference, and the first voter hears that it
    // is decided and never what it is.
    network.lose_if(|to, _, _, bytes| to == FIRST && has_mark(bytes));
    let large = marked(10_000);
    let request = network.send(second, promote(0, &[4]));
    let large = network.send(third, large);
    let slot_of = |answer| match answer {
        Some(RegistryEvent::Completed { slot, .. }) => slot,
        other => panic!("{other:?}"),
    };
    let requested = slot_of(network.answer(second, request));
    let missing = slot_of(network.answer(third, large));
    (network, requested, missing)
}

pub(super) fn hold_change(network: &mut Cluster, voters: &[u64], time: Duration) {
    let until = network.now() + time;
    for voter in voters.iter().copied().map(NodeId) {
        network.hold_change(voter, until);
    }
}

/// Lets the first voter hear the others and lead again, while `cuts` stay.
/// It still shows the change as one that nobody has made.
pub(super) fn first_returns(
    network: &mut Cluster,
    (requested, missing): (Slot, Slot),
    cuts: &[(NodeId, NodeId)],
) {
    network.heal();
    for (from, to) in cuts {
        network.cut(*from, *to);
    }
    network.pass(10 * SECOND);
    let recorded = VoterChange {
        requested,
        voters: ids(&[1, 2, 3, 4]),
        effective: None,
        cancelled: false,
    };
    assert_eq!(network.state(FIRST).applied(), Some(Slot(missing.0 - 1)));
    let view = network.view(FIRST);
    assert_eq!(view.cluster.change, Some(recorded));
    assert!(view.nodes[&FIRST].up);
}

#[test]
fn a_voter_that_cannot_apply_what_it_knows_changes_no_voters() {
    let (mut network, requested, missing) = requested_without_the_first();
    let third = NodeId(3);
    hold_change(&mut network, &[2, 3], Duration::ZERO);
    settle(&mut network, third);
    let voters = ids(&[1, 2, 3, 4, 5]);
    assert_eq!(change(&mut network, third, &[5]), voters);

    first_returns(&mut network, (requested, missing), &[]);
    hold_change(&mut network, &[1], Duration::ZERO);
    for _ in 0..3 {
        for node in [2, 3, 4, 5].map(NodeId) {
            let command = network.tick(node);
            network.send(node, command);
        }
        network.pass(SECOND);
        assert_eq!(network.view(third).cluster.change, None);
        assert_eq!(network.view(third).cluster.voters, voters);
    }

    network.lose_if(|_, _, _, _| false);
    network.catch_up(FIRST);
    network.level();
    assert_eq!(network.view(FIRST).cluster.voters, voters);
}

#[test]
fn a_voter_that_cannot_apply_what_it_knows_adds_no_node_that_went_down() {
    let (mut network, requested, missing) = requested_without_the_first();
    let (third, fourth) = (NodeId(3), NodeId(4));
    let cuts = [(fourth, NodeId(2)), (fourth, third)];
    for (from, to) in cuts {
        network.cut(from, to);
    }
    let down = |network: &mut Cluster| !network.view(third).nodes[&fourth].up;
    assert!(network.wait(LONG, down));

    // For the first voter the node is up, and it hears from it.
    first_returns(&mut network, (requested, missing), &cuts);
    assert!(network.view(FIRST).nodes[&fourth].up);
    hold_change(&mut network, &[1, 2, 3], Duration::ZERO);
    for _ in 0..3 {
        for node in [2, 3, 5].map(NodeId) {
            let command = network.tick(node);
            network.send(node, command);
        }
        network.pass(SECOND);
        assert!(down(&mut network));
        let cluster = network.view(third).cluster.clone();
        assert_eq!(cluster.voters, ids(&[1, 2, 3]));
        let change = cluster.change.as_ref().expect("recorded");
        assert_eq!(change.effective, None);
    }
}

#[test]
fn a_change_waits_for_a_node_that_is_up_and_behind() {
    let mut network = cluster(3, 2, 4, 13);
    network.boot_all();
    let fourth = NodeId(4);
    network.lose_if(move |to, _, _, bytes| to == fourth && has_mark(bytes));
    // It takes a slot, whatever comes of it.
    let large = network.submit(FIRST, marked(10_000));
    large.expect_err("nothing takes this much");
    let requested = network.submit(FIRST, promote(0, &[4]));
    requested.expect("recorded");
    network.pass(LONG);
    let view = network.view(FIRST);
    assert!(view.nodes[&fourth].up);
    assert_eq!(view.cluster.change.as_ref().expect("open").effective, None);
    network.lose_if(|_, _, _, _| false);
    let decided = decided_change(&mut network, FIRST);
    assert!(decided.effective.is_some());
}

/// The change that `node` shows as decided, once it does.
pub(super) fn decided_change(network: &mut Cluster, node: NodeId) -> VoterChange {
    let change = |network: &mut Cluster| {
        let change = network.view(node).cluster.change.clone();
        change.filter(|change| change.effective.is_some())
    };
    network.wait(LONG, |network| change(network).is_some());
    change(network).expect("decided")
}

/// The slot that `node` has applied, and no more than it does by itself.
fn at_rest(network: &mut Cluster, node: NodeId) -> Slot {
    network.pass(60 * SECOND);
    network.state(node).applied().expect("a slot")
}

#[test]
fn one_tick_begins_the_new_voters_when_nothing_else_happens() {
    let mut network = cluster(1, 2, 4, 6);
    network.boot_all();
    let outcome = network.submit(NodeId(2), promote(0, &[2, 3]));
    assert!(outcome.is_ok(), "{outcome:?}");
    let change = decided_change(&mut network, FIRST);
    let from = change.effective.expect("decided");
    for node in [1, 2, 3].map(NodeId) {
        assert_eq!(at_rest(&mut network, node).0 + 1, from.0, "{node}");
        assert_eq!(network.view(node).cluster.change, Some(change.clone()));
        assert_eq!(network.view(node).cluster.voters, ids(&[1]));
    }
    let tick = network.tick(FIRST);
    network.submit(FIRST, tick).expect("the others help");
    for node in [1, 2, 3].map(NodeId) {
        assert_eq!(at_rest(&mut network, node), from, "{node}");
        assert_eq!(network.view(node).cluster.change, None);
        assert_eq!(network.view(node).cluster.voters, change.voters);
    }
    network.level();
}

#[test]
fn two_of_three_voters_come_as_far_as_the_last_slot_that_is_theirs() {
    let mut network = cluster(3, 1, 4, 7);
    network.boot_all();
    let (second, fourth) = (NodeId(2), NodeId(4));
    let outcome = network.submit(second, promote(0, &[4]));
    assert!(outcome.is_ok(), "{outcome:?}");
    let change = decided_change(&mut network, second);
    let from = change.effective.expect("decided");
    network.crash(FIRST);
    network.crash(fourth);
    let tick = network.tick(second);
    let request = network.send(second, tick);
    for node in [second, NodeId(3)] {
        assert_eq!(at_rest(&mut network, node).0 + 1, from.0, "{node}");
        assert_eq!(network.view(node).cluster.change, Some(change.clone()));
    }
    // Either of the two that are away is enough.
    network.restart(fourth).expect("opens");
    network.catch_up(fourth);
    network.boot(fourth, 104);
    settle(&mut network, second);
    assert_eq!(network.view(second).cluster.voters, change.voters);
    assert!(network.answer(second, request).is_some());
    network.restart(FIRST).expect("opens");
    network.catch_up(FIRST);
    network.level();
}

#[test]
fn new_voters_that_miss_an_old_slot_wait_for_the_one_that_has_it() {
    let mut network = cluster(1, 2, 4, 8);
    network.boot_all();
    let (second, third) = (NodeId(2), NodeId(3));
    let outcome = network.submit(FIRST, promote(0, &[2, 3]));
    assert!(outcome.is_ok(), "{outcome:?}");
    let from = decided_change(&mut network, FIRST).effective;
    let from = from.expect("decided");
    // The others hear that there is a slot, and not what it holds. It is one
    // of the last, because nobody votes on what is too far ahead.
    network.lose_if(|to, _, _, bytes| to != FIRST && has_mark(bytes));
    network.wait(LONG, |network| {
        network.state(FIRST).applied() >= Some(Slot(from.0 - 20))
    });
    let request = network.send(FIRST, marked(10));
    let missing = match network.answer(FIRST, request) {
        Some(RegistryEvent::Completed { slot, .. }) => slot,
        other => panic!("{other:?}"),
    };
    assert!(missing < from, "{missing} is not of the old voter");
    settle(&mut network, FIRST);
    assert!(network.state(FIRST).applied() >= Some(from));
    for node in [second, third] {
        assert!(network.state(node).applied() < Some(missing), "{node}");
    }

    // They are a majority by now, and still nothing without the first.
    network.crash(FIRST);
    network.lose_if(|_, _, _, _| false);
    let tick = network.tick(second);
    network.send(second, tick);
    for node in [second, third] {
        assert!(at_rest(&mut network, node) < missing, "{node}");
    }
    network.restart(FIRST).expect("opens");
    for node in [FIRST, second, third] {
        network.catch_up(node);
    }
    network.level();
    network.crash(FIRST);
    let tick = network.tick(second);
    network.submit(second, tick).expect("they hold it all now");
}

/// A request for more voters that is refused, of which a second copy to
/// another voter is still on its way when the node that was not ready is.
/// That voter can be `behind`, so that it does not know of the first copy,
/// and the ones that do can have it from a snapshot.
fn refused_and_late(behind: bool, restored: bool) {
    let mut network = cluster(3, 2, 4, 9);
    network.boot_all();
    let (second, fourth, asks) = (NodeId(2), NodeId(4), NodeId(5));
    let incarnation = Incarnation {
        generation: GENERATION,
        node: fourth,
        boot_slot: network.view(fourth).nodes[&fourth].boot.expect("booted"),
    };
    let down = network.submit(fourth, Command::Down { incarnation });
    assert!(down.is_ok(), "{down:?}");
    network.crash(fourth);
    network.catch_up(asks);

    // No answer and no news come back until there is a second copy.
    type Copies = Vec<(NodeId, Origin, RegistryMessage)>;
    let copies = Arc::new(Mutex::new((None, Copies::new())));
    let kept = copies.clone();
    network.lose_if(move |to, origin, message, _| {
        if behind && to == second && !matches!(message, RegistryMessage::Relay { .. }) {
            return true;
        }
        if matches!(message, RegistryMessage::Relay { .. }) && origin.peer.node != asks {
            return false;
        }
        let mut kept = kept.lock().expect("copies");
        let (first, late) = &mut *kept;
        let RegistryMessage::Relay { .. } = message else {
            return to == asks && first.is_some() && late.is_empty();
        };
        if *first.get_or_insert(to) == to {
            return false;
        }
        if late.is_empty() {
            late.push((to, origin, message.clone()));
        }
        true
    });
    let request = network.send(asks, promote(0, &[4]));
    let refused = match network.answer(asks, request) {
        Some(RegistryEvent::Completed { slot, outcomes, .. }) => {
            let not_ready = Err(Rejected::NotReady { node: fourth });
            assert_eq!(outcomes[..], [not_ready]);
            slot
        }
        other => panic!("{other:?}"),
    };
    let (_, late) = std::mem::take(&mut *copies.lock().expect("copies"));
    let [(to, origin, message)] = &late[..] else {
        panic!("nobody else was asked");
    };
    assert_eq!(*to, second);
    let RegistryMessage::Relay { proposal, .. } = message else {
        panic!("{message:?}");
    };

    network.restart(fourth).expect("opens");
    network.boot(fourth, 104);
    let knows = [1, 2, 3].map(NodeId).into_iter();
    let knows = knows.filter(|voter| !behind || *voter != second);
    if restored {
        network.compact_after(1, 0);
        let tick = network.tick(FIRST);
        network.submit(FIRST, tick).expect("applies");
        for voter in knows.clone() {
            network.catch_up(voter);
        }
        for (voter, nonce) in knows.zip(200..) {
            network.crash(voter);
            network.restart(voter).expect("opens");
            network.boot(voter, nonce);
        }
    }
    assert_eq!(network.state(second).applied() < Some(refused), behind);
    assert_eq!(network.times_decided(proposal), 1);
    network.inbox(second).deliver(*origin, message.clone());
    network.pass(SECOND / 100);
    network.lose_if(|_, _, _, _| false);
    network.pass(10 * SECOND);
    // Whoever knows what came of the first one proposes no second.
    let times = if behind { 2 } else { 1 };
    assert_eq!(network.times_decided(proposal), times);
    network.level();
    let view = network.view(FIRST);
    assert!(view.applied > refused);
    assert!(view.nodes[&fourth].up);
    assert_eq!(view.cluster.change, None, "it was refused");
    assert_eq!(view.cluster.voters, ids(&[1, 2, 3]));
    let voters = change(&mut network, asks, &[4]);
    assert_eq!(voters, ids(&[1, 2, 3, 4]), "asked anew");
}

#[test]
fn a_refused_change_stays_refused_when_a_copy_comes_later() {
    for behind in [false, true] {
        for restored in [false, true] {
            refused_and_late(behind, restored);
        }
    }
}

/// Fails one disk operation of a new voter while it takes in the last slots
/// before it votes and the first one that it votes on. Checks every way in
/// which it can come back while the first voter is away. Returns whether
/// anything failed, and whether it was before that first slot.
fn fail_new_voter(operation: usize) -> Option<bool> {
    let second = NodeId(2);
    let run = || {
        let mut network = cluster(1, 2, 4, 10);
        network.boot_all();
        let outcome = network.submit(FIRST, promote(0, &[2, 3]));
        assert!(outcome.is_ok(), "{outcome:?}");
        let from = decided_change(&mut network, FIRST).effective;
        let from = from.expect("decided");
        {
            let disk = network.disk(second);
            let mut disk = disk.disk();
            disk.fail_at = Some(disk.operations + operation);
        }
        for _ in 0..4 {
            network.pass(SECOND / 10);
            let tick = network.tick(FIRST);
            network.send(FIRST, tick);
        }
        network.pass(SECOND);
        (network, from)
    };
    let (network, from) = run();
    if network.is_up(second) {
        return None;
    }
    let left = aftermaths(&network.disk(second).disk());
    let (mut before, told) = (false, network.state(FIRST).applied());
    for (what, disk) in &left {
        let (mut network, _) = run();
        let context = format!("operation {operation}, {what}");
        network.crash(second);
        network.crash(FIRST);
        network.lose_from(FIRST);
        network.set_disk(second, disk.clone());
        let restarted = network.restart(second);
        restarted.unwrap_or_else(|error| panic!("{context}: {error}"));
        before |= network.state(second).applied() < Some(from);
        // Without the first voter these two can lack an old slot. They wait
        // for it then, and decide nothing in its place.
        network.pass(5 * SECOND);
        network.restart(FIRST).expect("opens");
        for node in [1, 2, 3].map(NodeId) {
            network.catch_up(node);
        }
        network.boot(second, 77);
        settle(&mut network, second);
        network.level();
        let voters = network.view(second).cluster.voters.clone();
        assert_eq!(voters, ids(&[1, 2, 3]), "{context}");
        assert!(network.state(second).applied() >= told, "{context}");
        network.crash(FIRST);
        let tick = network.tick(second);
        let outcome = network.submit(second, tick);
        outcome.unwrap_or_else(|error| panic!("{context}: {error:?}"));
    }
    Some(before)
}

#[test]
fn a_new_voter_comes_back_from_any_failed_operation() {
    let next = AtomicUsize::new(0);
    let failed: Vec<bool> = std::thread::scope(|scope| {
        let work = || {
            let operations = std::iter::repeat_with(|| next.fetch_add(1, Ordering::Relaxed));
            operations.map_while(fail_new_voter).collect::<Vec<_>>()
        };
        let workers: Vec<_> = (0..6).map(|_| scope.spawn(work)).collect();
        let joined = workers.into_iter().map(|worker| worker.join());
        joined
            .flat_map(|failed| failed.expect("no worker failed"))
            .collect()
    });
    let before = failed.iter().filter(|before| **before).count();
    let after = failed.len() - before;
    assert!(before > 20 && after > 4, "{before} and {after}");
}

/// The only voter of a cluster in which two more nodes run.
pub(super) fn lone_voter() -> (Memory, Rig) {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    let mut rig = Rig::cold(bootstrap(1, 2), Vec::new());
    let mut seq = 0;
    let mut run = |rig: &mut Rig, from: Option<Incarnation>, command: Command| {
        seq += 1;
        rig.apply(from, command.clone()).expect("applies");
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from,
            commands: vec![command],
        };
        decide(&mut engine, &proposal);
    };
    let command = rig.boot_command(1);
    run(&mut rig, None, command);
    let first = Some(rig.incarnation(1));
    run(&mut rig, first, token(60_000, 3, Roles::ALL));
    for node in [2, 3] {
        run(&mut rig, first, admit_until(60_000, node, Roles::ALL));
        let command = rig.boot_command(u64::from(node));
        run(&mut rig, None, command);
    }
    assert_eq!(engine.registry().snapshot(), rig.registry.snapshot());
    drop(engine);
    (memory, rig)
}

/// The engine of the only voter, in the midst of nodes that are well.
pub(super) struct Lone {
    engine: Engine<Memory>,
    pub sent: Sent,
}

impl Lone {
    pub fn open(memory: Memory, seed: u8) -> Result<Self, OpenError> {
        let sent = Sent::default();
        let seat = Seat {
            outbox: Box::new(sent.clone()),
            ..seat(seed)
        };
        let mut engine = open_as_seen(&memory, seat)?;
        engine.resume();
        Ok(Self { engine, sent })
    }

    /// Lets the other nodes answer whatever they were asked.
    fn answer(&mut self) {
        let view = self.engine.registry().view().expect("a cluster");
        for (id, node) in view.nodes.iter() {
            let boot_slot = node.boot.filter(|_| !node.stopped);
            let Some(boot_slot) = boot_slot.filter(|_| *id != FIRST) else {
                continue;
            };
            for message in self.sent.of(*id) {
                let RegistryMessage::Probe(probe) = message else {
                    continue;
                };
                let from = Incarnation {
                    generation: GENERATION,
                    node: *id,
                    boot_slot,
                };
                let health = Health {
                    from,
                    digests: Vec::new(),
                    ..probe
                };
                for (dialed, message) in [
                    (false, RegistryMessage::Heartbeat(health.clone())),
                    (true, RegistryMessage::ProbeSeen(health)),
                ] {
                    let peer = PeerId {
                        node: *id,
                        boot: Some(boot_slot),
                    };
                    let origin = Origin {
                        peer,
                        class: LinkClass::Control,
                        dialed,
                        link: 0,
                    };
                    self.engine.deliver(self.engine.now(), origin, message);
                }
            }
        }
        self.sent.clear();
    }

    /// Takes a turn in which no time passes.
    pub fn go_on(&mut self) -> Result<(), HaltReason> {
        let now = self.engine.now();
        self.engine.run(now, &mut Vec::new())
    }

    /// Lets time pass. Returns whether the disk is still good.
    pub fn pass(&mut self, time: Duration) -> bool {
        let end = self.engine.now() + time;
        for _ in 0..10_000 {
            self.answer();
            if self.go_on().is_err() {
                return false;
            }
            let due = self.engine.deadline().map(|at| at.max(self.engine.now()));
            let next = due.filter(|at| *at <= end);
            if next.is_none() && self.engine.now() == end {
                return true;
            }
            let next = next.unwrap_or(end);
            if self.engine.run(next, &mut Vec::new()).is_err() {
                return false;
            }
        }
        panic!("it never rests");
    }
}

impl Deref for Lone {
    type Target = Engine<Memory>;

    fn deref(&self) -> &Engine<Memory> {
        &self.engine
    }
}

impl DerefMut for Lone {
    fn deref_mut(&mut self) -> &mut Engine<Memory> {
        &mut self.engine
    }
}

fn change_in(engine: &Engine<Memory>) -> Option<VoterChange> {
    engine.registry().view()?.cluster.change.clone()
}

#[test]
fn a_change_waits_for_a_node_that_went_down() {
    let (memory, rig) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    let proposal = |seq, from, command| Proposal {
        version: 1,
        id: ProposalId { seq, ..ID },
        from,
        commands: vec![command],
    };
    // Both share a slot, so the leader sees the change with a node down.
    let third = rig.incarnation(3);
    let down = Command::Down { incarnation: third };
    let both = [
        proposal(20, Some(rig.incarnation(1)), promote(0, &[2, 3])),
        proposal(21, Some(third), down),
    ];
    let now = engine.now();
    for request in &both {
        engine.request(now, submit(request.id.seq, request), &mut Vec::new());
    }
    engine.run(now, &mut Vec::new()).expect("goes on");
    let recorded = change_in(&engine).expect("recorded");
    assert_eq!(
        (recorded.voters, recorded.effective),
        (ids(&[1, 2, 3]), None)
    );
    assert!(engine.pass(60 * SECOND));
    assert_eq!(change_in(&engine).expect("recorded").effective, None);

    let boot = Command::Boot {
        generation: GENERATION,
        node: NodeId(3),
        expected_prev: Some(third.boot_slot),
        nonce: [0x33; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    decide_later(&mut engine, &proposal(22, None, boot));
    let decided = engine.registry().next_slot();
    assert!(engine.pass(60 * SECOND));
    let change = change_in(&engine).expect("still to come");
    let from = change.effective.expect("decided");
    assert!(from > decided);
    assert_eq!(engine.registry().next_slot(), from, "the others decide it");
}

#[test]
fn a_change_that_consensus_can_never_make_is_not_tried_again() {
    let (memory, _) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    assert!(engine.pass(SECOND));
    let applied = engine.registry().applied().expect("a slot");
    let record = |engine: &mut Lone, requested, voters: &[u32]| {
        engine.edit(|state| {
            state.cluster.change = Some(Change {
                requested,
                voters: ids(voters),
                effective: None,
                cancelled: false,
            });
        });
        engine.go_on().expect("goes on");
    };
    // Between two rounds, so that they do not hide another attempt.
    assert!(engine.pass(SECOND / 2));
    // No command and no snapshot leads to such a state.
    record(&mut engine, Slot(applied.0 - 1), &[1, 2, 2]);
    let round = engine.deadline().expect("a round");
    let pause = round.saturating_since(engine.now());
    assert!(pause > SECOND / 4 && engine.pass(pause));
    assert_eq!(engine.deadline(), Some(round + SECOND));
    assert_eq!(change_in(&engine).expect("recorded").effective, None);
    record(&mut engine, applied, &[1, 2, 3]);
    assert!(engine.pass(SECOND));
    let change = change_in(&engine).expect("still to come");
    assert!(change.effective.is_some(), "another one is tried");
}

#[test]
fn nobody_goes_on_with_other_voters_than_consensus() {
    let (memory, _) = lone_voter();
    let mut engine = Lone::open(memory.clone(), 2).expect("opens");
    let slot = engine.registry().next_slot();
    engine.edit(|state| state.cluster.voters = ids(&[2]));
    let ran = engine.go_on();
    assert_eq!(ran, Err(HaltReason::Corrupt { slot }));
    drop(engine);
    // Nothing of it was written.
    let engine = open_as_seen(&memory, seat(3)).expect("opens");
    assert_eq!(engine.registry().next_slot(), slot);
}

/// A node joins from a state and a consensus state that were taken apart,
/// which `edit` stands for. They agree on the voters of the next slot and
/// not on the ones that are to come. A `late` one joins only after those have
/// begun. Returns why the node halts, and the first slot of the new voters.
fn joins_from_two_captures(late: bool, edit: fn(&mut Change)) -> (Option<HaltReason>, Slot) {
    let mut network = cluster(3, 2, 4, 12);
    network.boot_all();
    let (second_voter, third, new) = (NodeId(2), NodeId(3), NodeId(6));
    let created = network.submit(FIRST, token(3_600_000, 1, Roles::ALL));
    created.expect("created");
    let admitted = network.submit(FIRST, admit_until(3_600_000, 6, Roles::ALL));
    admitted.expect("admitted");
    let through = network.state(FIRST).applied().expect("a slot");
    let outcome = network.submit(FIRST, promote(0, &[4]));
    outcome.expect("recorded");
    let from = decided_change(&mut network, FIRST).effective;
    let from = from.expect("decided");
    network.wait(LONG, |network| {
        network.state(FIRST).applied() >= Some(Slot(from.0 - 60))
    });
    // It stops here, well before the new voters begin.
    network.crash(second_voter);
    network.crash(third);
    let mut snapshot = network.read_snapshot(new, FIRST, through).expect("arrives");
    assert!(snapshot.through.0 + 1 < from.0);
    let mut registry = Registry::from_snapshot(&snapshot.state).expect("its own");
    registry.edit(|state| {
        let change = state.cluster.change.as_mut().expect("to come");
        edit(change);
        if change.voters.is_empty() {
            state.cluster.change = None;
        }
    });
    snapshot.state = registry.snapshot().into();
    let mut genesis = crate::genesis(GENERATION, ReplicaId(1));
    genesis.voters = ids(&[1, 2, 3]);
    genesis.leader_order = genesis.voters.clone();
    let admitted = Admitted {
        key: NodeKey([6; 32]),
        node: new,
        replica: ReplicaId(6),
        genesis,
        through,
        ..second()
    };
    network.compare_no_more();
    let mut join = Some((admitted, snapshot));
    if !late {
        let (admitted, snapshot) = join.take().expect("once");
        let joined = network.join(admitted, snapshot);
        joined.expect("nothing to see yet");
    }
    network.restart(second_voter).expect("opens");
    network.restart(third).expect("opens");
    settle(&mut network, FIRST);
    if let Some((admitted, snapshot)) = join {
        let joined = network.join(admitted, snapshot);
        joined.expect("nothing to see yet");
    }
    network.pass(10 * SECOND);
    let events = network.events(new);
    let halted = events.iter().find_map(|event| match event {
        RegistryEvent::Halted(reason) => Some(*reason),
        _ => None,
    });
    assert_eq!(network.is_up(new), halted.is_none());
    (halted, from)
}

#[test]
fn parts_of_two_captures_go_no_further_than_the_new_voters() {
    for late in [false, true] {
        let (halted, _) = joins_from_two_captures(late, |_| {});
        assert_eq!(halted, None, "late: {late}");
    }
    type Edit = fn(&mut Change);
    let edits: [(&str, Edit); 3] = [
        ("no change", |change| change.voters.clear()),
        ("another voter", |change| change.voters[3] = ReplicaId(5)),
        ("a slot later", |change| {
            change.effective = change.effective.map(|from| Slot(from.0 + 1));
        }),
    ];
    for (what, edit) in &edits {
        let (halted, slot) = joins_from_two_captures(false, *edit);
        assert_eq!(halted, Some(HaltReason::Corrupt { slot }), "{what}");
    }
    // One that comes late gets many slots at once and looks only after
    // them. By then a difference in a single slot is over, and one that
    // stays shows.
    for (what, edit) in &edits[..2] {
        let (halted, from) = joins_from_two_captures(true, *edit);
        let Some(HaltReason::Corrupt { slot }) = halted else {
            panic!("{what}: {halted:?}");
        };
        assert!(slot > from, "{what}: {slot} is not past {from}");
    }
}

#[test]
fn a_snapshot_holds_only_a_change_that_a_command_can_make() {
    let mut rig = rig(3, 6);
    rig.run(promote(0, &[4])).expect("recorded");
    let requested = rig.registry.applied().expect("a slot").0;
    let long = LEAD_TIME + 10;
    // How many slots came after the request, the voters before and after,
    // and in which slot after the request they begin.
    type Case = (u64, &'static [u32], &'static [u32], Option<u64>, bool);
    let cases: [Case; 20] = [
        (0, &[1, 2, 3], &[1, 2, 3, 4], None, true),
        (long, &[1, 2, 3], &[1, 2, 3, 4], None, true),
        (0, &[1], &[1, 2, 3], None, true),
        (0, &[2], &[1, 2, 3], None, true),
        (0, &[1], &[1, 2], None, false),
        (0, &[1], &[1, 2, 3, 4], None, false),
        (0, &[1, 2, 3], &[1, 2, 3], None, false),
        (0, &[1, 2, 3], &[1, 2, 3, 4, 5], None, false),
        (0, &[1, 2, 3], &[1, 2, 4, 5], None, false),
        (0, &[1, 2, 3], &[2, 3, 4, 5], None, false),
        (0, &[1, 2, 3], &[1, 3, 2, 4], None, false),
        (0, &[1, 2, 3], &[1, 2, 3, 3], None, false),
        // It is decided after the request, and not after what is applied.
        (0, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME), false),
        (10, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME), false),
        (10, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME + 1), true),
        (10, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME + 10), true),
        (10, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME + 11), false),
        (10, &[1, 2, 3], &[1, 2, 3, 4], Some(11), false),
        (long, &[1, 2, 3], &[1, 2, 3, 4], Some(long), false),
        (long, &[1, 2, 3], &[1, 2, 3, 4], Some(long + 1), true),
    ];
    let full: Vec<_> = (1..=1_025).map(ReplicaId).collect();
    for (voters, valid) in [(1_024, true), (1_025, false)] {
        let change = Change {
            requested: Slot(0),
            voters: full[..voters].to_vec(),
            effective: None,
            cancelled: false,
        };
        assert_eq!(change.is_valid(&full[..voters - 1], Slot(0)), valid);
    }
    // One can leave as well, and a change that was called off can end with
    // the voters that there were.
    let leaves: [(Case, bool); 14] = [
        ((0, &[1, 2, 3], &[1, 3], None, true), false),
        ((0, &[1, 2, 3], &[1, 3], None, true), true),
        ((0, &[1, 2], &[2], None, true), false),
        ((0, &[1, 2, 3], &[3], None, false), false),
        ((0, &[1, 2, 3], &[1, 4], None, false), false),
        ((0, &[1], &[], None, false), false),
        ((0, &[1, 2, 3], &[3, 1], None, false), false),
        ((10, &[1, 2, 3], &[1, 3], Some(LEAD_TIME + 1), true), false),
        ((10, &[1, 2, 3], &[1, 3], Some(LEAD_TIME + 1), true), true),
        (
            (10, &[1, 2, 3], &[1, 2, 3], Some(LEAD_TIME + 1), true),
            true,
        ),
        (
            (10, &[1, 2, 3], &[1, 2, 3], Some(LEAD_TIME + 1), false),
            false,
        ),
        ((10, &[1, 2, 3], &[1, 2, 3], Some(LEAD_TIME), false), true),
        ((10, &[1, 2, 3], &[1, 2, 3], None, false), true),
        (
            (10, &[1, 2, 3], &[1, 2, 3, 4], Some(LEAD_TIME + 1), true),
            true,
        ),
    ];
    let cases = cases.into_iter().map(|case| (case, false)).chain(leaves);
    for (case, cancelled) in cases {
        let (later, before, after, from, valid) = case;
        let mut registry = rig.registry.clone();
        for _ in 0..later {
            registry
                .apply_slot(registry.next_slot(), &[])
                .expect("next");
        }
        registry.edit(|state| {
            state.cluster.voters = ids(before);
            let change = state.cluster.change.as_mut().expect("recorded");
            change.voters = ids(after);
            change.effective = from.map(|from| Slot(requested + from));
            change.cancelled = cancelled;
        });
        let restored = Registry::from_snapshot(&registry.snapshot());
        assert_eq!(restored.is_ok(), valid, "{case:?} {cancelled}");
    }
}

#[test]
fn a_node_can_join_right_before_new_voters_count() {
    let (memory, rig) = lone_voter();
    let mut engine = Lone::open(memory, 2).expect("opens");
    let commands = [admit_until(60_000, 4, Roles::ALL), promote(0, &[2, 3])];
    for (seq, command) in (20..).zip(commands) {
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from: Some(rig.incarnation(1)),
            commands: vec![command],
        };
        decide_later(&mut engine, &proposal);
    }
    assert!(engine.pass(3 * SECOND));
    let change = change_in(&engine).expect("still to come");
    let next = engine.registry().next_slot();
    assert_eq!(change.effective, Some(next));
    let admitted = Admitted {
        key: NodeKey([4; 32]),
        node: NodeId(4),
        replica: ReplicaId(4),
        ..second()
    };
    let joined = Engine::join(Memory::default(), admitted, [4; 32], engine.export());
    assert_eq!(joined.expect("joins").registry().next_slot(), next);
}

fn decide_later(engine: &mut Engine<Memory>, proposal: &Proposal) {
    let mut events = Vec::new();
    let now = engine.now();
    engine.request(now, submit(proposal.id.seq, proposal), &mut events);
    engine.run(now, &mut events).expect("goes on");
    let done = events
        .iter()
        .any(|event| matches!(event, RegistryEvent::Completed { .. }));
    assert!(done, "{events:?}");
}

#[test]
fn a_change_survives_a_power_cut_at_every_moment() {
    let (memory, rig) = lone_voter();
    let start = memory.disk().after_restart();
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: 30, ..ID },
        from: Some(rig.incarnation(1)),
        commands: vec![promote(0, &[2, 3])],
    };
    let run = |memory: &Memory| -> bool {
        let Ok(mut engine) = Lone::open(memory.clone(), 2) else {
            return false;
        };
        let now = engine.now();
        engine.request(now, submit(30, &proposal), &mut Vec::new());
        engine.pass(3 * SECOND)
    };
    let whole = Memory::new(start.clone());
    assert!(run(&whole));
    let operations = whole.disk().operations;
    let (mut recorded, mut fixed) = (0, 0);
    for fail_at in 0..operations {
        let memory = Memory::new(start.clone());
        memory.disk().fail_at = Some(fail_at);
        assert!(!run(&memory), "operation {fail_at} did not matter");
        for (what, disk) in aftermaths(&memory.disk()) {
            // This must not wait for the voters to come.
            let opened = Lone::open(Memory::new(disk), 3);
            let mut engine =
                opened.unwrap_or_else(|error| panic!("operation {fail_at}, {what}: {error}"));
            match change_in(&engine) {
                Some(change) if change.effective.is_some() => fixed += 1,
                Some(_) => recorded += 1,
                None => {}
            }
            let voted = change_in(&engine).is_some();
            assert!(engine.pass(4 * SECOND));
            let change = change_in(&engine);
            assert_eq!(change.is_some(), voted, "operation {fail_at}, {what}");
            if let Some(change) = change {
                let from = change.effective.expect("made by whoever is there");
                assert_eq!(engine.registry().next_slot(), from);
            }
        }
    }
    assert!(recorded > 10 && fixed > 100, "{recorded} and {fixed}");
}
