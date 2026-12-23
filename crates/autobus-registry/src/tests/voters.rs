//! Changes of the voters, from the request of an admin to the slot that new
//! voters decide.

use std::time::Duration;

use autobus_core::registry::{RegistryEvent, VoterChange};

use super::admission::{admit, decide, second, token};
use super::cluster::{Cluster, LONG, cluster};
use super::durable::{create, seat, submit};
use super::*;
use crate::engine::Engine;
use crate::testing::disk::{Memory, aftermaths};
use crate::voters::Decided;
use crate::{Admitted, Weather};

const SECOND: Duration = Duration::from_secs(1);
const FIRST: NodeId = NodeId(1);

fn ids(ids: &[u32]) -> Vec<ReplicaId> {
    ids.iter().copied().map(ReplicaId).collect()
}

fn promote(expect: &[u32], nodes: &[u64]) -> Command {
    Command::Promote {
        by: ADMIN,
        expect: ids(expect),
        nodes: nodes.iter().copied().map(NodeId).collect(),
    }
}

/// `nodes` nodes that have booted, of which the first `voters` vote.
fn rig(voters: usize, nodes: u64) -> Rig {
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
            rig.run(promote(voters, nodes)),
            outcome,
            "{voters:?} and {nodes:?}"
        );
        let expected = outcome.ok().map(|applied| match applied {
            Applied::Promote { voters } => VoterChange {
                requested: slot,
                voters,
                effective: None,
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
    let mut stranger = promote(&[1], &[2, 3]);
    if let Command::Promote { by, .. } = &mut stranger {
        *by = ClientKey([0; 32]);
    }
    assert_eq!(rig.run(stranger), Err(Rejected::NotPermitted));
    for expect in [&[][..], &[2], &[1, 2], &[1, 1]] {
        let voters = ids(&[1]);
        let outcome = rig.run(promote(expect, &[2, 3]));
        assert_eq!(outcome, Err(Rejected::VotersChanged { voters }));
    }
    rig.down(3).expect("down");
    let not_ready = |node| Err(Rejected::NotReady { node: NodeId(node) });
    assert_eq!(rig.run(promote(&[1], &[2, 3])), not_ready(3));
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
        commands: vec![promote(&[1], &[2, 4])],
    };
    let entry = other.apply(other.next_slot(), &proposal).expect("next");
    assert_eq!(entry.outcomes, [not_ready(2)]);

    rig.run(promote(&[1], &[2, 4])).expect("recorded");
    rig.boot(3);
    for again in [promote(&[1], &[2, 4]), promote(&[1], &[2, 3])] {
        assert_eq!(rig.run(again), Err(Rejected::ChangePending));
    }
}

#[test]
fn new_voters_count_from_the_slot_that_consensus_names() {
    let mut rig = rig(1, 3);
    rig.run(promote(&[1], &[2, 3])).expect("recorded");
    let recorded = rig.registry.applied().expect("a slot");
    let mut registry = rig.registry.clone();
    let decided_in = registry.next_slot();
    let from = Slot(decided_in.0 + 5);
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
        });
        assert_eq!(view.cluster.change, change, "{slot}");
        let voters = if votes { &[1, 2, 3][..] } else { &[1] };
        assert_eq!(view.cluster.voters, ids(voters), "{slot}");
        // Whoever reads this much of it goes on like everybody else.
        let snapshot = registry.snapshot();
        registry = Registry::from_snapshot(&snapshot).expect("own snapshot");
    }
    let mut replayed = rig.registry.clone();
    replayed.replay(slots.into_iter()).expect("replays");
    assert_eq!(replayed.snapshot(), registry.snapshot());
}

/// Lets the voters advance the time as they do anyway, until the change is
/// in effect at `node`: the slot that it begins with has to hold something.
fn settle(network: &mut Cluster, node: NodeId) {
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
fn change(network: &mut Cluster, node: NodeId, nodes: &[u64]) -> Vec<ReplicaId> {
    network.catch_up(node);
    let command = Command::Promote {
        by: ADMIN,
        expect: network.view(node).cluster.voters.clone(),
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
        let outcome = network.submit(FIRST, promote(&[1], &[2, 3]));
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

/// The only voter of a cluster in which two more nodes run.
fn lone_voter() -> (Memory, Rig) {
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
        run(&mut rig, first, admit(node, Roles::ALL));
        let command = rig.boot_command(u64::from(node));
        run(&mut rig, None, command);
    }
    assert_eq!(engine.registry().snapshot(), rig.registry.snapshot());
    drop(engine);
    (memory, rig)
}

/// Lets time pass for `engine`, to which nobody talks. Returns whether its
/// disk is still good.
fn alone_for(engine: &mut Engine<Memory>, time: Duration) -> bool {
    let end = engine.now() + time;
    for _ in 0..10_000 {
        if engine.run(engine.now(), &mut Vec::new()).is_err() {
            return false;
        }
        let due = engine.deadline().map(|at| at.max(engine.now()));
        let next = due.filter(|at| *at <= end);
        if next.is_none() && engine.now() == end {
            return true;
        }
        if engine.run(next.unwrap_or(end), &mut Vec::new()).is_err() {
            return false;
        }
    }
    panic!("it never rests");
}

fn change_in(engine: &Engine<Memory>) -> Option<VoterChange> {
    engine.registry().view()?.cluster.change.clone()
}

#[test]
fn a_change_waits_for_a_node_that_went_down() {
    let (memory, rig) = lone_voter();
    let mut engine = Engine::open(memory, seat(2)).expect("opens");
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
        proposal(20, Some(rig.incarnation(1)), promote(&[1], &[2, 3])),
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
    assert!(alone_for(&mut engine, 60 * SECOND));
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
    assert!(alone_for(&mut engine, 60 * SECOND));
    let change = change_in(&engine).expect("still to come");
    let from = change.effective.expect("decided");
    assert!(from > decided);
    assert_eq!(engine.registry().next_slot(), from, "the others decide it");
}

#[test]
fn a_node_can_join_right_before_new_voters_count() {
    let (memory, rig) = lone_voter();
    let mut engine = Engine::open(memory, seat(2)).expect("opens");
    let commands = [admit(4, Roles::ALL), promote(&[1], &[2, 3])];
    for (seq, command) in (20..).zip(commands) {
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from: Some(rig.incarnation(1)),
            commands: vec![command],
        };
        decide_later(&mut engine, &proposal);
    }
    assert!(alone_for(&mut engine, SECOND));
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
        commands: vec![promote(&[1], &[2, 3])],
    };
    let run = |memory: &Memory| -> bool {
        let Ok(mut engine) = Engine::open(memory.clone(), seat(2)) else {
            return false;
        };
        let now = engine.now();
        engine.request(now, submit(30, &proposal), &mut Vec::new());
        alone_for(&mut engine, SECOND)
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
            let opened = Engine::open(Memory::new(disk), seat(3));
            let mut engine =
                opened.unwrap_or_else(|error| panic!("operation {fail_at}, {what}: {error}"));
            match change_in(&engine) {
                Some(change) if change.effective.is_some() => fixed += 1,
                Some(_) => recorded += 1,
                None => {}
            }
            let voted = change_in(&engine).is_some();
            assert!(alone_for(&mut engine, 30 * SECOND));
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
