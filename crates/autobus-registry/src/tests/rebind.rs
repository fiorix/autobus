//! Another consensus member ID for a node that has lost its registry.

use std::time::Duration;

use autobus_core::registry::{HaltReason, NodeView, Rebind, RegistryEvent};
use autobus_core::time::MonoTime;

use super::admission::{admitted, decide, second};
use super::cluster::{Cluster, LONG, cluster};
use super::durable::seat;
use super::inspect::open_as_seen;
use super::leaving::demote;
use super::voters::{change, ids, promote, settle};
use super::*;
use crate::engine::{Engine, Seat};
use crate::testing::disk::Memory;
use crate::{Admitted, OpenError, Snapshot, Weather};

const FIRST: NodeId = NodeId(1);
const SECOND: Duration = Duration::from_secs(1);

/// What a node asks for that had `expect` and knows `last_boot` as its last.
fn lost(node: u64, expect: u32, operation: u8, last_boot: Option<Incarnation>) -> Command {
    Command::Rebind {
        generation: GENERATION,
        node: NodeId(node),
        expect: ReplicaId(expect),
        operation: [operation; 16],
        last_boot,
    }
}

fn has(replica: u32) -> Outcome {
    let replica = ReplicaId(replica);
    Ok(Applied::Rebind { replica })
}

impl Rig {
    /// Has node 1 ask for another member ID for `node`, which knows its last
    /// boot.
    pub(super) fn rebind(&mut self, node: u64, expect: u32, operation: u8) -> Outcome {
        let last_boot = Some(self.incarnation(node));
        self.run(lost(node, expect, operation, last_boot))
    }

    fn last_rebind(&self, node: u64) -> Option<Rebind> {
        self.view().nodes[&NodeId(node)].rebind
    }
}

#[test]
fn a_node_gets_another_member_id_and_keeps_the_rest() {
    let mut rig = super::voters::rig(3, 5);
    rig.down(4).expect("down");
    let before = rig.view().nodes[&NodeId(4)].clone();
    assert_eq!((before.replica, before.rebind), (ReplicaId(4), None));
    let last_boot = Some(rig.incarnation(4));
    let request = lost(4, 4, 7, last_boot);
    let entry = rig.entry(Some(rig.incarnation(2)), vec![request.clone()]);
    assert_eq!(entry.outcomes, [has(6)]);
    assert_eq!(entry.changed.nodes, [NodeId(4)]);
    let rebind = Some(Rebind {
        operation: [7; 16],
        previous: ReplicaId(4),
    });
    let expected = NodeView {
        replica: ReplicaId(6),
        rebind,
        ..before
    };
    let now = rig.view().nodes[&NodeId(4)].clone();
    assert_eq!(format!("{now:?}"), format!("{expected:?}"));

    // It boots as before, and gets a vote under that ID.
    let boot = rig.boot(4);
    assert_eq!(rig.apply(Some(boot), request), has(6), "it runs by now");
    let expect = rig.view().cluster.elected;
    let voters = ids(&[1, 2, 3, 6]);
    let promoted = rig.run(promote(expect.0, &[4]));
    assert_eq!(promoted, Ok(Applied::Promote { voters }));
    assert_eq!(rig.view().nodes[&NodeId(4)].rebind, rebind);

    // The next ID is another one again, whoever gets it.
    rig.down(5).expect("down");
    assert_eq!(rig.rebind(5, 5, 7), has(7));
}

#[test]
fn an_answer_that_got_lost_is_the_same_the_next_time() {
    let mut rig = super::voters::rig(3, 5);
    rig.down(4).expect("down");
    let first = lost(4, 4, 7, Some(rig.incarnation(4)));
    assert_eq!(rig.run(first.clone()), has(6));
    let same = |rig: &mut Rig| {
        let before = rig.state_bytes();
        assert_eq!(rig.by(2, first.clone()), has(6));
        // The operation is what counts, and not what else is known by now.
        assert_eq!(rig.by(1, lost(4, 4, 7, None)), has(6));
        let other = rig.run(lost(4, 6, 7, None));
        assert_eq!(other, Err(Rejected::NonceConflict));
        assert_eq!(rig.state_bytes(), before);
    };
    same(&mut rig);
    rig.boot(4);
    same(&mut rig);
    let expect = rig.view().cluster.elected;
    rig.run(promote(expect.0, &[4])).expect("recorded");
    same(&mut rig);
    rig.decide(&[1, 2, 3, 6]);
    same(&mut rig);
    rig.hand_votes(&[1, 2, 3]);
    rig.drain(4, true).expect("drains");
    same(&mut rig);

    // Whoever still goes by the old ID learns what became of it.
    let replica = ReplicaId(6);
    let operation = Some([7; 16]);
    let rebound = Err(Rejected::Rebound { replica, operation });
    rig.down(4).expect("down");
    assert_eq!(rig.rebind(4, 4, 8), rebound);
    // One that drains has copies to hand over, so it may come back.
    assert_eq!(rig.rebind(4, 6, 9), has(7));
    let (operation, previous) = ([9; 16], ReplicaId(6));
    let last = Rebind {
        operation,
        previous,
    };
    assert_eq!(rig.last_rebind(4), Some(last));
    let replica = ReplicaId(7);
    let operation = Some(operation);
    let rebound = Err(Rejected::Rebound { replica, operation });
    assert_eq!(rig.run(first), rebound, "only the last one is known");
    rig.down(5).expect("down");
    let (replica, operation) = (ReplicaId(5), None);
    let never = Err(Rejected::Rebound { replica, operation });
    assert_eq!(rig.rebind(5, 4, 8), never);
}

#[test]
fn a_member_id_is_not_given_to_just_anybody() {
    let mut rig = super::voters::rig(3, 6);
    let last = Some(rig.incarnation(4));
    let before = rig.state_bytes();
    let hold = |rig: &mut Rig, request: Command, refusal: Rejected| {
        let before = rig.state_bytes();
        assert_eq!(rig.run(request.clone()), Err(refusal), "{request:?}");
        assert_eq!(rig.state_bytes(), before);
    };
    let present = |replica| Rejected::Rebound {
        replica: ReplicaId(replica),
        operation: None,
    };
    hold(&mut rig, lost(9, 4, 1, last), Rejected::UnknownNode);
    let mut other = lost(4, 4, 1, last);
    if let Command::Rebind { generation, .. } = &mut other {
        *generation = GenerationId([9; 16]);
    }
    hold(&mut rig, other, Rejected::Invalid);
    hold(&mut rig, lost(4, 5, 1, last), present(4));
    // The first reason that there is, of three.
    hold(&mut rig, lost(2, 2, 1, last), Rejected::StillVotes);
    let stale = rig.stale_boot(4);
    hold(&mut rig, lost(4, 4, 1, None), stale.clone());
    hold(&mut rig, lost(4, 4, 1, last), Rejected::StillRuns);
    assert_eq!(rig.state_bytes(), before);

    // One that is to vote is one that votes, and so is one that is to vote no
    // more.
    let expect = rig.view().cluster.elected;
    rig.run(promote(expect.0, &[4])).expect("recorded");
    rig.down(4).expect("down");
    hold(&mut rig, lost(4, 4, 1, last), Rejected::StillVotes);
    rig.decide(&[1, 2, 3, 4]);
    let expect = rig.view().cluster.elected;
    let demoted = super::leaving::demote(expect.0, 4);
    rig.run(demoted).expect("recorded");
    hold(&mut rig, lost(4, 4, 1, last), Rejected::StillVotes);
    rig.decide(&[1, 2, 3]);

    // A store that was set back knows an earlier boot, and one that comes
    // from elsewhere another node or generation.
    rig.boot(4);
    rig.down(4).expect("down");
    let stale = rig.stale_boot(4);
    let boot = rig.incarnation(4);
    let generation = GenerationId([9; 16]);
    let strange = Incarnation { generation, ..boot };
    let node = NodeId(5);
    let other = Incarnation { node, ..boot };
    for wrong in [None, last, Some(strange), Some(other)] {
        hold(&mut rig, lost(4, 4, 1, wrong), stale.clone());
    }

    // Nobody but a seed that is there to stay brings the request.
    let request = lost(4, 4, 1, Some(boot));
    assert_eq!(
        rig.apply(None, request.clone()),
        Err(Rejected::NotPermitted)
    );
    rig.down(6).expect("down");
    rig.drain(5, true).expect("drains");
    for node in [4, 5, 6] {
        let refused = rig.by(node, request.clone());
        let node = NodeId(node);
        assert_eq!(refused, Err(Rejected::NotReady { node }));
    }
    let mut other = rig.clone();
    assert_eq!(other.run(request.clone()), has(7));

    rig.block(4, true).expect("blocked");
    let state = NodeState::Blocked;
    hold(&mut rig, request.clone(), Rejected::NodeIs { state });
    rig.finish_all();
    rig.remove(4, true).expect("removed");
    let state = NodeState::Removed;
    hold(&mut rig, request, Rejected::NodeIs { state });

    // Whoever is gone for good takes along how it got its ID.
    let rig = &mut other;
    assert!(rig.last_rebind(4).is_some());
    rig.block(4, true).expect("blocked");
    assert!(rig.last_rebind(4).is_some());
    rig.finish_all();
    rig.remove(4, true).expect("removed");
    assert_eq!(rig.last_rebind(4), None);
}

/// Its sender can ask again what became of the request. So the outcome is
/// part of the state, and what it is made of belongs to the format.
#[test]
fn a_refusal_is_in_the_snapshot() {
    let mut rig = super::voters::rig(3, 4);
    let stale = rig.stale_boot(4);
    let kept = stale.to_bytes();
    let is_kept = |rig: &Rig| {
        let snapshot = rig.registry.snapshot();
        snapshot.windows(kept.len()).any(|part| part == kept)
    };
    assert!(!is_kept(&rig));
    assert_eq!(rig.run(lost(4, 4, 1, None)), Err(stale));
    assert!(is_kept(&rig));
}

#[test]
fn a_node_that_never_ran_can_ask_too() {
    let mut rig = Rig::cold(bootstrap(1, 1), vec![plain_node(), plain_node()]);
    rig.boot(1);
    rig.hand_votes(&[1]);
    let boot = Some(rig.incarnation(1));
    let refused = rig.run(lost(2, 2, 1, boot));
    assert_eq!(refused, Err(rig.stale_boot(2)));
    assert_eq!(rig.run(lost(2, 2, 1, None)), has(4));
    assert_eq!(rig.boot(2).node, NodeId(2));
}

#[test]
fn the_ids_end_some_day() {
    let mut rig = super::voters::rig(1, 3);
    rig.edit(|state| state.next_replica = ReplicaId(u32::MAX - 1));
    rig.down(2).expect("down");
    rig.down(3).expect("down");
    assert_eq!(rig.rebind(2, 2, 1), has(u32::MAX - 1));
    assert_eq!(rig.rebind(3, 3, 1), Err(Rejected::Exhausted));
}

/// Has `seed` bring back `node`, which does not run and has lost its registry
/// but not its store. Returns the member ID that it has now.
fn bring_back(network: &mut Cluster, node: NodeId, seed: NodeId, operation: u8) -> ReplicaId {
    network.catch_up(seed);
    let known = network.view(seed).nodes[&node].clone();
    let last_boot = network.view(seed).nodes[&node].boot;
    let last_boot = last_boot.map(|boot_slot| Incarnation {
        generation: GENERATION,
        node,
        boot_slot,
    });
    let request = lost(node.0, known.replica.0, operation, last_boot);
    let mut again = 0;
    let (slot, replica) = loop {
        let id = network.send(seed, request.clone());
        match network.answer(seed, id) {
            Some(RegistryEvent::Completed { slot, outcomes, .. }) => match &outcomes[0] {
                Ok(Applied::Rebind { replica }) => break (slot, *replica),
                Err(Rejected::StillRuns) if again < 60 => network.pass(SECOND),
                other => panic!("{node}: {other:?}"),
            },
            // The outcome is hidden by a snapshot, or was lost on its way.
            Some(RegistryEvent::Unknown { .. }) => {}
            other => panic!("{node}: {other:?}"),
        }
        again += 1;
    };
    let snapshot = network.read_snapshot(node, seed, slot).expect("arrives");
    let mut genesis = crate::genesis(GENERATION, ReplicaId(1));
    genesis.voters = ids(&[1, 2, 3]);
    genesis.leader_order = genesis.voters.clone();
    let admitted = Admitted {
        key: known.key,
        node,
        replica,
        genesis,
        through: slot,
        last_boot,
        ..second()
    };
    network.join(admitted, snapshot).expect("joins");
    assert_eq!(network.view(node).nodes[&node].replica, replica);
    replica
}

#[test]
fn a_node_goes_on_and_votes_after_its_registry_was_lost() {
    for seed in 0..6 {
        let mut network = cluster(3, 2, 4, 40 + seed);
        network.boot_all();
        network.set_weather(Weather {
            lost: 5,
            repeated: 10,
            ..Weather::default()
        });
        let node = NodeId(4);
        let mut replica = ReplicaId(4);
        for round in 1..=2 {
            network.crash(node);
            // The seed can have a vote or none.
            let through = NodeId(1 + 4 * (seed % 2));
            let now = bring_back(&mut network, node, through, round);
            assert!(now > replica, "{now} after {replica}");
            replica = now;
            let boot = network.boot(node, 10 + u64::from(round));
            assert!(network.view(node).nodes[&node].up, "{boot:?}");
            network.level();
        }

        // Three of the four voters are a majority, and this is one of them.
        let voters = change(&mut network, FIRST, &[4]);
        assert_eq!(voters.last(), Some(&replica));
        settle(&mut network, FIRST);
        network.level();
        network.crash(NodeId(2));
        for _ in 0..3 {
            let command = network.tick(FIRST);
            let request = network.send(FIRST, command);
            let answer = network.answer(FIRST, request);
            let is_decided = matches!(answer, Some(RegistryEvent::Completed { .. }));
            assert!(is_decided, "{answer:?}");
        }
        network.restart(NodeId(2)).expect("opens");
        network.level();
        // It opens what it has written since as any other does.
        network.crash(node);
        network.restart(node).expect("opens");
        network.boot(node, 20);
        network.level();
    }
}

/// The voters lose sight of a node that still runs, so it gets another member
/// ID. Once the process that has the old one is back it is told so, however
/// many IDs came since, and what comes after it goes on.
#[test]
fn a_process_with_an_old_id_is_told_so_and_ends() {
    for rebinds in 1..=2 {
        let mut network = cluster(3, 2, 4, 9);
        network.boot_all();
        let node = NodeId(4);
        let others = [1, 2, 3, 5].map(NodeId);
        for other in others {
            network.cut(node, other);
            network.cut(other, node);
        }
        let is_down = |network: &mut Cluster| !network.view(FIRST).nodes[&node].up;
        assert!(network.wait(3 * LONG, is_down), "nobody misses it");
        let boot_slot = network.view(FIRST).nodes[&node].boot.expect("booted");
        let generation = GENERATION;
        let last_boot = Some(Incarnation {
            generation,
            node,
            boot_slot,
        });
        let mut replica = 4;
        for operation in 1..=rebinds {
            let request = lost(4, replica, operation, last_boot);
            replica = 5 + u32::from(operation);
            assert_eq!(network.submit(FIRST, request), has(replica));
        }
        assert_eq!(network.view(node).nodes[&node].replica, ReplicaId(4));
        assert!(network.is_up(node));
        network.heal();
        let has_ended = |network: &mut Cluster| !network.is_up(node);
        assert!(network.wait(LONG, has_ended), "it is told nothing");
        let events = network.events(node);
        let Some(RegistryEvent::Halted(reason)) = events.last() else {
            panic!("{events:?}");
        };
        let replica = ReplicaId(replica);
        assert_eq!(*reason, HaltReason::Rebound { replica });

        network.crash(node);
        assert!(network.wait(3 * LONG, is_down), "nobody misses it");
        let next = ReplicaId(replica.0 + 1);
        assert_eq!(bring_back(&mut network, node, FIRST, 3), next);
        network.boot(node, 11);
        network.level();
    }
}

/// One that had a vote still believes that it has, and nobody takes its frames.
/// The answer to them is all that it ever hears.
#[test]
fn a_former_voter_with_an_old_id_is_told_so_and_ends() {
    let mut network = cluster(4, 1, 4, 9);
    network.boot_all();
    let node = NodeId(4);
    for other in [1, 2, 3, 5].map(NodeId) {
        network.cut(node, other);
        network.cut(other, node);
    }
    let is_down = |network: &mut Cluster| !network.view(FIRST).nodes[&node].up;
    assert!(network.wait(3 * LONG, is_down), "nobody misses it");
    let elected = network.view(FIRST).cluster.elected;
    let demoted = network.submit(FIRST, demote(elected.0, node.0));
    assert!(demoted.is_ok(), "{demoted:?}");
    settle(&mut network, FIRST);
    let known = network.view(FIRST).nodes[&node].clone();
    let last_boot = known.boot.map(|boot_slot| Incarnation {
        generation: GENERATION,
        node,
        boot_slot,
    });
    let request = lost(node.0, known.replica.0, 1, last_boot);
    let Ok(Applied::Rebind { replica }) = network.submit(FIRST, request) else {
        panic!("no other ID");
    };

    let voters = network.view(node).cluster.voters.clone();
    assert!(voters.contains(&known.replica), "it knows better");
    network.heal();
    let has_ended = |network: &mut Cluster| !network.is_up(node);
    assert!(network.wait(3 * LONG, has_ended), "it is told nothing");
    let events = network.events(node);
    let Some(RegistryEvent::Halted(reason)) = events.last() else {
        panic!("{events:?}");
    };
    assert_eq!(*reason, HaltReason::Rebound { replica });
}

/// A node can come by a snapshot that shows it with another ID, or start from
/// one.
#[test]
fn a_process_whose_own_state_shows_another_id_ends() {
    let (memory, _, admitted) = rebound();
    let snapshot = open_as_seen(&memory, seat(4)).expect("opens").export();
    let run_as = |replica| {
        let seat = Seat::new(admitted.genesis.clone(), replica, [5; 32], Box::new(()));
        let engine = Engine::adopt(Memory::default(), seat, snapshot.clone());
        engine.expect("starts").run(MonoTime::ZERO, &mut Vec::new())
    };
    let replica = admitted.replica;
    assert_eq!(run_as(replica), Ok(()));
    let ended = Err(HaltReason::Rebound { replica });
    assert_eq!(run_as(ReplicaId(2)), ended);
}

/// A registry in which node 2 ran and has another member ID, and who it is.
fn rebound() -> (Memory, Rig, Admitted) {
    let (memory, _) = admitted();
    let mut engine = open_as_seen(&memory, seat(3)).expect("opens");
    let mut rig = Rig::of(engine.registry().clone());
    let boot = rig.boot_command(2);
    let mut run = |rig: &mut Rig, seq, from: Option<Incarnation>, command: Command| {
        let slot = rig.registry.next_slot();
        rig.apply(from, command.clone()).expect("applies");
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from,
            commands: vec![command],
        };
        decide(&mut engine, &proposal);
        slot
    };
    run(&mut rig, 20, None, boot);
    let last_boot = rig.incarnation(2);
    let down = Command::Down {
        incarnation: last_boot,
    };
    run(&mut rig, 21, Some(last_boot), down);
    let seed = Some(rig.incarnation(1));
    let last_boot = Some(last_boot);
    let through = run(&mut rig, 22, seed, lost(2, 2, 1, last_boot));
    drop(engine);
    let admitted = Admitted {
        replica: ReplicaId(3),
        through,
        last_boot,
        ..second()
    };
    (memory, rig, admitted)
}

fn join(admitted: &Admitted, snapshot: Snapshot) -> Result<Engine<Memory>, OpenError> {
    let memory = Memory::default();
    let joined = Engine::join(memory.clone(), admitted.clone(), [2; 32], snapshot);
    assert_eq!(joined.is_err(), memory.disk().names.is_empty());
    joined
}

#[test]
fn a_registry_fits_the_store_that_is_there() {
    let (memory, _, admitted) = rebound();
    let engine = open_as_seen(&memory, seat(4)).expect("opens");
    let snapshot = engine.export();
    let refused = |admitted: &Admitted, snapshot: &Snapshot, why: &str| {
        let joined = join(admitted, snapshot.clone()).err();
        let is_why = matches!(joined, Some(OpenError::Unfit(what)) if what.contains(why));
        assert!(is_why, "{why}: {joined:?}");
    };
    join(&admitted, snapshot.clone()).expect("joins");
    let boot = admitted.last_boot.expect("it ran");
    let boot_slot = Slot(boot.boot_slot.0 - 1);
    let earlier = Incarnation { boot_slot, ..boot };
    let generation = GenerationId([9; 16]);
    let strange = Incarnation { generation, ..boot };
    for last_boot in [None, Some(earlier), Some(strange)] {
        let other = Admitted {
            last_boot,
            ..admitted.clone()
        };
        refused(&other, &snapshot, "as another boot");
    }
    let old = Admitted {
        replica: ReplicaId(2),
        ..admitted.clone()
    };
    refused(&old, &snapshot, "another replica");
    let later = Admitted {
        through: Slot(admitted.through.0 + 1),
        ..admitted.clone()
    };
    refused(&later, &snapshot, "older than");

    // The seed can have gone on by the time that it is read.
    let state_of = |edit: fn(&mut crate::state::Node)| {
        let mut registry = Registry::from_snapshot(&snapshot.state).expect("its own");
        registry.edit(|state| edit(state.nodes.get_mut(&NodeId(2)).expect("node")));
        Snapshot {
            state: registry.snapshot().into(),
            ..snapshot.clone()
        }
    };
    let drains = state_of(|node| node.state = NodeState::Draining);
    join(&admitted, drains).expect("joins");
    // Its last boot runs after all, or a copy of it does.
    let up = state_of(|node| (node.stopped, node.up) = (false, true));
    refused(&admitted, &up, "counts as up");
    let blocked = state_of(|node| node.state = NodeState::Blocked);
    refused(&admitted, &blocked, "may not take part");
    let booted = state_of(|node| {
        let boot = node.boot.as_mut().expect("booted");
        boot.slot = Slot(boot.slot.0 + 1);
        node.to_compare = Some(boot.slot);
    });
    refused(&admitted, &booted, "as another boot");
}
