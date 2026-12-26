//! Nodes that an operator shuts out, lets in again and removes.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use autobus_core::id::Paths;
use autobus_core::range::union;
use autobus_core::registry::{Concern, Phase};
use autobus_core::wire::RegistryMessage;

use super::canonical::Random;
use super::cluster::cluster;
use super::leaving::{demote, go_on};
use super::moves::{comes_late, drain, refused, too_few, undrain};
use super::nodes::{weight, zone};
use super::retention::{AGE_MS, SPACE_MS, hand_over, mark, members, release, short_lived};
use super::voters::{self, SECOND, has_mark, ids, marked, promote};
use super::*;
use crate::SnapshotError;
use crate::holders::fewest_copies;
use crate::reports::Report;

pub(super) fn block(node: u64, expect: Slot, force: bool) -> Command {
    Command::Block {
        by: ADMIN,
        node: NodeId(node),
        expect,
        force,
    }
}

pub(super) fn unblock(node: u64, expect: Slot) -> Command {
    Command::Unblock {
        by: ADMIN,
        node: NodeId(node),
        expect,
    }
}

pub(super) fn remove(node: u64, expect: Slot, force: bool) -> Command {
    Command::Remove {
        by: ADMIN,
        node: NodeId(node),
        expect,
        force,
    }
}

impl Rig {
    pub(super) fn block(&mut self, node: u64, force: bool) -> Outcome {
        let expect = self.changed(node);
        self.run(block(node, expect, force))
    }

    pub(super) fn unblock(&mut self, node: u64) -> Outcome {
        let expect = self.changed(node);
        self.run(unblock(node, expect))
    }

    /// Has the nodes `voters` vote, as if they always had.
    pub(super) fn hand_votes(&mut self, voters: &[u32]) {
        let (slot, voters) = (self.applied(), ids(voters));
        self.registry.edit(|state| {
            state.cluster.voters = voters;
            let changes = &mut Changes::default();
            state.drop_reports_of_others(changes);
            let all: Vec<_> = state.nodes.keys().copied().collect();
            state.count_reports(slot, &all, changes);
        });
        self.restored = self.registry.clone();
    }

    pub(super) fn remove(&mut self, node: u64, force: bool) -> Outcome {
        let expect = self.changed(node);
        self.run(remove(node, expect, force))
    }
}

/// A cluster of which only the first node votes. All nodes have compared.
fn one_votes(replication: u8, shards: u32, nodes: u64) -> Rig {
    let mut rig = Rig::new(replication, shards, nodes);
    rig.compare_all();
    rig.hand_votes(&[1]);
    rig
}

/// A node besides the first that no open epoch names.
fn idle(rig: &Rig) -> u64 {
    let nodes = rig.view().nodes.len() as u64;
    let mut others = (2..=nodes).filter(|node| rig.held_by(*node).is_empty());
    others.next().expect("more nodes than seats")
}

#[test]
fn each_command_leads_from_some_states_only() {
    let mut start = one_votes(3, 1, 6);
    let node = idle(&start);
    let drained = |rig: &mut Rig| rig.drain(node, false).expect("drains");
    let blocked = |rig: &mut Rig| rig.block(node, false).expect("blocked");
    let removed = |rig: &mut Rig| {
        drained(rig);
        rig.remove(node, false).expect("holds nothing")
    };
    type Way<'a> = &'a dyn Fn(&mut Rig) -> Applied;
    let active = |rig: &mut Rig| rig.undrain(node).expect("as it is");
    // Which of drain, undrain, block, unblock and remove go on from there.
    let table: [(NodeState, Way<'_>, [bool; 5]); 4] = [
        (NodeState::Active, &active, [true, true, true, true, false]),
        (
            NodeState::Draining,
            &drained,
            [true, true, true, false, true],
        ),
        (
            NodeState::Blocked,
            &blocked,
            [false, false, true, true, true],
        ),
        (
            NodeState::Removed,
            &removed,
            [false, false, false, false, true],
        ),
    ];
    let commands = |expect| {
        [
            (drain(node, expect, true), NodeState::Draining),
            (undrain(node, expect), NodeState::Active),
            (block(node, expect, true), NodeState::Blocked),
            (unblock(node, expect), NodeState::Active),
            (remove(node, expect, true), NodeState::Removed),
        ]
    };
    for (state, way, leads) in table {
        let mut rig = start.clone();
        way(&mut rig);
        let changed = rig.changed(node);
        for ((command, becomes), leads) in commands(changed).into_iter().zip(leads) {
            let mut rig = rig.clone();
            let slot = rig.registry.next_slot();
            let outcome = rig.run(command.clone());
            let now = rig.view().nodes[&NodeId(node)].clone();
            if !leads {
                assert_eq!(outcome, Err(Rejected::NodeIs { state }), "{command:?}");
                assert_eq!((now.state, now.changed), (state, changed));
                continue;
            }
            assert!(outcome.is_ok(), "{state:?}: {command:?} {outcome:?}");
            let last = if becomes == state { changed } else { slot };
            assert_eq!((now.state, now.changed), (becomes, last), "{command:?}");
            let shut_out = matches!(becomes, NodeState::Blocked | NodeState::Removed);
            assert_eq!(now.up, !shut_out);
        }
        // Whoever saw another state is told so, unless it is as asked.
        for (command, becomes) in commands(Slot(changed.0 + 1)) {
            let outcome = rig.clone().run(command);
            if becomes == state {
                assert!(outcome.is_ok(), "{outcome:?}");
            } else {
                assert_eq!(outcome, Err(Rejected::Changed { current: changed }));
            }
        }
    }

    for command in [
        block(9, Slot(0), true),
        unblock(9, Slot(0)),
        remove(9, Slot(0), true),
    ] {
        assert_eq!(start.run(command), Err(Rejected::UnknownNode));
    }
    let expect = start.changed(node);
    for (mut command, _) in commands(expect) {
        if let Command::Drain { by, .. }
        | Command::Undrain { by, .. }
        | Command::Block { by, .. }
        | Command::Unblock { by, .. }
        | Command::Remove { by, .. } = &mut command
        {
            *by = ClientKey([0; 32]);
        }
        assert_eq!(start.run(command), Err(Rejected::NotPermitted));
    }
}

#[test]
fn a_copy_of_a_block_that_comes_after_the_opposite_does_nothing() {
    let mut rig = one_votes(3, 4, 5);
    let expect = rig.changed(4);
    comes_late(&mut rig, &block(4, expect, true), |slot| unblock(4, slot));
    let blocked = |rig: &mut Rig| {
        rig.block(4, true).expect("blocked");
        rig.changed(4)
    };
    let expect = blocked(&mut rig);
    comes_late(&mut rig, &unblock(4, expect), |slot| block(4, slot, true));
}

#[test]
fn a_blocked_node_loses_all_its_seats_at_once() {
    let mut rig = one_votes(3, 16, 5);
    rig.limit(0, 0);
    let held = rig.held_by(4);
    assert!(held.len() > 4, "{held:?}");
    assert_eq!(rig.view().moves().unresolved, 0);
    rig.block(4, false).expect("nothing speaks against it");
    assert_eq!((rig.held_by(4), rig.unresolved()), (vec![], held));
    let view = rig.view();
    assert!(view.shards.iter().all(|shard| shard.current.is_some()));
    // The others can do without it.
    rig.finish_all();
    assert_eq!(rig.unresolved(), []);

    // It is let in with the process that it had, and gets seats again.
    let before = rig.incarnation(4);
    rig.unblock(4).expect("let in");
    assert_eq!((rig.incarnation(4), rig.is_up(4)), (before, true));
    rig.block(5, true).expect("blocked");
    assert!(!rig.held_by(4).is_empty());
}

#[test]
fn a_shard_waits_for_a_blocked_node_and_goes_on_with_it() {
    let mut rig = one_votes(3, 1, 3);
    let concerns = [too_few(2, 3)];
    assert_eq!(rig.block(3, false), refused(&concerns));
    rig.block(3, true).expect("the operator insists");
    assert_eq!(rig.shard().current, None);
    rig.elapse(5_000);
    assert_eq!(rig.shard().current, None);
    rig.unblock(3).expect("let in");
    assert_eq!(rig.held_by(3), [S0]);

    // One that has stopped does not run, whoever lets it in.
    rig.down(3).expect("stops");
    rig.block(3, true).expect("blocked");
    let command = rig.boot_command(3);
    assert_eq!(rig.apply(None, command), Err(Rejected::NotPermitted));
    rig.unblock(3).expect("let in");
    assert_eq!((rig.is_up(3), rig.shard().current), (false, None));
    rig.boot(3);
    assert_eq!(rig.held_by(3), [S0]);
}

#[test]
fn an_operator_reads_all_that_speaks_against_a_block() {
    // Every member is the only one here.
    let mut rig = one_votes(1, 12, 3);
    let held = rig.held_by(2).len() as u32;
    let hides = |shards| Concern::HidesLastCopy { shards };
    assert!(held > 0);
    assert_eq!(rig.block(2, false), refused(&[hides(held)]));
    rig.block(2, true).expect("the operator insists");
    assert_eq!(rig.unresolved().len() as u32, held);
    rig.unblock(2).expect("let in");
    // It still has those, whether or not anybody goes on there now.
    let unfinished = Concern::Unfinished { shards: held };
    assert_eq!(rig.block(2, false), refused(&[unfinished, hides(held)]));

    // Three voters can do without one of them, and that one alone.
    let mut rig = voters::rig(3, 4);
    rig.block(2, true).expect("a majority is left");
    let no_majority = Concern::NoMajority { left: 1, need: 2 };
    let Err(Rejected::Unsafe { concerns }) = rig.block(3, true) else {
        panic!("no force takes the majority");
    };
    assert!(concerns.contains(&no_majority), "{concerns:?}");
    // One that does not vote takes none away.
    rig.block(4, true).expect("it has no vote");
    // It is no matter how a voter is out of reach.
    let mut rig = voters::rig(3, 4);
    rig.down(2).expect("stops");
    let Err(Rejected::Unsafe { concerns }) = rig.block(3, true) else {
        panic!("no force takes the majority");
    };
    assert!(concerns.contains(&no_majority), "{concerns:?}");
    // It takes no vote away even if there are too few already.
    let mut few = rig.clone();
    few.down(3).expect("stops");
    few.block(4, true).expect("it has no vote");
    // And the one that is down can be blocked.
    rig.block(2, true).expect("it is no loss");
}

/// New epochs can need a node that has no seat yet.
#[test]
fn a_block_weighs_the_seats_that_a_node_does_not_have_yet() {
    let mut rig = one_votes(3, 1, 5);
    let spare = idle(&rig);
    for full in members(&rig, rig.current()).into_iter().take(2) {
        rig.clone().block(spare, false).expect("three are left");
        rig.capacity(full, true).expect("noted");
    }
    assert_eq!(rig.block(spare, false), refused(&[too_few(2, 3)]));
}

/// The next epoch takes a whole set of nodes, whatever the one that goes was
/// there for.
#[test]
fn a_block_weighs_all_that_the_next_epochs_need() {
    let cluster = |stores: usize, sequencers: usize| {
        let mut first = bootstrap(3, 1);
        first.roles = Roles::STORAGE;
        let with = |roles| TestNode {
            roles,
            ..plain_node()
        };
        let mut nodes = vec![with(Roles::STORAGE); stores - 1];
        nodes.extend(vec![with(Roles::SEQUENCER); sequencers]);
        let mut rig = Rig::cold(first, nodes);
        for node in 1..=(stores + sequencers) as u64 {
            rig.boot(node);
        }
        rig.compare_all();
        rig.hand_votes(&[1]);
        rig
    };
    // A node that is full keeps its seats, and it gets no others.
    let mut rig = cluster(3, 2);
    rig.capacity(2, true).expect("noted");
    let sequencer = rig.epoch(rig.current()).sequencer.node.0;
    assert_eq!(rig.block(sequencer, false), refused(&[too_few(2, 3)]));
    // One without a seat stops nothing.
    rig.block(9 - sequencer, false)
        .expect("another one is left");

    let mut rig = cluster(4, 1);
    rig.capacity(5, true).expect("noted");
    let member = members(&rig, rig.current()).into_iter().find(|id| *id != 1);
    let member = member.expect("one of three");
    assert_eq!(rig.block(member, false), refused(&[Concern::NoSequencer]));
}

/// Its word that others are out of reach goes with it.
#[test]
fn a_block_is_weighed_without_what_the_node_said_of_others() {
    let mut rig = Rig::new(3, 4, 4);
    rig.compare_all();
    rig.hand_votes(&[1, 2, 3]);
    rig.suspect(1, 4, 1).expect("reported");
    rig.suspect(2, 4, 1).expect("reported");
    rig.finish_all();
    assert!(!rig.is_up(4));
    // One that drains still has a say.
    assert_eq!(rig.clone().drain(1, false), refused(&[too_few(2, 3)]));
    // Nobody's word brings back one that has stopped.
    let mut stopped = rig.clone();
    stopped.down(4).expect("stops");
    assert_eq!(stopped.block(1, false), refused(&[too_few(2, 3)]));
    rig.block(1, false).expect("three are left with node 4");
    assert!(rig.is_up(4));
    assert!(
        rig.view()
            .shards
            .iter()
            .all(|shard| shard.current.is_some())
    );

    // The voters that are left have to reach each other, or nobody could undo
    // this. Node 2 says that it does not reach node 3.
    let mut rig = voters::rig(3, 4);
    rig.suspect(1, 3, 1).expect("reported");
    rig.suspect(2, 3, 1).expect("reported");
    let no_majority = Concern::NoMajority { left: 1, need: 2 };
    let Err(Rejected::Unsafe { concerns }) = rig.block(1, true) else {
        panic!("no force takes the majority");
    };
    assert!(concerns.contains(&no_majority), "{concerns:?}");
    let target = rig.incarnation(3);
    rig.by(2, Command::Unsuspect { target, seq: 2 })
        .expect("node 2 hears it again");
    rig.block(1, true).expect("two of three are left");
}

/// Whether a node drains, is blocked or loses its weight, its zone goes.
#[test]
fn a_drain_and_a_block_tell_of_the_zones_that_are_left() {
    let fewer = [Concern::FewerZones { left: 2, need: 3 }];
    let mut rig = one_votes(3, 2, 4);
    for (node, name) in [(1, "a"), (2, "a"), (3, "b"), (4, "c")] {
        rig.update(node, zone(Some(name)), true).expect("changes");
    }
    assert_eq!(rig.update(4, weight(0), false), refused(&fewer));
    assert_eq!(rig.drain(4, false), refused(&fewer));
    assert_eq!(rig.block(4, false), refused(&fewer));
    rig.clone().drain(2, false).expect("another is in its zone");
    rig.clone().block(2, false).expect("another is in its zone");
    // It is said once.
    rig.drain(4, true).expect("the operator insists");
    rig.block(4, false).expect("its zone is gone already");
}

/// One that is to have no seats still has them while they have nowhere to go,
/// and nobody else can take them if it is blocked.
#[test]
fn a_block_weighs_the_seats_that_a_node_has_and_the_ones_it_would_get() {
    type Edit = fn(&mut Rig);
    let ways: [Edit; 2] = [
        |s| drop(s.drain(2, true).expect("the operator insists")),
        |s| drop(s.update(2, weight(0), true).expect("the operator insists")),
    ];
    for edit in ways {
        let mut rig = one_votes(3, 4, 3);
        edit(&mut rig);
        rig.elapse(60_000);
        assert_eq!(rig.held_by(2).len(), 4, "there is no fourth node");
        assert_eq!(rig.block(2, false), refused(&[too_few(2, 3)]));

        let mut rig = one_votes(3, 4, 4);
        edit(&mut rig);
        for _ in 0..4 {
            rig.elapse(1_000);
            rig.finish_all();
        }
        assert_eq!(rig.held_by(2), []);
        rig.capacity(3, true).expect("noted");
        rig.clone().drain(2, false).expect("it changes nothing");
        rig.block(2, false).expect("nothing is lost by it");

        // The same goes for the only one that can sequence.
        let mut first = bootstrap(1, 1);
        first.roles = Roles::STORAGE;
        let mut second = plain_node();
        second.roles = Roles::SEQUENCER;
        let mut rig = Rig::cold(first, vec![second]);
        rig.boot(1);
        rig.boot(2);
        rig.hand_votes(&[1]);
        edit(&mut rig);
        rig.elapse(60_000);
        assert_eq!(rig.epoch(rig.current()).sequencer.node, NodeId(2));
        assert_eq!(rig.block(2, false), refused(&[Concern::NoSequencer]));
    }
}

#[test]
fn nobody_is_blocked_while_the_voters_change() {
    let mut rig = voters::rig(3, 5);
    rig.run(promote(0, &[4])).expect("recorded");
    for node in [3, 4, 5] {
        assert_eq!(rig.block(node, true), Err(Rejected::ChangePending));
    }
    let from = rig.decide(&[1, 2, 3, 4]);
    rig.block(3, true).expect("nothing is pending");
    // The voter that is out can leave, and does not count until then.
    assert_eq!(rig.run(demote(from.0, 9)), Err(Rejected::UnknownNode));
    rig.run(demote(from.0, 3)).expect("three are up");
    rig.decide(&[1, 2, 4]);
}

#[test]
fn nothing_that_a_blocked_node_said_counts_any_more() {
    let mut rig = Rig::new(3, 1, 5);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer.node.0;
    let nodes = members(&rig, key);
    let by = idle(&rig);
    let other = *nodes
        .iter()
        .find(|node| **node != sequencer)
        .expect("three");
    rig.reseat(&[], 0).expect("reseat");
    let tails: Vec<_> = nodes.iter().map(|node| (*node, tail(true, 5, 0))).collect();
    let own = |node: u64| vec![(node, tail(true, 5, 0))];

    // The one is a member and the other gave the offsets as well.
    let mut closing = Vec::new();
    for node in [sequencer, other] {
        closing.push((
            node,
            Command::Fenced {
                key,
                answers: rig.answers(key, &own(node)),
            },
        ));
        closing.push((node, rig.decided(key, &tails)));
        closing.push((node, rig.seal_clean(key, &tails)));
        let durable = Command::AdvanceProven {
            key,
            commits: Vec::new(),
            durable: vec![rig.durable(key, node, 5)],
        };
        closing.push((node, durable));
    }
    let committed = Command::AdvanceProven {
        key,
        commits: vec![rig.commit(key, 5)],
        durable: Vec::new(),
    };
    closing.push((sequencer, committed));
    closing.push((sequencer, rig.stop(key, 5)));

    let mut decided = rig.clone();
    let dirty: Vec<_> = nodes
        .iter()
        .map(|node| (*node, tail(false, 5, 0)))
        .collect();
    let command = decided.stop(key, 5);
    decided.by(by, command).expect("it says so");
    let command = decided.decided(key, &dirty);
    decided.by(by, command).expect("all of them told");
    let whole = [range(1, 5)];
    let receipts: Vec<(u64, &[OffsetRange])> = nodes.iter().map(|n| (*n, &whole[..])).collect();
    let told = [
        (other, decided.repaired(key, &receipts[..])),
        (other, decided.recovered(key, &receipts)),
    ];

    for (rig, words) in [(&rig, closing), (&decided, told.to_vec())] {
        for (node, command) in words {
            rig.clone().by(by, command.clone()).expect("it counts");
            let mut rig = rig.clone();
            // So that any of them can be blocked.
            rig.hand_votes(&[by as u32]);
            let expect = rig.changed(node);
            rig.by(by, block(node, expect, true)).expect("blocked");
            let before = rig.view().shards[0].clone();
            let refused = rig.by(by, command.clone());
            assert_eq!(refused, Err(Rejected::NotPermitted), "{node}: {command:?}");
            assert!(Arc::ptr_eq(&rig.view().shards[0], &before));
            // The process is the same, and so is what it holds.
            let expect = rig.changed(node);
            rig.by(by, unblock(node, expect)).expect("let in");
            rig.by(by, command).expect("it counts again");
        }
    }
}

#[test]
fn a_blocked_node_has_no_say_in_who_is_up() {
    let mut rig = voters::rig(3, 5);
    rig.suspect(3, 5, 1).expect("reported");
    rig.suspect(2, 5, 1).expect("reported");
    rig.suspect(1, 4, 1).expect("reported");
    assert!(!rig.is_up(5));
    rig.block(3, true).expect("blocked");
    assert!(rig.is_up(5), "one of three is no majority");
    let reporters: Vec<_> = rig.view().nodes[&NodeId(5)]
        .suspected_by
        .keys()
        .copied()
        .collect();
    assert_eq!(reporters, [NodeId(2)]);
    assert_eq!(rig.suspect(3, 4, 2), Err(Rejected::NotPermitted));
    assert_eq!(rig.suspect(1, 3, 2), Err(Rejected::NotPermitted));
    // The two that are left still judge, and only both together.
    rig.suspect(1, 5, 3).expect("reported");
    assert!(!rig.is_up(5));
    rig.unblock(3).expect("let in");
    assert!(!rig.is_up(5));
    assert!(rig.is_up(3), "nobody has complained of it");
}

#[test]
fn a_voter_or_an_owner_is_not_removed() {
    let mut start = voters::rig(3, 5);
    let still = Err(Rejected::StillVotes);
    start.drain(3, true).expect("drains");
    assert_eq!(start.remove(3, true), still);
    let mut rig = start.clone();
    // Neither one that is to leave nor one that is to come.
    rig.run(demote(0, 3)).expect("recorded");
    assert_eq!(rig.remove(3, true), still);
    rig.decide(&[1, 2]);
    assert_ne!(rig.remove(3, true), still);
    let mut rig = start.clone();
    rig.run(promote(0, &[4])).expect("recorded");
    rig.drain(4, true).expect("drains");
    assert_eq!(rig.remove(4, true), still);

    // An epoch that is open or waits for it.
    let mut rig = one_votes(3, 8, 5);
    rig.limit(0, 0);
    let held = rig.held_by(4).len() as u32;
    rig.drain(4, false).expect("drains");
    let assigned = |shards| Err(Rejected::StillAssigned { shards });
    assert_eq!(rig.remove(4, true), assigned(held));
    rig.block(4, true).expect("blocked");
    assert_eq!(rig.held_by(4), []);
    assert_eq!(rig.remove(4, true), assigned(held));
    let first = rig.unresolved()[0];
    let all = rig.unresolved();
    for shard in all {
        if shard != first {
            rig.finish(shard);
        }
    }
    assert_eq!(rig.remove(4, true), assigned(1));
    rig.finish_all();
    rig.remove(4, false).expect("it holds nothing");
}

/// A shard with five records in an epoch that is recovered, and its members.
/// None of them has a part in the open one.
fn recovered() -> (Rig, EpochKey, Vec<u64>) {
    let mut rig = short_lived(3, 1, 7);
    let key = rig.current();
    let nodes = members(&rig, key);
    let others: Vec<_> = (1..=7).filter(|node| !nodes.contains(node)).collect();
    rig.hand_votes(&[others[0] as u32]);
    hand_over(&mut rig, 5);
    rig.limit(1, 0);
    for node in &nodes {
        rig.drain(*node, true).expect("drains");
    }
    for _ in 0..8 {
        rig.tick(1).expect("ticks");
        rig.finish_all();
    }
    for node in &nodes {
        assert_eq!(rig.held_by(*node), []);
    }
    rig.compare_all();
    (rig, key, nodes)
}

fn has_copies(left: u32, for_ms: u64) -> Concern {
    Concern::HasCopies {
        shards: 1,
        left,
        for_ms: Some(for_ms),
    }
}

fn takes_last() -> Concern {
    Concern::TakesLastCopy { shards: 1 }
}

#[test]
fn the_last_copy_is_never_removed() {
    let (rig, key, nodes) = recovered();
    let [a, b, c] = nodes[..] else {
        panic!("three members")
    };
    let concerns = |rig: &Rig, node| match rig.clone().remove(node, true) {
        Err(Rejected::Unsafe { concerns }) => concerns,
        Ok(_) => Vec::new(),
        other => panic!("{other:?}"),
    };
    for node in [a, b, c] {
        let Err(Rejected::Unsafe { concerns }) = rig.clone().remove(node, false) else {
            panic!("it has copies");
        };
        assert_eq!(concerns, [has_copies(2, AGE_MS)]);
    }
    // Two are out of reach in one way or another, and the third stays.
    type Way = fn(&mut Rig, u64);
    let ways: [Way; 3] = [
        |rig, node| {
            rig.down(node).expect("stops");
        },
        |rig, node| {
            rig.block(node, true).expect("blocked");
        },
        |rig, node| {
            rig.remove(node, true).expect("others have it");
        },
    ];
    for first in ways {
        for second in ways {
            let mut rig = rig.clone();
            first(&mut rig, a);
            assert_eq!(concerns(&rig, c), []);
            let Err(Rejected::Unsafe { concerns: seen }) = rig.clone().remove(c, false) else {
                panic!("it has copies");
            };
            let is_one = |concern| matches!(concern, &Concern::HasCopies { left: 1, .. });
            assert!(seen.iter().all(is_one), "{seen:?}");
            second(&mut rig, b);
            assert_eq!(concerns(&rig, c)[0], takes_last());
            let mut spared = rig.clone();
            spared.block(c, true).expect("it can be taken back");
            assert_eq!(concerns(&spared, c)[0], takes_last());
        }
    }

    // Once nobody waits for the records any more, it can go.
    let mut rig = rig;
    rig.down(a).expect("stops");
    rig.down(b).expect("stops");
    let hides = Concern::HidesLastCopy { shards: 1 };
    let Err(Rejected::Unsafe { concerns: seen }) = rig.block(c, false) else {
        panic!("nobody else has them");
    };
    assert_eq!(seen, [hides]);
    let mut lost = rig.clone();
    let stop = lost.stop(key, 0);
    lost.run_by_voter(stop).expect("it stopped");
    let mut command = super::retention::force(&lost, key, range(1, 5));
    if let Command::ForceEnd { gone, .. } = &mut command {
        *gone = [a, b, c].map(|node| lost.incarnation(node)).to_vec();
    }
    lost.run_by_voter(command).expect("declared lost");
    lost.remove(c, false).expect("nothing is left there");
    // Or when they are trimmed.
    mark(&mut rig, 0);
    assert_eq!(concerns(&rig, c), [takes_last(), has_copies(0, AGE_MS)]);
    rig.elapse(AGE_MS);
    rig.remove(c, false).expect("nothing is left there");
}

/// Nobody heard from a member while its epoch was recovered from the others.
/// It can have all of it, so it counts as one that does.
#[test]
fn a_member_that_never_told_is_taken_to_have_everything() {
    let mut rig = short_lived(3, 1, 7);
    rig.compare_all();
    let key = rig.current();
    let nodes = members(&rig, key);
    let others: Vec<_> = (1..=7).filter(|node| !nodes.contains(node)).collect();
    rig.hand_votes(&[others[0] as u32]);
    let [a, b, silent] = nodes[..] else {
        panic!("three members")
    };
    for node in &nodes {
        rig.drain(*node, true).expect("drains");
    }
    rig.reseat(&[], 0).expect("reseat");
    let tails = [a, b].map(|node| (node, tail(true, 5, 0)));
    let command = rig.decided(key, &tails);
    rig.run_by_voter(command).expect("two are clean");
    let whole = [range(1, 5)];
    let receipts: Vec<(u64, &[OffsetRange])> =
        [a, b, others[1]].iter().map(|n| (*n, &whole[..])).collect();
    let command = rig.recovered(key, &receipts);
    rig.run_by_voter(command).expect("three have it");
    assert_eq!(rig.held_by(silent), []);

    let Err(Rejected::Unsafe { concerns }) = rig.clone().remove(silent, false) else {
        panic!("it may have copies");
    };
    assert!(matches!(
        concerns[..],
        [Concern::HasCopies {
            shards: 1,
            left: 3,
            ..
        }]
    ));
    rig.clone().remove(silent, true).expect("others have it");
    for node in [a, b, others[1]] {
        rig.down(node).expect("stops");
    }
    let Err(Rejected::Unsafe { concerns }) = rig.remove(silent, true) else {
        panic!("nobody else has it");
    };
    assert_eq!(concerns[0], takes_last());
}

impl Rig {
    /// Applies `command` as the first voter.
    fn run_by_voter(&mut self, command: Command) -> Outcome {
        let view = self.view();
        let voter = view.cluster.voters[0];
        self.by(voter.0.into(), command)
    }
}

#[test]
fn an_operator_reads_how_long_a_node_still_has_copies() {
    let (mut rig, _, nodes) = recovered();
    let node = nodes[0];
    let every_ms = {
        let cluster = &rig.view().cluster;
        cluster.settings.mark_every_ms(cluster.max_dedup_window_ms)
    };
    let left = |rig: &Rig| match rig.clone().remove(node, false) {
        Err(Rejected::Unsafe { concerns }) => match concerns[..] {
            [Concern::HasCopies { for_ms, .. }] => for_ms,
            _ => panic!("{concerns:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert_eq!(rig.shard().marks, []);
    assert_eq!(left(&rig), Some(AGE_MS), "from the next mark on");
    // Nothing is trimmed while nobody has a place to write.
    let mut closed = rig.clone();
    let open = closed.shard().current().expect("open").clone();
    for member in &open.replicas {
        let id = member.node.0;
        if closed.view().cluster.voters != ids(&[id as u32]) {
            closed.down(id).expect("stops");
        }
    }
    assert_eq!(closed.shard().current, None);
    assert_eq!(left(&closed), None);

    mark(&mut rig, 0);
    assert_eq!(left(&rig), Some(AGE_MS));
    rig.elapse(1_000);
    assert_eq!(left(&rig), Some(AGE_MS - 1_000));
    // It is what a later mark does not change.
    rig.elapse(every_ms);
    mark(&mut rig, 3);
    let wait = AGE_MS - 1_001 - every_ms;
    assert_eq!(left(&rig), Some(wait));
    rig.elapse(wait - 1);
    assert_eq!(left(&rig), Some(1));
    rig.elapse(1);
    rig.remove(node, false).expect("nothing is left there");
}

/// The records of a later epoch are safe elsewhere, those of an earlier one
/// are not.
#[test]
fn a_last_copy_counts_in_whichever_epoch_it_is() {
    let (mut rig, _, nodes) = recovered();
    let [a, b, c] = nodes[..] else {
        panic!("three members")
    };
    let later = hand_over(&mut rig, 3);
    rig.finish_all();
    let copy = rig.repaired(later, &[(c, &[range(1, 3)])]);
    rig.run_by_voter(copy).expect("it has them as well");
    let left = |rig: &Rig| {
        let state = rig.registry.state().expect("a cluster");
        state.holdings(NodeId(c)).fewest
    };
    // Three have the later ones.
    assert_eq!(left(&rig), 2);
    let mut others = rig.clone();
    for node in &members(&rig, later)[..2] {
        others.down(*node).expect("stops");
    }
    assert_eq!(left(&others), 1);
    rig.down(a).expect("stops");
    assert_eq!(left(&rig), 1);
    rig.down(b).expect("stops");
    assert_eq!(left(&rig), 0);
    let Err(Rejected::Unsafe { concerns }) = rig.remove(c, true) else {
        panic!("nobody else has the earlier ones");
    };
    assert_eq!(concerns[0], takes_last());
}

#[test]
fn an_epoch_is_unfinished_until_it_is_recovered() {
    let mut rig = Rig::new(3, 1, 5);
    let key = rig.current();
    let nodes = members(&rig, key);
    let node = nodes[0];
    let is_unfinished = |rig: &Rig| {
        let phase = rig.epoch(key).phase;
        let concerns = match rig.clone().block(node, false) {
            Err(Rejected::Unsafe { concerns }) => concerns,
            Ok(_) => Vec::new(),
            other => panic!("{other:?}"),
        };
        (phase, concerns.contains(&Concern::Unfinished { shards: 1 }))
    };
    assert_eq!(is_unfinished(&rig), (Phase::Open, false));
    rig.reseat(&[], 0).expect("reseat");
    assert_eq!(is_unfinished(&rig), (Phase::Closing, true));
    let tails: Vec<_> = nodes.iter().map(|n| (*n, tail(false, 5, 5))).collect();
    let answers = rig.answers(key, &tails);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    assert_eq!(is_unfinished(&rig), (Phase::Fenced, true));
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    assert_eq!(is_unfinished(&rig), (Phase::Decided, true));
    let command = rig.stop(key, 5);
    rig.run(command).expect("stopped");
    let whole = [range(1, 5)];
    let receipts: Vec<(u64, &[OffsetRange])> = nodes.iter().map(|n| (*n, &whole[..])).collect();
    let command = rig.recovered(key, &receipts);
    rig.run(command).expect("recovered");
    assert_eq!(is_unfinished(&rig), (Phase::Recovered, false));
}

#[test]
fn the_shard_with_the_fewest_copies_counts() {
    let mut rig = Rig::new(3, 8, 5);
    rig.compare_all();
    let node = 1;
    let mut is_last = BTreeSet::new();
    for down in 2..=5 {
        let mut rig = rig.clone();
        rig.down(down).expect("stops");
        // The shards that it led go on in new epochs by now.
        let copies = |shard: &Arc<ShardView>| {
            let epochs = shard.epochs.iter().map(|epoch| members(&rig, epoch.key));
            let epochs = epochs.filter(|members| members.contains(&node));
            let left = epochs.map(|members| 2 - u32::from(members.contains(&down)));
            left.min()
        };
        let left: Vec<u32> = rig.view().shards.iter().filter_map(copies).collect();
        let held = rig
            .registry
            .state()
            .expect("a state")
            .holdings(NodeId(node));
        assert_eq!(held.shards as usize, left.len());
        assert_eq!(Some(held.fewest), left.iter().copied().min());
        is_last.insert(left.last() == left.iter().min());
    }
    assert_eq!(is_last, BTreeSet::from([false, true]));
}

/// Each offset has as many copies as nodes that have it, however their ranges
/// lie, and the lowest of these numbers counts.
#[test]
fn the_offset_with_the_fewest_copies_counts() {
    let mut random = Random::new(60);
    let mut seen = BTreeSet::new();
    for _ in 0..2_000 {
        let mut ranges = |most: u64| -> Vec<OffsetRange> {
            let some = 0..random.below(most + 1);
            let some = some.map(|_| {
                let first = 1 + random.below(12);
                range(first, first + random.below(8))
            });
            some.collect()
        };
        let own = union(ranges(3));
        if own.is_empty() {
            continue;
        }
        let others: Vec<_> = (0..4).map(|_| ranges(5)).collect();
        let copies = |at: u64| {
            let has = |ranges: &&Vec<OffsetRange>| ranges.iter().any(|r| r.contains(offset(at)));
            others.iter().filter(has).count()
        };
        let offsets = own.iter().flat_map(|r| r.first().get()..=r.last().get());
        let expected = offsets.map(copies).min().expect("not empty");
        let fewest = fewest_copies(&own, others.iter().cloned());
        assert_eq!(fewest as usize, expected, "{own:?} in {others:?}");
        seen.insert(fewest);
    }
    assert_eq!(seen, BTreeSet::from([0, 1, 2, 3, 4]));
}

/// The shard that takes longest says how long it takes, whichever that is.
/// One that was just marked waits for its next mark, the other one does not.
#[test]
fn copies_are_gone_once_the_last_shard_has_trimmed_its_own() {
    for marked in [0, 1] {
        let mut rig = short_lived(3, 2, 3);
        rig.compare_all();
        let key = rig.view().shards[marked].current.expect("open");
        assert_eq!(release(&mut rig, key, 5), Ok(Applied::Released));
        rig.tick(1).expect("ticks");
        let held = rig.registry.state().expect("a state").holdings(NodeId(1));
        assert_eq!((held.shards, held.unfinished), (2, 0));
        assert_eq!(held.for_ms, Some(SPACE_MS + AGE_MS), "shard {marked}");
        assert_eq!(held.fewest, 2);
    }
}

#[test]
fn a_removed_node_is_out_for_good() {
    let (mut rig, key, nodes) = recovered();
    let node = nodes[0];
    let last = rig.incarnation(node);
    rig.boot(node);
    let before = rig.view().nodes[&NodeId(node)].clone();
    rig.remove(node, true).expect("others have the records");
    let after = rig.view().nodes[&NodeId(node)].clone();
    assert_eq!((after.state, after.up), (NodeState::Removed, false));
    assert_eq!((after.key, after.boot), (before.key, before.boot));
    let state = rig.registry.state().expect("a cluster");
    let entry = &state.nodes[&NodeId(node)];
    assert!(entry.used_nonces.is_empty() && entry.reports.is_empty());
    // The epoch still tells who was a member, and nobody asks it.
    assert_eq!(rig.epoch(key).replica(NodeId(node)), Some(last));
    let again = rig.boot_command(node);
    assert_eq!(rig.apply(None, again), Err(Rejected::NotPermitted));
    let tick = Command::Tick {
        base_seq: rig.view().tick_seq,
        delta_ms: 1,
    };
    assert_eq!(rig.by(node, tick), Err(Rejected::NotPermitted));

    // Nobody comes in with its key, and the next node has another number.
    rig.elapse(AGE_MS);
    assert!(rig.view().nodes.contains_key(&NodeId(node)));
    let known: BTreeSet<_> = rig.view().nodes.keys().copied().collect();
    assert_eq!(known.len(), 7);
}

/// A former voter told of others while it voted. Nothing of that stays, not
/// even that it did.
#[test]
fn nothing_that_a_removed_node_reported_stays() {
    let mut rig = Rig::new(1, 1, 5);
    let gone = idle(&rig);
    let suspect = Command::Suspect {
        target: rig.incarnation(1),
        seq: 1,
        failed: Paths::HEARTBEAT,
    };
    rig.by(gone, suspect).expect("reported");
    let rest: Vec<u32> = (1..=5).filter(|id| u64::from(*id) != gone).collect();
    rig.hand_votes(&rest);
    let reporters = |rig: &Rig| {
        let state = rig.registry.state().expect("a state");
        let reports = state.nodes.values().flat_map(|node| node.reports.keys());
        reports.copied().collect::<Vec<_>>()
    };
    rig.block(gone, false).expect("nothing speaks against it");
    assert_eq!(reporters(&rig), [NodeId(gone)]);
    rig.remove(gone, false).expect("nothing speaks against it");
    assert_eq!(reporters(&rig), []);
}

#[test]
fn a_state_that_no_block_or_removal_leaves_is_not_restored() {
    let (mut rig, _, nodes) = recovered();
    let (gone, out) = (NodeId(nodes[0]), NodeId(nodes[1]));
    rig.remove(gone.0, true).expect("removed");
    rig.block(out.0, true).expect("blocked");
    type Edit = Box<dyn Fn(&mut State)>;
    let voter = rig.view().cluster.voters[0];
    let edit = |edit: fn(&mut crate::state::Node), node: NodeId| -> Edit {
        Box::new(move |state| edit(state.nodes.get_mut(&node).expect("a node")))
    };
    let named = {
        let open = rig.shard().current().expect("open").clone();
        let mut members = open.replicas.iter().map(|member| member.node);
        members
            .find(|id| id.0 != u64::from(voter.0))
            .expect("three")
    };
    let edits: Vec<Edit> = vec![
        edit(|node| node.up = true, gone),
        edit(|node| node.full = true, gone),
        edit(
            |node| {
                node.used_nonces.insert([1; 16]);
            },
            gone,
        ),
        edit(|node| node.up = true, out),
        edit(
            |node| (node.state, node.up) = (NodeState::Blocked, false),
            named,
        ),
        edit(
            |node| {
                (node.state, node.up) = (NodeState::Blocked, false);
            },
            NodeId(voter.0.into()),
        ),
        Box::new(move |state| state.cluster.voters.push(ReplicaId(gone.0 as u32))),
        Box::new(move |state| {
            state.cluster.voters = vec![voter, ReplicaId(out.0 as u32)];
            state.cluster.voters.sort_unstable();
        }),
    ];
    let restore = |rig: &Rig| Registry::from_snapshot(&rig.registry.snapshot()).map(|_| ());
    assert_eq!(restore(&rig), Ok(()));
    for (index, edit) in edits.iter().enumerate() {
        let mut rig = rig.clone();
        rig.registry.edit(edit);
        let restored = restore(&rig);
        let refused = matches!(restored, Err(SnapshotError::Inconsistent(_)));
        assert!(refused, "edit {index}: {restored:?}");
    }
}

/// Each of these is wrong in one way only.
#[test]
fn a_node_that_is_shut_out_has_no_part_in_a_restored_state() {
    let restore = |rig: &Rig, edit: &dyn Fn(&mut State)| {
        let mut rig = rig.clone();
        assert!(Registry::from_snapshot(&rig.registry.snapshot()).is_ok());
        rig.registry.edit(edit);
        let restored = Registry::from_snapshot(&rig.registry.snapshot());
        matches!(restored, Err(SnapshotError::Inconsistent(_)))
    };
    let reports = |rig: &Rig, by: u64, failed| {
        let boot = rig.incarnation(by).boot_slot;
        let report = Report {
            boot,
            seq: 1,
            failed,
        };
        move |state: &mut State| {
            let node = state.nodes.get_mut(&NodeId(1)).expect("a node");
            node.reports.insert(NodeId(by), report);
        }
    };
    let remove = |node: u64| {
        move |state: &mut State| {
            let node = state.nodes.get_mut(&NodeId(node)).expect("a node");
            node.state = NodeState::Removed;
            node.forget();
        }
    };

    // All five vote, and one of them is blocked.
    let mut rig = Rig::new(3, 1, 5);
    let out = idle(&rig);
    rig.block(out, false).expect("it has nothing");
    assert!(!restore(&rig, &reports(&rig, out, Paths::NONE)));
    assert!(restore(&rig, &reports(&rig, out, Paths::PROBE)), "stands");
    assert!(restore(&rig, &remove(out)), "a removed voter");

    let mut rig = one_votes(3, 1, 5);
    let mut others = members(&rig, rig.current()).into_iter();
    let member = others.find(|node| *node != 1).expect("three members");
    rig.block(member, true).expect("blocked");
    let first = &rig.shard().epochs[0];
    assert_eq!(first.phase, Phase::Closing);
    assert!(restore(&rig, &remove(member)), "an epoch waits for it");

    let mut rig = one_votes(3, 1, 5);
    let gone = idle(&rig);
    rig.block(gone, false).expect("it has nothing");
    rig.remove(gone, false).expect("it has nothing");
    assert!(restore(&rig, &reports(&rig, gone, Paths::NONE)), "a report");
}

/// Whoever leads is blocked. Nobody hears it, and the next one takes over
/// without the time that a voter has to be silent for.
#[test]
fn another_voter_leads_as_soon_as_the_leader_is_blocked() {
    for seed in 0..6 {
        let mut network = cluster(3, 2, 2, seed);
        network.boot_all();
        go_on(&mut network, 3);
        let leaders = |network: &mut super::cluster::Cluster| {
            let up = network.up();
            up.into_iter()
                .filter(|node| network.leads(*node))
                .collect::<Vec<_>>()
        };
        let [leader] = leaders(&mut network)[..] else {
            panic!("one leads");
        };
        let from = if leader == NodeId(2) {
            NodeId(3)
        } else {
            NodeId(2)
        };
        let expect = network.view(from).nodes[&leader].changed;
        let blocked = network.submit(from, block(leader.0, expect, true));
        assert!(matches!(blocked, Ok(Applied::Block { .. })), "{blocked:?}");
        // The links go with it.
        network.lose_if(move |to, origin, _, _| to == leader || origin.peer.node == leader);
        let timeout = Duration::from_millis({
            let settings = &network.view(from).cluster.settings;
            settings.node_timeout_ms
        });
        let taken = network.wait(timeout / 4, |network| {
            let now = leaders(network);
            now.iter().any(|node| *node != leader)
        });
        assert!(taken, "nobody took over");
        let ticks = network.view(from).tick_seq;
        go_on(&mut network, 8);
        assert!(
            network.view(from).tick_seq >= ticks + 5,
            "time stands still"
        );
        // The one that is cut off cannot know.
        let mut next = leaders(&mut network);
        next.retain(|node| *node != leader);
        assert_eq!(next.len(), 1, "{next:?}");

        // It comes back as the process that it was, and its vote counts.
        let expect = network.view(from).nodes[&leader].changed;
        network
            .submit(from, unblock(leader.0, expect))
            .expect("let in");
        network.lose_if(|_, _, _, _| false);
        go_on(&mut network, 5);
        network.catch_up(leader);
        let view = network.view(from);
        assert!(view.nodes[&leader].up);
        let other = NodeId(5 - from.0 - leader.0 + 1);
        assert_ne!(other, leader);
        network.crash(other);
        network.pass(10 * SECOND);
        let tick = network.tick(from);
        network.submit(from, tick).expect("two of three are left");
        network.level();
    }
}

#[test]
fn nobody_listens_to_a_blocked_voter() {
    let mut network = cluster(3, 1, 2, 7);
    network.boot_all();
    let expect = network.view(NodeId(1)).nodes[&NodeId(3)].changed;
    let command = block(3, expect, true);
    network.submit(NodeId(1), command).expect("blocked");
    network.level();
    // The links are still there, so only the registry can tell.
    network.crash(NodeId(2));
    let applied = network.view(NodeId(1)).applied;
    let tick = network.tick(NodeId(1));
    network.send(NodeId(1), tick);
    let tick = network.tick(NodeId(3));
    network.send(NodeId(3), tick);
    network.pass(20 * SECOND);
    assert_eq!(network.view(NodeId(1)).applied, applied, "one of three");
    assert!(!network.leads(NodeId(3)) && !network.holds_all(NodeId(1)));
    network.restart(NodeId(2)).expect("opens");
    network.catch_up(NodeId(2));
    network.boot(NodeId(2), 77);
}

/// A leader whose links go on reads that it is blocked, and says so itself.
#[test]
fn a_blocked_leader_knows_that_it_leads_no_more() {
    let mut network = cluster(3, 1, 2, 8);
    network.boot_all();
    go_on(&mut network, 3);
    assert!(network.leads(NodeId(1)));
    let expect = network.view(NodeId(2)).nodes[&NodeId(1)].changed;
    let command = block(1, expect, true);
    network.submit(NodeId(2), command).expect("blocked");
    go_on(&mut network, 5);
    let blocked = |network: &mut super::cluster::Cluster| {
        network.view(NodeId(1)).nodes[&NodeId(1)].state == NodeState::Blocked
    };
    assert!(blocked(&mut network), "it still follows");
    assert!(!network.leads(NodeId(1)) && network.leads(NodeId(2)));
    // Nor does it when it hears nobody any more.
    network.lose_if(|to, origin, _, _| to == NodeId(1) || origin.peer.node == NodeId(1));
    go_on(&mut network, 20);
    assert!(!network.leads(NodeId(1)) && network.leads(NodeId(2)));
}

/// What a blocked node hands in is not even put to consensus.
#[test]
fn nothing_is_carried_for_a_blocked_node() {
    let mut network = cluster(3, 1, 2, 9);
    network.boot_all();
    let node = NodeId(4);
    let is_carried = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&is_carried);
    network.lose_if(move |_, _, message, bytes| {
        if matches!(message, RegistryMessage::Consensus(_)) && has_mark(bytes) {
            seen.store(true, Ordering::Relaxed);
        }
        false
    });
    assert_eq!(network.submit(node, marked(1)), Err(Rejected::TokenRefused));
    assert!(is_carried.swap(false, Ordering::Relaxed));

    let expect = network.view(NodeId(1)).nodes[&node].changed;
    let command = block(node.0, expect, true);
    network.submit(NodeId(1), command).expect("blocked");
    network.pass(SECOND);
    network.send(node, marked(1));
    network.pass(20 * SECOND);
    assert!(!is_carried.load(Ordering::Relaxed));
}

/// An epoch that only the blocked node could end waits for it, or for the
/// word of an operator.
#[test]
fn an_epoch_of_a_blocked_member_waits_for_it() {
    let mut rig = one_votes(1, 12, 3);
    let shard = rig.held_by(2)[0];
    let key = rig
        .view()
        .shard(shard)
        .expect("a shard")
        .current
        .expect("open");
    rig.block(2, true).expect("blocked");
    let answers = rig.answers(key, &[(2, tail(true, 0, 0))]);
    let fenced = Command::Fenced { key, answers };
    assert_eq!(rig.run(fenced.clone()), Err(Rejected::NotPermitted));
    assert_eq!(rig.epoch(key).phase, Phase::Closing);
    rig.unblock(2).expect("let in");
    rig.run(fenced).expect("it counts");
}
