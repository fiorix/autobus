//! Which states are known to be of another history.

use std::collections::BTreeSet;

use autobus_core::id::Permissions;
use bytes::Bytes;

use super::durable::{continue_run, create, proposals, seat};
use super::inspect::{look_at, stopped};
use super::moves::limits;
use super::nodes::weight;
use super::retention::members;
use super::rewrite::{plan, recovered};
use super::voters::ids;
use super::*;
use crate::testing::disk::Memory;
use crate::transfer::Snapshot;
use crate::{Departure, Inspection, OpenError, Plan, descends};

/// Why `older` is no earlier state of `newer`, if anything shows that.
fn departure(older: &Rig, newer: &Rig) -> Option<Departure> {
    newer.registry.comes_from(&older.registry).err()
}

/// Lets some slots go by in which nothing happens.
fn idle(rig: &mut Rig, slots: u64) {
    (0..slots).for_each(|_| drop(rig.tick(100).expect("the present base")));
}

/// Starts `node` as a process that draws `nonce`.
fn start(rig: &mut Rig, node: u64, nonce: u8) {
    let mut command = rig.boot_command(node);
    if let Command::Boot { nonce: drawn, .. } = &mut command {
        *drawn = [nonce; 16];
    }
    rig.apply(None, command).expect("starts");
}

/// A cluster was set back to an earlier state and went on from there.
#[test]
fn two_branches_differ_from_the_first_start_on() {
    let fork = Rig::new(3, 1, 5);
    let (mut one, mut other) = (fork.clone(), fork);
    start(&mut one, 5, 1);
    start(&mut other, 5, 2);
    let is_told = |older: &Rig, newer: &Rig| {
        matches!(departure(older, newer), Some(Departure::Boot(NodeId(5))))
    };
    assert!(is_told(&one, &other) && is_told(&other, &one));
    // However much happens afterwards, a nonce is never forgotten.
    idle(&mut other, 5);
    assert!(is_told(&one, &other));
    for nonce in 3..6 {
        start(&mut other, 5, nonce);
        idle(&mut other, 5);
    }
    assert!(is_told(&one, &other));
}

/// Only what was set back has started again. The others ran all the time.
#[test]
fn a_start_that_only_the_newer_branch_has_is_told_as_long_as_it_is_the_last() {
    let fork = Rig::new(3, 1, 5);
    let (mut one, mut other) = (fork.clone(), fork);
    idle(&mut one, 10);
    start(&mut other, 5, 2);
    idle(&mut other, 20);
    let told = departure(&one, &other);
    assert!(matches!(told, Some(Departure::Boot(NodeId(5)))), "{told:?}");
}

/// Without a start on the older branch, all that contradicts it can have been
/// replaced on the newer one. A digest of the same slot still tells.
#[test]
fn a_branch_on_which_nobody_has_started_is_not_always_told_apart() {
    let fork = Rig::new(3, 1, 5);
    let (mut one, mut other) = (fork.clone(), fork);
    one.tick(200).expect("the present base");
    one.update(5, weight(7), false).expect("changed");
    other.tick(300).expect("the present base");
    other.tick(300).expect("the present base");
    assert_eq!(one.applied(), other.applied());
    assert_ne!(one.registry.digest(), other.registry.digest());
    assert!(departure(&one, &other).is_some());
    idle(&mut other, 5);
    assert!(departure(&one, &other).is_some());

    other.update(5, weight(9), false).expect("changed");
    let told = departure(&one, &other);
    assert!(told.is_none(), "{told:?}");
}

/// Only a recovery shuts the clients out, and only a command lets them in.
#[test]
fn clients_that_were_let_in_stay_so() {
    let (mut fork, _) = recovered(&Rig::new(3, 1, 3), &plan(&[1, 2, 3], &[]));
    fork.boot(1);
    let (mut one, mut other) = (fork.clone(), fork);
    let by = ADMIN;
    let generation = one.view().active_generation().expect("bootstrapped");
    one.run(Command::AdmitClients { by, generation })
        .expect("let in");
    idle(&mut other, 5);
    let told = departure(&one, &other).map(|told| told.to_string());
    let is_told = |told: &String| told.contains("whether clients are let in");
    assert!(told.as_ref().is_some_and(is_told), "{told:?}");
    let again = Plan {
        generation: GenerationId([0x33; 16]),
        ..plan(&[1, 2, 3], &[])
    };
    assert!(departure(&one, &recovered(&one, &again).0).is_none());
}

/// Both had seen the slot, so both have to know of the change.
#[test]
fn whatever_changed_last_in_a_slot_that_both_have_is_the_same() {
    type Change = fn(&mut Rig);
    let changes: [(&str, Change); 8] = [
        ("the settings", |rig| {
            rig.configure(limits(3, 3), false).expect("changed");
        }),
        ("the client keys", |rig| {
            let key = ClientKey([0xae; 32]);
            rig.set_key(ADMIN, key, Permissions::ALL).expect("set");
        }),
        ("disagree on node 4", |rig| {
            rig.update(4, weight(7), true).expect("changed");
        }),
        ("disagree on node 5", |rig| {
            rig.drain(5, true).expect("drains");
        }),
        ("disagree on node 6", |rig| {
            let now = rig.view().time_ms;
            for command in [
                super::admission::token(now + 60_000, 1, Roles::ALL),
                super::admission::admit_until(now + 60_000, 6, Roles::ALL),
            ] {
                rig.run(command).expect("let in");
            }
        }),
        ("different starts of node 3", |rig| {
            rig.boot(3);
        }),
        ("epoch", |rig| {
            rig.reseat(&[], 0).expect("reseat");
        }),
        ("the voters", |rig| {
            let slot = rig.applied();
            rig.edit(|state| {
                state.cluster.voters = ids(&[1, 2, 3]);
                state.cluster.elected = slot;
            });
        }),
    ];
    for (what, change) in changes {
        let fork = Rig::new(3, 1, 5);
        let (mut with, mut without) = (fork.clone(), fork);
        change(&mut with);
        idle(&mut without, 10);
        for (older, newer) in [(&with, &without), (&without, &with)] {
            let (older, mut newer) = (older.clone(), newer.clone());
            idle(&mut newer, 20);
            let told = departure(&older, &newer).map(|told| told.to_string());
            assert!(
                told.as_ref().is_some_and(|told| told.contains(what)),
                "{what}: {told:?}"
            );
        }
        // On one branch it is no contradiction.
        let mut later = with.clone();
        idle(&mut later, 20);
        assert!(departure(&with, &later).is_none(), "{what}");
    }
}

/// The very last slot of the older state counts as well.
#[test]
fn two_changes_in_the_same_slot_are_told_apart() {
    let fork = Rig::new(3, 1, 5);
    let (mut one, mut other) = (fork.clone(), fork.clone());
    one.update(5, weight(7), false).expect("changed");
    other.update(5, weight(9), false).expect("changed");
    idle(&mut other, 5);
    let told = departure(&one, &other);
    assert!(matches!(told, Some(Departure::Node(NodeId(5)))), "{told:?}");

    // Two nodes that came at the same time.
    let let_in = |key| {
        let mut rig = fork.clone();
        let now = rig.view().time_ms;
        for command in [
            super::admission::token(now + 60_000, 1, Roles::ALL),
            super::admission::admit_until(now + 60_000, key, Roles::ALL),
        ] {
            rig.run(command).expect("let in");
        }
        rig
    };
    // Whatever is changed of it later, it keeps its key.
    let mut later = let_in(7);
    later.update(6, weight(7), true).expect("changed");
    let told = departure(&let_in(6), &later);
    assert!(matches!(told, Some(Departure::Node(NodeId(6)))), "{told:?}");

    // Of this no slot is on record, but both states are of the same one.
    let (mut one, mut other) = (fork.clone(), fork);
    one.capacity(4, true).expect("noted");
    other.capacity(5, true).expect("noted");
    let told = departure(&one, &other).map(|told| told.to_string());
    let is_told = |told: &String| told.contains("the same slots");
    assert!(told.as_ref().is_some_and(is_told), "{told:?}");
}

/// Each of these is contradicted by one thing alone.
#[test]
fn epochs_tell_two_branches_apart_by_themselves() {
    let fork = Rig::new(3, 1, 3);
    let first = fork.current();
    let is_told = |older: &Rig, newer: &Rig, at: u32| {
        let told = departure(older, newer);
        let is_of = |key: &EpochKey| key.shard == S0 && key.epoch.get() == at;
        assert!(
            matches!(&told, Some(Departure::Epoch(key)) if is_of(key)),
            "{at}: {told:?}"
        );
    };
    let idle_since = |slots| {
        let mut rig = fork.clone();
        idle(&mut rig, slots);
        rig
    };
    // It ended, and there is no room for the next one.
    let mut ended = fork.clone();
    ended.down(3).expect("stops");
    assert_eq!(ended.shard().current, None);
    is_told(&ended, &idle_since(5), 1);
    idle(&mut ended, 5);
    is_told(&idle_since(3), &ended, 1);

    // It went on, in another slot on the other branch or not at all.
    let mut older = fork.clone();
    older.reseat(&[], 0).expect("reseat");
    let mut moved = idle_since(5);
    moved.reseat(&[], 0).expect("reseat");
    is_told(&older, &moved, 2);
    let mut stuck = idle_since(5);
    stuck.down(3).expect("stops");
    is_told(&older, &stuck, 2);

    // What came before is trimmed by now. That alone is no contradiction.
    let trimmed = |mut rig: Rig| {
        rig.registry
            .edit(|state| drop(state.shards[0].epochs.remove(0)));
        rig
    };
    idle(&mut older, 5);
    is_told(&idle_since(3), &trimmed(older.clone()), 2);
    assert!(departure(&fork, &trimmed(older)).is_none());

    // Only one has the end on record.
    let mut fork = fork;
    fork.reseat(&[], 0).expect("reseat");
    let (mut with, mut without) = (fork.clone(), fork);
    let tails = [1, 2, 3].map(|node| (node, tail(true, 4, 0)));
    let command = with.seal_clean(first, &tails);
    with.run(command).expect("sealed");
    idle(&mut without, 5);
    for (older, newer) in [(&with, &without), (&without, &with)] {
        let mut newer = newer.clone();
        idle(&mut newer, 10);
        let told = departure(older, &newer).map(|told| told.to_string());
        let is_told = |told: &String| told.contains("the end of an epoch");
        assert!(told.as_ref().is_some_and(is_told), "{told:?}");
    }
}

/// A destroyed node is out for good, and it has forgotten its starts.
#[test]
fn a_removed_node_stays_removed_and_its_starts_prove_nothing() {
    let mut rig = Rig::new(1, 1, 5);
    rig.hand_votes(&[1]);
    let before = rig.clone();
    idle(&mut rig, 1);
    let holders = members(&rig, rig.current());
    let node = (2..=5).find(|node| !holders.contains(node)).expect("one");
    rig.set_state(node, NodeState::Removed);
    let slot = rig.applied();
    rig.edit_node(node, |node| node.changed = slot);
    let removed = rig.clone();
    idle(&mut rig, 5);
    assert!(departure(&removed, &rig).is_none());
    assert!(departure(&before, &rig).is_none());

    // Somebody has it take part again, later than the older state ends.
    let mut back = before.clone();
    idle(&mut back, 5);
    back.update(node, weight(7), true).expect("changed");
    let told = departure(&removed, &back);
    assert!(
        matches!(told, Some(Departure::Node(id)) if id.0 == node),
        "{told:?}"
    );
}

/// The recovery began with an earlier state than what the node knows, or it
/// was another recovery.
#[test]
fn what_a_new_generation_left_behind_is_no_part_of_it() {
    let mut rig = Rig::new(3, 1, 5);
    let (next, _) = recovered(&rig, &plan(&[1, 2, 3], &[4]));
    let mut next = next;
    let before = rig.clone();
    next.boot(1);
    idle(&mut next, 30);
    assert!(departure(&before, &next).is_none());

    rig.tick(100).expect("the present base");
    let told = departure(&rig, &next);
    assert!(
        matches!(told, Some(Departure::Generation(GENERATION))),
        "{told:?}"
    );
    let generation = GenerationId([0x77; 16]);
    let another = Plan {
        generation,
        ..plan(&[1, 2, 3], &[4])
    };
    let (another, _) = recovered(&before, &another);
    let told = departure(&another, &next);
    assert!(
        matches!(told, Some(Departure::Generation(id)) if id == generation),
        "{told:?}"
    );
    // The first one is no part of the generation before it either.
    let mut old = before;
    idle(&mut old, 50);
    assert!(matches!(
        departure(&next, &old),
        Some(Departure::Generation(_))
    ));
}

#[test]
fn a_later_state_and_another_cluster_are_told_as_such() {
    let mut rig = Rig::new(3, 1, 5);
    let before = rig.clone();
    idle(&mut rig, 3);
    let told = departure(&rig, &before);
    let slots = (rig.applied(), before.applied());
    assert!(
        matches!(told, Some(Departure::Later { applied, through }) if (applied, through) == slots),
        "{told:?}"
    );
    rig.edit(|state| state.cluster.id.0 = [9; 16]);
    assert!(matches!(departure(&before, &rig), Some(Departure::Cluster)));
}

#[test]
fn nothing_that_only_grows_gets_less() {
    let mut rig = Rig::new(3, 1, 5);
    idle(&mut rig, 2);
    let edits: [fn(&mut State); 5] = [
        |state| state.clock.seq -= 1,
        |state| state.clock.time_ms -= 1,
        |state| state.next_node.0 -= 1,
        |state| state.next_replica.0 -= 1,
        |state| state.cluster.version -= 1,
    ];
    for (index, edit) in edits.into_iter().enumerate() {
        let mut less = rig.clone();
        less.edit(edit);
        let told = departure(&rig, &less).map(|told| told.to_string());
        let is_told = told.is_some_and(|told| told.contains("never goes back"));
        assert!(is_told, "edit {index}");
    }
}

/// The same between the directory of a node and what another one exported.
#[test]
fn a_node_that_was_away_is_compared_with_a_snapshot() {
    let (disk, _) = stopped();
    let genesis = seat(1).genesis;
    let seen = look_at(disk);
    let export = seen.export().expect("it opens");
    descends(&seen, &export.bytes, &genesis).expect("the same state");

    let garbled = descends(&seen, &Bytes::from_static(b"nothing"), &genesis);
    assert!(matches!(garbled, Err(Departure::Unreadable(_))));
    let nothing = descends(&Inspection::default(), &export.bytes, &genesis);
    assert!(matches!(
        nothing,
        Err(Departure::Unreadable(OpenError::Missing))
    ));
}

/// What a registry sends that has decided `proposals`.
fn sent(proposals: &[Proposal]) -> Snapshot {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    continue_run(&mut engine, proposals);
    drop(engine);
    let seen = look_at(memory.disk().after_restart());
    seen.export().expect("it opens").sent()
}

/// The registry of the tests with another start in slot 6, and only as many
/// slots as asked for.
fn parted(slots: usize) -> Snapshot {
    let mut decided = proposals();
    let Command::Boot { nonce, .. } = &mut decided[5].commands[0] else {
        panic!("slot 6 is a start");
    };
    *nonce = [0xee; 16];
    sent(&decided[..slots])
}

fn is_another_start(told: &Result<(), Departure>) -> bool {
    matches!(told, Err(Departure::Boot(NodeId(1))))
}

/// The end that cannot be read contradicts nothing, and hides nothing of what
/// comes before it.
#[test]
fn what_is_left_of_a_damaged_registry_is_compared() {
    let (disk, _) = stopped();
    let genesis = seat(1).genesis;
    let (same, parted) = (sent(&proposals()[..10]), parted(10));
    assert_eq!((same.through(), parted.through()), (Slot(10), Slot(10)));
    let log = disk.file("log").to_vec();
    let mut ends = BTreeSet::new();
    for len in 0..log.len() {
        let seen = look_at(disk.with_file("log", &log[..len]));
        assert!(seen.refusal.is_some(), "cut at {len}");
        let end = seen.view.as_ref().expect("the checkpoint").applied;
        let told = same.goes_on_from(&seen, &genesis);
        assert!(told.is_ok(), "to {end:?}: {told:?}");
        let told = parted.goes_on_from(&seen, &genesis);
        assert_eq!(is_another_start(&told), end >= Slot(6), "{end:?}: {told:?}");
        assert_eq!(told.is_ok(), end < Slot(6), "{end:?}: {told:?}");
        ends.insert(end.0);
    }
    assert_eq!(ends, (4..=10).collect());
}

/// Voters that were set back are behind a node that was not. So is a node that
/// has yet to hear of the last slots, and that one contradicts nothing.
#[test]
fn a_registry_that_is_behind_is_told_apart_from_one_that_only_lags() {
    let (disk, _) = stopped();
    let (seen, genesis) = (look_at(disk), seat(1).genesis);
    let ahead = seen.view.as_ref().expect("a state").applied;
    for slots in 1..11 {
        let lags = sent(&proposals()[..slots]);
        let told = lags.goes_on_from(&seen, &genesis);
        let is_behind = |told: &Result<(), Departure>| {
            let expected = (ahead, lags.through());
            matches!(told, Err(Departure::Later { applied, through })
                if (*applied, *through) == expected)
        };
        assert!(is_behind(&told), "at {slots}: {told:?}");
        // Before they part the two are one.
        let told = parted(slots).goes_on_from(&seen, &genesis);
        let is_told = match slots {
            ..6 => is_behind(&told),
            _ => is_another_start(&told),
        };
        assert!(is_told, "at {slots}: {told:?}");
    }
}

/// The answer to a node that asked for a new member ID can be lost. When it
/// asks again, the others have that on record, and it does not.
#[test]
fn a_new_member_id_that_the_node_never_heard_of_contradicts_nothing() {
    let mut rig = super::voters::rig(3, 5);
    let before = rig.clone();
    rig.down(4).expect("down");
    let replica = ReplicaId(6);
    assert_eq!(rig.rebind(4, 4, 7), Ok(Applied::Rebind { replica }));
    for later in [0, 5] {
        idle(&mut rig, later);
        let told = departure(&before, &rig);
        assert!(told.is_none(), "{told:?}");
    }
}
