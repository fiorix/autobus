//! Planned moves, and what an operator changes to cause them.

use std::collections::BTreeSet;

use autobus_core::id::Epoch;
use autobus_core::registry::{Concern, Moves, NodeView, Phase, STALLED_AFTER_MS, SettingsChange};

use super::canonical::Random;
use super::leaving::demote;
use super::shut_out::{block, remove, unblock};
use super::voters::promote;
use super::*;
use crate::SnapshotError;
use crate::view::is_shut_out;

const SECOND_MS: u64 = 1_000;

impl Rig {
    pub(super) fn changed(&self, node: u64) -> Slot {
        self.view().nodes[&NodeId(node)].changed
    }

    pub(super) fn drain(&mut self, node: u64, force: bool) -> Outcome {
        let expect = self.changed(node);
        self.run(drain(node, expect, force))
    }

    pub(super) fn undrain(&mut self, node: u64) -> Outcome {
        let expect = self.changed(node);
        self.run(undrain(node, expect))
    }

    pub(super) fn configure(&mut self, change: SettingsChange, force: bool) -> Outcome {
        let expect = self.view().cluster.configured;
        self.run(set_config(expect, change, force))
    }

    /// Has at most `planned` moves run at once, beside `stalled` that do not
    /// get on.
    pub(super) fn limit(&mut self, planned: u32, stalled: u32) {
        self.configure(limits(planned, stalled), false)
            .expect("may change");
    }

    pub(super) fn capacity(&mut self, node: u64, full: bool) -> Outcome {
        let incarnation = self.incarnation(node);
        self.by(node, Command::Capacity { incarnation, full })
    }

    /// Changes `node` in a way that no command does yet.
    fn edit_node(&mut self, node: u64, change: impl Fn(&mut crate::state::Node)) {
        self.registry
            .edit(|state| change(state.nodes.get_mut(&NodeId(node)).expect("a node")));
        self.restored = self.registry.clone();
    }

    /// The shards that are handed off.
    pub(super) fn unresolved(&self) -> Vec<ShardId> {
        let view = self.view();
        let is_handed_off = |shard: &&Arc<ShardView>| shard.unresolved().next().is_some();
        let shards = view.shards.iter().filter(is_handed_off);
        shards.map(|shard| shard.shard).collect()
    }

    /// The shards whose open epoch names `node`.
    pub(super) fn held_by(&self, node: u64) -> Vec<ShardId> {
        let view = self.view();
        let holds = |shard: &&Arc<ShardView>| {
            shard.current().is_some_and(|epoch| {
                let mut named = epoch.replicas.iter().chain([&epoch.sequencer]);
                named.any(|named| named.node == NodeId(node))
            })
        };
        let shards = view.shards.iter().filter(holds);
        shards.map(|shard| shard.shard).collect()
    }

    /// Ends the handoff of `shard` as members do that never got a record.
    pub(super) fn finish(&mut self, shard: ShardId) {
        let view = self.view();
        for epoch in view.shard(shard).expect("a shard").unresolved() {
            while self.epoch(epoch.key).phase != Phase::Recovered {
                let command = self.next_step(epoch.key);
                let from = self.speaker();
                self.apply(from, command).expect("goes on");
            }
        }
    }

    /// What comes next for `key`, of which no member ever got a record.
    fn next_step(&self, key: EpochKey) -> Command {
        let epoch = self.epoch(key);
        match epoch.phase {
            Phase::Decided if epoch.stopped => self.recovered(key, &[]),
            Phase::Decided if self.is_heard(epoch.sequencer) => self.stop(key, 0),
            Phase::Decided => Command::StopSequencer {
                key,
                sequencer: epoch.sequencer,
                evidence: StopEvidence::Operator {
                    key: ADMIN,
                    reason: "nobody hears it".to_owned(),
                },
            },
            _ => {
                let members = epoch.replicas.iter().map(|member| member.node.0);
                let is_heard = |id: &u64| self.is_heard(self.incarnation(*id));
                let members: Vec<_> = members.filter(is_heard).collect();
                if members.is_empty() {
                    return self.given_up(key);
                }
                // Without the word of all members only a clean tail tells
                // that nothing is missing.
                let clean = members.len() < epoch.replicas.len();
                let members = members.into_iter();
                let tails: Vec<_> = members.map(|node| (node, tail(clean, 0, 0))).collect();
                self.decided(key, &tails)
            }
        }
    }

    /// The end of `key` if nobody is there to close it.
    fn given_up(&self, key: EpochKey) -> Command {
        let mut request_id = [0; 16];
        request_id[..8].copy_from_slice(&self.registry.next_slot().0.to_le_bytes());
        let epoch = self.epoch(key);
        Command::AbandonEpoch {
            request_id,
            by: ADMIN,
            key,
            sequencer: epoch.sequencer,
            members: epoch.replicas,
            waive_order: true,
            accept_loss: true,
            reason: "nobody hears any of its members".to_owned(),
        }
    }

    /// Whether what `boot` says counts.
    fn is_heard(&self, boot: Incarnation) -> bool {
        let node = &self.view().nodes[&boot.node];
        !is_shut_out(node) && !node.banned.contains(&boot)
    }

    /// The first node that runs.
    fn speaker(&self) -> Option<Incarnation> {
        let view = self.view();
        let up = view.nodes.iter().find(|(_, node)| node.up);
        up.map(|(id, _)| self.incarnation(id.0))
    }

    pub(super) fn finish_all(&mut self) {
        for shard in self.unresolved() {
            self.finish(shard);
        }
    }
}

pub(super) fn drain(node: u64, expect: Slot, force: bool) -> Command {
    Command::Drain {
        by: ADMIN,
        node: NodeId(node),
        expect,
        force,
    }
}

pub(super) fn undrain(node: u64, expect: Slot) -> Command {
    Command::Undrain {
        by: ADMIN,
        node: NodeId(node),
        expect,
    }
}

pub(super) fn set_config(expect: Slot, change: SettingsChange, force: bool) -> Command {
    Command::SetConfig {
        by: ADMIN,
        expect,
        change: Box::new(change),
        force,
    }
}

pub(super) fn limits(planned: u32, stalled: u32) -> SettingsChange {
    SettingsChange {
        max_planned_moves: Some(planned),
        max_stalled_moves: Some(stalled),
        ..SettingsChange::default()
    }
}

pub(super) fn replicas(replication: u8) -> SettingsChange {
    SettingsChange {
        replication: Some(replication),
        ..SettingsChange::default()
    }
}

/// The epochs that take records now, by shard.
fn open(rig: &Rig) -> Vec<Option<EpochKey>> {
    let view = rig.view();
    view.shards.iter().map(|shard| shard.current).collect()
}

fn count(rig: &Rig) -> (u32, u32, u32) {
    let Moves {
        waiting,
        unresolved,
        blocked,
    } = rig.view().moves();
    (waiting, unresolved, blocked)
}

#[test]
fn a_drained_node_gives_up_its_seats_a_few_at_a_time() {
    let mut rig = Rig::new(3, 16, 5);
    rig.limit(3, 0);
    let before = open(&rig);
    let held = rig.held_by(2);
    assert!(held.len() > 6, "{held:?}");
    let slot = rig.registry.next_slot();
    let drained = rig.drain(2, false);
    assert_eq!(drained, Ok(Applied::Drain { changed: slot }));
    assert_eq!(open(&rig), before, "the next tick moves the first");
    assert_eq!(count(&rig), (held.len() as u32, 0, 0));

    let old = rig.view();
    let mut left = held.clone();
    while !left.is_empty() {
        let moving: Vec<_> = left.drain(..3.min(left.len())).collect();
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.unresolved(), moving, "in the order of the shards");
        assert_eq!(count(&rig), (left.len() as u32, moving.len() as u32, 0));
        // The slot of one is free once that is handed off, and not before.
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.unresolved(), moving);
        let [first, rest @ ..] = &moving[..] else {
            panic!("none moved");
        };
        rig.finish(*first);
        rig.tick(SECOND_MS).expect("tick");
        let next = left.first().copied();
        let mut expected: Vec<_> = rest.iter().copied().chain(next).collect();
        expected.sort();
        assert_eq!(rig.unresolved(), expected);
        left.retain(|shard| Some(*shard) != next);
        rig.finish_all();
    }
    assert_eq!(count(&rig), (0, 0, 0));
    assert_eq!(rig.held_by(2), []);

    // Everybody else kept their seats.
    for (old, new) in old.shards.iter().zip(&rig.view().shards) {
        let (old, new) = (old.current().expect("open"), new.current().expect("open"));
        assert_eq!(old.key == new.key, !held.contains(&old.key.shard));
        let stays = |member: &&Incarnation| member.node != NodeId(2);
        let mut stay = old.replicas.iter().filter(stays);
        assert!(stay.all(|member| new.replicas.contains(member)));
        if old.sequencer.node != NodeId(2) {
            assert_eq!(old.sequencer, new.sequencer);
        }
    }
}

#[test]
fn at_a_limit_of_zero_nothing_starts_and_what_runs_goes_on() {
    let mut rig = Rig::new(3, 8, 5);
    rig.limit(2, 8);
    rig.drain(1, false).expect("drains");
    rig.tick(SECOND_MS).expect("tick");
    let moving = rig.unresolved();
    assert_eq!(moving.len(), 2);
    rig.limit(0, 8);
    let before = open(&rig);
    rig.elapse(5 * STALLED_AFTER_MS);
    assert_eq!(count(&rig).2, 2, "both are stalled, and still none starts");
    assert_eq!(open(&rig), before);
    rig.finish_all();
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(open(&rig), before);

    // Failures and shards without an epoch do not wait for a slot.
    let lost = rig.held_by(4);
    assert!(lost.len() > 2);
    rig.down(4).expect("down");
    assert_eq!(rig.unresolved(), lost);
    assert!(open(&rig).iter().all(Option::is_some));
}

#[test]
fn a_handoff_that_does_not_get_on_makes_room_for_so_many_others() {
    let mut rig = Rig::new(3, 16, 5);
    rig.limit(2, 3);
    rig.drain(1, false).expect("drains");
    rig.tick(SECOND_MS).expect("tick");
    let first = rig.unresolved();
    assert_eq!(first.len(), 2);
    rig.tick(STALLED_AFTER_MS - 1).expect("tick");
    assert_eq!(rig.unresolved(), first);
    // One of them gets on, a millisecond before it would be late.
    let key = rig.view().shard(first[0]).expect("shard").epochs[0].key;
    let decided = rig.next_step(key);
    rig.run(decided).expect("decided");
    rig.tick(1).expect("tick");
    assert_eq!(count(&rig).1, 3, "the other one makes room");
    rig.elapse(STALLED_AFTER_MS);
    assert_eq!(count(&rig).1, 5);
    // Three may be stalled, so two are in the way from now on.
    rig.elapse(10 * STALLED_AFTER_MS);
    let (_, unresolved, blocked) = count(&rig);
    assert_eq!((unresolved, blocked), (5, 5));
    rig.limit(2, 4);
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(count(&rig).1, 6);
}

#[test]
fn a_recovery_that_is_owed_goes_before_every_planned_move() {
    let mut rig = Rig::new(3, 24, 6);
    rig.limit(4, 0);
    rig.down(6).expect("down");
    let owed = rig.unresolved();
    assert!(owed.len() > 6);
    rig.drain(1, false).expect("drains");
    let before = open(&rig);
    for (at, shard) in owed.iter().enumerate() {
        rig.tick(SECOND_MS).expect("tick");
        let left = owed.len() - at;
        if left >= 4 {
            assert_eq!(rig.unresolved(), owed[at..], "{left} are owed");
        } else {
            assert_eq!(rig.unresolved().len(), 4);
        }
        rig.finish(*shard);
    }
    assert_ne!(open(&rig), before);
}

#[test]
fn what_has_not_moved_stays_when_a_node_is_active_again() {
    let mut rig = Rig::new(3, 12, 5);
    rig.limit(2, 0);
    rig.drain(3, false).expect("drains");
    rig.tick(SECOND_MS).expect("tick");
    let moved = rig.unresolved();
    let before = open(&rig);
    let slot = rig.registry.next_slot();
    assert_eq!(rig.undrain(3), Ok(Applied::Undrain { changed: slot }));
    assert_eq!(count(&rig), (0, 2, 0));
    rig.finish_all();
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(open(&rig), before, "neither goes on nor comes back");
    let held = rig.held_by(3);
    assert!(!held.is_empty() && moved.iter().all(|shard| !held.contains(shard)));

    // It takes seats again like anybody else.
    rig.down(4).expect("down");
    rig.down(5).expect("down");
    assert_eq!(rig.held_by(3).len(), 12);
}

#[test]
fn shards_move_when_epochs_get_another_number_of_members() {
    let mut rig = Rig::new(1, 6, 4);
    rig.limit(4, 0);
    let sizes = |rig: &Rig| -> Vec<usize> {
        let view = rig.view();
        let open = view.shards.iter().map(|shard| shard.current());
        open.map(|epoch| epoch.expect("open").replicas.len())
            .collect()
    };
    for (replication, from) in [(3, 1), (1, 3)] {
        let seats = rig.view();
        rig.configure(replicas(replication), true).expect("changes");
        assert_eq!(sizes(&rig), [from; 6], "no epoch changes its members");
        assert_eq!(count(&rig), (6, 0, 0));
        rig.tick(SECOND_MS).expect("tick");
        let to = usize::from(replication);
        assert_eq!(sizes(&rig), [to, to, to, to, from, from]);
        rig.finish_all();
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(sizes(&rig), [to; 6]);
        rig.finish_all();
        // Of the old and the new members one side has all of the other.
        for (old, new) in seats.shards.iter().zip(&rig.view().shards) {
            let of = |shard: &ShardView| -> BTreeSet<NodeId> {
                let epoch = shard.current().expect("open");
                epoch.replicas.iter().map(|member| member.node).collect()
            };
            let (old, new) = (of(old), of(new));
            assert!(old.is_subset(&new) || new.is_subset(&old));
        }
    }
}

#[test]
fn a_shard_with_nowhere_to_go_stays_writable_and_waits() {
    let mut rig = Rig::new(3, 4, 3);
    let before = open(&rig);
    rig.drain(2, true).expect("drains");
    rig.elapse(100 * SECOND_MS);
    assert_eq!(open(&rig), before);
    assert_eq!((count(&rig), rig.view().has_place()), ((4, 0, 0), false));

    // More nodes come, and the first that makes three takes the seats.
    let mut grown = Rig::cold(bootstrap(3, 4), vec![plain_node(); 3]);
    grown.edit_node(4, |node| node.state = NodeState::Draining);
    (1..=4).for_each(|node| {
        grown.boot(node);
    });
    grown.edit_node(4, |node| node.state = NodeState::Active);
    grown.down(4).expect("down");
    grown.drain(2, true).expect("drains");
    grown.tick(SECOND_MS).expect("tick");
    assert_eq!(
        (count(&grown), grown.view().has_place()),
        ((4, 0, 0), false)
    );
    grown.boot(4);
    assert_eq!((count(&grown), grown.view().has_place()), ((4, 0, 0), true));
    grown.tick(SECOND_MS).expect("tick");
    assert_eq!((count(&grown), grown.held_by(2)), ((0, 4, 0), Vec::new()));
}

#[test]
fn a_full_node_keeps_its_seats_and_gets_no_new_ones() {
    let mut rig = Rig::new(1, 8, 3);
    let before = open(&rig);
    let held = rig.held_by(2);
    assert!(!held.is_empty() && !rig.held_by(3).is_empty());
    assert_eq!(rig.capacity(2, true), Ok(Applied::Capacity));
    assert!(rig.view().nodes[&NodeId(2)].full);
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(open(&rig), before, "nothing moves for that");

    // A shard that has to go elsewhere leaves it, and none comes.
    let shard = held[0];
    rig.reseat_shard(shard, &[], 0).expect("reseat");
    assert!(!rig.held_by(2).contains(&shard));
    rig.down(3).expect("down");
    assert_eq!(rig.held_by(2), held[1..]);

    // With only full nodes left a shard stays without an epoch, and those
    // that have one go on.
    rig.capacity(1, true).expect("noted");
    let lost = rig.held_by(1)[0];
    rig.reseat_shard(lost, &[], 0).expect("reseat");
    rig.tick(SECOND_MS).expect("tick");
    let missing = |rig: &Rig| -> Vec<ShardId> {
        let view = rig.view();
        let shards = view.shards.iter().filter(|shard| shard.current.is_none());
        shards.map(|shard| shard.shard).collect()
    };
    assert_eq!(missing(&rig), [lost]);
    rig.capacity(2, false).expect("noted");
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(missing(&rig), []);
    assert!(rig.held_by(2).contains(&lost));
}

#[test]
fn only_the_boot_that_runs_says_whether_its_node_is_full() {
    let mut rig = Rig::new(1, 1, 3);
    let old = rig.incarnation(2);
    let full = |incarnation, full| Command::Capacity { incarnation, full };
    assert_eq!(rig.by(3, full(old, true)), Err(Rejected::NotPermitted));
    rig.by(2, full(old, true)).expect("noted");
    // The next process looks for itself, and the word of the last one that
    // comes late counts for nothing.
    let new = rig.boot(2);
    assert!(!rig.view().nodes[&NodeId(2)].full);
    let current = Some(new.boot_slot);
    let stale = Err(Rejected::StaleIncarnation { current });
    assert_eq!(rig.apply(Some(old), full(old, true)), stale);
    assert_eq!(rig.by(2, full(old, true)), Err(Rejected::NotPermitted));
    let before = rig.view();
    rig.by(2, full(new, false)).expect("nothing new");
    assert!(Arc::ptr_eq(&before.nodes, &rig.view().nodes));

    // So nothing of the kind is on record of a node that never ran.
    let mut cold = Rig::cold(bootstrap(1, 1), vec![plain_node()]);
    cold.boot(1);
    Registry::from_snapshot(&cold.registry.snapshot()).expect("restores");
    cold.registry.edit(|state| {
        state.nodes.get_mut(&NodeId(2)).expect("a node").full = true;
    });
    let restored = Registry::from_snapshot(&cold.registry.snapshot());
    assert!(matches!(restored, Err(SnapshotError::Inconsistent(_))));
}

#[test]
fn a_node_that_loses_a_role_or_all_weight_gives_up_its_seats() {
    type Edit = fn(&mut crate::state::Node);
    let edits: [(Edit, bool, bool); 3] = [
        (|node| node.weight = 0, true, true),
        (|node| node.roles = Roles::SEQUENCER, true, false),
        (|node| node.roles = Roles::STORAGE, false, true),
    ];
    for (edit, stores, sequences) in edits {
        let mut rig = Rig::new(3, 12, 5);
        rig.limit(12, 0);
        let seats = |rig: &Rig| {
            let view = rig.view();
            let open = view.shards.iter().map(|shard| shard.current());
            let open: Vec<_> = open.map(|epoch| epoch.expect("open").clone()).collect();
            let is_member = |epoch: &&EpochView| epoch.replica(NodeId(2)).is_some();
            let leads = |epoch: &&EpochView| epoch.sequencer.node == NodeId(2);
            let count = |of: &dyn Fn(&&EpochView) -> bool| open.iter().filter(of).count();
            (count(&is_member), count(&leads))
        };
        let before = seats(&rig);
        assert!(before.0 > 0 && before.1 > 0);
        rig.edit_node(2, edit);
        rig.tick(SECOND_MS).expect("tick");
        let after = seats(&rig);
        assert_eq!((after.0 == 0, after.1 == 0), (stores, sequences));
        assert_eq!(count(&rig).0, 0);
    }
}

#[test]
fn a_shard_without_a_further_epoch_is_not_closed_for_a_move() {
    let mut rig = Rig::new(1, 2, 4);
    rig.registry.edit(|state| {
        let shard = &mut state.shards[0];
        shard.high_water = Some(Epoch::MAX);
        Arc::make_mut(&mut shard.epochs[0]).key.epoch = Epoch::MAX;
    });
    rig.restored = rig.registry.clone();
    rig.limit(1, 0);
    let before = open(&rig);
    rig.configure(replicas(3), false).expect_err("a concern");
    rig.configure(replicas(3), true).expect("changes");
    rig.tick(SECOND_MS).expect("tick");
    let after = open(&rig);
    assert_eq!(after[0], before[0], "it takes records to the end");
    assert_ne!(after[1], before[1], "and is in nobody's way");
}

pub(super) fn too_few(left: u32, need: u32) -> Concern {
    Concern::TooFewStores { left, need }
}

pub(super) fn refused(concerns: &[Concern]) -> Outcome {
    let concerns = concerns.to_vec();
    Err(Rejected::Unsafe { concerns })
}

#[test]
fn an_operator_reads_what_speaks_against_a_drain_and_can_insist() {
    type Edit = fn(&mut Rig);
    let cases: [(u8, u64, Edit, &[Concern]); 9] = [
        (3, 4, |_| {}, &[]),
        (3, 3, |_| {}, &[too_few(2, 3)]),
        (1, 1, |_| {}, &[too_few(0, 1), Concern::NoSequencer]),
        (3, 4, |s| drop(s.down(4)), &[too_few(2, 3)]),
        (3, 4, |s| drop(s.capacity(3, true)), &[too_few(2, 3)]),
        (3, 5, |s| drop(s.drain(3, false)), &[]),
        // It is gone from placement by now, but it holds a place there.
        (3, 3, |s| drop(s.down(2)), &[too_few(2, 3)]),
        (
            1,
            3,
            |s| {
                s.edit_node(1, |node| node.roles = Roles::STORAGE);
                s.edit_node(3, |node| node.roles = Roles::STORAGE);
            },
            &[Concern::NoSequencer],
        ),
        // A node that stores nothing leaves the stores as they are.
        (
            3,
            3,
            |s| s.edit_node(2, |node| node.roles = Roles::SEQUENCER),
            &[],
        ),
    ];
    for (index, (replication, nodes, edit, concerns)) in cases.into_iter().enumerate() {
        let mut rig = Rig::new(replication, 2, nodes);
        edit(&mut rig);
        let node = 2.min(nodes);
        let outcome = rig.drain(node, false);
        if concerns.is_empty() {
            assert!(outcome.is_ok(), "case {index}: {outcome:?}");
            continue;
        }
        assert_eq!(outcome, refused(concerns), "case {index}");
        assert_eq!(rig.view().nodes[&NodeId(node)].state, NodeState::Active);
        rig.drain(node, true).expect("the operator insists");
        assert_eq!(rig.view().nodes[&NodeId(node)].state, NodeState::Draining);
    }
}

#[test]
fn only_an_admin_drains_and_only_a_node_that_is_known() {
    let mut rig = Rig::new(1, 1, 3);
    let stranger = ClientKey([0; 32]);
    let expect = rig.changed(2);
    for mut command in [
        drain(2, expect, true),
        undrain(2, expect),
        set_config(Slot(0), limits(0, 0), true),
    ] {
        let (Command::Drain { by, .. }
        | Command::Undrain { by, .. }
        | Command::SetConfig { by, .. }) = &mut command
        else {
            unreachable!("made above");
        };
        *by = stranger;
        assert_eq!(rig.run(command), Err(Rejected::NotPermitted));
    }
    for command in [drain(9, expect, true), undrain(9, expect)] {
        assert_eq!(rig.run(command), Err(Rejected::UnknownNode));
    }
}

/// `first` applies, comes again, is undone by what `undo` makes of the slot
/// that it named, and comes once more.
pub(super) fn comes_late(rig: &mut Rig, first: &Command, undo: impl Fn(Slot) -> Command) {
    let changed = |outcome: Outcome| match outcome {
        Ok(
            Applied::Drain { changed }
            | Applied::Undrain { changed }
            | Applied::Block { changed }
            | Applied::Unblock { changed }
            | Applied::SetConfig { changed },
        ) => changed,
        other => panic!("{other:?}"),
    };
    let slot = rig.registry.next_slot();
    assert_eq!(changed(rig.run(first.clone())), slot);
    let before = rig.state_bytes();
    assert_eq!(changed(rig.run(first.clone())), slot, "as it is already");
    assert_eq!(rig.state_bytes(), before);
    let current = changed(rig.run(undo(slot)));
    let before = rig.state_bytes();
    let late = rig.run(first.clone());
    assert_eq!(late, Err(Rejected::Changed { current }));
    assert_eq!(rig.state_bytes(), before);
}

#[test]
fn a_copy_that_comes_after_the_opposite_does_nothing() {
    let mut rig = Rig::new(3, 4, 5);
    let first = drain(2, rig.changed(2), false);
    comes_late(&mut rig, &first, |seen| undrain(2, seen));
    let seen = rig.drain(2, false);
    let Ok(Applied::Drain { changed }) = seen else {
        panic!("{seen:?}");
    };
    comes_late(&mut rig, &undrain(2, changed), |seen| drain(2, seen, false));

    let configured = rig.view().cluster.configured;
    let first = set_config(configured, limits(0, 8), false);
    comes_late(&mut rig, &first, |seen| {
        set_config(seen, limits(8, 8), false)
    });
    // Two that name the same slot: the second did not see the first.
    let seen = rig.view().cluster.configured;
    let slot = rig.registry.next_slot();
    rig.run(set_config(seen, limits(5, 8), false)).expect("one");
    let other = SettingsChange {
        trickle_rebalance_rate: Some(3),
        ..SettingsChange::default()
    };
    let outcome = rig.run(set_config(seen, other, false));
    assert_eq!(outcome, Err(Rejected::Changed { current: slot }));
}

#[test]
fn settings_change_together_or_not_at_all() {
    const DAY_MS: u64 = 86_400_000;
    type Edit = fn(&mut SettingsChange);
    let mut rig = Rig::new(3, 2, 3);
    let invalid: [Edit; 14] = [
        |c| c.replication = Some(2),
        |c| c.replication = Some(0),
        |c| c.tick_interval_ms = Some(0),
        |c| c.tick_interval_ms = Some(DAY_MS + 1),
        |c| c.max_tick_delta_ms = Some(u64::MAX),
        |c| c.follow_interval_ms = Some(DAY_MS + 1),
        |c| c.node_timeout_ms = Some(DAY_MS + 1),
        |c| c.reseat_cooldown_ms = Some(DAY_MS + 1),
        |c| c.placement_holddown_ms = Some(DAY_MS + 1),
        |c| c.lag_reply_budget_ms = Some(DAY_MS + 1),
        |c| c.seal_clean_wait_ms = Some(DAY_MS + 1),
        // Each is fine by itself and not with what stays.
        |c| c.store_timeout_ms = Some(5_000),
        |c| c.node_timeout_ms = Some(2_999),
        |c| c.retention_ms = Some(120_000),
    ];
    let before = rig.view();
    for (index, edit) in invalid.into_iter().enumerate() {
        let mut change = limits(1, 1);
        edit(&mut change);
        let outcome = rig.configure(change, true);
        assert_eq!(outcome, Err(Rejected::Invalid), "edit {index}");
        assert!(Arc::ptr_eq(&before.cluster, &rig.view().cluster));
    }

    let change = SettingsChange {
        store_timeout_ms: Some(5_000),
        node_timeout_ms: Some(DAY_MS),
        // None of these is a timer that a node waits for.
        retention_ms: Some(u64::MAX),
        unrecovered_write_cap_age_ms: Some(u64::MAX),
        dedup_window_ms: Some(60_000),
        ..SettingsChange::default()
    };
    let slot = rig.registry.next_slot();
    let outcome = rig.configure(change.clone(), false);
    assert_eq!(outcome, Ok(Applied::SetConfig { changed: slot }));
    let cluster = rig.view().cluster.clone();
    assert_eq!(cluster.settings, before.cluster.settings.with(&change));
    assert_eq!(cluster.configured, slot);

    // The window of an epoch is the one that it began with.
    let window = |rig: &Rig| rig.shard().current().expect("open").dedup_window_ms;
    assert_eq!(window(&rig), 120_000);
    rig.reseat(&[], 0).expect("reseat");
    assert_eq!(window(&rig), 60_000);
}

#[test]
fn an_operator_reads_what_a_change_of_settings_leads_to() {
    let mut rig = Rig::new(1, 2, 2);
    let now_ms = rig.view().cluster.settings.retention_ms;
    let shorter = SettingsChange {
        retention_ms: Some(now_ms - 1),
        ..replicas(3)
    };
    let all = [
        Concern::Replication { now: 1 },
        too_few(2, 3),
        Concern::ShorterRetention { now_ms },
    ];
    assert_eq!(rig.configure(shorter.clone(), false), refused(&all));
    rig.configure(shorter, true).expect("the operator insists");
    // Fewer members need no more nodes than there are, even if none has room
    // any more, and records that stay for longer are no loss.
    rig.down(2).expect("down");
    rig.capacity(1, true).expect("noted");
    let back = SettingsChange {
        retention_ms: Some(now_ms),
        ..replicas(1)
    };
    let one = [Concern::Replication { now: 3 }];
    assert_eq!(rig.configure(back, false), refused(&one));
    let longer = SettingsChange {
        retention_ms: Some(now_ms + 1),
        ..SettingsChange::default()
    };
    rig.configure(longer, false).expect("no concern");
}

const NODES: u64 = 6;

/// Many shards on a few nodes that come and go, drain and fill up, vote or
/// not, are blocked, let in again and removed.
struct Crowd {
    rig: Rig,
    random: Random,
    /// What the schedule got to.
    seen: BTreeSet<&'static str>,
}

impl Crowd {
    fn new(seed: u64) -> Self {
        let mut random = Random::new(seed);
        let mut nodes = vec![plain_node(); NODES as usize - 1];
        for node in &mut nodes {
            node.weight = 1 + random.below(3) as u32;
            node.zone = [None, Some("a"), Some("b")][random.below(3) as usize].map(str::to_owned);
            node.roles =
                [Roles::ALL, Roles::ALL, Roles::ALL, Roles::STORAGE][random.below(4) as usize];
        }
        let mut rig = Rig::cold(bootstrap(3, 10), nodes);
        (1..=NODES).for_each(|node| {
            rig.boot(node);
        });
        rig.hand_votes(&[1, 2, 3]);
        Self {
            rig,
            random,
            seen: BTreeSet::new(),
        }
    }

    fn node(&self, id: u64) -> NodeView {
        self.rig.view().nodes[&NodeId(id)].clone()
    }

    fn step(&mut self) {
        let id = 1 + self.random.below(NODES);
        let node = self.node(id);
        let Some(from) = self.rig.speaker() else {
            let members = (1..=NODES).find(|id| !is_shut_out(&self.node(*id)));
            self.rig.boot(members.expect("most voters are"));
            return;
        };
        let command = match self.random.below(22) {
            0 => drain(id, node.changed, self.random.below(2) == 0),
            1 => undrain(id, node.changed),
            2 => {
                let to = [1, 3][self.random.below(2) as usize];
                set_config(self.rig.view().cluster.configured, replicas(to), true)
            }
            3 => {
                let change = limits(self.random.below(4) as u32, self.random.below(3) as u32);
                set_config(self.rig.view().cluster.configured, change, false)
            }
            4 if node.up => {
                let full = self.random.below(3) == 0;
                self.rig.capacity(id, full).expect("noted");
                return;
            }
            5 if node.up => {
                self.rig.down(id).expect("down");
                return;
            }
            6 | 7 if !node.up && !is_shut_out(&node) => {
                self.rig.boot(id);
                return;
            }
            8 => {
                let weight = [0, 1, 2][self.random.below(3) as usize];
                self.rig.edit_node(id, |node| node.weight = weight);
                return;
            }
            9..=11 => return self.tick(),
            16 | 17 => block(id, node.changed, self.random.below(2) == 0),
            18 => unblock(id, node.changed),
            19 | 20 => remove(id, node.changed, self.random.below(2) == 0),
            21 if self.random.below(4) == 0 => return self.elect(id),
            _ => {
                let shards = self.rig.unresolved();
                if shards.is_empty() {
                    return;
                }
                let at = self.random.below(shards.len() as u64) as usize;
                let view = self.rig.view();
                let shard = view.shard(shards[at]).expect("a shard");
                let epoch = shard.unresolved().next().expect("unresolved");
                self.rig.next_step(epoch.key)
            }
        };
        let held = self.rig.held_by(id);
        let outcome = self.rig.apply(Some(from), command);
        let now = self.node(id);
        let is_answer = match &outcome {
            Ok(Applied::Block { .. }) => {
                // Whatever the limits are.
                let unresolved = self.rig.unresolved();
                assert!(held.iter().all(|shard| unresolved.contains(shard)));
                self.seen.insert("blocked");
                now.state == NodeState::Blocked
            }
            Ok(Applied::Unblock { .. }) => {
                self.seen.insert("let in");
                now.state == NodeState::Active
            }
            Ok(Applied::Remove { .. }) => {
                self.seen.insert("removed");
                assert_eq!(held, []);
                now.state == NodeState::Removed
            }
            Ok(_) | Err(Rejected::Unsafe { .. }) => true,
            Err(Rejected::NodeIs { state }) => *state == node.state,
            Err(Rejected::StillVotes) => {
                let voters = &self.rig.view().cluster.voters;
                voters.contains(&node.replica)
            }
            Err(Rejected::StillAssigned { .. }) => {
                let shards = self.rig.view().shards.clone();
                let mut epochs = shards.iter().flat_map(|shard| &shard.epochs);
                let id = NodeId(id);
                epochs.any(|epoch| {
                    let is_named = epoch.sequencer.node == id || epoch.replica(id).is_some();
                    epoch.phase != Phase::Recovered && is_named
                })
            }
            Err(_) => false,
        };
        assert!(is_answer, "{outcome:?}");
        if is_shut_out(&now) {
            assert!(!now.up && self.rig.held_by(id).is_empty());
        }
    }

    /// Has node `id` vote from now on, or no more.
    fn elect(&mut self, id: u64) {
        let cluster = self.rig.view().cluster.clone();
        let votes = cluster.voters.contains(&self.node(id).replica);
        let command = if votes {
            demote(cluster.elected.0, id)
        } else {
            promote(cluster.elected.0, &[id])
        };
        let from = self.rig.speaker();
        let voters = match self.rig.apply(from, command) {
            Ok(Applied::Promote { voters } | Applied::Demote { voters }) => voters,
            Err(Rejected::NotReady { .. } | Rejected::Unsafe { .. } | Rejected::Invalid) => return,
            other => panic!("{other:?}"),
        };
        let blocked = self.rig.apply(from, block(1, self.node(1).changed, true));
        let is_refused = matches!(
            blocked,
            Err(Rejected::ChangePending | Rejected::NodeIs { .. })
        );
        assert!(is_refused || self.node(1).state == NodeState::Blocked);
        let voters: Vec<u32> = voters.iter().map(|voter| voter.0).collect();
        self.rig.decide(&voters);
        self.seen.insert(if votes {
            "a voter less"
        } else {
            "a voter more"
        });
    }

    /// Lets time pass, and holds what a tick starts to what it may start.
    fn tick(&mut self) {
        let before = self.rig.view();
        let votes = |id: &u64| {
            let node = &before.nodes[&NodeId(*id)];
            node.up && before.cluster.voters.contains(&node.replica)
        };
        let Some(from) = (1..=NODES).find(votes) else {
            return;
        };
        let delta_ms = [SECOND_MS, 20_000, 60_000][self.random.below(3) as usize];
        let base_seq = before.tick_seq;
        let tick = Command::Tick { base_seq, delta_ms };
        self.rig.by(from, tick).expect("tick");
        let after = self.rig.view();

        let settings = &after.cluster.settings;
        let (mut started, mut waited) = (Vec::new(), Vec::new());
        let (mut unresolved, mut blocked) = (0, 0);
        for (old, new) in before.shards.iter().zip(&after.shards) {
            if old.current.is_some() && old.current != new.current {
                started.push(new.shard);
                self.check_move(old, new);
                continue;
            }
            if after.has_to_move(new) && new.unresolved().next().is_none() {
                waited.push(new.shard);
            }
            let last = new.unresolved().map(|epoch| epoch.last_transition_ms).max();
            if let Some(last_ms) = last {
                unresolved += 1;
                blocked += u32::from(last_ms + STALLED_AFTER_MS <= after.time_ms);
            }
        }
        let running = unresolved - blocked.min(settings.max_stalled_moves);
        let may_start = settings.max_planned_moves.saturating_sub(running);
        assert!(started.len() as u32 <= may_start, "{started:?}");
        if after.has_place() && (started.len() as u32) < may_start {
            assert_eq!(waited, [], "a slot is free");
        }
        if let (Some(last), Some(first)) = (started.last(), waited.first()) {
            assert!(last < first, "out of turn");
        }
        let mut see = |is_seen: bool, what| {
            if is_seen {
                self.seen.insert(what);
            }
        };
        see(!started.is_empty(), "moves");
        see(started.len() > 1, "several moves at once");
        see(!started.is_empty() && blocked > 0, "a move beside a stall");
        let is_paused = settings.max_planned_moves == 0;
        see(is_paused && !waited.is_empty(), "a pause");
        see(!after.has_place() && !waited.is_empty(), "no place");
        see(
            may_start == 0 && !is_paused && !waited.is_empty(),
            "no slot",
        );
    }

    /// Holds a move to who may take a seat and who keeps one.
    fn check_move(&self, old: &ShardView, new: &ShardView) {
        let view = self.rig.view();
        let (was, is) = (old.current().expect("open"), new.current().expect("moved"));
        assert_eq!(new.epoch(was.key).expect("kept").phase, Phase::Closing);
        assert_eq!(old.unresolved().next().map(|epoch| epoch.key), None);
        let replication = usize::from(view.cluster.settings.replication);
        assert_eq!(is.replicas.len(), replication);
        let takes = |node: NodeId, role| view.nodes[&node].takes_seat(role);
        assert!(takes(is.sequencer.node, Roles::SEQUENCER));
        let mut members = is.replicas.iter();
        assert!(members.all(|member| takes(member.node, Roles::STORAGE)));
        let can_stay = |member: &&Incarnation| takes(member.node, Roles::STORAGE);
        let stay = was.replicas.iter().filter(can_stay);
        let stayed = stay.clone().filter(|member| is.replicas.contains(member));
        assert_eq!(stayed.count(), stay.count().min(replication));
    }

    /// Everybody comes back and every handoff ends, until nothing moves any
    /// more. Whoever drains is in no epoch then, if there is room elsewhere.
    fn settle(&mut self) {
        for id in 1..=NODES {
            if !is_shut_out(&self.node(id)) {
                self.rig.boot(id);
            }
        }
        for id in 1..=NODES {
            let node = self.node(id);
            if node.state == NodeState::Blocked && self.random.below(2) == 0 {
                let from = self.rig.speaker();
                let outcome = self.rig.apply(from, unblock(id, node.changed));
                outcome.expect("nothing speaks against it");
                self.rig.boot(id);
            }
        }
        let expect = self.rig.view().cluster.configured;
        let from = self.rig.speaker();
        let outcome = self
            .rig
            .apply(from, set_config(expect, limits(2, 0), false));
        outcome.expect("may change");
        for _ in 0..40 {
            self.rig.finish_all();
            self.tick();
        }
        let view = self.rig.view();
        if !view.has_place() {
            self.seen.insert("no place in the end");
            return;
        }
        assert_eq!(view.moves(), Moves::default());
        for shard in &view.shards {
            let epoch = shard.current().expect("a writable epoch");
            assert_eq!(
                epoch.replicas.len(),
                usize::from(view.cluster.settings.replication)
            );
        }
        for (id, node) in view.nodes.iter() {
            if node.state == NodeState::Draining {
                assert_eq!(self.rig.held_by(id.0), []);
                self.seen.insert("drained");
            }
        }
    }
}

#[test]
fn moves_stay_within_the_limits_whatever_happens() {
    let batches: Vec<_> = (0..4_u64)
        .map(|batch| {
            std::thread::spawn(move || {
                let mut seen = BTreeSet::new();
                for seed in batch * 12 + 1..=batch * 12 + 12 {
                    let mut crowd = Crowd::new(seed);
                    (0..150).for_each(|_| crowd.step());
                    crowd.settle();
                    seen.extend(crowd.seen);
                }
                seen
            })
        })
        .collect();
    let mut seen = BTreeSet::new();
    for batch in batches {
        seen.extend(batch.join().expect("every schedule passes"));
    }
    let all = [
        "a move beside a stall",
        "a pause",
        "a voter less",
        "a voter more",
        "blocked",
        "drained",
        "let in",
        "moves",
        "no place",
        "no place in the end",
        "no slot",
        "removed",
        "several moves at once",
    ];
    assert_eq!(seen, BTreeSet::from(all));
}

/// Runs one schedule with moves that go on and one in which they are paused
/// on the way. Returns how many recoveries ended after that.
fn run_paused(seed: u64) -> usize {
    let mut random = Random::new(seed);
    let mut rigs = [Rig::new(3, 10, 6), Rig::new(3, 10, 6)];
    let node = 1 + random.below(6);
    for rig in &mut rigs {
        rig.limit(4, 2);
        rig.drain(node, false).expect("drains");
        rig.tick(SECOND_MS).expect("tick");
    }
    let crashed = 1 + (node + random.below(4)) % 6;
    if crashed != node && random.below(2) == 0 {
        rigs.iter_mut()
            .for_each(|rig| drop(rig.down(crashed).expect("down")));
    }
    // Everything that is handed off now has to end the same way in both.
    let keys: Vec<EpochKey> = {
        let view = rigs[0].view();
        let unresolved = view.shards.iter().flat_map(|shard| shard.unresolved());
        unresolved.map(|epoch| epoch.key).collect()
    };
    assert_eq!(rigs[0].state_bytes(), rigs[1].state_bytes());
    let [on, off] = &mut rigs;
    on.limit(5, 2);
    off.limit(0, 0);

    let is_same = |rigs: &[Rig; 2]| {
        for key in &keys {
            let [on, off] = [&rigs[0], &rigs[1]].map(|rig| rig.epoch(*key));
            assert_eq!(format!("{on:?}"), format!("{off:?}"), "seed {seed}");
        }
        for (on, off) in rigs[0].view().shards.iter().zip(&rigs[1].view().shards) {
            let is_first = |shard: &ShardView| {
                let mut unresolved = shard.unresolved();
                unresolved
                    .next()
                    .is_some_and(|epoch| keys.contains(&epoch.key))
            };
            if is_first(on) && is_first(off) {
                let limits = |shard: &ShardView| (shard.store_gate, shard.write_cap);
                assert_eq!(limits(on), limits(off));
            }
        }
    };
    for _ in 0..120 {
        is_same(&rigs);
        let id = 1 + random.below(6);
        let up = |rig: &Rig, id| rig.view().nodes[&NodeId(id)].up;
        let Some(from) = (1..=6).find(|id| up(&rigs[0], *id)) else {
            rigs.iter_mut().for_each(|rig| {
                rig.boot(id);
            });
            continue;
        };
        match random.below(8) {
            0 | 1 => {
                let base_seq = rigs[0].view().tick_seq;
                let delta_ms = [SECOND_MS, STALLED_AFTER_MS][random.below(2) as usize];
                for rig in &mut rigs {
                    let tick = Command::Tick { base_seq, delta_ms };
                    rig.by(from, tick).expect("tick");
                }
            }
            2 if up(&rigs[0], id) => rigs
                .iter_mut()
                .for_each(|rig| drop(rig.down(id).expect("down"))),
            2 | 3 => rigs.iter_mut().for_each(|rig| {
                rig.boot(id);
            }),
            _ => {
                let key = keys[random.below(keys.len() as u64) as usize];
                if rigs[0].epoch(key).phase == Phase::Recovered {
                    continue;
                }
                let by = rigs[0].incarnation(from);
                let command = rigs[0].next_step(key);
                let [on, off] = &mut rigs;
                let outcome = on.apply(Some(by), command.clone());
                assert!(outcome.is_ok(), "{outcome:?}");
                assert_eq!(off.apply(Some(by), command), outcome);
            }
        }
    }
    is_same(&rigs);
    let ended = |key: &&EpochKey| rigs[1].epoch(**key).phase == Phase::Recovered;
    keys.iter().filter(ended).count()
}

#[test]
fn a_pause_cancels_no_recovery() {
    let batches: Vec<_> = (0..4_u64)
        .map(|batch| {
            let seeds = batch * 10 + 1..=batch * 10 + 10;
            std::thread::spawn(move || seeds.map(run_paused).sum::<usize>())
        })
        .collect();
    let batches = batches.into_iter();
    let ended: usize = batches
        .map(|b| b.join().expect("every schedule passes"))
        .sum();
    assert!(ended > 100, "{ended} recoveries ended");
}
