//! How shards come back to where a placement from nothing would put them: by
//! a rebalance that an operator asks for, or one by one when nothing else is
//! going on.

use std::collections::BTreeSet;

use autobus_core::id::Paths;
use autobus_core::registry::{Phase, Rebalance, STALLED_AFTER_MS};

use super::moves::{drain, replicas, set_config};
use super::nodes::{roles, update, weight, zone};
use super::*;
use crate::state::Left;

const SECOND_MS: u64 = 1_000;
const MINUTE_MS: u64 = 60 * SECOND_MS;
const HOUR_MS: u64 = 60 * MINUTE_MS;

pub(super) fn rebalance(expect: Slot) -> Command {
    Command::Rebalance { by: ADMIN, expect }
}

/// Who sequences and who holds each shard.
type Seats = Vec<Option<(NodeId, Vec<NodeId>)>>;

impl Rig {
    pub(super) fn all_seats(&self) -> Seats {
        let view = self.view();
        let shards = view.shards.iter().map(|shard| {
            let epoch = shard.current()?;
            let members = epoch.replicas.iter().map(|member| member.node);
            Some((epoch.sequencer.node, members.collect()))
        });
        shards.collect()
    }

    fn left(&self) -> Option<Left> {
        let state = self.registry.state().expect("a cluster");
        state.cluster.rebalance.expect("begun").left
    }

    fn in_place(&self) -> u32 {
        self.registry.state().expect("a cluster").in_place
    }

    /// Lets the last handoff of `shard` be one that no timeout led to.
    fn forget_reseats(&mut self, shard: ShardId) {
        self.edit(|state| {
            let shard = &mut state.shards[shard.0 as usize];
            shard.reseats.clear();
            shard.exclusions.clear();
        });
    }

    fn last_rebalance(&self) -> Rebalance {
        self.view().cluster.rebalance.expect("begun")
    }

    fn rebalance(&mut self) -> Outcome {
        let last = self.view().cluster.rebalance;
        self.run(rebalance(last.map_or(Slot(0), |last| last.started)))
    }
}

/// Which shards lie elsewhere than in `target`.
fn elsewhere(rig: &Rig, target: &Seats) -> Vec<ShardId> {
    let seats = rig.all_seats();
    assert_eq!(seats.len(), target.len());
    let pairs = seats.iter().zip(target).zip(0..);
    let differs = pairs.filter(|((is, target), _)| is != target);
    differs.map(|(_, id)| ShardId(id)).collect()
}

/// Five nodes, of which one was away, so that it has no shards. Also returns
/// where they all were when they began, which is a placement from nothing.
fn one_was_away(shards: u32) -> (Rig, Seats) {
    let mut rig = Rig::new(3, shards, 5);
    rig.trickle(0);
    let target = rig.all_seats();
    rig.down(4).expect("down");
    rig.finish_all();
    rig.boot(4);
    rig.elapse(MINUTE_MS);
    assert_eq!(rig.held_by(4), []);
    let away = elsewhere(&rig, &target).len();
    assert!(away >= shards as usize / 3, "{away}");
    (rig, target)
}

#[test]
fn a_rebalance_brings_every_shard_to_where_it_would_be_placed_first() {
    let (mut rig, target) = one_was_away(40);
    rig.limit(3, 0);
    let away = elsewhere(&rig, &target);
    let before = rig.view();
    let started = rig.registry.next_slot();
    assert_eq!(rig.rebalance(), Ok(Applied::Rebalance { started }));
    let begun = Rebalance {
        by: ADMIN,
        expected: Slot(0),
        started,
        next: Some(ShardId(0)),
    };
    assert_eq!(rig.last_rebalance(), begun);
    assert_eq!(rig.unresolved(), [], "the ticks move them");

    let mut left = away.clone();
    while !left.is_empty() {
        let moving: Vec<_> = left.drain(..3.min(left.len())).collect();
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.unresolved(), moving, "in order, and no more at once");
        // While no slot is free it waits where it is.
        let last = rig.last_rebalance();
        if moving.len() == 3 {
            assert_eq!(last.next.map(|next| next.0 - 1), Some(moving[2].0));
            rig.tick(SECOND_MS).expect("tick");
            assert_eq!(rig.last_rebalance(), last);
            assert_eq!(rig.unresolved(), moving);
        }
        rig.finish_all();
    }
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(
        rig.last_rebalance(),
        Rebalance {
            next: None,
            ..begun
        }
    );
    assert_eq!(elsewhere(&rig, &target), []);
    // The ones that were where they belong did not move.
    for (old, new) in before.shards.iter().zip(&rig.view().shards) {
        assert_eq!(old.current != new.current, away.contains(&old.shard));
    }
    rig.elapse(10 * MINUTE_MS);
    assert_eq!(rig.unresolved(), []);
}

#[test]
fn a_rebalance_goes_by_what_the_nodes_are_now() {
    // Weights and zones move nothing by themselves.
    let mut rig = Rig::new(3, 60, 6);
    rig.trickle(0);
    for (node, name) in [(1, "a"), (2, "a"), (3, "a"), (4, "b"), (5, "b"), (6, "c")] {
        rig.update(node, zone(Some(name)), true).expect("changes");
    }
    rig.update(2, weight(8), false).expect("changes");
    let before = rig.held_by(2).len();
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.held_by(2).len(), before);
    rig.rebalance().expect("begins");
    for _ in 0..30 {
        rig.tick(SECOND_MS).expect("tick");
        rig.finish_all();
    }
    assert_eq!(rig.last_rebalance().next, None);
    let held = (1..=6).map(NodeId).map(|node| {
        let seats = rig.all_seats().into_iter().flatten();
        seats.filter(|(_, members)| members.contains(&node)).count()
    });
    // Counted with a second implementation of the score. Of many shards the
    // heavy node gets eight in ten.
    assert_eq!(held.collect::<Vec<_>>(), [7, 37, 16, 35, 25, 60]);
}

#[test]
fn a_repeated_request_is_known_by_the_one_before_it() {
    let (mut rig, _) = one_was_away(4);
    let second = ClientKey([0xae; 32]);
    let all = autobus_core::id::Permissions::ALL;
    rig.set_key(ADMIN, second, all).expect("set");
    let by = |by, expect| Command::Rebalance { by, expect };

    let started = rig.registry.next_slot();
    let first = by(ADMIN, Slot(0));
    assert_eq!(rig.run(first.clone()), Ok(Applied::Rebalance { started }));
    rig.tick(SECOND_MS).expect("tick");
    // It runs, and later it has run. Neither begins it again.
    for _ in 0..2 {
        let before = rig.state_bytes();
        assert_eq!(rig.run(first.clone()), Ok(Applied::Rebalance { started }));
        assert_eq!(rig.state_bytes(), before);
        rig.finish_all();
        for _ in 0..4 {
            rig.tick(SECOND_MS).expect("tick");
            rig.finish_all();
        }
        assert_eq!(rig.last_rebalance().next, None);
    }
    // Another admin who has not seen it is told of it.
    let current = started;
    let stale = rig.run(by(second, Slot(0)));
    assert_eq!(stale, Err(Rejected::Changed { current }));
    let next = rig.registry.next_slot();
    let outcome = rig.run(by(second, current));
    assert_eq!(outcome, Ok(Applied::Rebalance { started: next }));
    // A late copy of the first begins no third one.
    let current = next;
    assert_eq!(rig.run(first), Err(Rejected::Changed { current }));
    assert_eq!(rig.last_rebalance().by, second);
}

#[test]
fn a_rebalance_that_runs_starts_over() {
    let (mut rig, target) = one_was_away(40);
    rig.limit(2, 0);
    rig.rebalance().expect("begins");
    rig.tick(SECOND_MS).expect("tick");
    rig.finish_all();
    rig.tick(SECOND_MS).expect("tick");
    assert!(rig.last_rebalance().next > Some(ShardId(0)));
    rig.finish_all();
    let started = rig.registry.next_slot();
    assert_eq!(rig.rebalance(), Ok(Applied::Rebalance { started }));
    assert_eq!(rig.last_rebalance().next, Some(ShardId(0)));
    for _ in 0..30 {
        rig.tick(SECOND_MS).expect("tick");
        rig.finish_all();
    }
    assert_eq!(elsewhere(&rig, &target), []);
}

#[test]
fn what_has_to_move_goes_before_a_rebalance() {
    let (mut rig, _) = one_was_away(24);
    rig.limit(2, 0);
    rig.rebalance().expect("begins");
    let expect = rig.changed(1);
    rig.run(drain(1, expect, false)).expect("drains");
    let mut left = rig.held_by(1);
    assert!(left.len() > 4);
    while left.len() >= 2 {
        let moving: Vec<_> = left.drain(..2).collect();
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.unresolved(), moving);
        assert_eq!(rig.last_rebalance().next, Some(ShardId(0)));
        rig.finish_all();
    }
    // With a limit of zero nothing moves at all.
    rig.limit(0, 0);
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.unresolved(), []);
    assert_eq!(rig.last_rebalance().next, Some(ShardId(0)));
}

#[test]
fn a_rebalance_waits_for_a_handoff_unless_that_is_stuck() {
    let (mut rig, target) = one_was_away(24);
    rig.limit(8, 0);
    let away = elsewhere(&rig, &target);
    // The third one is handed off for another reason, and keeps its seats
    // but for one.
    let shard = away[2];
    let old = rig.view().shard(shard).expect("shard").current;
    let old = old.expect("open");
    rig.reseat_shard(shard, &[], 0).expect("reseat");
    rig.forget_reseats(shard);
    rig.rebalance().expect("begins");
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.unresolved(), away[..3], "two more, and no further");
    assert_eq!(rig.last_rebalance().next, Some(shard));
    for first in &away[..2] {
        rig.finish(*first);
    }
    // Every step of it counts as getting on.
    rig.tick(STALLED_AFTER_MS - 2 * SECOND_MS).expect("tick");
    assert_eq!(rig.last_rebalance().next, Some(shard));
    let mut stuck = rig.clone();
    rig.finish(shard);
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.epoch(old).phase, Phase::Recovered);
    assert!(rig.unresolved().contains(&shard), "now it is moved");
    assert!(rig.last_rebalance().next > Some(shard));

    // In the other case the rest goes on without it.
    stuck.limit(8, 1);
    stuck.tick(2 * SECOND_MS).expect("tick");
    assert!(stuck.last_rebalance().next > Some(shard));
    for _ in 0..8 {
        for shard in &away[3..] {
            stuck.finish(*shard);
        }
        stuck.tick(SECOND_MS).expect("tick");
    }
    assert_eq!(stuck.last_rebalance().next, None);
    assert_eq!(elsewhere(&stuck, &target), [shard]);
}

#[test]
fn a_shard_that_fails_again_and_again_holds_up_no_rebalance() {
    let (rig, target) = one_was_away(8);
    let away = elsewhere(&rig, &target);
    let bad = away[0];
    assert!(away.len() > 2);
    // One whose last handoff is not done yet is no better.
    for is_done in [true, false] {
        let mut rig = rig.clone();
        rig.rebalance().expect("begins");
        // Every twenty seconds, whoever has it.
        for _ in 0..9 {
            rig.reseat_shard(bad, &[], 0).expect("reseated");
            if is_done {
                rig.finish(bad);
            }
            rig.tick(20 * SECOND_MS).expect("tick");
            rig.finish_all();
        }
        assert_eq!(rig.last_rebalance().next, None);
        let left = elsewhere(&rig, &target);
        assert!(left.iter().all(|shard| *shard == bad), "{left:?}");
    }
}

#[test]
fn a_rebalance_comes_back_once_for_what_it_passed_over() {
    let (mut rig, target) = one_was_away(40);
    rig.limit(40, 0);
    let away = elsewhere(&rig, &target);
    let failed = [away[1], away[2], away[4]];
    for shard in failed {
        rig.reseat_shard(shard, &[], 0).expect("reseat");
        rig.finish(shard);
    }
    rig.elapse(20 * SECOND_MS);
    rig.rebalance().expect("begins");
    rig.tick(SECOND_MS).expect("tick");
    let others: Vec<_> = away.iter().filter(|id| !failed.contains(id)).collect();
    assert_eq!(rig.unresolved().iter().collect::<Vec<_>>(), others);
    rig.finish_all();
    let again = Left {
        next: failed[0],
        passed: None,
        again_ms: Some(rig.view().time_ms + 30 * SECOND_MS),
    };
    assert_eq!(rig.left(), Some(again));
    assert_eq!(rig.last_rebalance().next, Some(failed[0]));

    // The reseats are forgotten before that, and one fails again. Nobody has
    // to wait for the other two any more, but the time is not up.
    rig.tick(29 * SECOND_MS).expect("tick");
    assert_eq!(rig.unresolved(), []);
    rig.reseat_shard(failed[1], &[], 0).expect("reseat");
    rig.finish(failed[1]);
    assert_eq!(rig.left(), Some(again));
    // One move at a time, so it takes a few ticks from here.
    rig.limit(1, 0);
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.unresolved(), [failed[0]]);
    let next = ShardId(failed[0].0 + 1);
    assert_eq!(rig.left(), Some(Left { next, ..again }));
    rig.finish_all();
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.unresolved(), [failed[2]]);
    rig.finish_all();
    rig.tick(SECOND_MS).expect("tick");
    // It does not come back a second time.
    assert_eq!(rig.left(), None);
    rig.trickle(0);
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(elsewhere(&rig, &target), [failed[1]]);
}

#[test]
fn a_rebalance_waits_until_a_cold_start_has_placed_every_shard() {
    let (mut rig, target) = one_was_away(24);
    for node in 1..=5 {
        rig.down(node).expect("down");
    }
    assert!(rig.all_seats().iter().all(Option::is_none));
    for node in [1, 2, 3, 5] {
        rig.boot(node);
    }
    rig.finish_all();
    rig.rebalance().expect("begins");
    rig.tick(SECOND_MS).expect("tick");
    assert!(rig.all_seats().iter().all(Option::is_none));
    assert_eq!(rig.last_rebalance().next, Some(ShardId(0)));
    rig.boot(4);
    assert!(rig.all_seats().iter().all(Option::is_some));
    assert_ne!(elsewhere(&rig, &target), []);
    for _ in 0..24 {
        rig.tick(SECOND_MS).expect("tick");
        rig.finish_all();
    }
    assert_eq!(elsewhere(&rig, &target), []);
}

#[test]
fn a_tick_looks_at_so_many_shards_and_no_more() {
    let mut rig = Rig::new(1, 600, 2);
    rig.trickle(0);
    let target = rig.all_seats();
    rig.rebalance().expect("begins");
    for next in [Some(ShardId(256)), Some(ShardId(512)), None] {
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.last_rebalance().next, next);
    }
    assert_eq!(rig.all_seats(), target, "nothing had to move");

    // It keeps in mind what it passed over, and starts from there again.
    for shard in [3, 300].map(ShardId) {
        rig.reseat_shard(shard, &[], 0).expect("reseat");
        rig.finish(shard);
    }
    rig.rebalance().expect("begins");
    let first = Some(ShardId(3));
    for next in [Some(ShardId(256)), Some(ShardId(512)), first] {
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.last_rebalance().next, next);
    }
    rig.tick(29 * SECOND_MS).expect("tick");
    assert_eq!(rig.last_rebalance().next, first);
    for next in [Some(ShardId(259)), Some(ShardId(515)), None] {
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(rig.last_rebalance().next, next);
    }
}

/// The comparison is what a tick of a cluster at rest would cost most.
#[test]
fn a_cluster_at_rest_compares_no_shard_twice() {
    let mut rig = Rig::new(1, 600, 3);
    let often = 1_000_000;
    rig.trickle(often);
    let through = |rig: &mut Rig| {
        let ticks = (0..5).map(|_| {
            rig.tick(SECOND_MS).expect("tick");
            rig.in_place()
        });
        ticks.collect::<Vec<_>>()
    };
    assert_eq!(rig.in_place(), 0);
    assert_eq!(through(&mut rig), [256, 512, 600, 600, 600]);

    // Whatever can change the place of every shard has them compared again,
    // wherever it stands in its slot.
    let tick = |rig: &Rig| Command::Tick {
        base_seq: rig.view().tick_seq,
        delta_ms: SECOND_MS,
    };
    let from = Some(rig.incarnation(1));
    let configured = rig.view().cluster.configured;
    let expect = rig.changed(3);
    let changes = [
        update(3, expect, weight(4), true),
        update(3, expect, roles(Roles::SEQUENCER), true),
        update(3, expect, zone(Some("a")), true),
        drain(3, expect, true),
        Command::Capacity {
            incarnation: rig.incarnation(1),
            full: true,
        },
        set_config(configured, replicas(3), true),
    ];
    for change in changes {
        let mut alone = rig.clone();
        alone.apply(from, change.clone()).expect("changes");
        assert_eq!(alone.in_place(), 0, "{change:?}");
        let commands = vec![tick(&rig), change.clone()];
        let mut after = rig.clone();
        after.entry(from, commands);
        assert_eq!(after.in_place(), 0, "a tick, then {change:?}");
    }
    let mut booted = rig.clone();
    booted.boot(3);
    assert_eq!(booted.in_place(), 0);
    let heavy = update(3, expect, weight(4), true);
    let mut before = rig.clone();
    let commands = vec![heavy, tick(&rig)];
    before.entry(from, commands);
    assert_eq!(before.unresolved().len(), 1, "it was compared again");
    assert_eq!(before.in_place(), 0);

    // What concerns one shard has only that one and those behind it compared.
    rig.trickle(0);
    rig.edit(|state| state.in_place = 600);
    let shard = ShardId(300);
    rig.reseat_shard(shard, &[], 0).expect("reseat");
    assert_eq!(rig.in_place(), 300);
    rig.finish(shard);
    rig.edit(|state| state.in_place = 600);
    rig.elapse(29 * SECOND_MS);
    assert_eq!(rig.in_place(), 600, "it stays where it is for now");
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.in_place(), 300, "and it could go back from here on");
    rig.elapse(MINUTE_MS);
    assert_eq!(rig.in_place(), 300);
}

/// Lets `minutes` pass in ticks of `step_ms` and ends every handoff at once.
/// Returns when a shard was moved.
fn trickled(rig: &mut Rig, minutes: u64, step_ms: u64) -> Vec<u64> {
    let end = rig.view().time_ms + minutes * MINUTE_MS;
    let mut moved = Vec::new();
    while rig.view().time_ms < end {
        rig.tick(step_ms).expect("tick");
        let moving = rig.unresolved();
        assert!(moving.len() <= 1, "one at a time");
        moved.extend(moving.iter().map(|_| rig.view().time_ms));
        rig.finish_all();
    }
    moved
}

#[test]
fn a_cluster_at_rest_moves_as_many_shards_a_minute_as_it_may() {
    let (first, target) = one_was_away(24);
    for (rate, least_ms) in [(1, 60_000), (7, 8_572), (100_000, 1)] {
        for step_ms in [SECOND_MS, 13_000] {
            let mut rig = first.clone();
            let away = elsewhere(&rig, &target).len();
            rig.trickle(rate);
            let moved = trickled(&mut rig, 3, step_ms);
            let expected = 3 * MINUTE_MS / least_ms.max(step_ms).next_multiple_of(step_ms);
            let expected = away.min(expected as usize);
            assert!(moved.len().abs_diff(expected) <= 1, "{rate}, {step_ms}");
            for pair in moved.windows(2) {
                assert!(pair[1] - pair[0] >= least_ms, "{rate}, {step_ms}");
            }
            assert_eq!(elsewhere(&rig, &target).len(), away - moved.len());
        }
    }

    // A minute is never cut into more than that many parts.
    let mut rig = first;
    rig.trickle(7);
    rig.tick(SECOND_MS).expect("tick");
    assert_eq!(rig.unresolved().len(), 1, "one is due");
    rig.finish_all();
    rig.tick(8_571).expect("tick");
    assert_eq!(rig.unresolved(), []);
    rig.tick(1).expect("tick");
    assert_eq!(rig.unresolved().len(), 1);
}

#[test]
fn a_cluster_that_has_something_else_to_do_moves_nothing_by_itself() {
    type Edit = fn(&mut Rig);
    let edits: [(&str, Edit, Edit); 6] = [
        ("switched off", |s| s.trickle(0), |s| s.trickle(1)),
        ("paused", |s| s.limit(0, 0), |s| s.limit(8, 8)),
        (
            "a node is full",
            |s| drop(s.capacity(2, true).expect("noted")),
            |s| drop(s.capacity(2, false).expect("noted")),
        ),
        (
            "a node is down",
            |s| {
                s.down(2).expect("down");
                s.finish_all();
            },
            |s| {
                s.boot(2);
            },
        ),
        (
            "a shard is handed off",
            |s| {
                s.limit(8, 8);
                drop(s.reseat(&[], 0).expect("reseat"));
            },
            Rig::finish_all,
        ),
        // Three nodes are too few for the copies that are wanted.
        (
            "a shard has nowhere to go",
            |s| {
                s.set_state(1, NodeState::Draining);
                s.set_state(2, NodeState::Draining);
                s.set_state(3, NodeState::Draining);
            },
            |s| {
                for node in 1..=3 {
                    s.set_state(node, NodeState::Active);
                }
            },
        ),
    ];
    for (what, begin, end) in edits {
        let (mut rig, _) = one_was_away(24);
        rig.trickle(1);
        begin(&mut rig);
        let before = rig.all_seats();
        rig.elapse(5 * MINUTE_MS);
        assert_eq!(rig.all_seats(), before, "{what}");
        end(&mut rig);
        rig.tick(MINUTE_MS).expect("tick");
        let after = rig.all_seats();
        let moved = before.iter().zip(&after).filter(|(a, b)| a != b);
        assert_eq!(moved.count(), 1, "{what} no more");
    }

    // A rebalance that waits holds it up as well. Nor does it wait for a
    // node that is to leave, or that stores nothing.
    let (mut rig, _) = one_was_away(24);
    rig.down(5).expect("down");
    rig.finish_all();
    rig.trickle(1);
    let before = rig.all_seats();
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.all_seats(), before);
    rig.drain(5, true).expect("drains");
    rig.tick(MINUTE_MS).expect("tick");
    assert_eq!(rig.unresolved().len(), 1);
}

/// The sequencer leaves with the second reseat, and is on no list of nodes
/// that timed out.
#[test]
fn a_shard_that_was_reseated_stays_where_that_put_it_for_a_while() {
    let shards = 8;
    let mut rig = Rig::new(3, shards, 5);
    rig.trickle(0);
    let target = rig.all_seats();
    let first = rig.shard().current().expect("open").sequencer.node;
    rig.reseat(&[], 0).expect("reseat");
    rig.finish_all();
    assert_eq!(elsewhere(&rig, &target), []);
    rig.reseat(&[], 0).expect("reseat");
    rig.finish_all();
    assert_ne!(rig.shard().current().expect("open").sequencer.node, first);
    assert_eq!(elsewhere(&rig, &target), [S0]);

    let mut asked = rig.clone();
    asked.rebalance().expect("begins");
    rig.trickle(1_000_000);
    for _ in 0..29 {
        for rig in [&mut rig, &mut asked] {
            rig.tick(SECOND_MS).expect("tick");
            assert_eq!(rig.unresolved(), []);
        }
        assert_eq!(asked.last_rebalance().next, Some(S0));
    }
    // Once that is forgotten nothing keeps the rebalance away. It found the
    // shard a second after the reseat.
    asked.tick(SECOND_MS).expect("tick");
    assert_eq!(asked.unresolved(), []);
    asked.tick(SECOND_MS).expect("tick");
    assert_eq!(asked.unresolved(), [S0]);
    assert_eq!(elsewhere(&asked, &target), []);
    // Nobody asked for the other one, so it takes an hour. The first is a
    // member all the time, and only cannot have its other seat back.
    rig.elapse(HOUR_MS - 29 * SECOND_MS - 1);
    assert_eq!(rig.unresolved(), []);
    assert_eq!(elsewhere(&rig, &target), [S0]);
    rig.tick(1).expect("tick");
    assert_eq!(rig.unresolved(), [S0]);
    assert_eq!(elsewhere(&rig, &target), []);
}

/// A disk that is too slow for a shard is too slow for the next one as well,
/// and what brings the shards back there has not seen that.
#[test]
fn no_shard_goes_back_by_itself_to_a_node_that_was_given_up_on() {
    let (mut rig, target) = one_was_away(24);
    rig.trickle(1);
    // The first one that comes back does not get on there.
    rig.tick(SECOND_MS).expect("tick");
    let [first] = rig.unresolved()[..] else {
        panic!("one at a time");
    };
    rig.finish_all();
    assert_eq!(rig.held_by(4), [first]);
    rig.tick(MINUTE_MS / 2).expect("tick");
    rig.reseat_shard(first, &[4], 0).expect("reseat");
    let given_up_ms = rig.view().time_ms;
    rig.finish_all();
    let away = elsewhere(&rig, &target);
    assert!(away.contains(&first) && away.len() > 3, "{away:?}");

    // It is not for long that one lies elsewhere which has nothing to do
    // with it.
    let other = target.iter().zip(0..).find(|(seats, _)| {
        let (sequencer, members) = seats.as_ref().expect("placed");
        *sequencer != NodeId(4) && !members.contains(&NodeId(4))
    });
    let other = ShardId(other.expect("one of many").1);
    rig.reseat_shard(other, &[], 0).expect("reseat");
    rig.finish_all();
    rig.reseat_shard(other, &[], 0).expect("reseat");
    rig.finish_all();
    assert!(elsewhere(&rig, &target).contains(&other));
    let leaves = |state: &mut crate::state::State| {
        let others = state.nodes.iter_mut().filter(|(id, _)| id.0 != 4);
        others.for_each(|(_, node)| node.given_up = None);
    };
    rig.edit(leaves);
    rig.elapse(2 * MINUTE_MS);
    rig.finish_all();
    assert_eq!(elsewhere(&rig, &target), away);

    // Whoever starts it again does not change its disk.
    let before = rig.all_seats();
    rig.boot(4);
    rig.finish_all();
    rig.elapse(given_up_ms + HOUR_MS - 1 - rig.view().time_ms);
    assert_eq!(rig.all_seats(), before);
    assert_eq!(rig.held_by(4), []);
    let mut asked = rig.clone();
    rig.tick(1).expect("tick");
    assert_eq!(rig.unresolved().len(), 1);
    rig.finish_all();
    assert_eq!(rig.held_by(4).len(), 1);
    for left in (0..away.len() - 1).rev() {
        rig.elapse(MINUTE_MS);
        rig.finish_all();
        assert_eq!(elsewhere(&rig, &target).len(), left);
    }

    // Somebody who asks for it knows better.
    asked.rebalance().expect("begins");
    asked.tick(1).expect("tick");
    assert!(asked.unresolved().len() > 1);
}

/// Nor does any other new epoch take it, whatever that one begins for, while
/// there are enough others.
#[test]
fn a_node_that_was_given_up_on_is_the_last_choice_for_every_shard() {
    /// The seats of node 4 in `now` that it did not have in `before`.
    fn taken(before: &Seats, now: &Seats) -> usize {
        let new = |(old, new): (&Option<(NodeId, Vec<NodeId>)>, &Option<_>)| {
            let ((led, held), (leads, holds)) = (old.as_ref()?, new.as_ref()?);
            let holds: &Vec<NodeId> = holds;
            let leads = *leads == NodeId(4) && *led != NodeId(4);
            let holds = holds.contains(&NodeId(4)) && !held.contains(&NodeId(4));
            Some(usize::from(leads) + usize::from(holds))
        };
        before.iter().zip(now).filter_map(new).sum()
    }
    let mut rig = Rig::new(3, 24, 6);
    rig.trickle(0);
    let first = *rig.held_by(4).first().expect("one of many");
    rig.reseat_shard(first, &[4], 0).expect("reseat");
    rig.finish_all();
    // The shard itself forgets it after half a minute.
    rig.elapse(MINUTE_MS);
    let held = rig.held_by(4).len();
    assert!(held > 0 && !rig.held_by(4).contains(&first));

    let mut trusted = rig.clone();
    trusted.edit_node(4, |node| node.given_up = None);
    let mut counts = Vec::new();
    for rig in [&mut rig, &mut trusted] {
        let mut count = 0;
        for node in [1, 2, 3, 5, 6] {
            let before = rig.all_seats();
            rig.down(node).expect("down");
            rig.finish_all();
            count += taken(&before, &rig.all_seats());
            rig.boot(node);
        }
        counts.push(count);
    }
    assert_eq!(counts[0], 0);
    assert!(counts[1] > 0, "it is in the way of nothing");
    // It gets on with what it has, so nothing takes that away.
    assert!(!rig.held_by(4).is_empty());

    // Without it there would be too few stores, and then it is as good as any.
    let mut few = rig.clone();
    for node in [1, 2, 3] {
        few.down(node).expect("down");
    }
    few.finish_all();
    assert_eq!(few.held_by(4).len(), 24);
    for node in [1, 2, 3] {
        few.boot(node);
    }
    few.finish_all();
    assert_eq!(few.held_by(4).len(), 24);

    // After an hour it is one like the others.
    rig.elapse(HOUR_MS);
    let before = rig.all_seats();
    for node in [1, 2, 3, 5, 6] {
        rig.down(node).expect("down");
        rig.finish_all();
        rig.boot(node);
    }
    assert!(taken(&before, &rig.all_seats()) > 0);
}

/// Shards that leave a sequencer because it has no room for the moment, or
/// because another one restarts, would only have to come back.
#[test]
fn a_sequencer_that_is_away_is_waited_for_like_a_store() {
    let with = |roles| TestNode {
        roles,
        ..plain_node()
    };
    let mut first = bootstrap(1, 24);
    first.roles = Roles::STORAGE;
    let mut rig = Rig::cold(first, vec![with(Roles::SEQUENCER); 3]);
    for node in 1..=4 {
        rig.boot(node);
    }
    rig.limit(24, 0);
    let target = rig.all_seats();
    assert!((2..=4).all(|node| !rig.held_by(node).is_empty()));
    rig.capacity(2, true).expect("noted");
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.all_seats(), target);
    rig.capacity(2, false).expect("noted");

    // One that was away has lost its seats, and waits until all are there.
    rig.down(2).expect("down");
    rig.down(3).expect("down");
    rig.finish_all();
    rig.boot(2);
    let before = rig.all_seats();
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.all_seats(), before);
    rig.boot(3);
    for _ in 0..24 {
        rig.elapse(MINUTE_MS);
        rig.finish_all();
    }
    assert_eq!(elsewhere(&rig, &target), []);
}

#[test]
fn everybody_whom_a_reseat_names_or_moves_is_given_up_on() {
    let given_up = |rig: &Rig| -> Vec<(u64, u64)> {
        let nodes = &rig.registry.state().expect("a cluster").nodes;
        let nodes = nodes.iter();
        let nodes = nodes.filter_map(|(id, node)| Some((id.0, node.given_up?.last_ms)));
        nodes.collect()
    };
    let mut rig = Rig::new(3, 1, 6);
    rig.trickle(0);
    rig.tick(SECOND_MS).expect("tick");
    // Nobody is to blame if the sequencer has reached its limit.
    rig.reseat(&[], 0).expect("reseat");
    assert_eq!(given_up(&rig), []);
    rig.finish_all();
    rig.elapse(MINUTE_MS);

    let now = rig.view().time_ms;
    let open = rig.shard().current().expect("open").clone();
    let sequencer = open.sequencer.node;
    let members = open.replicas.iter().map(|member| member.node);
    let others: Vec<_> = members.filter(|node| *node != sequencer).collect();
    let [a, b] = others[..] else {
        panic!("it has a copy itself");
    };
    let mut one = rig.clone();
    one.reseat(&[a.0], 0).expect("reseat");
    assert_eq!(given_up(&one), [(a.0, now)]);
    // Both the ones that it does not reach and itself, as nobody can tell.
    rig.reseat(&[a.0, b.0], 0).expect("reseat");
    let mut all = [a.0, b.0, sequencer.0].map(|id| (id, now));
    all.sort_unstable();
    assert_eq!(given_up(&rig), all);

    // The last time counts.
    one.finish_all();
    one.elapse(MINUTE_MS);
    let open = one.shard().current().expect("open").clone();
    let member = open.replicas[0].node;
    one.reseat(&[member.0], 0).expect("reseat");
    one.finish_all();
    let mut both = [(a.0, now), (member.0, now + MINUTE_MS)];
    both.sort_unstable();
    assert_eq!(given_up(&one), both);
    one.elapse(HOUR_MS - MINUTE_MS);
    assert_eq!(given_up(&one), [(member.0, now + MINUTE_MS)]);
    one.elapse(MINUTE_MS);
    assert_eq!(given_up(&one), []);
}

/// The hour begins anew each time. A disk that fails now and then would get
/// its shards back in between.
#[test]
fn a_node_that_is_given_up_on_again_is_so_for_an_hour_from_then() {
    // Nobody else could take its place, so it can be named twice.
    let mut rig = Rig::new(3, 1, 3);
    rig.trickle(0);
    rig.tick(SECOND_MS).expect("tick");
    let open = rig.shard().current().expect("open").clone();
    let mut members = open.replicas.iter().map(|member| member.node);
    let member = members.find(|node| *node != open.sequencer.node);
    let member = member.expect("one of three");
    let is_out = |rig: &Rig| {
        let state = rig.registry.state().expect("a cluster");
        state.nodes[&member].given_up.is_some()
    };
    rig.reseat(&[member.0], 0).expect("reseat");
    rig.finish_all();
    rig.elapse(20 * MINUTE_MS);
    rig.reseat(&[member.0], 0).expect("reseat");
    rig.finish_all();
    rig.elapse(HOUR_MS - 1);
    assert!(is_out(&rig));
    rig.elapse(1);
    assert!(!is_out(&rig));
}

/// Four nodes in three zones, of which the third is alone in its own.
fn three_zones() -> Rig {
    let named = |zone: &str| TestNode {
        zone: Some(zone.to_owned()),
        ..plain_node()
    };
    let mut first = bootstrap(3, 24);
    first.zone = Some("a".to_owned());
    let mut rig = Rig::cold(first, vec![named("a"), named("b"), named("c")]);
    for node in 1..=4 {
        rig.boot(node);
    }
    rig.hand_votes(&[1]);
    rig.trickle(60);
    rig.finish_all();
    rig
}

/// How many shards have a copy in each of the three zones.
fn in_all_zones(rig: &Rig) -> usize {
    let view = rig.view();
    let zones = |members: &[NodeId]| {
        let zones = members.iter().map(|node| view.nodes[node].zone.clone());
        zones.collect::<BTreeSet<_>>().len()
    };
    let seats = rig.all_seats();
    let members = seats.iter().flatten().map(|(_, members)| zones(members));
    members.filter(|zones| *zones == 3).count()
}

/// What the voters say of the third node.
fn say(rig: &mut Rig, seq: u64, is_missed: bool) {
    let target = rig.incarnation(3);
    let command = match is_missed {
        true => Command::Suspect {
            target,
            seq,
            failed: Paths::HEARTBEAT,
        },
        false => Command::Unsuspect { target, seq },
    };
    rig.run(command).expect("noted");
    assert_eq!(rig.view().nodes[&NodeId(3)].up, !is_missed);
}

/// What happens to the third node, and a name for that.
type Ending<T> = (&'static str, fn(&mut Rig) -> T);

/// A reseat gives up on the third node. Returns when that was.
fn times_out(rig: &mut Rig) -> u64 {
    let shard = rig.held_by(3)[0];
    rig.reseat_shard(shard, &[3], 0).expect("reseated");
    rig.view().time_ms
}

/// A write times out before anybody misses the node. That is no word against
/// its disk, and the only node of a zone would be missing there for an hour.
#[test]
fn a_node_that_was_ending_when_a_reseat_named_it_is_like_the_others_once_it_is_back() {
    let ends: [Ending<()>; 5] = [
        ("before any reseat", |rig| say(rig, 1, true)),
        ("the voters miss it", |rig| {
            times_out(rig);
            rig.tick(3 * SECOND_MS).expect("tick");
            say(rig, 1, true);
        }),
        ("as late as they can", |rig| {
            times_out(rig);
            rig.elapse(5 * SECOND_MS);
            times_out(rig);
            rig.elapse(5 * SECOND_MS);
            say(rig, 1, true);
        }),
        ("it says so", |rig| {
            times_out(rig);
            rig.down(3).expect("down");
        }),
        ("the next one is there first", |rig| {
            times_out(rig);
        }),
    ];
    for (how, end) in ends {
        for away_ms in [0, 20 * MINUTE_MS] {
            let mut rig = three_zones();
            assert_eq!(in_all_zones(&rig), 24, "{how}");
            end(&mut rig);
            let is_up = rig.view().nodes[&NodeId(3)].up;
            rig.finish_all();
            if is_up && away_ms > 0 {
                continue;
            }
            rig.elapse(away_ms);
            assert!(is_up || in_all_zones(&rig) == 0, "{how}");
            rig.boot(3);
            rig.finish_all();
            trickled(&mut rig, 1, SECOND_MS);
            assert_eq!(in_all_zones(&rig), 24, "{how}, {away_ms} ms");
        }
    }
}

/// A link can come and go, and the process gives up on a disk that hangs.
/// Both come back as they were.
#[test]
fn a_node_that_a_reseat_named_long_before_it_ended_stays_the_last_choice() {
    let ends: [Ending<u64>; 4] = [
        ("it is heard again", |rig| {
            let named_ms = times_out(rig);
            say(rig, 1, true);
            say(rig, 2, false);
            named_ms
        }),
        ("and ends later", |rig| {
            let named_ms = times_out(rig);
            say(rig, 1, true);
            say(rig, 2, false);
            rig.elapse(MINUTE_MS);
            say(rig, 3, true);
            rig.boot(3);
            named_ms
        }),
        ("a moment too late", |rig| {
            let named_ms = times_out(rig);
            rig.elapse(10 * SECOND_MS + 1);
            say(rig, 1, true);
            rig.boot(3);
            named_ms
        }),
        ("another reseat right before", |rig| {
            times_out(rig);
            rig.elapse(MINUTE_MS);
            let named_ms = times_out(rig);
            say(rig, 1, true);
            rig.boot(3);
            named_ms
        }),
    ];
    for (how, end) in ends {
        let mut rig = three_zones();
        let named_ms = end(&mut rig);
        rig.finish_all();
        rig.elapse(named_ms + HOUR_MS - 1 - rig.view().time_ms);
        rig.finish_all();
        assert!(in_all_zones(&rig) < 24, "{how}");
        trickled(&mut rig, 1, SECOND_MS);
        assert_eq!(in_all_zones(&rig), 24, "{how}, an hour later");
    }
}

#[test]
fn after_a_cold_start_the_shards_spread_to_the_nodes_that_come_later() {
    let nodes = vec![plain_node(); 5];
    let mut rig = Rig::cold(bootstrap(3, 32), nodes);
    let target = Rig::new(3, 32, 6).all_seats();
    let has_none = |rig: &Rig| rig.all_seats().iter().all(Option::is_none);
    // Three of six are back, enough for every shard. They do not take all
    // of them while the others can still come.
    for node in 1..=3 {
        rig.boot(node);
    }
    rig.tick(29_999).expect("tick");
    assert!(has_none(&rig));
    rig.boot(4);
    assert!(has_none(&rig));
    rig.tick(1).expect("tick");
    assert!(rig.all_seats().iter().all(Option::is_some));
    assert_eq!(rig.held_by(5), []);
    // While two are away nothing moves, and nobody comes back with a crowd.
    let before = rig.all_seats();
    rig.elapse(5 * MINUTE_MS);
    rig.boot(5);
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.all_seats(), before);
    rig.boot(6);
    assert_eq!(rig.all_seats(), before);

    let away = elsewhere(&rig, &target).len();
    assert!(away > 16, "{away}");
    for left in (0..away).rev() {
        rig.elapse(MINUTE_MS);
        assert_eq!(rig.unresolved().len(), 1);
        rig.finish_all();
        assert_eq!(elsewhere(&rig, &target).len(), left);
    }
    rig.elapse(5 * MINUTE_MS);
    assert_eq!(rig.unresolved(), []);
}

/// Six hundred shards of one copy each, and the last is the only one that
/// lies elsewhere than in the seats that come with them.
fn last_is_away() -> (Rig, Seats) {
    let mut rig = Rig::new(1, 600, 3);
    rig.trickle(1);
    let target = rig.all_seats();
    let shard = ShardId(599);
    let at = rig.epoch(rig.view().shards[599].current.expect("open"));
    rig.reseat_shard(shard, &[at.sequencer.node.0], 0)
        .expect("reseat");
    rig.finish_all();
    assert_eq!(elsewhere(&rig, &target), [shard]);
    (rig, target)
}

#[test]
fn a_shard_is_found_wherever_it_is_among_many() {
    let (mut rig, target) = last_is_away();
    rig.elapse(HOUR_MS - SECOND_MS);
    assert_eq!(elsewhere(&rig, &target), [ShardId(599)]);
    // From then on it can go back, and all are compared again.
    for _ in 0..3 {
        rig.tick(SECOND_MS).expect("tick");
    }
    assert_eq!(elsewhere(&rig, &target), []);
    assert_eq!(rig.unresolved(), [ShardId(599)]);
}

#[test]
fn nothing_else_moves_shards_while_a_rebalance_runs() {
    let (mut rig, target) = last_is_away();
    rig.trickle(0);
    rig.elapse(MINUTE_MS);
    // Whichever part of the shards the tick would look at.
    for _ in 0..3 {
        rig.tick(SECOND_MS).expect("tick");
        let mut rig = rig.clone();
        rig.trickle(1);
        rig.rebalance().expect("begins");
        for next in [256, 512] {
            rig.tick(SECOND_MS).expect("tick");
            assert_eq!(rig.last_rebalance().next, Some(ShardId(next)));
            assert_eq!(rig.unresolved(), []);
        }
        rig.tick(SECOND_MS).expect("tick");
        assert_eq!(elsewhere(&rig, &target), []);
    }
}
