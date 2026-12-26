//! What is readable is marked, and what was marked for long enough goes.

use std::collections::BTreeSet;

use autobus_core::position::{Cursor, LogPoint};
use autobus_core::registry::{ExpectedState, Mark, Phase, Trimmed, WriteCap};
use autobus_core::time::MonoTime;

use sha2::{Digest, Sha256};

use super::canonical::{Random, hex};
use super::*;
use crate::state::{Shard, State};
use crate::{SnapshotError, TickTimer};

/// The age at which a mark is trimmed in these tests, and the least time
/// between two marks: the longest window and what a clock may be off, and a
/// sixteenth of that.
pub(super) const AGE_MS: u64 = 121_875;
pub(super) const SPACE_MS: u64 = 7_617;

/// A cluster that keeps records for as short as its windows allow.
pub(super) fn short_lived(replication: u8, shards: u32, nodes: u64) -> Rig {
    let mut request = bootstrap(replication, shards);
    request.settings.retention_ms = request.max_dedup_window_ms + 1;
    let settings = &request.settings;
    assert_eq!(settings.trim_after_ms(request.max_dedup_window_ms), AGE_MS);
    assert_eq!(
        settings.mark_every_ms(request.max_dedup_window_ms),
        SPACE_MS
    );
    let mut rig = Rig::cold(request, (1..nodes).map(|_| plain_node()).collect());
    for node in 1..=nodes {
        rig.boot(node);
    }
    rig
}

/// Tells of a commit whose sequencer has the clock of the registry.
pub(super) fn release(rig: &mut Rig, key: EpochKey, committed: u64) -> Outcome {
    let now_ms = rig.view().time_ms;
    release_at(rig, key, &[(committed, now_ms)])
}

/// Tells of each of `commits`, with the newest timestamp through there.
fn release_at(rig: &mut Rig, key: EpochKey, commits: &[(u64, u64)]) -> Outcome {
    let sequencer = rig.epoch(key).sequencer;
    let commits = commits.iter().map(|(committed, newest_ms)| Release {
        commit: rig.commit(key, *committed),
        newest_ms: *newest_ms,
    });
    let commits = commits.collect();
    rig.apply(Some(sequencer), Command::Released { commits })
}

/// Marks `committed` of the open epoch and lets its age begin.
pub(super) fn mark(rig: &mut Rig, committed: u64) {
    let marks = rig.shard().marks.len();
    let key = rig.current();
    assert_eq!(release(rig, key, committed), Ok(Applied::Released));
    let shard = rig.shard();
    assert_eq!(shard.marks.len(), marks + 1, "not marked");
    let last = shard.marks.last().expect("marked");
    assert_eq!((last.through, last.since_ms), (point(key, committed), None));
    rig.tick(1).expect("ticks");
}

/// Marks `committed` and lets the mark grow old enough.
pub(super) fn trim(rig: &mut Rig, committed: u64) {
    mark(rig, committed);
    rig.elapse(AGE_MS);
    assert_eq!(rig.shard().marks, []);
}

fn point(key: EpochKey, at: u64) -> LogPoint {
    LogPoint {
        generation: key.generation,
        epoch: key.epoch,
        offset: offset(at),
    }
}

pub(super) fn cursor(key: EpochKey, at: u64) -> Option<Cursor> {
    Some(Cursor::At {
        generation: key.generation,
        epoch: key.epoch,
        offset: offset(at),
    })
}

pub(super) fn members(rig: &Rig, key: EpochKey) -> Vec<u64> {
    let replicas = &rig.epoch(key).replicas;
    replicas.iter().map(|replica| replica.node.0).collect()
}

/// Supersedes the open epoch of shard 0 and ends it at `end`, clean.
pub(super) fn hand_over(rig: &mut Rig, end: u64) -> EpochKey {
    let key = rig.current();
    rig.reseat(&[], 0).expect("reseat");
    let tails: Vec<_> = members(rig, key)
        .into_iter()
        .map(|node| (node, tail(true, end, 0)))
        .collect();
    let command = rig.seal_clean(key, &tails);
    rig.run(command).expect("sealed");
    key
}

/// The operator's word that `range` of `key` is lost.
pub(super) fn force(rig: &Rig, key: EpochKey, range: OffsetRange) -> Command {
    let epoch = rig.epoch(key);
    let nodes = rig.view().nodes.len() as u64;
    Command::ForceEnd {
        request_id: [7; 16],
        by: ADMIN,
        key,
        expect: ExpectedState {
            phase: epoch.phase,
            version: epoch.decision.map(|decision| decision.version),
        },
        range: Some(range),
        reviewed: None,
        gone: (1..=nodes).map(|node| rig.incarnation(node)).collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "destroyed".to_owned(),
    }
}

pub(super) fn abandon(rig: &Rig, key: EpochKey) -> Command {
    let epoch = rig.epoch(key);
    Command::AbandonEpoch {
        request_id: [8; 16],
        by: ADMIN,
        key,
        sequencer: epoch.sequencer,
        members: epoch.replicas,
        waive_order: true,
        accept_loss: true,
        reason: "destroyed".to_owned(),
    }
}

#[test]
fn a_mark_is_trimmed_a_whole_age_after_the_first_tick_that_follows_it() {
    let mut rig = short_lived(3, 2, 3);
    let key = rig.current();
    rig.tick(500).expect("ticks");
    assert_eq!(release(&mut rig, key, 40), Ok(Applied::Released));
    let marked = |since_ms| Mark {
        through: point(key, 40),
        since_ms,
        newest_ms: 500,
    };
    assert_eq!(rig.shard().marks, [marked(None)]);

    // That tick can carry time from before the mark, however much.
    rig.tick(60_000).expect("ticks");
    assert_eq!(rig.shard().marks, [marked(Some(60_500))]);
    rig.elapse(AGE_MS - 1);
    let before = rig.view();
    assert_eq!(before.shards[0].floor(), Some(point(key, 0)));
    let shard = &before.shards[0];
    assert_eq!((shard.trim, shard.trim_ms), (None, 0));
    assert_eq!(before.trimmed(key), Some(Trimmed::Nothing));

    let base_seq = before.tick_seq;
    let tick = Command::Tick {
        base_seq,
        delta_ms: 1,
    };
    let from = Some(rig.incarnation(1));
    let changed = rig.entry(from, vec![tick]).changed;
    assert_eq!(changed.shards, [ShardId(0)]);
    let after = rig.view();
    let shard = &after.shards[0];
    assert_eq!(shard.floor(), Some(point(key, 40)));
    assert_eq!((shard.trim, shard.trim_ms), (cursor(key, 40), 500));
    assert_eq!(shard.marks, []);
    assert_eq!(after.trimmed(key), Some(Trimmed::Through(offset(40))));
    // What was readable was committed, and nobody is asked for it again.
    let epoch = rig.epoch(key);
    assert_eq!(epoch.committed_prefix, offset(40));
    assert_eq!(epoch.durable, [offset(40); 3]);
    // The epoch goes on, and so does the other shard.
    assert_eq!(epoch.phase, Phase::Open);
    assert!(Arc::ptr_eq(&after.shards[1], &before.shards[1]));
}

#[test]
fn a_shard_is_marked_now_and_then_and_never_has_many_marks() {
    let mut rig = short_lived(3, 1, 3);
    let key = rig.current();
    // Nothing is committed, and nothing came before.
    release(&mut rig, key, 0).expect("nothing new");
    assert_eq!(rig.shard().marks, []);
    mark(&mut rig, 5);
    // On record already, or less than that.
    rig.elapse(SPACE_MS);
    for known in [5, 3, 0] {
        release(&mut rig, key, known).expect("nothing new");
        assert_eq!(rig.shard().marks.len(), 1);
    }
    mark(&mut rig, 6);
    rig.elapse(SPACE_MS - 1);
    release(&mut rig, key, 7).expect("too soon");
    assert_eq!(rig.shard().marks.len(), 2);
    rig.tick(1).expect("ticks");
    release(&mut rig, key, 7).expect("marked");
    assert_eq!(rig.shard().marks.len(), 3);
    // Before its first tick a mark has no age at all.
    release(&mut rig, key, 8).expect("too soon");
    assert_eq!(rig.shard().marks.len(), 3);

    // As often as it can be, each mark a millisecond before the tick that
    // begins its age.
    rig.elapse(2 * AGE_MS);
    assert_eq!(rig.shard().marks, []);
    let mut most = 0;
    for committed in 100..160 {
        release(&mut rig, key, committed).expect("marked");
        let marks = &rig.shard().marks;
        assert_eq!(marks.last().expect("marked").through, point(key, committed));
        most = most.max(marks.len());
        rig.tick(1).expect("ticks");
        let shard = rig.shard();
        let floor = shard.floor().expect("an epoch").offset.get();
        let gone = committed.checked_sub(16).filter(|gone| *gone >= 100);
        assert_eq!(floor, gone.unwrap_or(7), "at {committed}");
        rig.tick(SPACE_MS).expect("ticks");
    }
    assert_eq!(most, 16);
}

#[test]
fn only_a_sequencer_tells_of_its_own_epochs() {
    let mut rig = short_lived(3, 8, 3);
    let view = rig.view();
    let open: Vec<&EpochView> = view.shards.iter().filter_map(|s| s.current()).collect();
    let from = open[0].sequencer;
    let (own, others): (Vec<&EpochView>, Vec<&EpochView>) =
        open.iter().partition(|epoch| epoch.sequencer == from);
    assert!(own.len() > 1 && !others.is_empty());
    let report = |key, sequencer| Release {
        commit: CommitReport {
            key,
            sequencer,
            committed: offset(9),
        },
        newest_ms: 0,
    };
    let mut commits: Vec<_> = own.iter().map(|epoch| report(epoch.key, from)).collect();
    let marked = |rig: &Rig| -> BTreeSet<ShardId> {
        let view = rig.view();
        let marked = view.shards.iter().filter(|shard| !shard.marks.is_empty());
        marked.map(|shard| shard.shard).collect()
    };

    // One that is not its own spoils them all, whosever name is on it.
    let foreign = others[0];
    for wrong in [
        report(foreign.key, foreign.sequencer),
        report(foreign.key, from),
    ] {
        let mut commits = commits.clone();
        commits.push(wrong);
        let refused = rig.apply(Some(from), Command::Released { commits });
        assert_eq!(refused, Err(Rejected::NotPermitted));
    }
    let commits_of = |commits: &[Release]| Command::Released {
        commits: commits.to_vec(),
    };
    let refused = rig.apply(Some(foreign.sequencer), commits_of(&commits));
    assert_eq!(refused, Err(Rejected::NotPermitted));
    assert_eq!(
        rig.apply(None, commits_of(&commits)),
        Err(Rejected::NotPermitted)
    );
    let nothing = rig.apply(Some(from), commits_of(&[]));
    assert_eq!(nothing, Err(Rejected::Invalid));
    assert_eq!(marked(&rig), BTreeSet::new());

    // One that is not known here is passed over, and the others count.
    let mut unknown = own[0].key;
    unknown.epoch = unknown.epoch.next().expect("epoch");
    commits.push(report(unknown, from));
    unknown.shard = ShardId(8);
    commits.push(report(unknown, from));
    // Of several for one epoch the furthest does.
    let mut less = report(own[0].key, from);
    less.commit.committed = offset(4);
    commits.insert(0, less);
    commits.push(less);
    let entry = rig.entry(Some(from), vec![commits_of(&commits)]);
    assert_eq!(entry.outcomes, [Ok(Applied::Released)]);
    let shards: BTreeSet<ShardId> = own.iter().map(|epoch| epoch.key.shard).collect();
    assert_eq!(marked(&rig), shards);
    assert_eq!(entry.changed.shards, Vec::from_iter(shards));
    let shard = own[0].key.shard.0 as usize;
    assert_eq!(
        rig.view().shards[shard].marks[0].through,
        point(own[0].key, 9)
    );
}

#[test]
fn nothing_is_readable_behind_an_unresolved_epoch() {
    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    rig.reseat(&[], 7).expect("reseat");
    let second = rig.current();
    // What waits there does not begin to age, however long that takes.
    for _ in 0..3 {
        release(&mut rig, second, 5).expect("passed over");
        assert_eq!(rig.shard().marks, []);
        rig.elapse(AGE_MS);
    }
    let decided = rig.decided(
        first,
        &[
            (1, tail(true, 7, 7)),
            (2, tail(true, 7, 7)),
            (3, tail(true, 7, 7)),
        ],
    );
    rig.run(decided).expect("decided");
    release(&mut rig, second, 5).expect("passed over");
    assert_eq!(rig.shard().marks, []);
    let all = [range(1, 7)];
    let recovered = rig.recovered(first, &[(1, &all), (2, &all), (3, &all)]);
    rig.run(recovered).expect("recovered");
    // A superseded epoch has no say, though its sequencer still runs.
    release(&mut rig, first, 7).expect("passed over");
    assert_eq!(rig.shard().marks, []);

    mark(&mut rig, 5);
    rig.elapse(AGE_MS - 1);
    assert_eq!(rig.shard().floor(), Some(point(first, 0)));
    rig.tick(1).expect("ticks");
    let shard = rig.shard();
    assert_eq!(shard.floor(), Some(point(second, 5)));
    assert_eq!((shard.epochs.len(), shard.trim), (1, cursor(second, 5)));
    assert_eq!(rig.view().trimmed(first), Some(Trimmed::Whole));
}

#[test]
fn a_quiet_shard_gets_rid_of_its_earlier_epochs() {
    let mut rig = short_lived(3, 1, 3);
    rig.trickle(0);
    // Two epochs without a record leave no place that anybody can have read
    // up to.
    hand_over(&mut rig, 0);
    hand_over(&mut rig, 0);
    trim(&mut rig, 0);
    let third = rig.current();
    let shard = rig.shard();
    assert_eq!((shard.epochs.len(), shard.trim), (1, None));
    assert_eq!(shard.floor(), Some(point(third, 0)));

    // The records of the last one that had any end at the place that is
    // kept, though the floor is the start of a later one.
    hand_over(&mut rig, 12);
    hand_over(&mut rig, 0);
    trim(&mut rig, 0);
    let fifth = rig.current();
    let shard = rig.shard();
    assert_eq!(shard.trim, cursor(third, 12));
    assert_eq!(shard.floor(), Some(point(fifth, 0)));
    assert_eq!(rig.view().trimmed(third), Some(Trimmed::Whole));
    assert_eq!(rig.view().trimmed(fifth), Some(Trimmed::Nothing));

    // Nobody knows where one ends that lost its tail.
    rig.reseat(&[], 0).expect("reseat");
    let command = abandon(&rig, fifth);
    rig.run(command).expect("abandoned");
    for node in 1..=3 {
        rig.boot(node);
    }
    while let Some(key) = rig.shard().unresolved().next().map(|epoch| epoch.key) {
        let tails: Vec<_> = members(&rig, key)
            .into_iter()
            .map(|node| (node, tail(true, 0, 0)))
            .collect();
        let command = rig.seal_clean(key, &tails);
        rig.run(command).expect("sealed");
    }
    trim(&mut rig, 0);
    let lost = Cursor::EpochEnd {
        generation: GENERATION,
        epoch: fifth.epoch,
    };
    assert_eq!(
        (rig.shard().epochs.len(), rig.shard().trim),
        (1, Some(lost))
    );
    // It stays with one that says nothing new.
    hand_over(&mut rig, 0);
    trim(&mut rig, 0);
    assert_eq!(rig.shard().trim, Some(lost));
}

#[test]
fn an_epoch_that_waits_for_repair_is_trimmed_as_far_as_none_needs_it() {
    let mut rig = short_lived(3, 1, 3);
    let key = rig.current();
    mark(&mut rig, 30);
    let durable = (1..=3).map(|node| rig.durable(key, node, 10)).collect();
    let sequencer = rig.epoch(key).sequencer;
    let command = Command::Reseat {
        key,
        sequencer,
        timed_out: Vec::new(),
        committed: offset(30),
        durable,
        unreleased_bytes: 0,
    };
    rig.apply(Some(sequencer), command).expect("reseat");
    rig.elapse(AGE_MS);
    // All three have these on their disks. Of the rest nobody knows it.
    let floor = |rig: &Rig| rig.shard().floor().expect("an epoch").offset.get();
    assert_eq!(floor(&rig), 10);
    assert_eq!(
        (rig.shard().marks.len(), rig.shard().trim),
        (1, cursor(key, 10))
    );

    let durable = vec![rig.durable(key, 1, 25), rig.durable(key, 2, 20)];
    let advance = |durable| Command::AdvanceProven {
        key,
        commits: Vec::new(),
        durable,
    };
    rig.run(advance(durable)).expect("advanced");
    rig.tick(1).expect("ticks");
    assert_eq!(floor(&rig), 10);
    let durable = vec![rig.durable(key, 3, 40)];
    rig.run(advance(durable)).expect("advanced");
    assert_eq!(floor(&rig), 10);
    rig.tick(1).expect("ticks");
    assert_eq!(floor(&rig), 20);

    // One member has lost its disk, and two have lost the end of theirs.
    let tails = [
        (1, tail(false, 25, 30)),
        (2, tail(false, 20, 30)),
        (3, tail(false, 0, 0)),
    ];
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    rig.tick(1).expect("ticks");
    let epoch = rig.epoch(key);
    assert_eq!((epoch.phase, floor(&rig)), (Phase::Decided, 20));
    assert_eq!(epoch.repair_from(), offset(20));
    let decision = epoch.decision.expect("decided");
    assert_eq!(decision.end, offset(25));
    let sources = decision.sources.iter();
    let sources: Vec<_> = sources.map(|s| (s.node.0, s.range)).collect();
    assert_eq!(sources, [(1, range(21, 25))]);

    let command = rig.stop(key, 30);
    rig.run(command).expect("stopped");
    let rest = [range(21, 25)];
    let command = rig.recovered(key, &[(1, &rest), (2, &rest), (3, &rest)]);
    rig.run(command).expect("recovered");
    assert_eq!((floor(&rig), rig.shard().marks.len()), (20, 1));
    // The mark is past the end that was found, and all through that goes.
    let hold = rig.shard().id_hold;
    assert!(hold.is_some());
    rig.tick(1).expect("ticks");
    let epoch = rig.epoch(key);
    assert_eq!((floor(&rig), rig.shard().marks.len()), (25, 0));
    assert_eq!(
        (epoch.locations.len(), epoch.trimmed()),
        (0, Trimmed::Whole)
    );
    assert_eq!(epoch.decision.expect("decided").losses, decision.losses);
}

#[test]
fn the_write_budget_is_the_same_whatever_is_trimmed() {
    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    mark(&mut rig, 6);
    let reseat = |rig: &mut Rig, committed: u64, unreleased_bytes| {
        let epoch = rig.epoch(rig.current());
        let command = Command::Reseat {
            key: epoch.key,
            sequencer: epoch.sequencer,
            timed_out: Vec::new(),
            committed: offset(committed),
            durable: Vec::new(),
            unreleased_bytes,
        };
        rig.apply(Some(epoch.sequencer), command).expect("reseat");
    };
    reseat(&mut rig, 6, 600);
    // The second one waits, and holds bytes against the budget. The first
    // is recovered long before.
    let second = rig.current();
    release(&mut rig, second, 4).expect("passed over");
    rig.elapse(61_000);
    reseat(&mut rig, 4, 400);
    let tails: Vec<_> = (1..=3).map(|node| (node, tail(true, 6, 6))).collect();
    let command = rig.seal_clean(first, &tails);
    rig.run(command).expect("sealed");
    let third = rig.current();
    release(&mut rig, third, 2).expect("passed over");
    let cap = WriteCap {
        since_ms: 1,
        used_bytes: Some(400),
    };
    assert_eq!(rig.shard().write_cap, Some(cap));

    rig.elapse(2 * AGE_MS);
    let shard = rig.shard();
    assert_eq!(shard.write_cap, Some(cap));
    // All of the first is trimmed. It stays, as the budget starts there.
    assert_eq!((shard.epochs.len(), shard.marks.len()), (3, 0));
    assert_eq!(shard.floor(), Some(point(first, 6)));
    assert_eq!(rig.view().trimmed(first), Some(Trimmed::Whole));

    let tails: Vec<_> = (1..=3).map(|node| (node, tail(true, 4, 4))).collect();
    let command = rig.seal_clean(second, &tails);
    rig.run(command).expect("sealed");
    trim(&mut rig, 2);
    assert_eq!(rig.shard().floor(), Some(point(third, 2)));
}

#[test]
fn a_mark_covers_the_timestamps_of_all_before_it() {
    let mut rig = short_lived(3, 1, 3);
    let key = rig.current();
    let newest = |rig: &Rig| -> Vec<u64> {
        let shard = rig.shard();
        shard.marks.iter().map(|mark| mark.newest_ms).collect()
    };
    // Of several for one epoch the latest counts, whichever has it.
    release_at(&mut rig, key, &[(4, 900), (7, 800), (5, 850)]).expect("marked");
    assert_eq!(rig.shard().marks[0].through, point(key, 7));
    assert_eq!(newest(&rig), [900]);
    // What gives no mark leaves nothing behind.
    release_at(&mut rig, key, &[(8, 5_000)]).expect("too soon");
    rig.tick(1).expect("ticks");
    rig.elapse(SPACE_MS);
    release_at(&mut rig, key, &[(7, 5_000)]).expect("nothing new");
    assert_eq!(newest(&rig), [900]);

    // The next one has a clock that is behind.
    release_at(&mut rig, key, &[(9, 100)]).expect("marked");
    assert_eq!(newest(&rig), [900, 900]);
    rig.tick(1).expect("ticks");
    rig.elapse(SPACE_MS);
    release_at(&mut rig, key, &[(10, 1_000)]).expect("marked");
    assert_eq!(newest(&rig), [900, 900, 1_000]);
    // One tick can find all of them old, and the latest that it trims
    // through covers the others.
    rig.tick(1).expect("ticks");
    rig.elapse(AGE_MS - 3 * SPACE_MS);
    assert_eq!(rig.shard().marks.len(), 3);
    rig.tick(3 * SPACE_MS).expect("ticks");
    let shard = rig.shard();
    assert_eq!((shard.marks.len(), shard.trim_ms), (0, 1_000));
    // No mark is left to compare with, but the time of what is trimmed is.
    release_at(&mut rig, key, &[(11, 200)]).expect("marked");
    assert_eq!(newest(&rig), [1_000]);
}

/// An epoch can end before anything of it is marked, and the clock of the next
/// sequencer be behind.
#[test]
fn a_mark_covers_what_was_stamped_in_an_epoch_without_one() {
    let said = |clean, end, newest_ms| TailReport {
        newest_ms,
        ..tail(clean, end, 0)
    };
    let newest_at = |mut rig: Rig, first: EpochKey| {
        let key = rig.current();
        release_at(&mut rig, key, &[(1, 10_000)]).expect("marked");
        let marked = rig.shard().marks[0].newest_ms;
        rig.tick(1).expect("ticks");
        rig.elapse(AGE_MS);
        let shard = rig.shard();
        assert_eq!(
            (shard.epochs.len(), shard.trim),
            (1, cursor(key, 1)),
            "{first:?}"
        );
        assert_eq!(shard.trim_ms, marked);
        marked
    };

    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    rig.reseat(&[], 0).expect("reseat");
    let sealed = [1, 2, 3].map(|node| (node, said(true, 50, 10_050)));
    let command = rig.seal_clean(first, &sealed);
    rig.run(command).expect("sealed");
    assert_eq!(newest_at(rig, first), 10_050);

    // One member has the latest record, and has lost it once the others have
    // a copy.
    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    let nodes = members(&rig, first);
    rig.reseat(&[], 0).expect("reseat");
    let tails = [(50, 10_050), (30, 10_030), (0, 0)];
    let tails = tails.map(|(end, newest_ms)| said(false, end, newest_ms));
    let tails: Vec<_> = nodes.iter().copied().zip(tails).collect();
    let command = rig.decided(first, &tails);
    rig.run(command).expect("decided");
    let command = rig.stop(first, 0);
    rig.run(command).expect("stopped");
    let whole = [range(1, 50)];
    let holders: Vec<_> = nodes.iter().map(|node| (*node, &whole[..])).collect();
    let command = rig.recovered(first, &holders);
    rig.run(command).expect("recovered");
    assert_eq!(newest_at(rig, first), 10_050);

    // Nobody can read what was given up.
    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    rig.reseat(&[], 0).expect("reseat");
    let command = abandon(&rig, first);
    rig.run(command).expect("given up");
    for node in 1..=3 {
        rig.boot(node);
    }
    for key in rig
        .shard()
        .unresolved()
        .map(|epoch| epoch.key)
        .collect::<Vec<_>>()
    {
        let tails = members(&rig, key)
            .into_iter()
            .map(|node| (node, tail(true, 0, 0)));
        let command = rig.seal_clean(key, &tails.collect::<Vec<_>>());
        rig.run(command).expect("sealed");
    }
    assert_eq!(newest_at(rig, first), 10_000);
}

#[test]
fn a_time_is_told_only_of_what_is_gone() {
    let mut rig = short_lived(3, 1, 3);
    let state = |rig: &Rig| {
        let shard = rig.shard();
        (shard.epochs.len(), shard.trim, shard.trim_ms)
    };
    let trim_at = |rig: &mut Rig, committed, newest_ms| {
        let key = rig.current();
        release_at(rig, key, &[(committed, newest_ms)]).expect("marked");
        rig.tick(1).expect("ticks");
        rig.elapse(AGE_MS);
        assert_eq!(rig.shard().marks, []);
    };
    // An epoch goes that never held anything.
    hand_over(&mut rig, 0);
    trim_at(&mut rig, 0, 700);
    assert_eq!(state(&rig), (1, None, 0));

    // All of the next one goes, and then the epoch itself.
    let second = rig.current();
    trim_at(&mut rig, 6, 800);
    assert_eq!(state(&rig), (1, cursor(second, 6), 800));
    hand_over(&mut rig, 6);
    trim_at(&mut rig, 0, 900);
    assert_eq!(state(&rig), (1, cursor(second, 6), 800));

    // One goes whole at once, by the clock of the one after it.
    let third = hand_over(&mut rig, 3);
    trim_at(&mut rig, 0, 1_000);
    assert_eq!(state(&rig), (1, cursor(third, 3), 1_000));

    // A repair stops the floor below the mark, and what is gone by then may
    // have any timestamp that the mark covers.
    let fourth = rig.current();
    release_at(&mut rig, fourth, &[(9, 1_100)]).expect("marked");
    rig.tick(1).expect("ticks");
    let epoch = rig.epoch(fourth);
    let command = Command::Reseat {
        key: fourth,
        sequencer: epoch.sequencer,
        timed_out: Vec::new(),
        committed: offset(9),
        durable: (1..=3).map(|node| rig.durable(fourth, node, 4)).collect(),
        unreleased_bytes: 0,
    };
    rig.apply(Some(epoch.sequencer), command).expect("reseat");
    rig.elapse(AGE_MS);
    assert_eq!(rig.shard().marks.len(), 1);
    assert_eq!(state(&rig), (2, cursor(fourth, 4), 1_100));
}

#[test]
fn whatever_comes_for_an_epoch_that_is_gone_is_refused_for_good() {
    let mut rig = short_lived(3, 1, 3);
    let key = hand_over(&mut rig, 8);
    let all = [range(1, 8)];
    let epoch = rig.epoch(key);
    let tails = [(1, tail(true, 8, 8))];
    let reseat = Command::Reseat {
        key,
        sequencer: epoch.sequencer,
        timed_out: Vec::new(),
        committed: offset(8),
        durable: Vec::new(),
        unreleased_bytes: 0,
    };
    let forced = force(&rig, key, range(3, 4));
    let late = [
        Command::Fenced {
            key,
            answers: rig.answers(key, &tails),
        },
        rig.seal_clean(key, &tails),
        rig.decided(key, &tails),
        Command::AdvanceProven {
            key,
            commits: vec![rig.commit(key, 8)],
            durable: Vec::new(),
        },
        rig.stop(key, 8),
        rig.recovered(key, &[(1, &all)]),
        rig.repaired(key, &[(1, &all)]),
        forced,
        abandon(&rig, key),
    ];
    let commits = vec![Release {
        commit: rig.commit(key, 8),
        newest_ms: 0,
    }];
    trim(&mut rig, 0);
    let floor = point(rig.current(), 0);
    let trimmed = Err(Rejected::Trimmed { floor });
    for command in late {
        assert_eq!(rig.run(command.clone()), trimmed, "{command:?}");
    }
    assert_eq!(rig.apply(Some(epoch.sequencer), reseat), trimmed);
    // A sequencer that is behind tells of others as well.
    let told = rig.apply(Some(epoch.sequencer), Command::Released { commits });
    assert_eq!(told, Ok(Applied::Released));
    assert_eq!(rig.shard().marks, []);

    // What this state has not heard of can still come.
    let mut next = rig.current();
    next.epoch = next.epoch.next().expect("epoch");
    let mut other = key;
    other.generation = GenerationId([9; 16]);
    for key in [next, other] {
        let command = Command::AdvanceProven {
            key,
            commits: Vec::new(),
            durable: Vec::new(),
        };
        assert_eq!(rig.run(command), Err(Rejected::UnknownEpoch));
    }
}

/// Shard 0 with its open epoch trimmed through 10 and then superseded.
fn trimmed_and_closing() -> (Rig, EpochKey) {
    let mut rig = short_lived(3, 1, 3);
    let key = rig.current();
    trim(&mut rig, 10);
    rig.reseat(&[], 12).expect("reseat");
    (rig, key)
}

#[test]
fn a_tail_that_ends_below_the_floor_ends_at_it() {
    let (rig, key) = trimmed_and_closing();
    let command = |rig: &Rig, tails: [TailReport; 3]| {
        let tails: Vec<_> = (1..).zip(tails).collect();
        rig.decided(key, &tails)
    };
    // The records are gone that could tell how far it went, but not those
    // that were readable for long enough.
    let mut dirty = rig.clone();
    let lost = || tail(false, 3, 0);
    let decided = command(&dirty, [lost(), lost(), tail(false, 0, 0)]);
    let losses = vec![LossRange::unknown_tail(offset(11)).expect("tail")];
    let expected = Applied::Decided {
        decided_at: dirty.registry.next_slot(),
        version: 0,
        end: offset(10),
        losses: losses.clone(),
        repair: Vec::new(),
    };
    assert_eq!(dirty.run(decided), Ok(expected));
    let decision = dirty.epoch(key).decision.expect("decided");
    assert_eq!(
        (decision.sources.len(), decision.retained_bytes),
        (0, Some(0))
    );

    // One that knows of the floor tells only what is above it.
    let mut above = rig.clone();
    let mut told = tail(false, 14, 12);
    told.floor = offset(10);
    told.retained_bytes = 400;
    let mut beyond = tail(false, 2, 0);
    beyond.beyond = vec![range(5, 16)];
    let decided = command(&above, [told, beyond, lost()]);
    let outcome = above.run(decided);
    let Ok(Applied::Decided {
        end,
        losses,
        repair,
        ..
    }) = outcome
    else {
        panic!("{outcome:?}");
    };
    let rest = LossRange::unknown_tail(offset(17)).expect("tail");
    assert_eq!((end, losses), (offset(16), vec![rest]));
    assert_eq!(repair, [range(11, 16)]);
    let sources = above.epoch(key).decision.expect("decided").sources;
    let sources: Vec<_> = sources.iter().map(|s| (s.node.0, s.range)).collect();
    assert_eq!(sources, [(1, range(11, 14)), (2, range(11, 16))]);

    // A clean one holds all that was accepted, so there is none.
    let mut clean = rig.clone();
    let decided = command(&clean, [tail(true, 9, 0), lost(), lost()]);
    let refused = Err(Rejected::Contradiction { node: NodeId(1) });
    assert_eq!(clean.run(decided), refused);
    // Neither is there a store that was told more than there is to tell.
    let mut ahead = tail(false, 14, 12);
    ahead.floor = offset(11);
    let decided = command(&clean, [ahead, lost(), lost()]);
    assert_eq!(clean.run(decided), refused);
}

#[test]
fn a_loss_begins_above_the_floor() {
    let (mut rig, key) = trimmed_and_closing();
    let mut given_up = rig.clone();
    let command = abandon(&given_up, key);
    given_up.run(command).expect("abandoned");
    let decision = given_up.epoch(key).decision.expect("decided");
    let lost = LossRange::unknown_tail(offset(11)).expect("tail");
    assert_eq!((decision.end, decision.losses), (offset(10), vec![lost]));
    assert_eq!(given_up.epoch(key).trimmed(), Trimmed::Whole);

    let tails: Vec<_> = (1..=3).map(|node| (node, tail(true, 20, 12))).collect();
    let command = rig.seal_clean(key, &tails);
    rig.run(command).expect("sealed");
    let command = rig.stop(key, 12);
    rig.run(command).expect("stopped");
    // Whoever holds it still, records that are trimmed are not lost.
    let floor = point(key, 10);
    for touching in [range(10, 10), range(4, 15), range(1, 20), range(9, 30)] {
        let command = force(&rig, key, touching);
        assert_eq!(rig.run(command), Err(Rejected::Trimmed { floor }));
    }
    let command = force(&rig, key, range(11, 15));
    rig.run(command).expect("forced");
    let epoch = rig.epoch(key);
    let kept = Some(vec![range(16, 20)]);
    assert_eq!(epoch.retained(), kept);
    let locations = epoch.locations.iter();
    assert!(locations.clone().all(|copy| copy.range == range(16, 20)));
    assert_eq!(locations.count(), 3);
}

#[test]
fn a_copy_of_what_is_trimmed_comes_on_no_record() {
    let (mut rig, key) = trimmed_and_closing();
    let tails: Vec<_> = (1..=3).map(|node| (node, tail(false, 14, 12))).collect();
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    let command = rig.stop(key, 12);
    rig.run(command).expect("stopped");
    let (low, all) = ([range(1, 10)], [range(1, 14)]);
    let before = rig.state_bytes();
    let command = rig.repaired(key, &[(1, &low)]);
    assert_eq!(rig.run(command), Ok(Applied::Repaired));
    assert_eq!(rig.state_bytes(), before);
    let command = rig.repaired(key, &[(1, &all)]);
    assert_eq!(rig.run(command), Ok(Applied::Repaired));
    let copies = |rig: &Rig| -> Vec<_> {
        let locations = rig.epoch(key).locations;
        locations.iter().map(|c| (c.node.0, c.range)).collect()
    };
    assert_eq!(copies(&rig), [(1, range(11, 14))]);

    // Nobody has to vouch for what is trimmed.
    let rest = [range(11, 14)];
    let command = rig.recovered(key, &[(1, &rest), (2, &rest), (3, &all)]);
    rig.run(command.clone()).expect("recovered");
    let expected = [1, 2, 3].map(|node| (node, range(11, 14)));
    assert_eq!(copies(&rig), expected);
}

/// Restores the state of `rig` with an `edit`.
pub(super) fn restore_with(rig: &Rig, edit: impl Fn(&mut State)) -> Result<(), SnapshotError> {
    let mut state = rig.registry.state().expect("a cluster").clone();
    edit(&mut state);
    let mut snapshot = 1_u32.to_bytes();
    Some(rig.applied()).encode(&mut snapshot);
    Some(state).encode(&mut snapshot);
    Registry::from_snapshot(&snapshot).map(drop)
}

#[test]
fn what_is_trimmed_is_of_a_generation_that_came_before() {
    let mut rig = short_lived(3, 1, 3);
    let first = hand_over(&mut rig, 5);
    trim(&mut rig, 0);
    let other = GenerationId([9; 16]);
    let end = Cursor::EpochEnd {
        generation: other,
        epoch: first.epoch,
    };
    // All of the epochs are of the last one.
    let begins = Slot(0);
    let restore = |generations: &[GenerationId]| {
        restore_with(&rig, |state| {
            let all = generations.iter().map(|id| Generation {
                id: *id,
                begins,
                destroyed: BTreeSet::new(),
            });
            state.cluster.generations = all.collect();
            state.shards[0].trim = Some(end);
        })
    };
    assert_eq!(restore(&[other, GENERATION]), Ok(()));
    let what = "a trim position that is not at the floor";
    let refused = Err(SnapshotError::Inconsistent(what));
    assert_eq!(restore(&[GENERATION]), refused);
}

#[test]
fn an_impossible_mark_or_floor_is_not_restored() {
    // The first epoch is trimmed in part, and the second has two marks.
    let mut rig = short_lived(3, 1, 3);
    rig.elapse(1_000);
    let first = rig.current();
    trim(&mut rig, 5);
    hand_over(&mut rig, 9);
    mark(&mut rig, 2);
    rig.elapse(SPACE_MS);
    let second = rig.current();
    release(&mut rig, second, 4).expect("marked");
    let restore =
        |edit: &dyn Fn(&mut Shard)| restore_with(&rig, |state| edit(&mut state.shards[0]));
    let raise = |shard: &mut Shard, at: usize, floor: u64| {
        Arc::make_mut(&mut shard.epochs[at]).floor = offset(floor);
    };
    assert_eq!(restore(&|_| {}), Ok(()));
    let end = Cursor::EpochEnd {
        generation: GENERATION,
        epoch: first.epoch,
    };
    let edits: &[&dyn Fn(&mut Shard)] = &[
        // A floor in a later epoch, past the end, and in an open epoch
        // past what is committed.
        &|s| raise(s, 1, 1),
        &|s| {
            raise(s, 0, 10);
            s.trim = cursor(first, 10);
        },
        &|s| {
            s.marks.clear();
            s.epochs.remove(0);
            raise(s, 0, 1);
            s.trim = cursor(second, 1);
        },
        // A position that is not at the floor.
        &|s| s.trim = None,
        &|s| s.trim = cursor(first, 4),
        &|s| s.trim = Some(end),
        &|s| raise(s, 0, 0),
        &|s| {
            raise(s, 0, 0);
            s.trim = cursor(second, 0);
        },
        &|s| {
            s.epochs.remove(0);
            s.trim = cursor(second, 0);
        },
        &|s| {
            s.epochs.remove(0);
            s.trim = Some(Cursor::GenerationStart(GENERATION));
        },
        &|s| {
            s.epochs.remove(0);
            s.trim = cursor(second, 1);
        },
        &|s| {
            s.epochs.clear();
            s.marks.clear();
        },
        // Marks out of order, twice, below the floor, of an epoch that is
        // gone, and of a time that is still to come.
        &|s| s.marks.reverse(),
        &|s| s.marks[1].through = s.marks[0].through,
        &|s| s.marks[0].through = point(first, 5),
        &|s| {
            s.epochs.remove(0);
            s.marks[0].through = point(first, 7);
        },
        &|s| s.marks[0].since_ms = Some(u64::MAX - 1),
        &|s| s.marks[0].since_ms = None,
        &|s| s.marks[1].since_ms = s.marks[0].since_ms,
        // A mark that covers less than what came before it, and a time of
        // what is trimmed where nothing is.
        &|s| s.marks[1].newest_ms = s.marks[0].newest_ms - 1,
        &|s| s.marks[0].newest_ms = s.trim_ms - 1,
        &|s| {
            raise(s, 0, 0);
            s.trim = None;
        },
    ];
    for (index, edit) in edits.iter().enumerate() {
        let refused = restore(edit);
        assert!(
            matches!(refused, Err(SnapshotError::Inconsistent(_))),
            "edit {index}: {refused:?}"
        );
    }

    // A mark behind an unresolved epoch, and a budget that begins at an
    // epoch that is gone.
    rig.elapse(61_000);
    rig.reseat(&[], 4).expect("reseat");
    let third = rig.current();
    let restore =
        |edit: &dyn Fn(&mut Shard)| restore_with(&rig, |state| edit(&mut state.shards[0]));
    assert_eq!(restore(&|_| {}), Ok(()));
    let edits: &[&dyn Fn(&mut Shard)] = &[
        &|s| {
            s.marks.push(Mark {
                through: point(third, 1),
                since_ms: None,
                newest_ms: u64::MAX,
            });
        },
        &|s| s.chain.as_mut().expect("a chain").first = first,
        &|s| {
            let mut gone = first;
            gone.epoch = third.epoch.next().expect("epoch");
            s.chain.as_mut().expect("a chain").first = gone;
        },
    ];
    for (index, edit) in edits.iter().enumerate() {
        let refused = restore(edit);
        assert!(
            matches!(refused, Err(SnapshotError::Inconsistent(_))),
            "edit {index}: {refused:?}"
        );
    }
}

/// A node as the clock sees it: it applies late, proposes ticks from what
/// it measured since, and forgets that when it starts again.
struct Proposer {
    timer: TickTimer,
    /// The states that are on their way to it, each with its arrival.
    coming: Vec<(u64, Arc<RegistryView>)>,
}

/// Applies `command` as the current boot of `node`, without what a [`Rig`]
/// checks at each slot.
fn apply(registry: &mut Registry, node: u64, command: Command) {
    let view = registry.view().expect("bootstrapped");
    let from = Incarnation {
        generation: GENERATION,
        node: NodeId(node),
        boot_slot: view.nodes[&NodeId(node)].boot.expect("booted"),
    };
    let slot = registry.next_slot();
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: slot.0, ..ID },
        from: Some(from),
        commands: vec![command],
    };
    registry.apply(slot, &proposal).expect("next slot");
}

/// Runs a cluster in which commands and states take their time, nodes start
/// again and nothing is decided for a while. Returns how often something
/// was trimmed, and the least time that it was readable beyond its age.
fn run_clock(seed: u64) -> (u32, u64) {
    let mut random = Random::new(seed);
    let mut registry = short_lived(3, 1, 3).registry;
    let voters = [1, 2, 3].map(ReplicaId);
    registry.edit(|state| state.cluster.voters = voters.to_vec());
    let view = |registry: &Registry| registry.view().expect("bootstrapped");
    let epoch = view(&registry).shards[0].current().expect("open").clone();
    let floor = |registry: &Registry| {
        let floor = view(registry).shards[0].floor();
        floor.expect("an epoch").offset.get()
    };
    let mut now = 1_000_000;
    let mut nodes: Vec<Proposer> = (0..3)
        .map(|_| Proposer {
            timer: TickTimer::new(MonoTime::from_millis(now), &view(&registry)),
            coming: Vec::new(),
        })
        .collect();
    // Commands on their way, by arrival and sender, and when each record
    // was first readable.
    let mut sent: Vec<(u64, u64, Command)> = Vec::new();
    let mut readable: Vec<u64> = Vec::new();
    let (mut trimmed, mut slack) = (0, u64::MAX);
    let mut down_until = 0;
    let slow = [1, 30, 300, 3_000][seed as usize % 4];
    let end = now + 3 * AGE_MS;
    while now < end {
        now += 1 + random.below(20);
        // The registry may decide nothing for longer than an age.
        if now > down_until + AGE_MS / 2 && random.below(10_000) == 0 {
            down_until = now + random.below(AGE_MS + AGE_MS / 4);
        }
        if random.below(20) == 0 {
            readable.push(now);
        }
        if random.below(50) == 0 {
            let commits = vec![Release {
                commit: CommitReport {
                    key: epoch.key,
                    sequencer: epoch.sequencer,
                    committed: offset(readable.len() as u64),
                },
                newest_ms: now,
            }];
            let at = now + random.below(slow);
            let sequencer = epoch.sequencer.node.0;
            sent.push((at, sequencer, Command::Released { commits }));
        }
        let at = MonoTime::from_millis(now);
        for (node, proposer) in (1..).zip(&mut nodes) {
            for (_, view) in proposer.coming.extract_if(.., |(due, _)| *due <= now) {
                proposer.timer.observe(at, &view);
            }
            // It starts again and measures from there, with the state that
            // it has by then.
            if random.below(10_000) == 0 {
                proposer.timer = TickTimer::new(at, &view(&registry));
                proposer.coming.clear();
            }
            if let Some(tick) = proposer.timer.poll(at, node == 1 + now / 50_000 % 3) {
                sent.push((now + random.below(slow), node, tick));
            }
        }
        // What is proposed then is lost, so the first tick after it carries
        // much time, and a mark can come right before that.
        if now < down_until {
            sent.clear();
            continue;
        }
        let arrived: Vec<_> = sent.extract_if(.., |(due, ..)| *due <= now).collect();
        for (_, node, command) in arrived {
            let before = floor(&registry);
            apply(&mut registry, node, command);
            for proposer in &mut nodes {
                let due = now + random.below(slow);
                proposer.coming.push((due, view(&registry)));
            }
            let through = floor(&registry);
            if through > before {
                let kept = now - readable[through as usize - 1];
                assert!(
                    kept >= AGE_MS,
                    "seed {seed}: {through} was kept for {kept} ms"
                );
                slack = slack.min(kept - AGE_MS);
                trimmed += 1;
            }
        }
    }
    (trimmed, slack)
}

#[test]
fn nothing_is_trimmed_before_it_was_readable_for_a_whole_age() {
    let part = |part: u64| move || (part * 16..part * 16 + 16).map(run_clock).collect();
    let runs: Vec<std::thread::JoinHandle<Vec<_>>> =
        (0..4).map(|at| std::thread::spawn(part(at))).collect();
    let runs = runs.into_iter().flat_map(|run| run.join().expect("passes"));
    let runs: Vec<(u32, u64)> = runs.collect();
    let trimmed: u32 = runs.iter().map(|(trimmed, _)| trimmed).sum();
    let least = runs.iter().map(|(_, slack)| *slack).min();
    println!("trimmed {trimmed} times, at least {least:?} ms late");
    // Without these the runs would show nothing.
    assert!(trimmed > 300, "trimmed {trimmed} times");
    assert!(least < Some(5_000), "never close to it: {least:?} ms");
}

#[test]
fn a_trimmed_shard_has_a_fixed_digest() {
    // An epoch that is gone, a floor in the next one, and a mark of each
    // kind.
    let mut rig = short_lived(3, 1, 3);
    hand_over(&mut rig, 6);
    trim(&mut rig, 3);
    mark(&mut rig, 5);
    rig.elapse(SPACE_MS);
    let key = rig.current();
    release(&mut rig, key, 9).expect("marked");
    let shard = rig.shard();
    let marks: Vec<_> = shard
        .marks
        .iter()
        .map(|mark| mark.since_ms.is_some())
        .collect();
    assert_eq!(
        (shard.floor(), marks),
        (Some(point(key, 3)), vec![true, false])
    );
    let state = rig.registry.state().expect("a cluster").shards[0].to_bytes();
    let digest: [u8; 32] = Sha256::digest(state).into();
    assert_eq!(hex(&digest), TRIMMED_DIGEST);
}

const TRIMMED_DIGEST: &str = "8463bd90ff01fba675dbd35a95966f8365a8d0dc436da1e8787cfd652f29ec6f";
