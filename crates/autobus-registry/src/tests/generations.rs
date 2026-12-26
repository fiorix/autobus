//! The history goes on in a new generation, and ends what the one before left.

use autobus_core::position::Cursor;
use autobus_core::registry::{ExpectedState, Phase};

use super::retention::{abandon, cursor, hand_over, members, restore_with, short_lived, trim};
use super::*;
use crate::SnapshotError;
use crate::testing::next_generation;

/// Goes on with `rig` in another generation, of which nobody has booted.
fn begin(rig: &mut Rig, id: u8) -> GenerationId {
    let (slot, id) = (rig.applied(), GenerationId([id; 16]));
    rig.edit(|state| next_generation(state, slot, id));
    id
}

/// `rig` in its next generation, with all of its nodes up again.
fn begun(mut rig: Rig, id: u8) -> Rig {
    begin(&mut rig, id);
    for node in 1..=rig.view().nodes.len() as u64 {
        rig.boot(node);
    }
    rig
}

/// As if shard 0 had not been given the epoch that is open. So the recovery
/// finds nothing there whose end it does not know.
fn without_open(mut rig: Rig) -> Rig {
    rig.edit(|state| {
        let last = state.shards[0].epochs.pop();
        assert!(last.is_some_and(|epoch| epoch.phase == Phase::Open));
    });
    rig
}

/// As if the epoch that is open had been superseded in the last slot. So
/// somebody can have ended it since.
fn superseded(mut rig: Rig) -> Rig {
    rig.elapse(1_000);
    let slot = rig.applied();
    rig.edit(|state| state.supersede(slot, S0));
    rig
}

/// Ends `key`, of an earlier generation. Its members 1 to 3 have everything
/// through `end`, and know that it is committed.
fn recover(rig: &mut Rig, key: EpochKey, end: u64) {
    let tails = [1, 2, 3].map(|node| (node, tail(true, end, end)));
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    let command = rig.recovered(key, &[]);
    rig.run(command).expect("recovered");
}

#[test]
fn a_new_generation_counts_its_epochs_from_the_start() {
    let mut rig = Rig::new(3, 2, 3);
    hand_over(&mut rig, 5);
    let before = rig.current();
    assert!(before.epoch.get() > 1);
    let slot = rig.applied();
    let id = begin(&mut rig, 0x22);
    let view = rig.view();
    assert_eq!(view.cluster.generations, [GENERATION, id]);
    assert_eq!(view.cluster.begins, [Slot(0), Slot(slot.0 + 1)]);
    for (at, generation) in [(0, GENERATION), (slot.0, GENERATION), (slot.0 + 1, id)] {
        assert_eq!(view.cluster.generation_at(Slot(at)), Some(generation));
    }
    assert!(view.shards.iter().all(|shard| shard.current.is_none()));
    assert!(view.nodes.values().all(|node| !node.up));
    assert!((1..=3).all(|node| rig.incarnation(node).generation == GENERATION));
    for node in 1..=3 {
        assert_eq!(rig.boot(node).generation, id);
    }
    let key = rig.current();
    assert_eq!((key.generation, key.epoch.get()), (id, 1));
    // The epochs of the generation before come first, whatever their numbers.
    let last = rig.shard().epochs.last().expect("open").key;
    assert_eq!(last, key);
    assert_eq!(rig.shard().store_gate, None, "{before:?} has no end");
}

/// A decision on one that was superseded can be lost, and with it the word of
/// a member that knew more. So if one may have lost what it had, everything
/// beyond the last proven commit is lost, although every member has it.
#[test]
fn an_epoch_that_can_have_been_ended_keeps_what_was_committed() {
    let rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let mut rig = begun(superseded(rig), 0x22);
    let tails = [1, 2, 3].map(|node| (node, tail(node != 2, 9, 7)));
    let command = rig.decided(old, &tails);
    rig.run(command).expect("decided");
    let decided_at = rig.applied();
    assert_eq!(rig.shard().store_gate, Some(decided_at));
    let decision = rig.epoch(old).decision.expect("decided");
    assert_eq!((decision.decided_at, decision.end), (decided_at, offset(7)));
    let lost = LossRange::unknown_tail(offset(8)).expect("tail");
    assert_eq!(decision.losses, [lost]);
    let command = rig.recovered(old, &[]);
    let all_recovered = true;
    assert_eq!(rig.run(command), Ok(Applied::Recovered { all_recovered }));
    let shard = rig.shard();
    // Everything that was accepted may have been lost with the snapshot.
    let window_ms = rig.view().cluster.max_dedup_window_ms;
    assert_eq!(shard.id_hold.map(|hold| hold.window_ms), Some(window_ms));
}

/// All that it began with are there and clean. Nobody who knew of an end is
/// among them, so there was none.
#[test]
fn an_epoch_that_was_open_keeps_what_all_its_members_hold() {
    let rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let mut rig = begun(rig, 0x22);
    let ends = [(1, 9), (2, 8), (3, 9)];
    let tails = ends.map(|(node, end)| (node, tail(true, end, 7)));
    // One way is enough, and that one has the copies verified. The lowest of
    // them could be of a copy of the disk, and only that one.
    let clean = rig.seal_clean(old, &tails);
    assert_eq!(rig.run(clean), Err(Rejected::Invalid));
    let command = rig.decided(old, &tails);
    rig.run(command).expect("decided");
    let decision = rig.epoch(old).decision.expect("decided");
    assert_eq!((decision.end, &decision.losses[..]), (offset(9), &[][..]));
}

/// What destroys some nodes often takes the power of the others too. As
/// nobody has ended the epoch, it is a crash like any other.
#[test]
fn an_epoch_that_was_open_outlives_the_crash_of_its_members() {
    let lost_after = |end: u64| LossRange::unknown_tail(offset(end + 1)).expect("tail");
    let crashed = |held| TailReport {
        beyond: vec![range(9, held)],
        ..tail(false, 6, 2)
    };
    let cases = [
        // Two lost nothing, so one of them has whatever the others accepted.
        (
            [tail(false, 9, 2), tail(true, 7, 2), tail(true, 8, 2)],
            8,
            vec![],
        ),
        // One alone can be of a copy of the disk.
        (
            [tail(false, 9, 2), tail(true, 8, 2), tail(false, 6, 2)],
            9,
            vec![lost_after(9)],
        ),
        // Together they have all but two in between.
        (
            [tail(false, 5, 2), crashed(11), tail(false, 6, 2)],
            11,
            vec![LossRange::bounded(range(7, 8)), lost_after(11)],
        ),
        (
            [tail(false, 5, 2), tail(false, 4, 2), tail(false, 6, 2)],
            6,
            vec![lost_after(6)],
        ),
    ];
    for (said, end, losses) in cases {
        let rig = Rig::new(3, 1, 4);
        let old = rig.current();
        let nodes = members(&rig, old);
        let mut rig = begun(rig, 0x22);
        let tails: Vec<_> = nodes.iter().copied().zip(said).collect();
        let command = rig.decided(old, &tails[..2]);
        let missing = vec![NodeId(nodes[2])];
        let refused = Err(Rejected::IncompleteEvidence { missing });
        assert_eq!(rig.run(command), refused, "it may know better");
        let command = rig.decided(old, &tails);
        rig.run(command).expect("decided");
        let decision = rig.epoch(old).decision.expect("decided");
        assert_eq!((decision.end, decision.losses), (offset(end), losses));
    }
}

/// Somebody can have ended it further on, by the word of one that has more,
/// and that has been read.
#[test]
fn an_epoch_that_was_superseded_in_the_last_slot_tells_of_a_gap() {
    let mut rig = Rig::new(3, 1, 3);
    let old = rig.current();
    rig.reseat(&[], 0).expect("reseat");
    assert_eq!(rig.epoch(old).superseded, Some(rig.applied()));
    let next = rig.current();
    let mut rig = begun(rig, 0x22);
    let was_open = |key| rig.epoch(key).was_open();
    assert_eq!([old, next].map(was_open), [false, true]);
    let ends = [(1, 9), (2, 8), (3, 9)];
    let tails = ends.map(|(node, end)| (node, tail(true, end, 7)));
    let command = rig.decided(old, &tails);
    rig.run(command).expect("decided");
    let decision = rig.epoch(old).decision.expect("decided");
    let lost = LossRange::unknown_tail(offset(9)).expect("tail");
    assert_eq!(
        (decision.end, &decision.losses[..]),
        (offset(8), &[lost][..])
    );
}

/// The lowest of them can be of a copy of the disk. What is proved was in the
/// epoch wherever its end was.
#[test]
fn a_clean_tail_below_what_is_proved_does_not_end_what_was_superseded() {
    for (lowest, known, end) in [(3, 5, 5), (5, 5, 5), (6, 5, 6)] {
        let rig = Rig::new(3, 1, 3);
        let old = rig.current();
        let mut rig = begun(superseded(rig), 0x22);
        let said = [(1, 9, known), (2, lowest, 0), (3, 9, 0)];
        let tails = said.map(|(node, end, committed)| (node, tail(true, end, committed)));
        let command = rig.decided(old, &tails);
        rig.run(command).expect("decided");
        let decision = rig.epoch(old).decision.expect("decided");
        let lost = LossRange::unknown_tail(offset(end + 1)).expect("tail");
        assert_eq!((decision.end, decision.losses), (offset(end), vec![lost]));
    }
}

/// The first disaster has decided what can have become of an epoch. It counts
/// for nothing that none is open when the next one comes.
#[test]
fn what_was_open_at_the_first_disaster_is_known_after_the_second() {
    let mut rig = Rig::new(3, 1, 3);
    let closed = rig.current();
    rig.reseat(&[], 0).expect("reseat");
    let opened = rig.current();
    let mut rig = begun(begun(rig, 0x22), 0x33);
    for (key, losses) in [(closed, 1), (opened, 0)] {
        let tails = [1, 2, 3].map(|node| (node, tail(true, 8, 7)));
        let command = rig.decided(key, &tails);
        rig.run(command).expect("decided");
        let decision = rig.epoch(key).decision.expect("decided");
        assert_eq!((decision.end, decision.losses.len()), (offset(8), losses));
    }
}

/// The end lies within every tail, so nobody has said how much the epoch
/// keeps. What an unrecovered epoch before it allows to be written would be
/// nothing without a number.
#[test]
fn the_size_of_an_epoch_that_was_cut_off_is_known_at_most() {
    let mut rig = Rig::new(3, 1, 3);
    rig.reseat(&[], 0).expect("handed over");
    let second = rig.current();
    let mut rig = begun(superseded(rig), 0x22);
    let used = |rig: &Rig| rig.shard().write_cap.map(|cap| cap.used_bytes);
    assert_eq!(used(&rig), Some(None));
    let sized = |bytes, end| TailReport {
        retained_bytes: bytes,
        ..tail(false, end, 7)
    };
    let tails = [(1, sized(900, 9)), (2, sized(800, 8)), (3, sized(500, 5))];
    let command = rig.decided(second, &tails);
    rig.run(command).expect("decided");
    let decision = rig.epoch(second).decision.expect("decided");
    assert_eq!(decision.end, offset(7));
    assert_eq!(used(&rig), Some(Some(800)));
}

#[test]
fn a_dirty_end_of_the_generation_before_is_repaired_in_the_next_one() {
    let rig = Rig::new(3, 1, 4);
    let old = rig.current();
    let sequencer = rig.epoch(old).sequencer;
    let nodes = members(&rig, old);
    let mut rig = begun(rig, 0x22);
    let fenced = |rig: &Rig, node| Command::Fenced {
        key: old,
        answers: rig.answers(old, &[(node, tail(false, 5, 3))]),
    };
    let command = fenced(&rig, nodes[0]);
    let phase = Phase::Fenced;
    assert_eq!(rig.run(command), Ok(Applied::Fenced { phase }));
    // A member that starts again answers once more.
    rig.boot(nodes[0]);
    let command = fenced(&rig, nodes[0]);
    assert_eq!(rig.run(command), Ok(Applied::Fenced { phase }));
    // One of them knows of a commit that the others did not hear of.
    let ends = [(5, 3), (9, 9), (4, 3)];
    let tails = [0, 1, 2].map(|at| (nodes[at], tail(false, ends[at].0, ends[at].1)));
    let command = rig.decided(old, &tails);
    rig.run(command).expect("decided");
    // The recovery itself has stopped the sequencer.
    let epoch = rig.epoch(old);
    let generation = rig.view().active_generation().expect("bootstrapped");
    let recovery = StopEvidence::Recovery {
        generation,
        was_open: true,
    };
    assert_eq!(
        (epoch.sequencer, epoch.evidence.stop.clone()),
        (sequencer, Some(recovery))
    );
    let whole = [range(4, 9)];
    let holders: Vec<_> = nodes.iter().map(|node| (*node, &whole[..])).collect();
    let command = rig.recovered(old, &holders);
    // The member that started again had a seat in the new epoch as well.
    let all_recovered = false;
    assert_eq!(rig.run(command), Ok(Applied::Recovered { all_recovered }));
}

#[test]
fn only_boots_of_the_history_answer_for_an_epoch() {
    let rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let first = rig.epoch(old).replicas[0];
    let mut rig = begun(superseded(rig), 0x22);
    let current = rig.incarnation(first.node.0);
    let answered_by = |generation, boot_slot| Incarnation {
        generation,
        boot_slot,
        ..first
    };
    let begins = rig.view().cluster.begins[1];
    let node = first.node;
    let answer = |rig: &Rig, by| {
        let mut answer = rig.answer(old, node.0, Some(tail(true, 5, 0)));
        answer.fence.answered_by = by;
        Command::Fenced {
            key: old,
            answers: vec![answer],
        }
    };
    let no = Err(Rejected::Contradiction { node });
    let yes = Ok(Applied::Fenced {
        phase: Phase::Fenced,
    });
    for (by, outcome) in [
        // One that only the lost part of the first generation knew of, and
        // two under the name of the other generation.
        (answered_by(GENERATION, begins), &no),
        (answered_by(GENERATION, current.boot_slot), &no),
        (answered_by(current.generation, first.boot_slot), &no),
        (answered_by(GenerationId([9; 16]), current.boot_slot), &no),
        // It could have synced a fence before it stopped.
        (first, &yes),
        (current, &yes),
    ] {
        let command = answer(&rig, by);
        assert_eq!(&rig.clone().run(command), outcome, "{by:?}");
    }
    let command = answer(&rig, current);
    assert_eq!(rig.run(command), yes);
}

/// It has not run since, so it says nothing any more. But its store can ask
/// for another member ID, and an operator can give it up.
#[test]
fn a_boot_of_the_generation_before_is_over() {
    let mut rig = super::voters::rig(3, 5);
    let old = rig.current();
    let sequencer = rig.epoch(old).sequencer;
    let id = begin(&mut rig, 0x22);
    // Neither the one that had the epoch comes back nor the last one.
    let away = sequencer.node.0;
    for node in (1..5).filter(|node| *node != away) {
        rig.boot(node);
    }
    let by = (1..=3).find(|node| *node != away).expect("a voter");
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(sequencer.boot_slot),
    });
    let tick = Command::Tick {
        base_seq: rig.view().tick_seq,
        delta_ms: 1,
    };
    let down = Command::Down {
        incarnation: sequencer,
    };
    let unsuspect = Command::Unsuspect {
        target: sequencer,
        seq: 1,
    };
    assert_eq!(rig.incarnation(away), sequencer);
    assert_eq!(rig.apply(Some(sequencer), tick), stale);
    assert_eq!(rig.apply(Some(sequencer), down), stale);
    assert_eq!(rig.by(by, unsuspect), stale);

    let last_boot = Some(rig.incarnation(5));
    assert_eq!(last_boot.map(|boot| boot.generation), Some(GENERATION));
    let rebind = |generation| Command::Rebind {
        generation,
        node: NodeId(5),
        expect: ReplicaId(5),
        operation: [7; 16],
        last_boot,
    };
    assert_eq!(rig.by(by, rebind(GENERATION)), Err(Rejected::Invalid));
    let replica = ReplicaId(6);
    assert_eq!(rig.by(by, rebind(id)), Ok(Applied::Rebind { replica }));

    let command = abandon(&rig, old);
    let banned = vec![sequencer];
    assert_eq!(rig.by(by, command), Ok(Applied::AbandonEpoch { banned }));
    assert!(rig.view().is_banned(sequencer));
    // The ban is of what ran then, and not of the node.
    rig.boot(away);
    assert!(rig.is_up(away) && rig.is_up(by));
}

#[test]
fn a_destroyed_node_is_named_by_its_last_boot() {
    let rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let over = rig.incarnation(3);
    let mut rig = rig;
    begin(&mut rig, 0x22);
    rig.boot(1);
    rig.boot(2);
    let command = Command::Fenced {
        key: old,
        answers: rig.answers(old, &[(1, tail(true, 5, 0)), (2, tail(true, 5, 0))]),
    };
    rig.run(command).expect("fenced");
    let lost = |gone| Command::ForceEnd {
        request_id: [7; 16],
        by: ADMIN,
        key: old,
        expect: ExpectedState {
            phase: Phase::Fenced,
            version: None,
        },
        range: None,
        reviewed: None,
        gone: vec![gone],
        answers: Vec::new(),
        accept_loss: true,
        reason: "destroyed".to_owned(),
    };
    let generation = rig.view().active_generation().expect("bootstrapped");
    let wrong = rig.review(lost(Incarnation { generation, ..over }));
    assert_eq!(
        rig.run(wrong),
        Err(Rejected::StaleIncarnation {
            current: Some(over.boot_slot),
        })
    );
    let command = rig.review(lost(over));
    rig.run(command).expect("forced");
    assert_eq!(rig.epoch(old).phase, Phase::Decided);
}

#[test]
fn a_process_of_the_generation_before_does_not_boot_again() {
    let mut rig = Rig::new(1, 1, 2);
    let boot = rig.boot_command(2);
    assert!(rig.apply(None, boot.clone()).is_ok());
    assert!(rig.apply(None, boot.clone()).is_ok(), "a retry");
    let id = begin(&mut rig, 0x22);
    assert_eq!(rig.apply(None, boot.clone()), Err(Rejected::Invalid));
    let Command::Boot {
        nonce,
        expected_prev,
        ..
    } = boot
    else {
        unreachable!("made above");
    };
    let again = |expected_prev| Command::Boot {
        generation: id,
        node: NodeId(2),
        expected_prev,
        nonce,
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    let current = rig.view().nodes[&NodeId(2)].boot;
    for expected_prev in [expected_prev, current] {
        let command = again(expected_prev);
        assert_eq!(rig.apply(None, command), Err(Rejected::NonceConflict));
    }
    rig.boot(2);
    let current = rig.view().nodes[&NodeId(2)].boot;
    let command = again(current);
    assert_eq!(rig.apply(None, command), Err(Rejected::NonceConflict));
}

/// The end of each generation of which anything is trimmed stays on record.
#[test]
fn it_is_known_where_the_trimming_of_a_generation_ended() {
    // Two epochs of the first generation, of which the second had nothing.
    let mut rig = short_lived(3, 1, 3);
    let first = rig.current();
    trim(&mut rig, 3);
    hand_over(&mut rig, 5);
    hand_over(&mut rig, 0);
    assert_eq!(rig.shard().trim, cursor(first, 3));
    // The shard had no epoch at all in the second generation, and in the
    // third one a single record.
    let rig = begun(without_open(rig), 0x22);
    let empty = rig.current();
    let rig = begun(without_open(rig), 0x33);
    let third = rig.current();
    let mut rig = begun(superseded(rig), 0x44);
    recover(&mut rig, third, 1);
    let fourth = rig.current();
    let end = Some(Cursor::EpochEnd {
        generation: third.generation,
        epoch: third.epoch,
    });
    assert_eq!(
        (rig.shard().trim, &rig.shard().earlier_trims[..]),
        (cursor(first, 3), &[][..])
    );

    let mut partly = rig.clone();
    trim(&mut partly, 0);
    let shard = partly.shard();
    // Nobody knows how far the last epoch of the third one went.
    assert_eq!(
        shard.floor().map(|floor| floor.generation),
        Some(fourth.generation)
    );
    assert_eq!(shard.trim, end);
    assert_eq!(shard.earlier_trims, Vec::from_iter(cursor(first, 5)));

    trim(&mut rig, 7);
    let shard = rig.shard();
    assert_eq!(shard.trim, cursor(fourth, 7));
    let earlier = [cursor(first, 5), end];
    assert_eq!(
        shard.earlier_trims,
        earlier.map(|end| end.expect("a cursor"))
    );
    for (key, end) in [
        (first, cursor(first, 5)),
        (empty, None),
        (third, end),
        (fourth, cursor(fourth, 7)),
    ] {
        assert_eq!(shard.trimmed_in(key.generation), end);
    }
    // They outlive whatever is trimmed later.
    trim(&mut rig, 9);
    let shard = rig.shard();
    assert_eq!(
        shard.earlier_trims,
        earlier.map(|end| end.expect("a cursor"))
    );
    assert_eq!(shard.trimmed_in(fourth.generation), cursor(fourth, 9));
}

/// A lossy end is named as such, since nobody knows how far it went.
#[test]
fn a_lost_end_of_a_generation_is_trimmed_through_its_end() {
    let mut rig = short_lived(3, 1, 3);
    let old = rig.current();
    begin(&mut rig, 0x22);
    for node in 1..=3 {
        rig.boot(node);
    }
    let command = abandon(&rig, old);
    rig.run(command).expect("given up");
    trim(&mut rig, 2);
    let end = Cursor::EpochEnd {
        generation: old.generation,
        epoch: old.epoch,
    };
    assert_eq!(rig.shard().earlier_trims, [end]);
}

#[test]
fn a_cluster_can_be_recovered_again_before_anybody_has_booted() {
    let mut rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let skipped = begin(&mut rig, 0x22);
    let id = begin(&mut rig, 0x33);
    let cluster = rig.view().cluster.clone();
    assert_eq!(cluster.begins[1], cluster.begins[2]);
    assert_eq!(cluster.generation_at(cluster.begins[1]), Some(id));
    assert_eq!(cluster.generations, [GENERATION, skipped, id]);
    for node in 1..=3 {
        assert_eq!(rig.boot(node).generation, id);
    }
    recover(&mut rig, old, 5);
    assert_eq!(rig.epoch(old).phase, Phase::Recovered);
}

#[test]
fn an_impossible_history_is_not_restored() {
    // Two epochs of either generation, the last one open.
    let mut rig = Rig::new(3, 1, 3);
    hand_over(&mut rig, 5);
    let old = rig.current();
    let mut rig = begun(rig, 0x22);
    let command = abandon(&rig, old);
    rig.run(command).expect("given up");
    rig.reseat(&[], 0).expect("reseat");
    let id = rig.view().active_generation().expect("bootstrapped");
    assert_eq!(restore_with(&rig, |_| {}), Ok(()));
    type Edit = fn(&mut State);
    let edits: [(Edit, &str); 22] = [
        (
            |s| s.cluster.generations.reverse(),
            "generations that do not follow each other",
        ),
        (
            |s| s.cluster.generations[1].id = GENERATION,
            "generations that do not follow each other",
        ),
        (
            |s| s.cluster.generations[1].begins = Slot(1_000),
            "generations that do not follow each other",
        ),
        (
            |s| {
                let begins = Slot(1_000);
                for generation in &mut s.cluster.generations {
                    generation.begins = begins;
                }
            },
            "generations that do not follow each other",
        ),
        // The boots are of the generation before then, and so are the epochs.
        (
            |s| s.cluster.generations[1].begins.0 += 2,
            "a boot of an earlier generation that still runs",
        ),
        (
            |s| s.cluster.generations[1].begins = Slot(1),
            "a ban of a boot that never was",
        ),
        (
            |s| {
                let node = s.nodes.values_mut().find(|node| !node.banned.is_empty());
                let node = node.expect("banned");
                let ban = node.banned.pop_first().expect("a ban");
                let generation = GenerationId([0x22; 16]);
                node.banned.insert(Incarnation { generation, ..ban });
            },
            "a ban of a boot that never was",
        ),
        (
            |s| Arc::make_mut(&mut s.shards[0].epochs[0]).key.generation = GenerationId([0x22; 16]),
            "epoch of another generation",
        ),
        (
            |s| {
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[0]);
                epoch.sequencer.generation = GenerationId([0x22; 16]);
            },
            "epoch of another generation",
        ),
        (
            |s| {
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[0]);
                epoch.members[0].replica.generation = GenerationId([0x22; 16]);
            },
            "epoch of another generation",
        ),
        // The slot has to be one of its generation as well.
        (
            |s| {
                let begins = s.cluster.active().begins;
                Arc::make_mut(&mut s.shards[0].epochs[0]).created = begins;
            },
            "epoch of another generation",
        ),
        (
            |s| {
                let begins = s.cluster.active().begins;
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[0]);
                epoch.members[0].replica.boot_slot = begins;
            },
            "epoch of another generation",
        ),
        // And its members of the same one, if they were boots of any.
        (
            |s| {
                let begins = s.cluster.active().begins;
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[0]);
                epoch.members[0].replica.generation = GenerationId([0x22; 16]);
                epoch.members[0].replica.boot_slot = begins;
            },
            "epoch of another generation",
        ),
        // Nothing is written any more in the generation before, also while the
        // next one has no epoch.
        (
            |s| {
                s.shards[0].epochs.truncate(1);
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[0]);
                epoch.phase = Phase::Open;
                epoch.superseded = None;
            },
            "open epoch in history",
        ),
        // Somebody has said of a node that it is destroyed, and the first
        // generation did not begin with a disaster.
        (
            |s| {
                s.cluster.generations[1].destroyed.insert(NodeId(9));
            },
            "a destroyed node that nobody knows",
        ),
        (
            |s| {
                s.cluster.generations[0].destroyed.insert(NodeId(1));
            },
            "a destroyed node that nobody knows",
        ),
        (
            |s| {
                s.cluster.generations[1].destroyed.insert(NodeId(1));
            },
            "a destroyed node that takes part",
        ),
        // A recovery stops what ran before it.
        (
            |s| {
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[2]);
                let generation = GenerationId([0x22; 16]);
                epoch.stop = Some(StopEvidence::Recovery {
                    generation,
                    was_open: false,
                });
            },
            "a sequencer that a recovery cannot have stopped",
        ),
        (
            |s| {
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[1]);
                let generation = GenerationId([9; 16]);
                epoch.stop = Some(StopEvidence::Recovery {
                    generation,
                    was_open: false,
                });
            },
            "a sequencer that a recovery cannot have stopped",
        ),
        (
            |s| {
                let epoch = Arc::make_mut(&mut s.shards[0].epochs[1]);
                (epoch.phase, epoch.decision, epoch.stop) = (Phase::Closing, None, None);
                (epoch.recovered, epoch.abandoned) = (None, None);
            },
            "a sequencer of an earlier generation that may still run",
        ),
        // In one generation, and across both.
        (|s| s.shards[0].epochs.swap(0, 1), "epochs out of order"),
        (|s| s.shards[0].epochs.swap(1, 2), "epochs out of order"),
    ];
    for (index, (edit, what)) in edits.into_iter().enumerate() {
        let refused = Err(SnapshotError::Inconsistent(what));
        assert_eq!(restore_with(&rig, edit), refused, "{index}");
    }
    assert_eq!(rig.current().generation, id);
}

#[test]
fn an_impossible_end_of_a_generation_is_not_restored() {
    let mut rig = short_lived(3, 1, 3);
    let old = rig.current();
    let mut rig = {
        hand_over(&mut rig, 5);
        begun(without_open(rig), 0x22)
    };
    trim(&mut rig, 4);
    assert_eq!(rig.shard().earlier_trims, Vec::from_iter(cursor(old, 5)));
    let now = rig.current();
    let ends = |ends: &[Option<Cursor>]| {
        let ends: Vec<_> = ends.iter().flatten().copied().collect();
        restore_with(&rig, |state| {
            state.shards[0].earlier_trims.clone_from(&ends)
        })
    };
    assert_eq!(ends(&[cursor(old, 5)]), Ok(()));
    assert_eq!(ends(&[]), Ok(()), "it had nothing");
    let what = "the end of a generation that was not trimmed";
    let refused = Err(SnapshotError::Inconsistent(what));
    let unknown = EpochKey {
        generation: GenerationId([9; 16]),
        ..old
    };
    let start = Some(Cursor::GenerationStart(old.generation));
    for wrong in [
        &[cursor(old, 0)][..],
        &[start],
        &[cursor(unknown, 5)],
        &[cursor(now, 3)],
        &[cursor(old, 4), cursor(old, 5)],
    ] {
        assert_eq!(ends(wrong), refused, "{wrong:?}");
    }
    let nothing = restore_with(&rig, |state| {
        let shard = &mut state.shards[0];
        Arc::make_mut(&mut shard.epochs[0]).floor = Offset::ZERO;
        (shard.trim, shard.trim_ms) = (None, 0);
    });
    assert_eq!(nothing, refused);
}
